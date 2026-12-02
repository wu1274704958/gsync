#include "gsync/example1/lobby.h"
#include "p2p_server.hpp"
#include "p2p_session.h"
#include "p2p_relay_socket.hpp"
#include "p2p_session_registry.h"
#include <mqas/io/timer.h>
#include <mqas/tools/model/psk_tls_context.h>
#include <mqas/tools/model/session_credential.h>

namespace p2p = mqas::tools::p2p;

namespace {
template<class Engine>
struct ServerSocketBinding {
    using Socket = typename Engine::socket_type;
    Engine& engine;
    std::shared_ptr<Socket> socket;

    bool matches(const P2PSession& session, const std::shared_ptr<mqas::io::UdpSocket>& udp) const {
        if constexpr (std::is_same_v<Socket, mqas::io::UdpSocket>)
            return !session.relay && socket == udp;
        else
            return socket == session.relay;
    }
};

template<class Types> struct ServerSocketBindings;
template<class... Engines>
struct ServerSocketBindings<gsync::stages::EngineTypes<Engines...>> {
    using type = std::variant<ServerSocketBinding<Engines>...>;
};
}

struct P2PServerState {
    struct Pending {
        GSY_ServerHwnd owner;
        GSY_SessionHandle handle;
        std::shared_ptr<const P2PSession> session;
        std::chrono::steady_clock::time_point deadline;
    };
    using Binding = ServerSocketBindings<P2PEngineTypes>::type;
    Binding binding;
    std::shared_ptr<mqas::io::Timer> timer;

    explicit P2PServerState(Binding selected) : binding(std::move(selected)) {}

    bool matches(const P2PSession& session, const std::shared_ptr<mqas::io::UdpSocket>& udp) const {
        return std::visit([&](const auto& selected) { return selected.matches(session, udp); }, binding);
    }

    std::string alpn;
    std::unordered_map<std::string, Pending> pending;

    bool refresh_tls() {
        std::vector<p2p::PskCredentialView> credentials;
        for (const auto& [name, entry] : pending) {
            const auto& c = *entry.session;
            credentials.push_back({c.secret, c.identity, c.self_id, c.peer_id});
        }
        auto tls = p2p::make_psk_server_context(credentials, alpn);
        if (!tls) return false;
        std::visit([&](const auto& selected) { selected.engine.set_tls_context(std::move(tls)); }, binding);
        return true;
    }
};

ErrorCode prepare_p2p_server(const std::shared_ptr<ServerEntry>& server, GSY_EngineId engine_id,
    const toml::value& config, mqas::io::SocketAddress& address, P2PEngineSelection& selection,
    std::shared_ptr<const mqas::core::TlsConfiguration>& tls, uint64_t& virtual_endpoint)
{
    if (engine_id != 2) return EC_EngineNotMatch;
    std::shared_ptr<mqas::io::UdpSocket> socket;
    if (server->listen_session != GSY_INVALID_SESSION_HANDLE) {
        std::shared_ptr<const P2PSession> session;
        const auto error = p2p_session_server_socket(server->listen_session, socket, &session);
        if (error != EC_Ok) return error;
        if (session->relay) {
            if (!session->relay->ready()) return EC_Disconnected;
            selection = gsync::stages::EngineStart<P2PRelayEngine>{session->relay};
            virtual_endpoint = server->listen_session;
            address = session->relay->local_address();
        }
    } else socket = gsy_get_socket(server->socket);
    if (!virtual_endpoint) {
        if (!socket) return EC_InvalidHandler;
        socket->get_sock_addr(address.storage);
        selection = gsync::stages::EngineStart<P2PDatagramEngine>{std::move(socket)};
    }
    if (address.native().sa_family != AF_INET && address.native().sa_family != AF_INET6) return EC_InvalidAddress;
    tls = p2p::make_psk_server_context({}, toml::find<std::string>(config, "engine_config", "alpn"));
    return tls ? EC_Ok : EC_ConnectFailed;
}

template<class Engine>
ErrorCode attach_p2p_server_engine(const gsync::stages::ServerEngineReady<Engine>& frame)
{
    const auto& server = frame.server;
    const auto& owner = frame.owner;
    if (owner->p2p) {
        const auto* binding = std::get_if<ServerSocketBinding<Engine>>(&owner->p2p->binding);
        if (!binding || binding->socket != frame.socket) return EC_AlreadyExists;
        server->p2p = owner->p2p;
        return EC_Ok;
    }
    auto state = std::make_shared<P2PServerState>(ServerSocketBinding<Engine>{frame.engine, frame.socket});
    state->alpn = toml::find<std::string>(frame.config, "engine_config", "alpn");
    state->timer = io_cxt->make_shared<mqas::io::Timer>();
    std::weak_ptr<ServerEngineEntry> weak = owner;
    state->timer->start([weak](mqas::io::Timer*) {
        auto entry = weak.lock();
        if (!entry || !entry->p2p) return;
        auto& state = *entry->p2p;
        std::vector<std::shared_ptr<ServerEntry>> expired;
        bool changed = false;
        for (auto it = state.pending.begin(); it != state.pending.end();) {
            if (it->second.session->valid_now() && std::chrono::steady_clock::now() < it->second.deadline) {
                ++it;
                continue;
            }
            for (const auto& server : entry->servers)
                if (server->hwnd == it->second.owner && !server->stopping) expired.push_back(server);
            p2p_session_release_attempt(it->second.handle, it->second.session);
            it = state.pending.erase(it);
            changed = true;
        }
        if (changed) state.refresh_tls();
        for (const auto& server : expired)
            if (!server->stopping && server->ctx->on_error) server->ctx->on_error(EC_Timeout, server->hwnd);
    }, 250, 250);
    owner->p2p = state;
    server->p2p = std::move(state);
    return EC_Ok;
}

template ErrorCode attach_p2p_server_engine(const gsync::stages::ServerEngineReady<P2PDatagramEngine>&);
template ErrorCode attach_p2p_server_engine(const gsync::stages::ServerEngineReady<P2PRelayEngine>&);

void stop_p2p_server(const std::shared_ptr<ServerEntry>& server) {
    if (!server->p2p) return;
    auto state = std::exchange(server->p2p, {});
    bool removed = false;
    for (auto it = state->pending.begin(); it != state->pending.end();) {
        if (it->second.owner != server->hwnd) { ++it; continue; }
        p2p_session_release_attempt(it->second.handle, it->second.session);
        it = state->pending.erase(it);
        removed = true;
    }
    if (removed) state->refresh_tls();
    if (auto owner = server->owner.lock(); owner && owner->servers.size() <= 1)
        state->timer->stop();
}

bool authenticate_p2p_server(const std::shared_ptr<ServerEntry>& server,
    const std::shared_ptr<mqas::core::IConnect>& connection)
{
    const auto security = connection->security_info();
    if (security.handshake != mqas::core::HandshakeState::Succeeded ||
        security.authentication != mqas::core::PeerAuthentication::ExternalPsk) return false;
    // TLS accepts the name only when it matches the selected external PSK.
    const char* name = connection->get_sni();
    if (!name) return false;
    auto& state = *server->p2p;
    const auto it = state.pending.find(name);
    if (it == state.pending.end() || it->second.owner != server->hwnd || !it->second.session->valid_now() ||
        std::chrono::steady_clock::now() >= it->second.deadline) return false;
    const auto session = it->second.session;
    const auto handle = it->second.handle;
    if (!p2p_session_consume(handle, session)) return false;
    state.pending.erase(it);
    state.refresh_tls();
    LOG(INFO) << "p2p_connected route=" << (session->relay ? "relay" : "direct")
              << " negotiation_id=" << p2p::format_negotiation_id(session->negotiation_id);
    auto result = std::make_shared<mqas::tools::proto::p2p::NotifyConnectResult>();
    result->set_peer_id(session->peer_id);
    auto locator = mqas::comm::locator::inst();
    locator->deposit_cxt<LocalPeerId>(connection, session->self_id);
    locator->deposit_cxt<decltype(result)>(connection, std::move(result));
    connection->on_close_signal.connect([](mqas::core::IConnect& closed) {
        mqas::comm::locator::inst()->clear_by_context(closed);
    });
    return true;
}

void attach_p2p_server_stream_policy(const std::shared_ptr<ServerEntry>& server,
    const std::shared_ptr<mqas::core::IConnect>& conn, GSY_ConnectionHwnd handle)
{
    std::weak_ptr<ServerEntry> weak = server;
    mqas::comm::locator::inst()->deposit_cxt<mqas::tools::p2p_direct::DirectStreamPolicy>(conn,
        [weak, handle](void* stream, GSY_P2PStreamId remote, GSY_P2PStreamId& local, std::string& reason) {
            const auto server = weak.lock();
            if (!server || server->stopping) { reason = "server is stopping"; return false; }
            if (!server->stream_policy) return true;
            const char* text = nullptr;
            const auto accepted = server->stream_policy(server->hwnd, handle,
                reinterpret_cast<GSY_StreamId>(stream), remote, &local, &text);
            if (text) reason = text;
            return accepted != 0 && !server->stopping;
        });
}

static std::shared_ptr<ServerEntry> find_p2p_server(GSY_ServerHwnd handle) {
    std::lock_guard lock(server_mutex);
    const auto it = server_map.find(handle);
    if (it == server_map.end() || it->second->stopping || !it->second->p2p) return {};
    return it->second;
}

ErrorCode GSY_RegisterServerP2PSession(GSY_ServerHwnd server, GSY_SessionHandle handle) {
    if (!is_running) return EC_NotInitialized;
    return push_task_with_result<ErrorCode>([server, handle] {
        const auto owner = find_p2p_server(server);
        if (!owner) return EC_InvalidHandler;
        std::shared_ptr<mqas::io::UdpSocket> socket;
        std::shared_ptr<const P2PSession> session;
        if (const auto error = p2p_session_acquire(handle, socket, session); error != EC_Ok) return error;
        auto& state = *owner->p2p;
        auto error = EC_Fail;
        if (!session->valid_now()) error = EC_Timeout;
        else if (session->is_server && state.matches(*session, socket)) {
            const auto name = p2p::psk_server_name(session->identity);
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
            const auto [it, inserted] = state.pending.emplace(name, P2PServerState::Pending{server, handle, session, deadline});
            if (!inserted) error = EC_AlreadyExists;
            else if (state.refresh_tls() && p2p_session_mark_server_registered(handle, session)) return EC_Ok;
            else { state.pending.erase(it); state.refresh_tls(); }
        }
        p2p_session_release_attempt(handle, session);
        return error;
    });
}

ErrorCode GSY_CancelServerP2PSession(GSY_ServerHwnd server, GSY_SessionHandle handle) {
    if (!is_running) return EC_NotInitialized;
    return push_task_with_result<ErrorCode>([server, handle] {
        const auto owner = find_p2p_server(server);
        if (!owner) return EC_InvalidHandler;
        auto& state = *owner->p2p;
        for (auto it = state.pending.begin(); it != state.pending.end(); ++it) {
            if (it->second.handle != handle || it->second.owner != server) continue;
            p2p_session_release_attempt(handle, it->second.session);
            state.pending.erase(it);
            return state.refresh_tls() ? EC_Ok : EC_ConnectFailed;
        }
        return EC_InvalidHandler;
    });
}
