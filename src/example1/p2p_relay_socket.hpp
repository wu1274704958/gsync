#pragma once
#include "../core/common.h"
#include <openssl/crypto.h>
#include <mqas/core/sub_engine.h>
#include <mqas/tools/stream/relay_stream_client.h>
#include <mqas/io/timer.h>

class P2PRelaySocket final : public std::enable_shared_from_this<P2PRelaySocket> {
    using Relay = mqas::tools::RelayStreamClient;
    using Stream = mqas::core::StreamVariant<mqas::core::StreamVariantPair<1, Relay>>;
    using Connection = mqas::core::Connect<Stream>;
    using Engine = mqas::core::sub_engine<mqas::core::engine<Connection>>;
    using Protocol = mqas::core::StreamVariantErrcode;

public:
    ~P2PRelaySocket() {
        if (timer_) timer_->stop();
        receive_.disconnect();
        if (engine_ && engine_->get_engine() && engine_->get_engine()->connect_count()) {
            engine_->get_engine()->abort_connections();
            engine_->process_conns();
        }
        clear_ticket();
    }

    void start(const mqas::io::SocketAddress& relay, const std::string& pin, std::string ticket,
        std::string negotiation, unsigned timeout_ms, size_t datagram_queue_limit, std::function<void(ErrorCode)> complete) {
        negotiation_ = std::move(negotiation);
        completion_ = std::move(complete);
        ticket_ = std::move(ticket);
        try {
            toml::value config(toml::table{});
            config["engine_config"]["bind_ip"] = relay.storage.ss_family == AF_INET6 ? "::" : "0.0.0.0";
            config["engine_config"]["port"] = 0;
            config["engine_config"]["alpn"] = "mqas-relay";
            config["engine_config"]["server_cert_sha256"] = pin;
            config["lsquic_settings"]["es_datagrams"] = 1;
            config["lsquic_settings"]["es_pace_packets"] = 0;
            config["relay"]["datagram_min_size"] = 1200;
            config["relay"]["datagram_queue_limit"] = static_cast<std::int64_t>(datagram_queue_limit);
            engine_ = std::make_unique<Engine>(*io_cxt);
            engine_->init(config, nullptr, mqas::core::EngineFlags::None);
            const auto weak = weak_from_this();
            engine_->get_engine()->on_connect_closed_signal.connect([weak](auto) {
                if (const auto self = weak.lock()) self->schedule(EC_Disconnected);
            });
            engine_->get_engine()->on_new_connect_signal.connect([weak](auto conn) {
                if (const auto self = weak.lock()) self->on_connection(std::move(conn));
            });
            timer_ = io_cxt->make_shared<mqas::io::Timer>();
            timer_->start([weak](auto*) {
                if (const auto self = weak.lock()) self->schedule(EC_Timeout);
            }, timeout_ms, 0);
            engine_->start_recv();
            if (engine_->get_engine()->connect(relay, N_LSQVER).expired()) schedule(EC_ConnectFailed);
            else engine_->process_conns_lazy();
        } catch (...) {
            LOG(WARNING) << "p2p_relay_setup negotiation_id=" << negotiation_
                << " stage=start result=exception";
            schedule(EC_ConnectFailed);
        }
    }

    // The virtual endpoint comes from the Relay pairing, so it is supplied to sub_engine pre-bound.
    void get_sock_addr(sockaddr_storage& address) const { address = local_address().storage; }
    void get_peer_addr(sockaddr_storage& address) const { address = peer_address().storage; }
    constexpr uint16_t max_udp_payload() const noexcept { return 1200; }
    decltype(mqas::io::UdpSocket::on_recv_signal) on_recv_signal;
    sigc::signal<void()> on_disconnected;
    sigc::signal<void()> on_writable;

    bool ready() const noexcept { return ready_; }

    void expire_pending() {
        if (completion_) finish(EC_Timeout);
    }

    mqas::io::SocketAddress local_address() const {
        mqas::io::SocketAddress address;
        if (relay_) relay_->get_sock_addr(address.storage);
        return address;
    }
    mqas::io::SocketAddress peer_address() const {
        mqas::io::SocketAddress address;
        if (relay_) relay_->get_peer_addr(address.storage);
        return address;
    }
    int try_send(const std::vector<std::span<uint8_t>>& parts, const sockaddr& address) {
        return ready_ ? relay_->try_send(parts, address) : 0;
    }
    void recv_start() {
        if (ready_) relay_->recv_start();
    }

private:
    void clear_ticket() {
        if (!ticket_.empty()) OPENSSL_cleanse(ticket_.data(), ticket_.size());
        ticket_.clear();
    }
    void schedule(ErrorCode code) {
        push_task([weak = weak_from_this(), code] {
            if (const auto self = weak.lock()) self->finish(code);
        }, true);
    }
    void finish(ErrorCode code) {
        if (completion_) {
            if (timer_) timer_->stop();
            ready_ = code == EC_Ok;
            if (code == EC_Ok) LOG(INFO) << "p2p_relay_setup negotiation_id=" << negotiation_ << " result=" << code;
            else LOG(WARNING) << "p2p_relay_setup negotiation_id=" << negotiation_ << " result=" << code;
            clear_ticket();
            auto callback = std::exchange(completion_, {});
            callback(code);
        } else if (code != EC_Ok && std::exchange(ready_, false)) {
            LOG(INFO) << "p2p_relay_closed negotiation_id=" << negotiation_ << " result=" << code;
            on_disconnected.emit();
        }
    }
    void on_connection(std::shared_ptr<Connection> connection) {
        const auto weak = weak_from_this();
        auto open = [weak, connection] {
            const auto self = weak.lock();
            if (!self || !self->completion_ || self->stream_requested_) return;
            const auto security = connection->security_info();
            if (security.handshake != mqas::core::HandshakeState::Succeeded ||
                security.authentication != mqas::core::PeerAuthentication::CertificatePin) {
                self->schedule(EC_ConnectFailed);
                return;
            }
            self->stream_requested_ = true;
            if (!connection->make_stream([weak](uint64_t, std::shared_ptr<Stream> stream) {
                if (const auto self = weak.lock()) self->on_stream(std::move(stream));
            })) self->schedule(EC_ConnectFailed);
        };
        if (connection->security_info().handshake == mqas::core::HandshakeState::Pending) {
            std::weak_ptr<Connection> pending = connection;
            connection->on_hsk_done_signal.connect([weak, pending](mqas::core::IConnect&, lsquic_hsk_status) {
                if (auto self = weak.lock())
                    if (auto conn = pending.lock()) self->on_connection(std::move(conn));
            });
        } else open();
    }
    void on_stream(std::shared_ptr<Stream> stream) {
        if (!stream) { schedule(EC_ConnectFailed); return; }
        mqas::tools::proto::relay::ReqRelay request;
        request.set_ticket(ticket_);
        const auto result = stream->req_change<Relay, mqas::tools::relay::ReqRelayPair>(request);
        clear_ticket();
        if (!result) { schedule(EC_ConnectFailed); return; }
        relay_ = stream->get_holds_stream<Relay>();
        if (!relay_) { schedule(EC_ConnectFailed); return; }
        const auto weak = weak_from_this();
        relay_->on_connect_result.connect([weak](auto code, auto status) {
            if (code != Protocol::ok || status != mqas::tools::proto::relay::RespondRelay_Code_success)
                if (auto self = weak.lock()) self->schedule(EC_ConnectFailed);
        });
        relay_->on_ready.connect([weak] {
            if (auto self = weak.lock()) self->schedule(EC_Ok);
        });
        relay_->on_writable.connect([weak] {
            if (auto self = weak.lock(); self && self->ready_) self->on_writable.emit();
        });
        relay_->on_disconnected.connect([weak] {
            if (auto self = weak.lock()) self->schedule(EC_Disconnected);
        });
        receive_ = relay_->on_recv_signal.connect([weak](auto* socket, const auto& packet, auto size, auto* address, auto flags) {
            if (auto self = weak.lock()) self->on_recv_signal.emit(socket, packet, size, address, flags);
        });
    }

    std::unique_ptr<Engine> engine_;
    std::shared_ptr<mqas::io::Timer> timer_;
    std::shared_ptr<Relay> relay_;
    sigc::connection receive_;
    std::string ticket_;
    std::string negotiation_;
    std::function<void(ErrorCode)> completion_;
    bool stream_requested_ = false;
    bool ready_ = false;
};
