#include "p2p_session_registry.h"
#include "p2p_session.h"
#include <easylogging++.h>
#include <mqas/tools/model/session_credential.h>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <vector>
namespace {
struct Entry {
    GSY_ConnectionHwnd owner;
    GSY_StreamId stream;
    std::weak_ptr<mqas::io::UdpSocket> socket;
    std::shared_ptr<P2PSession> session;
    std::shared_ptr<P2PSocketLease> socket_lease;
    bool in_use = false;
    bool relay_published = false;
    bool server_registered = false;
};
std::mutex entries_mutex;
std::unordered_map<GSY_SessionHandle, Entry> entries;
GSY_SessionHandle next_handle = 1;
std::unordered_set<std::string> early_ready;
std::unordered_set<GSY_SessionHandle> ready;
std::string ready_key(GSY_ConnectionHwnd owner, GSY_StreamId stream, uint32_t peer, const std::string& id) {
    return std::to_string(owner) + ":" + std::to_string(stream) + ":" + std::to_string(peer) + ":" + id;
}
void log_session_check(const char* stage, GSY_SessionHandle handle, const P2PSession& session,
    int64_t now, const char* result) {
    LOG(INFO) << "p2p_session stage=" << stage << " result=" << result
        << " negotiation_id=" << mqas::tools::p2p::format_negotiation_id(session.negotiation_id)
        << " handle=" << handle << " server=" << session.is_server << " now_ms=" << now
        << " issued_ms=" << session.issued_at_ms << " expires_ms=" << session.expires_at_ms
        << " remaining_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(
            session.deadline - P2PSession::Clock::now()).count();
}
}
GSY_SessionHandle p2p_session_register(GSY_ConnectionHwnd owner, GSY_StreamId stream,
    const std::shared_ptr<mqas::io::UdpSocket>& socket, std::shared_ptr<P2PSession> session, std::shared_ptr<P2PSocketLease> socket_lease) {
    if (!session || (!socket && !session->relay)) return GSY_INVALID_SESSION_HANDLE;
    std::lock_guard lock(entries_mutex);
    if (next_handle == GSY_INVALID_SESSION_HANDLE) return GSY_INVALID_SESSION_HANDLE;
    const auto handle = next_handle++;
    entries.emplace(handle, Entry{owner, stream, socket, std::move(session), std::move(socket_lease)});
    const auto& s = *entries.at(handle).session;
    const std::string id(reinterpret_cast<const char*>(s.negotiation_id.data()), s.negotiation_id.size());
    if (!s.is_server && early_ready.erase(ready_key(owner, stream, s.peer_id, id))) ready.insert(handle);
    return handle;
}
ErrorCode p2p_session_ready_data(GSY_SessionHandle handle, GSY_ConnectionHwnd owner, GSY_StreamId stream, std::shared_ptr<const P2PSession>& session) {
    std::lock_guard lock(entries_mutex);
    const auto it = entries.find(handle);
    if (it == entries.end() || it->second.owner != owner || it->second.stream != stream) return EC_InvalidHandler;
    if (!it->second.in_use || !it->second.server_registered || !it->second.session->is_server || !it->second.session->valid_now()) return EC_WrongStreamState;
    session = it->second.session; return EC_Ok;
}
bool p2p_session_mark_server_registered(GSY_SessionHandle handle, const std::shared_ptr<const P2PSession>& session) {
    std::lock_guard lock(entries_mutex);
    const auto it = entries.find(handle);
    if (it == entries.end() || !it->second.in_use || it->second.session != session) return false;
    it->second.server_registered = true;
    return true;
}
GSY_SessionHandle p2p_session_mark_ready(GSY_ConnectionHwnd owner, GSY_StreamId stream, uint32_t peer, const std::string& id) {
    if (id.size() != 16 || !peer) return GSY_INVALID_SESSION_HANDLE;
    std::lock_guard lock(entries_mutex);
    for (const auto& [handle, entry] : entries) {
        const auto& s = *entry.session;
        if (entry.owner == owner && entry.stream == stream && !s.is_server && s.peer_id == peer &&
            id == std::string(reinterpret_cast<const char*>(s.negotiation_id.data()), s.negotiation_id.size())) {
            const auto now = P2PSession::current_time_ms();
            if (!s.valid_now()) {
                log_session_check("mark_ready", handle, s, now, "expired");
                return GSY_INVALID_SESSION_HANDLE;
            }
            if (!s.relay || entry.relay_published) return handle;
            ready.insert(handle);
            return GSY_INVALID_SESSION_HANDLE;
        }
    }
    if (early_ready.size() < 1024) early_ready.insert(ready_key(owner, stream, peer, id));
    return GSY_INVALID_SESSION_HANDLE;
}
bool p2p_session_take_ready(GSY_SessionHandle handle) {
    std::lock_guard lock(entries_mutex); return ready.erase(handle) != 0;
}
ErrorCode p2p_session_publish_relay(GSY_SessionHandle handle, const mqas::io::SocketAddress& peer) {
    std::lock_guard lock(entries_mutex);
    const auto it = entries.find(handle);
    if (it == entries.end()) {
        LOG(WARNING) << "p2p_session stage=publish_relay result=missing_session handle=" << handle;
        return EC_InvalidHandler;
    }
    const auto now = P2PSession::current_time_ms();
    if (!it->second.session->valid_now()) {
        log_session_check("publish_relay", handle, *it->second.session, now, "expired");
        return EC_Timeout;
    }
    it->second.session->peer_address = peer;
    it->second.relay_published = true;
    return EC_Ok;
}
ErrorCode p2p_session_server_socket(GSY_SessionHandle handle, std::shared_ptr<mqas::io::UdpSocket>& socket,
    std::shared_ptr<const P2PSession>* metadata) {
    std::lock_guard lock(entries_mutex);
    const auto it = entries.find(handle);
    if (it == entries.end()) return EC_InvalidHandler;
    if (!it->second.session->valid_now()) return EC_Timeout;
    if (!it->second.session->is_server) return EC_Fail;
    if (it->second.session->relay && !it->second.relay_published) return EC_WrongStreamState;
    socket = it->second.socket.lock();
    if (metadata) *metadata = it->second.session;
    return socket || (metadata && it->second.session->relay) ? EC_Ok : EC_InvalidHandler;
}
ErrorCode p2p_session_acquire(GSY_SessionHandle handle, std::shared_ptr<mqas::io::UdpSocket>& socket,
    std::shared_ptr<const P2PSession>& session) {
    socket.reset(); session.reset();
    std::lock_guard lock(entries_mutex);
    const auto it = entries.find(handle);
    if (it == entries.end()) return EC_InvalidHandler;
    if (it->second.in_use) return EC_SessionBusy;
    if (it->second.session->relay && !it->second.relay_published) return EC_WrongStreamState;
    socket = it->second.socket.lock();
    if (!socket && !it->second.session->relay) { entries.erase(it); return EC_InvalidHandler; }
    session = it->second.session;
    it->second.in_use = true;
    return EC_Ok;
}
void p2p_session_release_attempt(GSY_SessionHandle handle, const std::shared_ptr<const P2PSession>& session) {
    std::lock_guard lock(entries_mutex);
    const auto it = entries.find(handle);
    if (it != entries.end() && it->second.session == session) { it->second.in_use = false; it->second.server_registered = false; }
}
bool p2p_session_consume(GSY_SessionHandle handle, const std::shared_ptr<const P2PSession>& session) {
    std::lock_guard lock(entries_mutex);
    const auto it = entries.find(handle);
    if (it == entries.end() || !it->second.in_use || it->second.session != session) return false;
    ready.erase(handle); entries.erase(it);
    return true;
}
void p2p_session_expire(GSY_SessionHandle handle) {
    decltype(entries)::node_type removed;
    std::lock_guard lock(entries_mutex);
    ready.erase(handle);
    removed = entries.extract(handle);
    if (removed) log_session_check("expire", handle, *removed.mapped().session,
        P2PSession::current_time_ms(), "expired");
}
ErrorCode p2p_session_remove(GSY_SessionHandle handle) {
    decltype(entries)::node_type removed;
    std::lock_guard lock(entries_mutex);
    const auto it = entries.find(handle);
    if (it == entries.end()) return EC_InvalidHandler;
    if (it->second.in_use) return EC_SessionBusy;
    ready.erase(handle); removed = entries.extract(it);
    return EC_Ok;
}
void p2p_session_remove_stream(GSY_ConnectionHwnd owner, GSY_StreamId stream) {
    std::vector<decltype(entries)::node_type> removed;
    std::lock_guard lock(entries_mutex);
    for (auto it = entries.begin(); it != entries.end();)
        if (it->second.owner == owner && it->second.stream == stream) { ready.erase(it->first); removed.push_back(entries.extract(it++)); }
        else ++it;
    const auto prefix = std::to_string(owner) + ":" + std::to_string(stream) + ":";
    std::erase_if(early_ready, [&prefix](const auto& key) { return key.starts_with(prefix); });
}
void p2p_session_remove_connection(GSY_ConnectionHwnd owner) {
    std::vector<decltype(entries)::node_type> removed;
    std::lock_guard lock(entries_mutex);
    for (auto it = entries.begin(); it != entries.end();)
        if (it->second.owner == owner) { ready.erase(it->first); removed.push_back(entries.extract(it++)); } else ++it;
    const auto prefix = std::to_string(owner) + ":";
    std::erase_if(early_ready, [&prefix](const auto& key) { return key.starts_with(prefix); });
}
void p2p_session_shutdown() {
    decltype(entries) removed;
    std::lock_guard lock(entries_mutex);
    removed.swap(entries);
    ready.clear(); early_ready.clear();
}
