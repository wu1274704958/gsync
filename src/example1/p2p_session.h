#pragma once
#include <array>
#include <memory>
#include <cstdint>
#include <mqas/io/ip.h>
#include <chrono>

class P2PRelaySocket;

// One helper negotiation. Its handle is consumed after successful authentication.
struct P2PSession {
    P2PSession() = default;
    P2PSession(const P2PSession&) = delete;
    P2PSession& operator=(const P2PSession&) = delete;
    P2PSession(P2PSession&&) = delete;
    P2PSession& operator=(P2PSession&&) = delete;
    std::array<unsigned char, 32> secret{};
    std::array<unsigned char, 16> identity{};
    std::array<unsigned char, 16> negotiation_id{};
    uint32_t peer_id = 0;
    uint32_t self_id = 0;
    bool is_server = false;
    std::shared_ptr<P2PRelaySocket> relay;
    mqas::io::SocketAddress peer_address;
    uint64_t issued_at_ms = 0;
    uint64_t expires_at_ms = 0;
    using Clock = std::chrono::steady_clock;
    static constexpr uint64_t max_lifetime_ms = 120000;
    Clock::time_point deadline{};
    bool set_lifetime(uint64_t issued, uint64_t expires, Clock::time_point received) {
        if (!issued || expires <= issued || expires - issued > max_lifetime_ms) return false;
        issued_at_ms = issued;
        expires_at_ms = expires;
        // The authenticated Lobby supplies the lifetime. Its wall clock is
        // not comparable to the local wall clock.
        deadline = received + std::chrono::milliseconds(expires - issued);
        return true;
    }
    static int64_t current_time_ms() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
    }
    bool valid_at(Clock::time_point now) const { return now < deadline; }
    bool valid_now() const { return valid_at(Clock::now()); }
    ~P2PSession();
};
