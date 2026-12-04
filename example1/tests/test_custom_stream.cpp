#include <mqas/context.h>
#include <mqas/io/context.h>
#include <mqas/io/timer.h>
#include <mqas/io/ip.h>
#include <mqas/core/connect.h>
#include <mqas/core/stream.h>
#include <mqas/core/sub_engine.h>
#include <cstdio>
#include <string>

static bool changed = false;
static bool acknowledged = false;
static bool saw_partial_payload = false;
static bool received_payload = false;
static bool old_bytes_received = false;
static bool paused_write_rejected = false;
static bool switched_in_order = false;
static bool quit_acknowledged = false;
static bool resumed = false;
class CustomStream;
static void switch_stream(CustomStream& stream);

class CustomStream : public mqas::core::IStreamVariant {
public:
    mqas::core::StreamVariantErrcode on_local_change(const std::span<uint8_t>&,
                                                       std::vector<uint8_t>&) {
        return mqas::core::StreamVariantErrcode::ok;
    }
    mqas::core::StreamVariantErrcode on_change(const std::span<uint8_t>&,
                                                std::vector<uint8_t>&) {
        changed = true;
        prefix_pending_ = true;
        if (is_active()) return mqas::core::StreamVariantErrcode::failed;
        return mqas::core::StreamVariantErrcode::ok;
    }
    void on_peer_change_ack(mqas::core::StreamVariantErrcode code, const std::span<uint8_t>&) {
        acknowledged = code == mqas::core::StreamVariantErrcode::ok;
    }

    void do_write() {
        if (prefix_pending_ && is_active()) {
            prefix_pending_ = false;
            // Queue half the message alongside the pending ACK.
            uint8_t prefix[] = {'h', 'e'};
            write_buf(prefix);
        }
        IStreamVariant::do_write();
    }

    size_t on_read(const std::span<const uint8_t>& bytes) {
        if (changed) {
            // Send the rest only after the client has observed the partial message.
            if (bytes.front() == '!') {
                uint8_t suffix[] = {'l', 'l', 'o'};
                write(suffix);
                return 1;
            }
            if (bytes.front() == 'x') {
                old_bytes_received = true;
                return 1;
            }
            if (auto outer = get_outer()) return outer->on_read(bytes);
            return 0;
        }
        if (bytes.size() < 5) {
            if (!saw_partial_payload) {
                saw_partial_payload = true;
                uint8_t received[] = {'!'};
                write(received);
            }
            return 0;
        }
        received_payload = std::string_view(reinterpret_cast<const char*>(bytes.data()), 5) == "hello";
        if (received_payload) switch_stream(*this);
        return 5;
    }
    void on_resume() { resumed = true; }
private:
    bool prefix_pending_ = false;
};
class SecondStream : public mqas::core::IStreamVariant {
public:
    mqas::core::StreamVariantErrcode on_change(const std::span<uint8_t>&, std::vector<uint8_t>&) {
        switched_in_order = old_bytes_received;
        return mqas::core::StreamVariantErrcode::ok;
    }
    void on_peer_change_ack(mqas::core::StreamVariantErrcode code, const std::span<uint8_t>&) {
        if (code == mqas::core::StreamVariantErrcode::ok) req_quit();
    }
    void on_peer_quit_ack(mqas::core::StreamVariantErrcode code, const std::span<uint8_t>&) {
        quit_acknowledged = code == mqas::core::StreamVariantErrcode::ok;
    }
    size_t on_read(const std::span<const uint8_t>& bytes) {
        if (auto outer = get_outer()) return outer->on_read(bytes);
        return 0;
    }
};

static_assert(!std::is_base_of_v<mqas::core::IStream, CustomStream>);
using Variant = mqas::core::StreamVariant<mqas::core::StreamVariantPair<1, CustomStream>,
    mqas::core::StreamVariantPair<2, SecondStream>>;

void switch_stream(CustomStream& stream)
{
    const auto shell = std::static_pointer_cast<Variant>(stream.get_outer());
    uint8_t pending = 'x';
    if (!shell || !stream.write_lazy({&pending, 1}) || !shell->req_change<SecondStream>()) return;
    uint8_t stale = 'z';
    paused_write_rejected = !stream.write_lazy({&stale, 1});
}

using Connection = mqas::core::Connect<Variant>;
using Engine = mqas::core::sub_engine<mqas::core::engine<Connection>>;

int main(int argc, char** argv) {
    const bool server = argc > 1 && std::string(argv[1]) == "server";
    mqas::core::IStream first, second;
    uint8_t byte = 'x';
    first.write_buf({&byte, 1});
    if (first.pending_write_size() != 1 || second.pending_write_size() != 0) return 5;
    mqas::Context<mqas::core::InitFlags::BOTH> context;
    mqas::io::Context io;
    Engine engine(io);
    engine.init(server ? SERVER_CONFIG_PATH : CLIENT_CONFIG_PATH,
                server ? mqas::core::EngineFlags::Server : mqas::core::EngineFlags::None);
    engine.start_recv();
    engine.process_conns();
    auto timer = io.make_shared<mqas::io::Timer>();
    if (!server) {
        sockaddr addr{};
        if (!mqas::io::Ip::str2addr_ipv4("127.0.0.1", 8101, addr)) return 2;
        engine.get_engine()->whitelist_addr.push_back(addr);
        engine.get_engine()->whitelist_port.push_back(8101);
        auto conn = engine.get_engine()->connect(addr, N_LSQVER).lock();
        if (!conn) return 3;
        const auto rid = conn->make_stream([&](Connection::StreamRequestId request, std::shared_ptr<Variant> stream) {
            if (!request || !stream) return;
            uint8_t data[] = {'o', 'k'};
            stream->req_change<CustomStream>(std::span<uint8_t>(data));
        });
        if (!rid) return 4;
    }
    timer->start([&](mqas::io::Timer* t) { t->stop(); io.stop(); }, 5000, 0);
    io.run();
    const bool ok = resumed && (server ? changed && switched_in_order :
        acknowledged && saw_partial_payload && received_payload && paused_write_rejected && quit_acknowledged);
    std::printf("custom %s: %s\n", server ? "server" : "client", ok ? "PASS" : "FAIL");
    engine.close();
    return ok ? 0 : 1;
}
