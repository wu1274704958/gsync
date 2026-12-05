#include "protocol.hpp"
#include <gsync/example1/p2p_reliable.h>
#include <gsync/example1/p2p_context.h>
#include <gsync/example1/lobby.h>
#include <toml.hpp>
#include <curses.h>
#include <atomic>
#include <chrono>
#include <functional>
#include <unordered_set>
#include <condition_variable>
#include <deque>
#include <future>
#include <iostream>
#include <map>
#include <mutex>
#include <optional>
#include <thread>

using namespace transfer;
using namespace std::chrono_literals;

namespace {
struct Config {
    fs::path directory;
    std::string lobby, peer, name, host;
    int port, threads, lanes, chunk;
    explicit Config(const char* file) {
        const auto cfg = toml::parse(file);
        const auto base = fs::absolute(fs::u8path(file)).parent_path();
        const auto to_path = [&](const char* key) { return base / fs::u8path(toml::find<std::string>(cfg, key)); };
        directory = to_path("download");
        lobby = to_path("lobby_config").string();
        peer = to_path("peer_config").string();
        name = toml::find<std::string>(cfg, "name");
        host = toml::find<std::string>(cfg, "host");
        port = toml::find_or<int>(cfg, "port", 8084);
        threads = toml::find_or<int>(cfg, "workers", 4);
        lanes = toml::find_or<int>(cfg, "streams", 4);
        chunk = toml::find_or<int>(cfg, "chunk_mib", 4);
        require(port > 0 && port <= 65535 && threads >= 1 && threads <= 16 &&
            lanes >= 1 && lanes <= 16 && chunk >= 1 && chunk <= 8 && !name.empty(), "Invalid configuration");
        fs::create_directories(directory);
    }
};

class Workers {
public:
    explicit Workers(int count) {
        for (int i = 0; i < count; ++i) threads_.emplace_back([this](std::stop_token stop) {
            while (!stop.stop_requested()) {
                std::unique_lock lock(mutex_);
                cv_.wait(lock, stop, [this] { return !jobs_.empty(); });
                if (stop.stop_requested()) return;
                auto job = std::move(jobs_.front());
                jobs_.pop_front();
                ++active_;
                lock.unlock();
                job();
                lock.lock();
                --active_;
            }
        });
    }
    bool idle() {
        std::lock_guard lock(mutex_);
        return jobs_.empty() && !active_;
    }
    template<class F> auto submit(F fn) {
        auto task = std::make_shared<std::packaged_task<std::invoke_result_t<F>()>>(std::move(fn));
        auto result = task->get_future();
        {
            std::lock_guard lock(mutex_);
            require(jobs_.size() < 32, "File work queue is full");
            jobs_.push_back([task] { (*task)(); });
        }
        cv_.notify_one();
        return result;
    }
private:
    std::mutex mutex_;
    std::condition_variable_any cv_;
    std::deque<std::function<void()>> jobs_;
    size_t active_ = 0;
    std::vector<std::jthread> threads_;
};

template<class T> bool ready(std::future<T>& result) {
    return result.valid() && result.wait_for(0ms) == std::future_status::ready;
}

class App {
    enum class State { idle, hashing, offered, confirm, scanning, sending, receiving, assembling, done };
    struct Lane {
        GSY_P2PStreamId id = 0;
        Bytes output;
        size_t sent = 0;
        uint64_t assigned_bytes = 0;
        std::optional<uint32_t> index;
        std::future<Bytes> read;
        std::future<void> write;
        std::optional<uint64_t> blocked_epoch;
        bool closing = false;
        bool fin_sent = false;
    };
    struct Wire {
        GSY_P2PStreamId id = 0;
        FrameReader input;
        uint64_t writable_epoch = 0;
    };
    using Event = std::function<void()>;

public:
    explicit App(Config config) : config_(std::move(config)), workers_(config_.threads) {
        require(!instance_, "SDK already active");
        instance_ = this;

        runtime_.on_error = [](const char* error, int) {

            auto message = std::string(error ? error : "SDK error");
            instance_->post([message] { instance_->status_ = message; });
        };
        lobby_context_.on_connect = [](int code, unsigned handle) {
            instance_->post([=] {
                if (code != EC_Ok) { instance_->status_ = "Lobby connection failed"; return; }
                instance_->lobby_ = handle;
                GSY_RegisterToLobby(handle, instance_->config_.name.c_str(), "", &instance_->registration_);
            });
        };
        lobby_context_.on_error = [](int code, unsigned) {
            instance_->post([code] { instance_->status_ = "Lobby error " + std::to_string(code); });
        };
        lobby_context_.on_disconnect = lobby_context_.on_error;
        registration_.on_registration_success = [](ErrorCode code, GSY_StreamId sid, GSY_PeerId) {
            instance_->post([=] {
                if (code != EC_Ok) { instance_->status_ = "Lobby registration failed"; return; }
                instance_->lobby_stream_ = sid;
                instance_->status_ = "Lobby connected";
                instance_->refresh_peers();
            });
        };
        registration_.on_receive_peer_list = [](GSY_PeerData* list, uint32_t count, GSY_StreamId) {
            std::vector<std::pair<GSY_PeerId, std::string>> peers;
            for (uint32_t i = 0; i < count; ++i) peers.emplace_back(list[i].peer_id, list[i].name ? list[i].name : "");
            instance_->post([peers = std::move(peers)]() mutable { instance_->peers_ = std::move(peers); });
        };
        registration_.on_peer_req_connect = [](GSY_PeerData* peer, GSY_StreamId) {
            auto name = std::string(peer->name ? peer->name : "");
            instance_->post([id = peer->peer_id, name] {
                if (instance_->connection_ || instance_->incoming_) {
                    GSY_RespondPeerConnectRequest(instance_->lobby_, instance_->lobby_stream_, id, false, 1);
                    return;
                }
                instance_->incoming_ = id;
                instance_->status_ = "Connection from " + name + " (y/n)";
            });
        };
        registration_.on_connect_responds = [](ErrorCode code, GSY_PeerId, GSY_StreamId) {
            if (code != EC_Ok) instance_->post([=] { instance_->status_ = "Peer request failed " + std::to_string(code); });
        };
        registration_.on_error = [](GSY_ConnectionHwnd, GSY_StreamId, ErrorCode code, const char* reason, GSY_RequestId) {
            auto message = reason ? std::string(reason) : std::string("Lobby request failed");
            instance_->post([=] { instance_->status_ = message + " (" + std::to_string(code) + ")"; });
        };
        registration_.on_helper_quit_result = [](GSY_StreamId, GSY_HelperResult* result) {
            const auto snapshot = *result;
            instance_->post([snapshot] { instance_->negotiated(snapshot.ret, snapshot.session_handle, snapshot.is_server, snapshot.use_relay); });
        };
        registration_.on_p2p_server_ready = [](GSY_StreamId, GSY_PeerId, GSY_SessionHandle session) {
            instance_->post([=] { if (session == instance_->session_) instance_->dial(); });
        };
        server_context_.on_started = [](ErrorCode code, GSY_ServerHwnd server) {
            instance_->post([=] { instance_->listener_ready(code, server); });
        };
        server_context_.on_error = [](int code, unsigned server) {
            instance_->post([=] {
                if (server != instance_->server_) return;
                instance_->disconnect();
                instance_->status_ = "P2P server failed " + std::to_string(code);
            });
        };
        server_context_.on_client_connect = [](GSY_ServerHwnd, GSY_ConnectionHwnd) { return &instance_->peer_context_; };
        peer_context_.on_connect = [](int code, unsigned handle) {

            instance_->post([=] {
                if (code != EC_Ok) return;
                instance_->connection_ = handle;
                instance_->pending_connection_ = 0;
                instance_->session_ = GSY_INVALID_SESSION_HANDLE;
                if (!instance_->server_) instance_->make_stream(1);
            });
        };
        peer_context_.on_disconnect = [](int, unsigned handle) {

            instance_->post([=] {
                if (handle != instance_->connection_ && handle != instance_->pending_connection_) return;
                instance_->disconnect();
                instance_->status_ = "Peer disconnected. Send the same file to resume.";
            });
        };
        peer_context_.on_error = peer_context_.on_disconnect;
        peer_context_.on_stream_open = [](GSY_ConnectionHwnd handle, GSY_StreamId stream, ErrorCode code) {

            if (code != EC_Ok) return;
            const auto callbacks = instance_->callbacks();
            GSY_AcceptPeerReliableStream(handle, stream, &callbacks);

        };
        peer_context_.on_stream_close = [](GSY_ConnectionHwnd connection, GSY_StreamId sid, ErrorCode) {

            auto& app = *instance_;
            {
                std::lock_guard lock(app.mutex_);
                app.wires_.erase(sid);
            }
            app.post([&app, connection, sid] {
                if (connection != app.connection_) return;
                const auto lane = app.lanes_.find(sid);
                if (lane == app.lanes_.end()) return;
                const bool expected_close = lane->second.id > 1 && lane->second.fin_sent;
                app.lanes_.erase(lane);
                if (!expected_close)
                    throw std::runtime_error("File stream closed. Reconnect to resume.");
            });
        };
        require(GSY_initialize(0, &runtime_) == EC_Ok, "Cannot initialize gsync");
        lobby_ = GSY_connect(1, config_.lobby.c_str(), config_.host.c_str(), static_cast<short>(config_.port), &lobby_context_);
        if (!lobby_) {
            GSY_terminate();
            instance_ = nullptr;
            throw std::runtime_error("Cannot connect to lobby");
        }
    }

    ~App() {
        GSY_terminate();
        instance_ = nullptr;
    }

    void refresh_peers() {
        if (lobby_stream_) GSY_FetchPeerList(lobby_, lobby_stream_, 1);
    }
    void connect_peer(GSY_PeerId peer) {
        require(lobby_stream_ && !connection_ && peer, "Connect to the lobby and choose an available peer");
        const auto result = GSY_RequestConnectPeer(lobby_, lobby_stream_, peer, 1);
        require(result == EC_Ok || result == EC_Pending, "Connection request failed");
        status_ = "Waiting for peer";
    }
    void respond(bool accept) {
        if (state_ == State::confirm) {
            if (!accept) {
                queue(control(), frame(Message::reject));
                state_ = State::idle;
                status_ = "File rejected";
                return;
            }
            require(workers_.idle(), "Previous file work is finishing. Press y again shortly.");
            parts_ = parts_path(config_.directory, manifest_);
            scan_ = workers_.submit([parts = parts_, m = manifest_] { return read_resume(parts, m); });
            state_ = State::scanning;
            status_ = "Checking saved chunks";
        } else if (incoming_) {
            GSY_RespondPeerConnectRequest(lobby_, lobby_stream_, std::exchange(incoming_, 0), accept, 1);
            status_ = accept ? "Negotiating P2P connection" : "Connection rejected";
        }
    }
    void send_file(const fs::path& path) {

        require(connection_ && (state_ == State::idle || state_ == State::done), "No idle peer connection");
        require(lanes_.size() == 1 && lanes_.begin()->second.id == 1,
            "Wait for the previous file streams to close");
        source_ = path;
        auto name = path.filename().u8string();
        Manifest m;
        m.name.assign(name.begin(), name.end());
        m.chunk = config_.chunk * 1024 * 1024;
        digest_ = workers_.submit([path, m]() mutable {

            require(fs::is_regular_file(path), "Select a regular file");
            m.size = fs::file_size(path);
            m.validate();
            m.digest = hash_file(path);

            return m;
        });
        state_ = State::hashing;
        status_ = "Calculating SHA-256";
    }
    void cancel() {
        disconnect();
        status_ = "Cancelled. Completed chunks are available for resume.";
    }

    void tick() {
        std::deque<Event> events;
        {
            std::lock_guard lock(mutex_);
            events.swap(events_);
        }
        try {
            for (auto& event : events) event();
            if (invalid_frame_.exchange(false)) throw std::runtime_error("Invalid frame length");
            if (state_ == State::hashing && ready(digest_)) {
                manifest_ = digest_.get();

                queue(control(), offer(manifest_));
                state_ = State::offered;
                status_ = "Waiting for file acceptance";
            }
            if (state_ == State::scanning && lanes_.size() == 1 && ready(scan_)) {
                present_ = scan_.get();
                start_progress();
                Bytes response{static_cast<uint8_t>(config_.lanes)};
                response.insert(response.end(), present_.begin(), present_.end());
                queue(control(), frame(Message::resume, response));
                state_ = State::receiving;
                status_ = initial_ ? "Receiving file. Resuming from " + std::to_string(initial_) + " bytes" : "Receiving file";
            }
            if (state_ == State::assembling && ready(assembly_)) {
                const auto result = assembly_.get();
                queue(control(), frame(Message::done));
                complete_transfer("Saved " + result.string());
            }
            for (auto& [sid, lane] : lanes_) service(sid, lane);
            if (state_ == State::sending) dispatch_chunks();
            flush_outputs();
            finish_data_streams();
            if (state_ == State::receiving && completed_ == manifest_.size) {
                assembly_ = workers_.submit([directory = config_.directory, parts = parts_, m = manifest_] {
                    return complete_file(directory, parts, m);
                });
                state_ = State::assembling;
                status_ = "Verifying complete file";
            }
        } catch (const std::exception& error) {

            disconnect();
            status_ = error.what();
        }
    }

    void draw(const std::string& command) {
        erase();
        mvaddnstr(0, 0, status_.c_str(), COLS - 1);
        mvprintw(1, 0, "Peer %u  |  r refresh  c ID connect  s PATH send  y/n confirm  x cancel  q quit", connection_);
        if (state_ == State::confirm)
            mvprintw(2, 0, "Accept %.*s (%llu bytes) into preset download directory?", COLS / 2, manifest_.name.c_str(),
                static_cast<unsigned long long>(manifest_.size));
        else if (state_ == State::sending || state_ == State::receiving || state_ == State::assembling) {
            const auto seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - started_).count();
            uint64_t displayed = completed_;
            if (state_ == State::receiving) {
                std::lock_guard lock(mutex_);
                for (const auto& [sid, lane] : lanes_) {
                    if (lane.id <= 1) continue;
                    if (lane.index && lane.write.valid()) displayed += manifest_.length(*lane.index);
                    else if (const auto it = wires_.find(sid); it != wires_.end()) {
                        const auto& bytes = it->second.input.bytes;
                        constexpr size_t chunk_header = 1 + 4 + SHA256_DIGEST_LENGTH;
                        if (!bytes.empty() && bytes.front() == static_cast<uint8_t>(Message::chunk) && bytes.size() > chunk_header)
                            displayed += bytes.size() - chunk_header;
                    }
                }
            }
            displayed = std::min(displayed, manifest_.size);
            const auto fraction = manifest_.size ? static_cast<double>(displayed) / manifest_.size : 1.0;
            const int width = std::max(0, std::min(40, COLS - 12));
            const int filled = static_cast<int>(fraction * width);
            const std::string bar = "[" + std::string(filled, '#') + std::string(width - filled, '-') + "]";
            mvprintw(2, 0, "%s %5.1f%%", bar.c_str(), fraction * 100);
            if (LINES > 4) mvprintw(3, 0, "%.1f / %.1f KiB  avg %.2f MiB/s", displayed / 1024.0,
                manifest_.size / 1024.0, (displayed - initial_) / std::max(seconds, .001) / 1048576);
        }
        int row = 4;
        for (const auto& [id, name] : peers_) {
            if (row >= LINES - 2) break;
            mvprintw(row++, 0, "%u  %.*s", id, std::max(0, COLS - 15), name.c_str());
        }
        mvprintw(LINES - 1, 0, "> %.*s", COLS - 3, command.c_str());
    }
    bool command(const std::string& command) {
        try {
            if (command == "q") return false;
            if (command == "r") refresh_peers();
            else if (command == "y" || command == "n") respond(command == "y");
            else if (command == "x") cancel();
            else if (command.starts_with("c ")) {
                size_t parsed = 0;
                const auto value = std::stoul(command.substr(2), &parsed);
                require(parsed == command.size() - 2 && value <= UINT32_MAX, "Invalid peer ID");
                connect_peer(static_cast<GSY_PeerId>(value));
            } else if (command.starts_with("s ")) send_file(fs::u8path(command.substr(2)));
            else if (!command.empty()) throw std::runtime_error("Unknown command");
        } catch (const std::exception& error) { status_ = error.what(); }
        return true;
    }
    const std::string& status() const { return status_; }

private:
    void post(Event event) {
        std::lock_guard lock(mutex_);
        if (events_.size() < 256) events_.push_back(std::move(event));
        else invalid_frame_ = true;
    }
    void negotiated(ErrorCode code, GSY_SessionHandle session, bool server, bool relay) {
        if (code != EC_Ok) { status_ = "P2P negotiation failed " + std::to_string(code); return; }
        if (connection_ || session_) { GSY_ReleaseP2PSession(session); return; }
        session_ = session;
        relay_ = relay;
        if (server) {
            GSY_P2PSessionServerOptions options{{GSY_CONTEXT_P2P_SESSION_SERVER, sizeof(GSY_P2PSessionServerOptions)}, session, nullptr};
            server_context_.options = &options.header;
            server_ = GSY_launch_server(2, config_.peer.c_str(), &server_context_);
            server_context_.options = nullptr;
            require(server_, "Cannot start P2P listener");
        }
    }
    void listener_ready(ErrorCode code, GSY_ServerHwnd server) {
        if (server != server_) return;
        require(code == EC_Ok && GSY_RegisterServerP2PSession(server, session_) == EC_Ok, "Cannot register P2P session");
        const auto result = GSY_NotifyP2PServerReady(lobby_, lobby_stream_, session_);
        require(result == EC_Pending || result == EC_Ok, "Cannot send P2P ready");
    }
    void dial() {
        require(GSY_connect_session(config_.peer.c_str(), session_, &peer_context_, &pending_connection_) == EC_Pending,
            "Cannot start P2P connection");
    }
    void disconnect() {

        const auto conn = std::exchange(connection_, 0);
        const auto pending = std::exchange(pending_connection_, 0);
        if (conn) GSY_disconnect(conn);
        if (pending) GSY_disconnect(pending);
        if (server_) GSY_stop_server(std::exchange(server_, 0));
        if (session_) GSY_ReleaseP2PSession(std::exchange(session_, GSY_INVALID_SESSION_HANDLE));
        state_ = State::idle;
        lanes_.clear();
        completion_status_.clear();
        expected_data_lanes_ = 0;
        first_write_sid_ = 0;
        {
            std::lock_guard lock(mutex_);
            wires_.clear();
        }
        inflight_.clear();
        digest_ = {};
        scan_ = {};
        assembly_ = {};
    }

    GSY_P2PReliableContext callbacks() {
        GSY_P2PReliableContext context{};
        context.user = this;
        context.on_request = [](void* self, GSY_ConnectionHwnd connection, GSY_StreamId sid, GSY_P2PStreamId id) {

            auto& app = *static_cast<App*>(self);
            {
                std::lock_guard lock(app.mutex_);
                if (!id || id > static_cast<unsigned>(app.config_.lanes + 1) ||
                    app.wires_.size() >= static_cast<size_t>(app.config_.lanes + 1) || app.wires_.contains(sid)) return 0;
                app.wires_[sid].id = id;
            }
            app.post([&app, connection, sid, id] {
                if (connection != app.connection_) return;
                app.lanes_[sid].id = id;
                if (id == 1)
                    app.status_ = app.relay_ ? "Peer connected through Relay" : "Peer connected directly";
            });
            return 1;
        };
        context.on_change_ret = [](void* self, GSY_ConnectionHwnd connection, GSY_StreamId sid, ErrorCode code) {

            auto& app = *static_cast<App*>(self);
            GSY_P2PStreamId id = 0;
            {
                std::lock_guard lock(app.mutex_);
                if (auto it = app.wires_.find(sid); it != app.wires_.end()) id = it->second.id;
            }
            app.post([&app, connection, sid, code, id] {
                if (connection != app.connection_) return;
                require(code == EC_Ok && id, "Reliable stream rejected");
                auto& lane = app.lanes_[sid];
                lane.id = id;
                if (id == 1)
                    app.status_ = app.relay_ ? "Peer connected through Relay" : "Peer connected directly";
            });
        };
        context.on_data = [](void* self, GSY_ConnectionHwnd, GSY_StreamId sid, const uint8_t* data, size_t size) -> size_t {
            auto& app = *static_cast<App*>(self);
            std::lock_guard lock(app.mutex_);
            auto it = app.wires_.find(sid);
            if (it == app.wires_.end() || it->second.input.complete()) return 0;
            try { return it->second.input.ingest({data, size}); }
            catch (const std::exception&) { app.invalid_frame_ = true; return 0; }
        };
        context.on_writable = [](void* self, GSY_ConnectionHwnd, GSY_StreamId sid) {
            auto& app = *static_cast<App*>(self);
            std::lock_guard lock(app.mutex_);
            if (auto it = app.wires_.find(sid); it != app.wires_.end()) ++it->second.writable_epoch;
        };
        return context;
    }

    void make_stream(GSY_P2PStreamId id) {

        auto context = callbacks();
        const auto result = GSY_MakePeerReliableStream(connection_, id, &context, id,
            [](ErrorCode code, GSY_StreamId stream, GSY_RequestId id, void* self) {

                auto& app = *static_cast<App*>(self);
                if (code == EC_Ok) {
                    std::lock_guard lock(app.mutex_);
                    app.wires_[stream].id = id;
                } else app.post([] { throw std::runtime_error("Cannot create file stream"); });
            }, this);

        require(result == EC_Pending, "Cannot request file stream");
    }
    Lane& control() {
        for (auto& [sid, lane] : lanes_) if (lane.id == 1) return lane;
        throw std::runtime_error("File control stream unavailable");
    }
    static void queue(Lane& lane, Bytes output) {
        require(lane.output.empty(), "Outgoing message already pending");
        lane.output = std::move(output);
        lane.sent = 0;
    }
    void start_progress() {
        completed_ = 0;
        for (uint32_t i = 0; i < present_.size(); ++i) if (present_[i]) completed_ += manifest_.length(i);
        initial_ = completed_;
        started_ = std::chrono::steady_clock::now();
    }
    void service(GSY_StreamId sid, Lane& lane) {
        if (ready(lane.write)) {
            lane.write.get();
            const auto index = *lane.index;
            inflight_.erase(index);
            present_[index] = 1;
            completed_ += manifest_.length(index);
            Bytes data;
            put(data, index, 4);
            queue(lane, frame(Message::committed, data));
            lane.index.reset();
            GSY_SetPeerReliableReadEnabled(connection_, sid, 1);
        }
        if (ready(lane.read)) queue(lane, lane.read.get());
        Bytes message;
        if (!lane.write.valid() && lane.output.empty()) {
            std::lock_guard lock(mutex_);
            auto it = wires_.find(sid);
            if (it != wires_.end() && it->second.input.complete()) message = it->second.input.pop();
        }
        if (!message.empty()) {
            receive_message(lane, message);
            if (!lane.write.valid()) GSY_SetPeerReliableReadEnabled(connection_, sid, 1);
        }
    }

    bool write_block(GSY_StreamId sid, Lane& lane) {
        if (lane.output.empty()) return false;

        uint64_t epoch = 0;
        {
            std::lock_guard lock(mutex_);
            if (const auto it = wires_.find(sid); it != wires_.end()) epoch = it->second.writable_epoch;
        }
        if (lane.blocked_epoch == epoch) return false;
        lane.blocked_epoch.reset();

        const size_t count = std::min<size_t>(GSY_RELIABLE_MAX_WRITE, lane.output.size() - lane.sent);
        const auto rc = GSY_WritePeerReliableStream(connection_, sid, lane.output.data() + lane.sent, count);
        if (rc == EC_WouldBlock) {
            lane.blocked_epoch = epoch;
            return false;
        }
        require(rc == EC_Ok, "File stream write failed");
        lane.sent += count;
        if (lane.sent == lane.output.size()) lane.output.clear();
        return true;
    }

    void flush_outputs() {
        if (lanes_.empty()) return;
        auto first = lanes_.upper_bound(first_write_sid_);
        if (first == lanes_.end()) first = lanes_.begin();
        first_write_sid_ = first->first;
        // Preserve the per-stream budget and yield after one block to each other writable stream.
        for (int round = 0; round < 8; ++round) {
            bool progress = false;
            auto lane = first;
            do {
                if (write_block(lane->first, lane->second)) progress = true;
                if (++lane == lanes_.end()) lane = lanes_.begin();
            } while (lane != first);
            if (!progress) break;
        }
    }

    void complete_transfer(std::string status) {
        state_ = State::done;
        completion_status_ = std::move(status);
        for (auto& [sid, lane] : lanes_)
            if (lane.id > 1) lane.closing = true;
    }

    void finish_data_streams() {
        for (auto& [sid, lane] : lanes_) {
            if (!lane.closing || lane.fin_sent || !lane.output.empty()) continue;
            require(GSY_FinishPeerReliableStream(connection_, sid) == EC_Ok, "Cannot finish file stream");
            lane.fin_sent = true;
        }
        if (state_ == State::done && lanes_.size() == 1 && !completion_status_.empty())
            status_ = std::exchange(completion_status_, {});
    }

    void dispatch_chunks() {
        // Start the first wave after every requested data stream has been accepted.
        if (lanes_.size() != expected_data_lanes_ + 1) return;
        while (!missing_.empty()) {
            Lane* next = nullptr;
            auto least_assigned = manifest_.size;
            for (auto& [sid, lane] : lanes_) {
                if (lane.id <= 1) continue;
                least_assigned = std::min(least_assigned, lane.assigned_bytes);
                if (lane.index || !lane.output.empty()) continue;
                if (!next || lane.assigned_bytes < next->assigned_bytes) next = &lane;
            }
            // Let faster streams get ahead by up to two chunks without monopolizing the file.
            if (!next || next->assigned_bytes - least_assigned >= 2ULL * manifest_.chunk) return;
            const uint32_t index = missing_.front();
            missing_.pop_front();
            next->index = index;
            next->assigned_bytes += manifest_.length(index);
            next->read = workers_.submit([path = source_, m = manifest_, index] {
                auto bytes = read_chunk(path, m, index);
                Bytes data;
                data.reserve(bytes.size() + 36);
                put(data, index, 4);
                const auto digest = hash(bytes);
                data.insert(data.end(), digest.begin(), digest.end());
                data.insert(data.end(), bytes.begin(), bytes.end());
                return frame(Message::chunk, data);
            });
        }
    }

    void receive_message(Lane& lane, const Bytes& bytes) {
        Input input(bytes);
        const auto type = static_cast<Message>(input.number(1));
        switch (type) {
        case Message::offer:

            require(lane.id == 1 && (state_ == State::idle || state_ == State::done), "Unexpected file offer");
            completion_status_.clear();
            manifest_ = read_offer(input);
            state_ = State::confirm;
            status_ = "Incoming file (y/n)";
            break;
        case Message::resume: {

            require(lane.id == 1 && state_ == State::offered, "Unexpected resume state");
            const auto remote_lanes = input.number(1);
            require(remote_lanes >= 1 && remote_lanes <= 16 && input.rest().size() == manifest_.count(), "Invalid resume bitmap");
            present_.assign(input.rest().begin(), input.rest().end());
            missing_.clear();
            for (uint32_t i = 0; i < present_.size(); ++i) {
                require(present_[i] <= 1, "Invalid resume bitmap");
                if (!present_[i]) missing_.push_back(i);
            }
            start_progress();
            state_ = State::sending;
            status_ = "Sending file";
            expected_data_lanes_ = std::min<size_t>({static_cast<size_t>(remote_lanes),
                static_cast<size_t>(config_.lanes), missing_.size()});
            for (GSY_P2PStreamId id = 2; id < expected_data_lanes_ + 2; ++id) make_stream(id);
            break;
        }
        case Message::chunk: {
            require(lane.id > 1 && state_ == State::receiving && !lane.index, "Unexpected chunk");
            const auto index = static_cast<uint32_t>(input.number(4));
            const auto digest = input.digest();
            const auto length = manifest_.length(index);
            require(input.rest().size() == length && !present_[index] && inflight_.insert(index).second,
                "Invalid or duplicate chunk");
            lane.index = index;
            Bytes data(input.rest().begin(), input.rest().end());
            lane.write = workers_.submit([path = part_path(parts_, index), data = std::move(data), digest] {
                write_part(path, data, digest);
            });
            break;
        }
        case Message::committed: {
            if (lane.closing) break;
            require(lane.id > 1 && state_ == State::sending && lane.index, "Unexpected chunk acknowledgement");
            const auto index = input.number(4);
            require(index == *lane.index && input.rest().empty(), "Invalid chunk acknowledgement");
            present_[index] = 1;
            completed_ += manifest_.length(static_cast<uint32_t>(index));
            lane.index.reset();
            break;
        }
        case Message::done:
            require(lane.id == 1 && state_ == State::sending && input.rest().empty(), "Unexpected transfer completion");
            completed_ = manifest_.size;
            complete_transfer("Transfer complete");
            break;
        case Message::reject:
            require(lane.id == 1 && state_ == State::offered, "Unexpected transfer rejection");
            state_ = State::done;
            status_ = "File rejected";
            break;
        case Message::cancel:
            throw std::runtime_error("Peer cancelled. Reconnect to resume.");
        default:
            throw std::runtime_error("Unknown file transfer message");
        }
    }

    inline static App* instance_ = nullptr;
    Config config_;
    Workers workers_;
    GSY_Context runtime_{};
    GSY_BaseConnectionContext lobby_context_{}, peer_context_{};
    GSY_BaseServerContext server_context_{};
    GSY_LobbyStreamContext registration_{};
    GSY_ConnectionHwnd lobby_ = 0, connection_ = 0, pending_connection_ = 0;
    GSY_ServerHwnd server_ = 0;
    GSY_StreamId lobby_stream_ = 0;
    GSY_SessionHandle session_ = GSY_INVALID_SESSION_HANDLE;
    GSY_PeerId incoming_ = 0;
    bool relay_ = false;
    State state_ = State::idle;
    std::string status_ = "Connecting to lobby";
    std::vector<std::pair<GSY_PeerId, std::string>> peers_;
    std::mutex mutex_;
    std::deque<Event> events_;
    std::map<GSY_StreamId, Wire> wires_;
    std::atomic_bool invalid_frame_{false};
    std::map<GSY_StreamId, Lane> lanes_;
    std::string completion_status_;
    size_t expected_data_lanes_ = 0;
    GSY_StreamId first_write_sid_ = 0;
    Manifest manifest_;
    fs::path source_, parts_;
    Bytes present_;
    std::deque<uint32_t> missing_;
    std::unordered_set<uint32_t> inflight_;
    std::future<Manifest> digest_;
    std::future<Bytes> scan_;
    std::future<fs::path> assembly_;
    uint64_t completed_ = 0, initial_ = 0;
    std::chrono::steady_clock::time_point started_;
};
} // namespace

int run_batch(App& app) {
    std::mutex mutex;
    std::deque<std::string> commands;
    std::jthread input([&] {
        std::string line;
        while (std::getline(std::cin, line)) {
            const bool stop = line == "q";
            {
                std::lock_guard lock(mutex);
                commands.push_back(std::move(line));
            }
            if (stop) return;
        }
        std::lock_guard lock(mutex);
        commands.emplace_back("q");
    });
    std::string status;
    for (;;) {
        app.tick();
        if (status != app.status()) {
            status = app.status();
            std::cout << status << std::endl;
        }
        std::deque<std::string> pending;
        {
            std::lock_guard lock(mutex);
            pending.swap(commands);
        }
        for (const auto& command : pending) if (!app.command(command)) return 0;
        std::this_thread::sleep_for(5ms);
    }
}

int main(int argc, char** argv) {
    const bool batch = argc == 3 && std::string_view(argv[2]) == "--batch";
    if (argc != 2 && !batch) {
        std::cerr << "Usage: gsync_file_transfer <config.toml> [--batch]\n";
        return 1;
    }
    try {
        App app{Config(argv[1])};
        if (batch) return run_batch(app);
        initscr();
        struct Terminal { ~Terminal() { endwin(); } } terminal;
        cbreak();
        noecho();
        keypad(stdscr, TRUE);
        timeout(5);
        std::string command;
        auto render = std::chrono::steady_clock::now();
        for (;;) {
            app.tick();
            if (std::chrono::steady_clock::now() >= render) {
                app.draw(command);
                refresh();
                render = std::chrono::steady_clock::now() + 100ms;
            }
            const int key = getch();
            if (key == ERR) continue;
            if (key == KEY_BACKSPACE || key == 127 || key == 8) {
                if (!command.empty()) command.pop_back();
                continue;
            }
            if (key != KEY_ENTER && key != '\n' && key != '\r') {
                if (key >= 32 && key < 256 && command.size() < 4096) command.push_back(static_cast<char>(key));
                continue;
            }
            if (!app.command(command)) break;
            command.clear();
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
