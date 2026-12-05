#include "p2p_reliable_stream.hpp"

namespace {
constexpr size_t write_limit = 256 * 1024;
}

mqas::core::StreamVariantErrcode P2PReliableStream::on_change_msg_s(
    const std::shared_ptr<mqas::tools::proto::p2p_client::RequestDirectConnect>& message, std::vector<uint8_t>& response)
{
    if (!context_.on_request) return mqas::core::StreamVariantErrcode::failed;
    return P2PDirectStream::on_change_msg_s(message, response);
}

void P2PReliableStream::bind(GSY_ConnectionHwnd connection, const GSY_P2PReliableContext& context, bool inbound)
{
    connection_ = connection;
    context_ = context;
    if (inbound) context_.on_change_ret = nullptr;
    if (inbound && context_.on_request) {
        on_connect_request_signal.connect([this](const auto& request) {
            return context_.on_request(context_.user, connection_, sid(), request->stream_id()) != 0;
        });
    }
}

void P2PReliableStream::on_peer_change_ack(mqas::core::StreamVariantErrcode code, const std::span<uint8_t>& params)
{
    if (!_awaiting_direct_ack) return;
    P2PDirectStream::on_peer_change_ack(code, params);
    if (cancelled_ || !_connected || !is_active()) return;
    if (context_.on_change_ret) context_.on_change_ret(context_.user, connection_, sid(), EC_Ok);
}

void P2PReliableStream::on_connect_failed(mqas::tools::proto::p2p_client::RetCode code)
{
    P2PDirectStream::on_connect_failed(code);
    const auto context = std::exchange(context_, {});
    if (context.on_change_ret) context.on_change_ret(context.user, connection_, sid(), EC_PeerRejected);
}

ErrorCode P2PReliableStream::enqueue(const uint8_t* data, size_t size)
{
    if (!is_active() || finishing_ || cancelled_) return EC_WrongStreamState;
    if (pending_write_size() + size > write_limit) {
        blocked_ = true;
        return EC_WouldBlock;
    }
    return write_lazy({const_cast<uint8_t*>(data), size}) ? EC_Ok : EC_WrongStreamState;
}

ErrorCode P2PReliableStream::set_read_enabled(bool enabled)
{
    if (!is_active() || ended_ || cancelled_) return EC_WrongStreamState;
    paused_ = !enabled;
    if (!want_read(enabled)) return EC_Fail;
    if (enabled) connect_cxt_->engine_cxt_->process_conns_lazy();
    return EC_Ok;
}

size_t P2PReliableStream::on_read(const std::span<const uint8_t>& data)
{
    if (!_connected) return P2PDirectStream::on_read(data);
    if (!is_active() || paused_ || cancelled_ || ended_) return 0;
    const auto count = context_.on_data ? std::min(data.size(),
        context_.on_data(context_.user, connection_, sid(), data.data(), data.size())) : 0;
    if (count < data.size()) {
        paused_ = true;
        want_read(false);
    }
    return count;
}

size_t P2PReliableStream::receive(void* ptr, const unsigned char* data, size_t size, int)
{
    return size ? static_cast<P2PReliableStream*>(ptr)->on_read({data, size}) : 0;
}

size_t P2PReliableStream::do_read()
{
    if (!_connected) return mqas::core::IStreamVariant::do_read();
    // StreamVariant dispatches bytes left by the handshake before later transport bytes.
    if (!is_active() || paused_ || cancelled_ || ended_ || has_unread_data()) return 0;
    const auto count = lsquic_stream_readf(get_origin(), receive, this);
    if (count == 0 && !paused_) end();
    else if (count < 0 && errno != EWOULDBLOCK && errno != EAGAIN) cancel();
    return count < 0 ? 0 : static_cast<size_t>(count);
}

void P2PReliableStream::end()
{
    if (std::exchange(ended_, true)) return;
    shutdown(mqas::core::StreamAspect::Read);
    if (context_.on_end) context_.on_end(context_.user, connection_, sid());
}

ErrorCode P2PReliableStream::finish()
{
    if (!is_active() || finishing_ || cancelled_) return EC_WrongStreamState;
    finishing_ = true;
    if (pending_write_size() == 0 && !shutdown(mqas::core::StreamAspect::Write)) return EC_Fail;
    connect_cxt_->engine_cxt_->process_conns_lazy();
    return EC_Ok;
}

void P2PReliableStream::do_write()
{
    mqas::core::IStreamVariant::do_write();
    if (!_connected || cancelled_ || !is_active()) return;
    if (pending_write_size() == 0 && finishing_) shutdown(mqas::core::StreamAspect::Write);
    if (blocked_ && pending_write_size() <= write_limit - GSY_RELIABLE_MAX_WRITE) {
        blocked_ = false;
        if (context_.on_writable) context_.on_writable(context_.user, connection_, sid());
    }
}

void P2PReliableStream::cancel()
{
    if (std::exchange(cancelled_, true)) return;
    close();
    connect_cxt_->engine_cxt_->process_conns_lazy();
}

void P2PReliableStream::on_close()
{
    P2PDirectStream::on_close();
    context_ = {};
}
