#pragma once
#include "gsync/example1/p2p_reliable.h"
#include <mqas/tools/stream/p2p_direct_stream.h>

class P2PReliableStream : public mqas::tools::p2p_direct::P2PDirectStream<P2PReliableStream> {
public:
    mqas::core::StreamVariantErrcode on_change_msg_s(
        const std::shared_ptr<mqas::tools::proto::p2p_client::RequestDirectConnect>&, std::vector<uint8_t>&);
    void bind(GSY_ConnectionHwnd connection, const GSY_P2PReliableContext& context, bool inbound);
    ErrorCode enqueue(const uint8_t* data, size_t size);
    ErrorCode set_read_enabled(bool enabled);
    ErrorCode finish();
    void cancel();
    size_t do_read();
    void do_write();
    size_t on_read(const std::span<const uint8_t>& data);
    void on_close();
    void on_peer_change_ack(mqas::core::StreamVariantErrcode code, const std::span<uint8_t>& params);

protected:
    void on_connect_failed(mqas::tools::proto::p2p_client::RetCode code) override;

private:
    static size_t receive(void* self, const unsigned char* data, size_t size, int fin);
    void end();
    GSY_StreamId sid() const { return reinterpret_cast<GSY_StreamId>(get_origin()); }

    GSY_ConnectionHwnd connection_ = 0;
    GSY_P2PReliableContext context_{};
    bool paused_ = false;
    bool ended_ = false;
    bool finishing_ = false;
    bool blocked_ = false;
    bool cancelled_ = false;
};
