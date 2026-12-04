#include "lib.hpp"
#include "../core/common.h"

namespace {
bool p2p_handle(GSY_ConnectionHwnd handle)
{
    const auto slot = handle / MAX_CONNECTION_HWND;
    return slot == 2 || (slot >= SERVER_ENGINE_ID_OFFSET + 2 * MAX_SERVER_HWND &&
        slot < SERVER_ENGINE_ID_OFFSET + 3 * MAX_SERVER_HWND);
}

std::shared_ptr<P2PConnect> authenticated_connection(GSY_ConnectionHwnd handle)
{
    if (!p2p_handle(handle)) return {};
    std::lock_guard lock(connect_mutex);
    const auto entry = connect_map.find(handle);
    if (entry == connect_map.end()) return {};
    auto connection = entry->second.lock();
    if (!connection) return {};
    const auto security = connection->security_info();
    if (security.handshake != mqas::core::HandshakeState::Succeeded ||
        security.authentication != mqas::core::PeerAuthentication::ExternalPsk) return {};
    return std::static_pointer_cast<P2PConnect>(connection);
}

template<class Operation>
ErrorCode with_stream(GSY_ConnectionHwnd handle, GSY_StreamId id, Operation operation)
{
    if (!is_running) return EC_NotInitialized;
    return push_task_with_result<ErrorCode>([=] {
        const auto connection = authenticated_connection(handle);
        if (!connection || connection->is_closed()) return EC_Disconnected;
        const auto variant = connection->get_stream(reinterpret_cast<lsquic_stream_t*>(id));
        const auto stream = variant ? variant->get_holds_stream<P2PReliableStream>() : nullptr;
        if (!stream) return EC_InvalidStream;
        return operation(*variant, *stream);
    });
}
}

ErrorCode GSY_MakePeerReliableStream(GSY_ConnectionHwnd handle, GSY_P2PStreamId id,
    const GSY_P2PReliableContext* context, GSY_RequestId request, GSY_ReliableStreamCreated completion, void* user)
{
    if (!is_running) return EC_NotInitialized;
    if (!context || !context->on_data || !completion || !id) return EC_Fail;
    push_task([=, callbacks = *context] {
        const auto connection = authenticated_connection(handle);
        if (!connection || connection->is_closed()) {
            completion(EC_Disconnected, INVALID_SID, request, user);
            return;
        }
        if (!connection->make_stream([=](uint64_t, std::shared_ptr<P2PStreamVariant> variant) {
            if (!variant) {
                completion(EC_MakeStreamFailed, INVALID_SID, request, user);
                return;
            }
            mqas::tools::proto::p2p_client::RequestDirectConnect message;
            message.set_stream_id(id);
            if (!variant->req_change<P2PReliableStream, mqas::tools::p2p_direct::ReqDirectConnectPair>(message)) {
                variant->close();
                completion(EC_MakeStreamFailed, INVALID_SID, request, user);
                return;
            }
            variant->get_holds_stream<P2PReliableStream>()->bind(handle, callbacks, false);
            completion(EC_Ok, reinterpret_cast<GSY_StreamId>(variant->get_origin()), request, user);
        })) completion(EC_MakeStreamFailed, INVALID_SID, request, user);
    }, true);
    return EC_Pending;
}

ErrorCode GSY_AcceptPeerReliableStream(GSY_ConnectionHwnd handle, GSY_StreamId id,
    const GSY_P2PReliableContext* context)
{
    if (!is_running) return EC_NotInitialized;
    if (!context || !context->on_request || !context->on_data) return EC_Fail;
    return push_task_with_result<ErrorCode>([=, callbacks = *context] {
        const auto connection = authenticated_connection(handle);
        if (!connection || connection->is_closed()) return EC_Disconnected;
        const auto variant = connection->get_stream(reinterpret_cast<lsquic_stream_t*>(id));
        if (!variant || variant->has_holds_stream()) return EC_InvalidStream;
        if (variant->get_cxt()) return EC_AlreadyExists;
        variant->set_cxt(variant.get());
        variant->on_change_stream_signal.connect([=](const auto& stream) {
            if (auto reliable = std::dynamic_pointer_cast<P2PReliableStream>(stream))
                reliable->bind(handle, callbacks, true);
        });
        return EC_Ok;
    });
}

ErrorCode GSY_WritePeerReliableStream(GSY_ConnectionHwnd handle, GSY_StreamId id, const uint8_t* data, size_t size)
{
    if (!data || !size || size > GSY_RELIABLE_MAX_WRITE) return EC_Fail;
    return with_stream(handle, id, [=](auto&, auto& stream) { return stream.enqueue(data, size); });
}

ErrorCode GSY_SetPeerReliableReadEnabled(GSY_ConnectionHwnd handle, GSY_StreamId id, int enabled)
{
    return with_stream(handle, id, [enabled](auto& variant, auto& stream) {
        const auto result = stream.set_read_enabled(enabled != 0);
        if (result == EC_Ok && enabled && stream.has_unread_data()) {
            // The resume call can originate in a callback while the shell is consuming bytes.
            push_task([weak = variant.weak_from_this()] {
                if (auto owner = weak.lock()) owner->drain_held_data();
            }, true);
        }
        return result;
    });
}

ErrorCode GSY_FinishPeerReliableStream(GSY_ConnectionHwnd handle, GSY_StreamId id)
{
    return with_stream(handle, id, [](auto&, auto& stream) { return stream.finish(); });
}

ErrorCode GSY_CancelPeerReliableStream(GSY_ConnectionHwnd handle, GSY_StreamId id)
{
    return with_stream(handle, id, [](auto&, auto& stream) { stream.cancel(); return EC_Ok; });
}
