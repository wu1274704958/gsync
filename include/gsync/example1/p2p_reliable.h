#pragma once
#include <stddef.h>
#include "gsync/core/macro.h"
#include "gsync/core/types.h"

#ifdef __cplusplus
extern "C" {
#endif

enum { GSY_RELIABLE_MAX_WRITE = 65536 };

typedef struct GSY_P2PReliableContext {
    void* user;
    /* Inbound only. Return zero to reject. The stream is still negotiating
       during this callback. On acceptance, the SDK queues the response
       before allowing reads and writes. */
    int (*on_request)(void*, GSY_ConnectionHwnd, GSY_StreamId, GSY_P2PStreamId);
    /* Outbound only. Reports the peer's change result. Send after EC_Ok. */
    void (*on_change_ret)(void*, GSY_ConnectionHwnd, GSY_StreamId, ErrorCode);
    /* The data is valid during the callback. Return bytes consumed. A short
       return pauses reception until GSY_SetPeerReliableReadEnabled resumes it. */
    size_t (*on_data)(void*, GSY_ConnectionHwnd, GSY_StreamId, const uint8_t*, size_t);
    void (*on_writable)(void*, GSY_ConnectionHwnd, GSY_StreamId);
    void (*on_end)(void*, GSY_ConnectionHwnd, GSY_StreamId);
} GSY_P2PReliableContext;

typedef void (*GSY_ReliableStreamCreated)(ErrorCode, GSY_StreamId, GSY_RequestId, void*);

/* All callbacks run on the SDK I/O thread. The SDK copies the context.
   Callbacks may run before an API returns. For outbound streams, keep user
   alive until the connection's on_stream_close or a failed creation callback.
   Bind inbound candidates from on_stream_open and keep user alive until
   on_stream_close. The reliable callbacks apply only once the candidate
   selects the reliable stream type. The creation callback reports allocation
   of the QUIC stream and echoes the RID. on_change_ret reports negotiation. */
GSYNC_EXTERN ErrorCode GSY_MakePeerReliableStream(GSY_ConnectionHwnd, GSY_P2PStreamId,
    const GSY_P2PReliableContext*, GSY_RequestId, GSY_ReliableStreamCreated, void*);
GSYNC_EXTERN ErrorCode GSY_AcceptPeerReliableStream(GSY_ConnectionHwnd, GSY_StreamId,
    const GSY_P2PReliableContext*);
/* EC_Ok means the SDK copied the bytes. EC_WouldBlock means retry after
   on_writable. A single write is limited to GSY_RELIABLE_MAX_WRITE. */
GSYNC_EXTERN ErrorCode GSY_WritePeerReliableStream(GSY_ConnectionHwnd, GSY_StreamId, const uint8_t*, size_t);
GSYNC_EXTERN ErrorCode GSY_SetPeerReliableReadEnabled(GSY_ConnectionHwnd, GSY_StreamId, int enabled);
/* Drain queued data then send FIN. The receive half remains open. */
GSYNC_EXTERN ErrorCode GSY_FinishPeerReliableStream(GSY_ConnectionHwnd, GSY_StreamId);
GSYNC_EXTERN ErrorCode GSY_CancelPeerReliableStream(GSY_ConnectionHwnd, GSY_StreamId);

#ifdef __cplusplus
}
#endif
