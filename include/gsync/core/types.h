//
// Created by shuaijiewu on 1/6/2026.
//

#ifndef GSYNC_DEF_H
#define GSYNC_DEF_H

#include <stdint.h>

#if __cplusplus
extern "C" {
#endif

    typedef enum ErrorCode {
        EC_Fail = -1,
        EC_Ok = 0,
        EC_Unknown,
        EC_Pending,
        EC_ErrorBegin = 1000,
        EC_AlreadyInitialized,
        EC_NotInitialized,
        EC_EngineCountLimitExceeded,
        EC_InvalidAddress,
        EC_Disconnected,
        EC_InvalidHandler,
        EC_ConnectFailed,
        EC_ConnectOverLimit,
        EC_EngineNotMatch,
        EC_MakeStreamFailed,
        EC_InvalidStream,
        EC_WrongStreamState,
        EC_NotSupported,
        EC_Timeout,
        EC_SessionBusy,
        EC_WouldBlock,
        //proto::p2p::RetCode begin
        EC_AlreadyExists = 1200,
        EC_NotExists,
        EC_PeerRejected,
        //proto::p2p::RetCode end
        EC_EngineConfigMismatch = 1300,
    } ErrorCode;

    typedef void(*SICallback)(const char*,int);
    typedef void(*ICallback)(int);
    typedef void(*IUICallback)(int,unsigned int);

    typedef unsigned int GSY_ConnectionHwnd;
    typedef unsigned int GSY_EngineId;

    typedef uint32_t GSY_RequestId;
    #define INVALID_SID ((GSY_StreamId)0)
    #define NONE_RID ((GSY_RequestId)0)

    typedef uint64_t GSY_StreamId;
    /* Nonzero application stream identifier, unique per direction on a P2P connection. */
    typedef uint32_t GSY_P2PStreamId;


#if __cplusplus
    }
#endif
#endif //GSYNC_DEF_H
