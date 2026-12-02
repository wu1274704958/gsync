#pragma once

#include "../core/common.h"
#include "lib.hpp"

using P2PEngineTypes = gsync::stages::EngineTypes<P2PDatagramEngine, P2PRelayEngine>;
using P2PEngineSelection = gsync::stages::EngineStartType<P2PDatagramEngine, P2PEngineTypes>::type;

ErrorCode prepare_p2p_server(const std::shared_ptr<ServerEntry>&, GSY_EngineId,
    const toml::value&, mqas::io::SocketAddress&, P2PEngineSelection&,
    std::shared_ptr<const mqas::core::TlsConfiguration>&, uint64_t&);
template<class Engine>
ErrorCode attach_p2p_server_engine(const gsync::stages::ServerEngineReady<Engine>&);
void stop_p2p_server(const std::shared_ptr<ServerEntry>&);
bool authenticate_p2p_server(const std::shared_ptr<ServerEntry>&, const std::shared_ptr<mqas::core::IConnect>&);
void attach_p2p_server_stream_policy(const std::shared_ptr<ServerEntry>&,
    const std::shared_ptr<mqas::core::IConnect>&, GSY_ConnectionHwnd);
