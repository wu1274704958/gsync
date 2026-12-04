# P2P 和 Relay 配置建议

P2P 经过 Relay 时有两层 QUIC 连接。外层连接由客户端连接 Relay server，负责用 QUIC Datagram 转发数据。内层连接由两个 peer 建立，使用穿透 socket 或 Relay socket 传输 QUIC 包。两层的配置分别生效。

## 外层 Relay 连接

当前签名 ticket 协议使用 1200 字节 Datagram 探测，并最多转发 1200 字节的内层 QUIC 包。外层 QUIC 包还需要容纳 Datagram 帧和 QUIC 包头，因此 `es_base_plpmtu=1200` 无法容纳探测报文。示例在客户端和 Relay server 上使用以下配置：

```toml
[engine_config]
alpn="mqas-relay"
# Relay 客户端填写服务端证书的 SHA-256 指纹
# server_cert_sha256="<64 hex digits>"

[lsquic_settings]
es_datagrams=1
es_base_plpmtu=1350

[relay]
datagram_min_size=1200
datagram_queue_limit=64
```

每条外层连接都有独立的待发送 DATAGRAM 队列。`[relay].datagram_queue_limit` 按报文项数计，支持 1 到 65536，省略或无效时使用 64。GSY 客户端把此项写在创建大厅连接的本地配置中（文件传输应用的 `lobby.toml`），独立 Relay 客户端和 Relay server 则写在各自的配置文件中。

1350 是本地和常见以太网路径的示例值，并不保证适用于所有公网网络。实际路径必须能传输包含 1200 字节 Datagram 和外层 QUIC 封装的 UDP 报文。VPN、隧道或更小的 MTU 可能导致探测失败；应按部署网络验证，不能把外层 MTU 降到 1200 后仍期望当前探测报文成功。Relay server 的证书和私钥通过 `ssl_cert_path`、`ssl_key_path` 配置。

客户端的 `[engine_config].server_cert_sha256` 必须与 Helper 下发的 Relay 证书指纹一致，指纹对应证书的 DER 编码 SHA-256 摘要。两个客户端可以使用各自的 Relay UDP 端口，设为 0 时由系统分配。`mqas/examples/test_p2p_cli/conf_relay.txt` 中的指纹占位符需要替换。

## 内层 P2P 连接

通过 Relay 时，每个内层 QUIC 包作为一个外层 Datagram 转发。示例的 Relay socket 最大支持 1200 字节，P2P engine 的设置建议如下：

```toml
[engine_config]
alpn="echo" # 两端使用相同值

[lsquic_settings]
es_base_plpmtu=1200
es_max_plpmtu=1200
es_max_udp_payload_size_rx=1200
es_dplpmtud=0
```

内层的 1200 表示经 Relay 转发的完整 UDP 载荷上限，不是应用可直接使用的 Datagram payload 大小。内层 QUIC 的包头和帧也需要占用空间。若业务使用 QUIC Datagram，应按实际发送接口的限制控制数据大小。普通直连可以根据路径和应用需求单独选择 MTU 配置。

## Helper 和 Relay server 配对

Helper 的 `[p2p.relay]` 配置 Relay 的对外地址、端口、`server_cert_sha256`、`instance` 和 `ticket_key`。Relay server 的 `[relay]` 中 `instance` 和 `ticket_key` 必须与 Helper 一致。`ticket_key` 为 64 个十六进制字符，两个客户端各自通过认证的 Helper 接收 ticket 和证书指纹。测试时可以在 Helper 设置 `always=true` 强制选择 Relay，正常部署可设置为 `false`，在直连失败后尝试 Relay。

`out/p2p-relay-test-ready` 是本机测试包，使用测试证书和本次生成的共享密钥。公网部署需要配置可达地址、匹配的证书指纹及独立生成的密钥，并验证双向 UDP 连通性。
