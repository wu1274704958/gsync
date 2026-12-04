"""Two SDK processes, an IPv4-only lobby, isolated IPv4 peer paths and real IPv6 UDP."""
import ctypes as C
import multiprocessing as mp
import os
from pathlib import Path
import selectors
import socket
import subprocess
import sys
import tempfile
import threading
import time

from p2p_abi import (ACCEPT, CC, CHANNEL_RESULT, CREATED, DCON, DCtx, DEND, DERROR,
                     DFAIL, DRECV, ERR, Extension, GC, HELP, I, IO, LC, P, POLICY,
                     READY, REG, REQ, S, SC, ServerCtx, ServerOptions, U)


RELIABLE_REQUEST = C.CFUNCTYPE(I, P, U, S, U)
RELIABLE_CHANGE_RET = C.CFUNCTYPE(None, P, U, S, I)
RELIABLE_DATA = C.CFUNCTYPE(C.c_size_t, P, U, S, P, C.c_size_t)
RELIABLE_EVENT = C.CFUNCTYPE(None, P, U, S)


class ReliableContext(C.Structure):
    _fields_ = [("user", P), ("request", RELIABLE_REQUEST), ("change_ret", RELIABLE_CHANGE_RET),
                ("data", RELIABLE_DATA), ("writable", RELIABLE_EVENT),
                ("end", RELIABLE_EVENT)]


def wait_for(fn):
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        if value := fn():
            return value
        time.sleep(.01)
    raise TimeoutError(fn)


def peer(dll, config, peer_config, port, pipe, initiator, directory, scenario):
    os.chdir(directory)
    if scenario == "bind-failure" and initiator:
        os.environ["MQAS_TEST_IPV6_LOOPBACK"] = "bind-failure"
    if os.name == "nt":
        os.add_dll_directory(str(dll.parent))
    sdk = C.CDLL(str(dll))
    events = {}
    recv = []
    def event(key):
        def record(*args):
            events[key] = args
        return record
    def api(name, result, *types):
        func = getattr(sdk, "GSY_" + name)
        func.restype, func.argtypes = result, types
        return func

    gc = GC(ERR(event("error")))
    ctx = CC(IO(event("lobby")), IO(), IO(event("failed")), SC(), SC(), None)
    lobby = LC()
    lobby.reg = REG(event("registered"))
    request = REQ(lambda data, sid: events.update(incoming=data.contents.id))
    def helper(sid, result):
        r = result.contents
        events["result"] = (r.ret, r.session, r.server, r.address.ip, r.peer_addr.ip, r.use_relay, r.relay_addr.ip)
    quit_cb = HELP(helper)
    lobby.request, lobby.quit = C.cast(request, P), C.cast(quit_cb, P)
    lobby.ready = READY(event("ready"))
    assert api("initialize", I, I, C.POINTER(GC))(0, C.byref(gc)) == 0
    try:
        handle = api("connect", U, U, C.c_char_p, C.c_char_p, C.c_short, C.POINTER(CC))(
            1, os.fsencode(config), b"::1" if scenario == "relay-mixed" and not initiator else b"127.0.0.1", port, C.byref(ctx))
        assert wait_for(lambda: events.get("lobby")) == (0, handle)
        sid = api("RegisterToLobby", S, U, C.c_char_p, C.c_char_p, C.POINTER(LC))(
            handle, str(os.getpid()).encode(), b"", C.byref(lobby))
        code, _, self_id = wait_for(lambda: events.get("registered"))
        assert code == 0
        pipe.send(self_id)
        other = pipe.recv()
        def negotiate(request_id):
            if initiator:
                assert api("RequestConnectPeer", I, U, S, U, U)(handle, sid, other, request_id) == 2
            else:
                assert wait_for(lambda: events.pop("incoming", None)) == other
                assert api("RespondPeerConnectRequest", I, U, S, U, C.c_bool, U)(
                    handle, sid, other, True, request_id + 1) == 2
            return wait_for(lambda: events.pop("result", None))

        code, session, server, local_ip, remote_ip, use_relay, relay_ip = negotiate(1)
        if scenario in ("relay-bad-pin", "relay-no-datagram"):
            assert code != 0 and not session and "connected" not in events, events
            pipe.send("done")
            pipe.recv()
            return
        expected = b"127.0.0.1" if scenario != "ipv6" else b"::1"
        assert (code, local_ip, remote_ip, bool(use_relay)) == (0, expected, expected, scenario.startswith("relay")), events
        if scenario == "relay-mixed":
            assert relay_ip == (b"127.0.0.1" if initiator else b"::1"), events
        second_session = None
        if scenario == "relay-forced":
            pipe.send("first negotiation complete")
            pipe.recv()
            second_code, second_session, second_server, _, _, second_relay, _ = negotiate(10)
            assert second_code == 0 and second_relay and second_server == server
            assert second_session and second_session != session

        dg = DCtx()
        dg.connected = DCON(event("stream"))
        dg.recv = DRECV(lambda buf, size, *_: recv.append(C.string_at(buf, size)))
        dg.failed, dg.disconnected, dg.error = DFAIL(event("failed")), DEND(), DERROR(event("error"))
        dg.self_id, dg.server = self_id, server
        channel = CHANNEL_RESULT(event("channel"))
        dg.channel_result = C.cast(channel, P)
        accepted = api("ServerConnectPeerDatagram", I, U, S, C.POINTER(DCtx), U)
        def read_reliable(_user, _handle, _stream, data, size):
            if server and "read_resumed" not in events:
                events["partial"] = C.string_at(data, 1)
                return 1
            events["reliable_data"] = events.get("reliable_data", b"") + C.string_at(data, size)
            return size

        write_reliable = api("WritePeerReliableStream", I, U, S, C.c_char_p, C.c_size_t)
        finish_reliable = api("FinishPeerReliableStream", I, U, S)
        cancel_reliable = api("CancelPeerReliableStream", I, U, S)
        closed_streams = set()
        enable_reliable_read = api("SetPeerReliableReadEnabled", I, U, S, I)

        def change_ret_reliable(user, h, sid, code):
            if code == 0 and not server:
                events["change_ret_operation"] = enable_reliable_read(h, sid, 0)
            event("reliable_change_ret")(user, h, sid, code)

        def request_reliable(_user, h, sid, tag):
            events[f"request_{tag}"] = (sid, write_reliable(h, sid, b"early", 5))
            if tag == 21 and "cancelled_during_change" not in events:
                # Close before the variant can enqueue its ACK.
                events["cancelled_during_change"] = (sid, cancel_reliable(h, sid))
            return tag in (13, 21)

        reliable = ReliableContext(None, RELIABLE_REQUEST(request_reliable),
            RELIABLE_CHANGE_RET(change_ret_reliable), RELIABLE_DATA(read_reliable), RELIABLE_EVENT(),
            RELIABLE_EVENT(event("reliable_end")))
        def incoming_stream(h, stream, code):
            events["accept_stream"] = accepted(h, stream, C.byref(dg), 4)
            if scenario == "relay-mixed":
                api("AcceptPeerReliableStream", I, U, S, C.POINTER(ReliableContext))(
                    h, stream, C.byref(reliable))
        direct = CC(IO(event("connected")), IO(), IO(event("failed")), SC(incoming_stream) if server else SC(),
                    SC(lambda h, sid, code: closed_streams.add(sid)), None)
        if server:
            sc = ServerCtx()
            sc.started, sc.error = IO(event("started")), IO(event("failed"))
            sc.accept = ACCEPT(lambda *_: C.addressof(direct))
            def policy(h, c, s, remote, local, reason):
                local[0] = remote + 1
                return 1
            options = ServerOptions(Extension(3, C.sizeof(ServerOptions)), session, POLICY(policy))
            sc.options = C.addressof(options)
            launch = api("launch_server", U, U, C.c_char_p, C.POINTER(ServerCtx))
            listener = launch(2, os.fsencode(peer_config), C.byref(sc))
            assert wait_for(lambda: events.get("started")) == (0, listener)
            if use_relay:
                duplicate = ServerCtx.from_buffer_copy(sc)
                duplicate.started = IO(event("duplicate_started"))
                duplicate.error = IO(event("duplicate_error"))
                duplicate_listener = launch(2, os.fsencode(peer_config), C.byref(duplicate))
                assert duplicate_listener and duplicate_listener != listener
                assert wait_for(lambda: events.get("duplicate_error") or events.get("duplicate_started")) == (
                    1200, duplicate_listener)
            register_session = api("RegisterServerP2PSession", I, U, S)
            if second_session:
                second = ServerCtx.from_buffer_copy(sc)
                second.started = IO(event("second_started"))
                second.stopped = IO(event("second_stopped"))
                second.error = IO(event("second_error"))
                second_options = ServerOptions(Extension(3, C.sizeof(ServerOptions)), second_session, POLICY(policy))
                second.options = C.addressof(second_options)
                second_listener = launch(2, os.fsencode(peer_config), C.byref(second))
                assert second_listener and second_listener != listener
                assert wait_for(lambda: events.get("second_started") or events.get("second_error")) == (
                    0, second_listener)
                assert register_session(listener, second_session) == -1
                assert register_session(second_listener, second_session) == 0
                assert api("stop_server", I, U)(second_listener) == 0
                assert wait_for(lambda: events.get("second_stopped")) == (0, second_listener)
            assert register_session(listener, session) == 0
            time.sleep(.15)
            assert api("NotifyP2PServerReady", I, U, S, S)(handle, sid, session) == 2
        else:
            assert wait_for(lambda: events.get("ready")) == (sid, other, session)
            h = U()
            assert api("connect_session", I, C.c_char_p, S, C.POINTER(CC), C.POINTER(U))(
                os.fsencode(peer_config), session, C.byref(direct), C.byref(h)) == 2
        code, h = wait_for(lambda: events.get("connected"))
        assert code == 0
        if not server:
            created = CREATED(event("created"))
            assert api("MakePeerDatagramStream", I, U, U, C.POINTER(DCtx), U, CREATED, P)(
                h, 11, C.byref(dg), 5, created, None) == 2
        code, stream, *_ = wait_for(lambda: events.get("stream"))
        assert code == 0
        if not server:
            assert api("OpenDatagramChannel", I, U, S, U)(h, stream, 6) == 2
            assert wait_for(lambda: events.get("channel"))[2] == 0
        send = api("SendDatagram", I, U, S, C.c_char_p, C.c_size_t, U)
        if server:
            wait_for(lambda: b"ping" in recv)
            # Datagram channels have independent send state in each direction.
            assert api("OpenDatagramChannel", I, U, S, U)(h, stream, 6) == 2
            assert wait_for(lambda: events.get("channel"))[2] == 0
            assert send(h, stream, b"pong", 4, 8) == 2
        else:
            assert send(h, stream, b"ping", 4, 7) == 2
            wait_for(lambda: b"pong" in recv)
        if scenario == "relay-mixed":
            if not server:
                reliable_created = CREATED(event("reliable_created"))
                assert api("MakePeerReliableStream", I, U, U, C.POINTER(ReliableContext), U, CREATED, P)(
                    h, 13, C.byref(reliable), 15, reliable_created, None) == 2
            if server:
                stream, early = wait_for(lambda: events.get("request_13"))
                assert early == 1012  # EC_WrongStreamState inside on_request
                # Runs off the SDK I/O thread. The write runs after the ACK is queued.
                assert write_reliable(h, stream, b"pong", 4) == finish_reliable(h, stream) == 0
                assert wait_for(lambda: events.get("partial")) == b"p"
                events["read_resumed"] = True
                assert enable_reliable_read(h, stream, 1) == 0
                wait_for(lambda: events.get("reliable_end"))
                assert events["reliable_data"] == b"ing"
            else:
                _, _, stream, code = wait_for(lambda: events.get("reliable_change_ret"))
                assert code == 0
                assert events["change_ret_operation"] == 0 and "reliable_data" not in events
                assert write_reliable(h, stream, b"ping", 4) == finish_reliable(h, stream) == 0
                assert enable_reliable_read(h, stream, 1) == 0
                wait_for(lambda: events.get("reliable_end"))
                assert events["reliable_data"] == b"pong"
                # Creation succeeds even when the peer later rejects the variant change.
                rejected_created = CREATED(event("rejected_created"))
                assert api("MakePeerReliableStream", I, U, U, C.POINTER(ReliableContext), U, CREATED, P)(
                    h, 19, C.byref(reliable), 16, rejected_created, None) == 2
                created_code, created_stream, rid, _ = wait_for(lambda: events.get("rejected_created"))
                assert created_code == 0 and created_stream and rid == 16

            if server:
                wait_for(lambda: events.get("request_19"))
                assert "reliable_change_ret" not in events
            else:
                rejected = wait_for(lambda: (result := events.get("reliable_change_ret")) and result[-1] != 0 and result)
                assert rejected[2:] == (created_stream, 1202)  # EC_PeerRejected

            if server:
                failed_stream, status = wait_for(lambda: events.get("cancelled_during_change"))
                assert status == 0
                wait_for(lambda: failed_stream in closed_streams)
            else:
                make_reliable = api("MakePeerReliableStream", I, U, U, C.POINTER(ReliableContext), U, CREATED, P)
                failed_created = CREATED(event("failed_created"))
                assert make_reliable(h, 21, C.byref(reliable), 17, failed_created, None) == 2
                created_code, failed_stream, rid, _ = wait_for(lambda: events.get("failed_created"))
                assert created_code == 0 and failed_stream and rid == 17
            pipe.send("failed change closed")
            pipe.recv()
            if server:
                wait_for(lambda: events.get("reliable_data") == b"ingagain")
                assert "reliable_change_ret" not in events
            else:
                wait_for(lambda: failed_stream in closed_streams)
                events.pop("reliable_change_ret", None)
                retry_created = CREATED(event("retry_created"))
                assert make_reliable(h, 21, C.byref(reliable), 18, retry_created, None) == 2
                _, _, retry_stream, retry_code = wait_for(lambda: events.get("reliable_change_ret"))
                assert retry_code == 0
                assert write_reliable(h, retry_stream, b"again", 5) == 0
        pipe.send("done")
        pipe.recv()
    except Exception:
        print(f"peer {initiator} events {events}", flush=True)
        log = Path("log.log")
        if log.exists():
            print(log.read_text(errors="replace")[-6000:], flush=True)
        raise
    finally:
        sdk.GSY_terminate()


def relay_ipv4(proxies, stop, lobby):
    # Each lobby sees the relay port. Drop peer probes arriving from the other SDK.
    with selectors.DefaultSelector() as selector:
        clients = {}
        for proxy in proxies:
            selector.register(proxy, selectors.EVENT_READ)
        while not stop.is_set():
            for key, _ in selector.select(.05):
                sock = key.fileobj
                try:
                    data, source = sock.recvfrom(65535)
                except ConnectionResetError:
                    # Winsock reports asynchronous ICMP when a peer closes its UDP port.
                    continue
                if source == lobby:
                    sock.sendto(data, clients[sock])
                elif source == clients.setdefault(sock, source):
                    sock.sendto(data, lobby)


def main():
    dll, exe, tests, peer_config = (Path(x).resolve() for x in sys.argv[1:5])
    scenario = sys.argv[5] if len(sys.argv) > 5 else "ipv6"
    if not scenario.startswith("relay"):
        os.environ["MQAS_TEST_IPV6_LOOPBACK"] = "1"
    with tempfile.TemporaryDirectory() as root:
        root = Path(root)
        template = (tests / "test_connect_server/conf.txt").read_text()
        template = template.replace("port=8102", "port=0").replace("0.0.0.0", "127.0.0.1")
        pin = 'server_cert_sha256="7ca282f762eaaa3b7582e858b3c74fbec7ee421bc3448f7a6fb084e27e49a1ef"'
        client_config = root / "client.toml"
        client_config.write_text(template.replace("[engine_config]", "[engine_config]\n" + pin))
        proxy = [socket.socket(socket.AF_INET, socket.SOCK_DGRAM) for _ in range(2)]
        for p in proxy:
            p.bind(("127.0.0.1", 0))
        server_config = root / "server.toml"
        certificate_dir = (tests / "../../mqas/certificate").resolve().as_posix()
        server_text = (tests / "test_launch_server/conf.txt").read_text().replace("../../../mqas/certificate", certificate_dir)
        relay_server = None
        ipv6_config = []
        ipv6_client_config = None
        if scenario.startswith("relay"):
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as available:
                available.bind(("127.0.0.1", 0))
                relay_port = available.getsockname()[1]
            relay_config = root / "relay.toml"
            shared = 'ticket_key="' + os.urandom(32).hex() + '"\ninstance="test"\n'
            relay_config.write_text(f"""
[engine_config]
bind_ip="127.0.0.1"
port={relay_port}
alpn="mqas-relay"
ssl_cert_path="{certificate_dir}/cert-def.pem"
ssl_key_path="{certificate_dir}/key-def.pem"
[lsquic_settings]
es_datagrams={0 if scenario == "relay-no-datagram" else 1}
[relay]
{shared}
""")
            relay_args = [sys.argv[6], str(relay_config)]
            relay_pin = pin if scenario != "relay-bad-pin" else 'server_cert_sha256="' + "0" * 64 + '"'
            server_text += (f'\n[p2p.relay]\nip="127.0.0.1"\nport={relay_port}\n'
                            f'always={str(scenario != "relay-fallback").lower()}\n{relay_pin}\n{shared}')
            if scenario == "relay-mixed":
                server_text += 'ipv6_ip="::1"\n'
                relay6 = root / "relay6.toml"
                relay6.write_text(relay_config.read_text().replace('bind_ip="127.0.0.1"', 'bind_ip="::1"'))
                relay_args.append(str(relay6))
                lobby6 = root / "lobby6.toml"
                lobby6.write_text(server_text.replace('bind_ip="0.0.0.0"', 'bind_ip="::1"'))
                ipv6_config = [str(lobby6)]
                ipv6_client_config = root / "client6.toml"
                ipv6_client_config.write_text(client_config.read_text().replace('bind_ip="127.0.0.1"', 'bind_ip="::1"'))
            relay_server = subprocess.Popen(relay_args, cwd=root)
        server_config.write_text(server_text)
        server = subprocess.Popen([str(exe), "server", "40000", str(server_config), *ipv6_config], cwd=root)
        stop = threading.Event()
        relay = threading.Thread(target=relay_ipv4, args=(proxy, stop, ("127.0.0.1", 8101)))
        relay.start()
        workers, pipes = [], []
        try:
            time.sleep(.6)
            ctx = mp.get_context("spawn")
            for i, p in enumerate(proxy):
                directory = root / str(i)
                directory.mkdir()
                parent, child = ctx.Pipe()
                worker = ctx.Process(target=peer, args=(dll, ipv6_client_config if i and ipv6_client_config else client_config, peer_config,
                    8101 if scenario not in ("ipv6", "relay-fallback") else p.getsockname()[1], child, i == 0, directory, scenario))
                worker.start()
                child.close()
                workers.append(worker)
                pipes.append(parent)
            ids = [p.recv() for p in pipes]
            for p, other in zip(pipes, reversed(ids)):
                p.send(other)
            if scenario == "relay-forced":
                assert [p.recv() for p in pipes] == ["first negotiation complete"] * 2
                for p in pipes:
                    p.send("continue")
            if scenario == "relay-mixed":
                assert [p.recv() for p in pipes] == ["failed change closed"] * 2
                for p in pipes:
                    p.send("retry")
            assert all(p.recv() == "done" for p in pipes)
            for p in pipes:
                p.send("stop")
            for worker in workers:
                worker.join(5)
                assert worker.exitcode == 0
        finally:
            for worker in workers:
                if worker.is_alive():
                    worker.terminate()
                worker.join()
            stop.set()
            relay.join()
            for p in proxy:
                p.close()
            server.terminate()
            server.wait()
            if relay_server:
                relay_server.terminate()
                relay_server.wait()


if __name__ == "__main__":
    main()
