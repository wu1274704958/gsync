"""Exercise the real client in batch mode with the mqas lobby and Relay."""
import os
from pathlib import Path
import queue
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time

client_exe, lobby_exe, relay_exe, certificate_dir, scenario = sys.argv[1:]
client_exe, lobby_exe, relay_exe, certificate_dir = map(
    lambda path: str(Path(path).resolve()), (client_exe, lobby_exe, relay_exe, certificate_dir))


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for(pred, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return
        time.sleep(.02)
    raise AssertionError("Expected condition did not occur")


class Client:
    def __init__(self, directory):
        self.proc = subprocess.Popen([client_exe, "config.toml", "--batch"], cwd=directory,
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace")
        self.lines = []
        self.incoming = queue.Queue()

        def capture():
            for line in self.proc.stdout:
                self.incoming.put(line.strip())

        threading.Thread(target=capture, daemon=True).start()

    def send(self, command):
        self.proc.stdin.write(command + "\n")
        self.proc.stdin.flush()

    def wait(self, text, timeout=20):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                line = self.incoming.get(timeout=.25)
            except queue.Empty:
                assert self.proc.poll() is None, self.lines
                continue
            self.lines.append(line)
            if text in line:
                return
        raise AssertionError((text, self.lines))

    def close(self):
        if self.proc.poll() is None:
            self.send("q")
            self.proc.wait(timeout=10)


def run(root):
    custom_relay_queue = scenario == "relay_nopace_custom_queue"
    relay_nopace = scenario == "relay_nopace" or custom_relay_queue
    use_relay = relay_nopace or scenario in ("relay", "relay_idle")
    lobby_port, relay_port = free_port(), free_port()
    while relay_port == lobby_port:
        relay_port = free_port()
    pin = "7ca282f762eaaa3b7582e858b3c74fbec7ee421bc3448f7a6fb084e27e49a1ef"
    cert = Path(certificate_dir).as_posix() + "/cert-def.pem"
    key = Path(certificate_dir).as_posix() + "/key-def.pem"
    ticket = secrets.token_hex(32)
    auth = f'instance="file-test"\nticket_key="{ticket}"\n'
    lobby = root / "lobby"
    relay = root / "relay"
    lobby.mkdir()
    relay.mkdir()
    tls = f'ssl_cert_path="{cert}"\nssl_key_path="{key}"\n'
    (lobby / "conf.txt").write_text(f'[engine_config]\nbind_ip="127.0.0.1"\nport={lobby_port}\nalpn="echo"\n' + tls)
    if use_relay:
        with (lobby / "conf.txt").open("a") as conf:
            conf.write(f'[p2p.relay]\nip="127.0.0.1"\nport={relay_port}\nalways=true\nserver_cert_sha256="{pin}"\n' + auth)
    (relay / "conf.txt").write_text(f'[engine_config]\nbind_ip="127.0.0.1"\nport={relay_port}\nalpn="mqas-relay"\n'
        + tls + '[lsquic_settings]\nes_datagrams=1\n[relay]\n' + auth
        + ('datagram_queue_limit=128\n' if custom_relay_queue else ''))
    for name in ["sender", "receiver"]:
        directory = root / name
        directory.mkdir()
        (directory / "config.toml").write_text(
            f'name="{name}"\nhost="127.0.0.1"\nport={lobby_port}\ndownload="downloads"\n'
            'lobby_config="lobby.toml"\npeer_config="peer.toml"\nworkers=4\nstreams=4\n'
            f'chunk_mib={4 if relay_nopace else 1}\n')
        log_config = """log_config = \"\"\"
* GLOBAL:
   FORMAT = "%datetime [%logger] [%level] %msg"
   FILENAME = "sdk.log"
   ENABLED = true
   TO_FILE = true
   TO_STANDARD_OUTPUT = false
\"\"\"
"""
        (directory / "lobby.toml").write_text('[engine_config]\n' + log_config +
            f'bind_ip="127.0.0.1"\nport=0\nlog_level="info"\nalpn="echo"\nserver_cert_sha256="{pin}"\n'
            + ('[relay]\ndatagram_queue_limit=16\n' if custom_relay_queue else ''))
        pace_config = 'es_pace_packets=0\n' if relay_nopace else ''
        (directory / "peer.toml").write_text('[engine_config]\n' +
            'bind_ip="0.0.0.0"\nport=0\nlog_level="info"\nalpn="echo"\n[p2p]\nname="file-test"\n'
            f'[lsquic_settings]\n{pace_config}es_base_plpmtu=1200\nes_max_plpmtu=1200\nes_dplpmtud=0\nes_init_max_data=33554432\nes_init_max_stream_data_bidi_local=2097152\nes_init_max_stream_data_bidi_remote=2097152\nes_max_cfcw=33554432\nes_max_sfcw=2097152\n')
    processes, clients = [], []
    try:
        processes.append(subprocess.Popen([lobby_exe], cwd=lobby, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        if use_relay:
            processes.append(subprocess.Popen([relay_exe, "conf.txt"], cwd=relay, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        time.sleep(.5)
        assert all(p.poll() is None for p in processes)

        def connect():
            a = Client(root / "sender")
            clients.append(a)
            a.wait("Lobby connected")
            b = Client(root / "receiver")
            clients.append(b)
            b.wait("Lobby connected")
            # The lobby reuses IDs after peers disconnect, so use the current
            # registration order in a fresh server for each process pair.
            a.send("c 2")
            b.wait("Connection from sender")
            b.send("y")
            route = "through Relay" if use_relay else "directly"
            a.wait(route)
            b.wait(route)
            return a, b

        a, b = connect()
        if scenario in ("relay_idle", "direct_idle"):
            time.sleep(40)
            assert a.proc.poll() is None and b.proc.poll() is None
        download_name = "receiver"
        if scenario == "reverse":
            a, b = b, a
            download_name = "sender"
        source = root / "payload.bin"
        content = os.urandom(10 * 1024 * 1024 if relay_nopace else 24 * 1024 * 1024 + 123)
        source.write_bytes(content)
        a.send(f"s {source}")
        b.wait("Incoming file")
        download = root / download_name / "downloads"
        assert not any(download.iterdir()), "Started saving before acceptance"
        b.send("y")
        if scenario == "resume":
            wait_for(lambda: any(download.glob(".gsync-*/*.chunk")))
            b.close()
            a.close()
            assert not (download / source.name).exists()
            assert any(download.glob(".gsync-*/*.chunk"))
            processes[0].terminate()
            processes[0].wait(timeout=5)
            processes[0] = subprocess.Popen([lobby_exe], cwd=lobby, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            time.sleep(.5)
            a, b = connect()
            a.send(f"s {source}")
            b.wait("Incoming file")
            b.send("y")
            b.wait("Resuming from ")
        b.wait("Saved ", timeout=24 if relay_nopace else 45)
        a.wait("Transfer complete")
        assert (root / download_name / "downloads" / source.name).read_bytes() == content
        b.close()
        a.close()
    except Exception:
        for name in ["sender", "receiver"]:
            log = root / name / "sdk.log"
            if log.exists():
                print("\n".join(line for line in log.read_text(errors="replace").splitlines()
                    if any(word in line.lower() for word in ["error", "abort", "close", "reset", "flow control"]))[-6500:], file=sys.stderr)
        for client in clients:
            while not client.incoming.empty():
                client.lines.append(client.incoming.get_nowait())
            print("\n".join(client.lines[-100:]), file=sys.stderr)
        raise
    finally:
        for client in clients:
            if client.proc.poll() is None:
                client.proc.kill()
            client.proc.wait()
        for proc in processes:
            if proc.poll() is None:
                proc.terminate()
            proc.wait()


with tempfile.TemporaryDirectory(prefix="gsync-file-") as directory:
    run(Path(directory))
