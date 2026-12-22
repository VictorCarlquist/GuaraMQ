"""End-to-end suite fixtures: start the GuaraMQ binary on free ports with a
temporary data directory and provide Pika connections."""

import json
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path

import pika
import pytest

ROOT = Path(__file__).resolve().parents[2]
BINARY = Path(os.environ.get("GUARAMQ_BIN", ROOT / "target" / "debug" / "guaramq"))


def _ephemeral_low() -> int:
    try:
        return int(Path("/proc/sys/net/ipv4/ip_local_port_range").read_text().split()[0])
    except (OSError, ValueError, IndexError):
        return 32768


# Ports come from below the kernel's ephemeral range. `bind(0)` hands out an
# ephemeral port, and once released the kernel may reuse it as the local end
# of any outgoing connection, e.g. between two cluster nodes already running.
# That connection then holds the port and the broker meant to listen on it
# fails with "Address already in use" on every retry.
_PORT_HI = _ephemeral_low() - 1
_PORT_LO = max(1024, _PORT_HI - 12000)
_next_port = _PORT_LO + (os.getpid() * 7919) % (_PORT_HI - _PORT_LO)


def free_port() -> int:
    """A currently free port, never handed out twice in this process until
    the whole range has been used."""
    global _next_port
    for _ in range(_PORT_HI - _PORT_LO):
        port = _next_port
        _next_port = _PORT_LO if _next_port >= _PORT_HI else _next_port + 1
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", port))
            except OSError:
                continue
            return port
    raise RuntimeError("no free port below the ephemeral range")


class BrokerProcess:
    def __init__(self, data_dir: str, extra_args=(), binary=None):
        self.data_dir = data_dir
        self.binary = Path(binary) if binary else BINARY
        self.amqp_port = free_port()
        self.admin_port = free_port()
        self.grpc_port = free_port()
        self.extra_args = list(extra_args)
        self.proc = None
        self.log_path = Path(data_dir) / "broker.log"

    def start(self):
        for attempt in range(3):
            try:
                return self._start_once()
            except RuntimeError as e:
                # free_port() is racy: another process may grab the port.
                if "Address already in use" not in str(e) or attempt == 2:
                    raise
                self.amqp_port, self.admin_port, self.grpc_port = free_port(), free_port(), free_port()
                self._fix_advertised()

    def _fix_advertised(self):
        for flag, port in (("--advertise-amqp", self.amqp_port), ("--advertise-admin", self.admin_port),
                           ("--advertise-grpc", self.grpc_port)):
            if flag in self.extra_args:
                self.extra_args[self.extra_args.index(flag) + 1] = f"127.0.0.1:{port}"

    def _start_once(self):
        args = [
            str(self.binary),
            "--data-dir", self.data_dir,
            "--amqp-addr", f"127.0.0.1:{self.amqp_port}",
            "--admin-addr", f"127.0.0.1:{self.admin_port}",
            "--grpc-addr", f"127.0.0.1:{self.grpc_port}",
            "--sweeper-interval-ms", "100",
            "--disk-circuit-breaker-pct", "101",
            "--memory-high-watermark", "0",
            *self.extra_args,
        ]
        env = dict(os.environ, GUARAMQ_LOG=os.environ.get("GUARAMQ_LOG", "info"))
        log = open(self.log_path, "ab")
        self.proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT, env=env)
        deadline = time.time() + 20
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"broker saiu com código {self.proc.returncode}:\n{self.log()}")
            try:
                with socket.create_connection(("127.0.0.1", self.admin_port), timeout=0.2):
                    return self
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("broker não abriu as portas a tempo")

    def kill(self, sig=signal.SIGKILL):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(sig)
            self.proc.wait(timeout=10)

    def restart(self):
        self.kill()
        return self.start()

    def boot_epoch(self) -> int:
        """Leader epoch of the running broker (single node): the upper half of
        `x-lock-epoch`. Read it instead of assuming 1: `start()` boots again
        on a port collision, and every boot increments it."""
        return int((Path(self.data_dir) / "cluster" / "local_epoch.meta").read_text())

    def log(self) -> str:
        try:
            return self.log_path.read_text(errors="replace")[-8000:]
        except OSError:
            return ""

    def params(self, **kw):
        kw.setdefault("heartbeat", 15)
        kw.setdefault("blocked_connection_timeout", 10)
        return pika.ConnectionParameters("127.0.0.1", self.amqp_port, **kw)

    def connect(self, **kw):
        return pika.BlockingConnection(self.params(**kw))

    def http(self, path, method="GET", body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.admin_port}{path}",
            data=data,
            method=method,
            headers={"content-type": "application/json"} if data else {},
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as r:
                raw = r.read()
                ctype = r.headers.get("content-type", "")
                return r.status, (json.loads(raw) if "json" in ctype else raw.decode())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")


@pytest.fixture(scope="session", autouse=True)
def build_binary():
    if not os.environ.get("GUARAMQ_BIN"):
        subprocess.run(["cargo", "build", "--quiet"], cwd=ROOT, check=True)
    assert BINARY.exists(), BINARY


@pytest.fixture
def broker():
    d = tempfile.mkdtemp(prefix="guaramq-e2e-")
    b = BrokerProcess(d).start()
    yield b
    b.kill()
    if os.environ.get("KEEP_DATA"):
        print("dados em", d)
    else:
        shutil.rmtree(d, ignore_errors=True)


@pytest.fixture
def make_broker():
    created = []

    def factory(*extra_args):
        d = tempfile.mkdtemp(prefix="guaramq-e2e-")
        b = BrokerProcess(d, extra_args).start()
        created.append(b)
        return b

    yield factory
    for b in created:
        b.kill()
        shutil.rmtree(b.data_dir, ignore_errors=True)
