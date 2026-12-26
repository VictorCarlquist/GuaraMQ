"""Phase 3 chaos suite: Multi-Raft clusters of 3 and 5 nodes over the local
`fs_log` connector (sections 9.1-9.6, 11.1 stage 5 and 11.3 phase 3)."""

import json
import os
import shutil
import signal
import socket
import struct
import tempfile
import threading
import time
import uuid

import pika
import pytest
from pika.exceptions import NackError

from conftest import BrokerProcess, free_port
from test_pika import drain, publish, setup_direct


def chaos(node, block):
    """Blocks Raft traffic between `node` and the given peer ids (both ways
    on this node). Empty list heals."""
    payload = json.dumps({"Chaos": {"block": block}}).encode()
    with socket.create_connection(("127.0.0.1", node.raft_port), timeout=3) as s:
        s.sendall(struct.pack(">I", len(payload)) + payload)
        n = struct.unpack(">I", s.recv(4))[0]
        s.recv(n)


class RaftCluster:
    def __init__(self, n=3, extra=(), binary=None, links=False):
        """`links`: peers reach each node through a `SlowLink`."""
        self.nodes = []
        self.links = {}
        for i in range(1, n + 1):
            d = tempfile.mkdtemp(prefix=f"guaramq-raft{i}-")
            node = BrokerProcess(d, binary=binary)
            node.raft_id = i
            node.raft_port = free_port()
            self.nodes.append(node)
            if links:
                self.links[i] = SlowLink(free_port(), node.raft_port)
        reach = {x.raft_id: self.links[x.raft_id].port if links else x.raft_port for x in self.nodes}
        peers = ",".join(
            f"{x.raft_id}=127.0.0.1:{reach[x.raft_id]}@127.0.0.1:{x.amqp_port}@127.0.0.1:{x.admin_port}@127.0.0.1:{x.grpc_port}"
            for x in self.nodes
        )
        for node in self.nodes:
            node.extra_args = [
                "--storage-backend", "raft",
                "--raft-node-id", str(node.raft_id),
                "--raft-addr", f"127.0.0.1:{node.raft_port}",
                "--raft-peers", peers,
                "--raft-heartbeat-ms", "50",
                "--raft-election-timeout-min-ms", "300",
                "--raft-election-timeout-max-ms", "600",
                *extra,
            ]
        for node in self.nodes:
            node.start()

    def by_id(self, i):
        return self.nodes[i - 1]

    def alive(self, exclude=()):
        return [n for n in self.nodes if n.proc and n.proc.poll() is None and n not in exclude]

    def leader(self, timeout=15, exclude=()):
        deadline = time.time() + timeout
        while time.time() < deadline:
            for node in self.alive(exclude):
                try:
                    status, info = node.http("/admin/cluster")
                except Exception:
                    continue
                if status == 200:
                    leader = self.by_id(int(info["leader_node_id"]))
                    if leader not in exclude and leader.proc.poll() is None:
                        return leader, info["leader_epoch"]
            time.sleep(0.1)
        raise AssertionError("no raft leader elected")

    def followers(self, leader):
        return [n for n in self.alive() if n is not leader]

    def close(self):
        for link in self.links.values():
            link.close()
        for n in self.nodes:
            if n.proc and n.proc.poll() is None:
                try:
                    os.kill(n.proc.pid, signal.SIGCONT)
                except OSError:
                    pass
            n.kill()
            if not os.environ.get("KEEP_DATA"):
                shutil.rmtree(n.data_dir, ignore_errors=True)


@pytest.fixture
def raft3():
    c = RaftCluster(3)
    yield c
    c.close()


def connect_retry(node, attempts=60):
    last = None
    for _ in range(attempts):
        try:
            return node.connect()
        except Exception as e:
            last = e
            time.sleep(0.2)
    raise last


def setup(node, queue="q.raft", qargs=None):
    conn = connect_retry(node)
    ch = conn.channel()
    setup_direct(ch, queue=queue, qargs=qargs)
    ch.confirm_delivery()
    return conn, ch


def test_single_group_cluster_status(raft3):
    leader, term = raft3.leader()
    status, info = leader.http("/admin/cluster")
    assert status == 200 and info["mode"] == "raft"
    assert info["node_id"] == info["leader_node_id"] == str(leader.raft_id)
    assert info["leader_epoch"] == term
    status, body = leader.http("/admin/cluster/members")
    assert status == 200 and body["members"]["leader"] == leader.raft_id
    assert sorted(body["members"]["voters"]) == [1, 2, 3]


def test_three_nodes_quorum_writes_through_followers(raft3):
    leader, term = raft3.leader()
    f1, f2 = raft3.followers(leader)
    conn, ch = setup(f1)  # proxied to the leader
    for v in range(5):
        publish(ch, "pedidos.log", "pedido.pago", f"v{v + 1}".encode(), agg="r1", expected=v)
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "pedido.pago", b"dup", agg="r1", expected=1)
    c2 = connect_retry(f2)
    msgs = drain(c2.channel(), "q.raft", 5)
    assert [b for _, _, b in msgs] == [b"v1", b"v2", b"v3", b"v4", b"v5"]
    assert all(p.headers["x-lock-epoch"] >> 32 == term for _, p, _ in msgs), "x-lock-epoch = raft_term << 32"
    # Every node holds the replicated log locally (fs_log segments).
    for n in raft3.nodes:
        seg = os.path.join(n.data_dir, "exchanges", "pedidos.log", "segments")
        assert os.path.isdir(seg) and any(f.endswith(".log") for f in os.listdir(seg))
    conn.close()
    c2.close()


def test_leader_kill_failover_zero_loss_and_rejoin(raft3):
    leader, term = raft3.leader()
    survivor = raft3.followers(leader)[0]
    conn, ch = setup(survivor)
    for v in range(10):
        publish(ch, "pedidos.log", "pedido.pago", f"v{v + 1}".encode(), agg="k", expected=v)
    ch.basic_qos(prefetch_count=1)
    got = []
    for method, _, body in ch.consume("q.raft", inactivity_timeout=0.2):
        if method is None:
            continue
        got.append(body)
        if len(got) <= 3:
            ch.basic_ack(method.delivery_tag)
        else:
            break  # v4 unacked when the leader dies
    time.sleep(0.3)
    leader.kill(signal.SIGKILL)
    t0 = time.time()
    new_leader, new_term = raft3.leader(exclude=(leader,))
    assert new_term > term
    assert time.time() - t0 < 10
    conn, ch = setup(survivor)
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "pedido.pago", b"stale", agg="k", expected=3)
    publish(ch, "pedidos.log", "pedido.pago", b"v11", agg="k", expected=10)
    msgs = drain(ch, "q.raft", 8)
    assert [b for _, _, b in msgs] == [f"v{i}".encode() for i in range(4, 12)]
    assert all(p.headers["x-lock-epoch"] >> 32 == new_term for _, p, _ in msgs)
    conn.close()
    # The old leader rejoins as a follower and catches up.
    leader.start()
    c = connect_retry(leader)
    c.channel().queue_declare("q.raft", passive=True)
    c.close()
    assert raft3.leader()[0] is new_leader


def test_quorum_loss_blocks_writes_until_restored(raft3):
    leader, _ = raft3.leader()
    conn, ch = setup(leader)
    publish(ch, "pedidos.log", "pedido.pago", b"v1", agg="q", expected=0)
    f1, f2 = raft3.followers(leader)
    f1.kill(signal.SIGKILL)
    f2.kill(signal.SIGKILL)
    # CP system: without a majority the confirm never arrives.
    result = {}

    def blocked_publish():
        try:
            publish(ch, "pedidos.log", "pedido.pago", b"v2", agg="q", expected=1)
            result["ok"] = time.time()
        except Exception as e:  # pragma: no cover
            result["err"] = e

    t = threading.Thread(target=blocked_publish)
    t0 = time.time()
    t.start()
    t.join(2.5)
    assert t.is_alive(), "write must not be confirmed without quorum"
    f1.start()  # quorum restored (2 of 3)
    t.join(30)
    assert "ok" in result, result
    assert result["ok"] - t0 >= 2.5
    conn.close()
    c = connect_retry(raft3.leader()[0])
    msgs = drain(c.channel(), "q.raft", 2)
    assert [b for _, _, b in msgs] == [b"v1", b"v2"]
    c.close()


def test_prevote_isolated_follower_does_not_disrupt_leader(raft3):
    leader, term = raft3.leader()
    iso = raft3.followers(leader)[0]
    others = [n.raft_id for n in raft3.nodes if n is not iso]
    chaos(iso, others)
    for n in raft3.nodes:
        if n is not iso:
            chaos(n, [iso.raft_id])
    time.sleep(3)  # many election timeouts while isolated
    for n in raft3.nodes:
        chaos(n, [])
    time.sleep(2)
    leader2, term2 = raft3.leader()
    assert leader2 is leader, "a healthy leader must not be deposed"
    assert term2 == term, "Pre-Vote: the isolated node must not inflate the term"
    conn, ch = setup(iso)
    publish(ch, "pedidos.log", "pedido.pago", b"after-heal", agg="pv", expected=0)
    conn.close()


def test_partitioned_zombie_leader_cannot_commit_and_self_fences(raft3):
    leader, term = raft3.leader()
    conn, ch = setup(leader)
    publish(ch, "pedidos.log", "pedido.pago", b"v1", agg="z", expected=0)
    others = [n.raft_id for n in raft3.nodes if n is not leader]
    chaos(leader, others)
    for n in raft3.nodes:
        if n is not leader:
            chaos(n, [leader.raft_id])
    new_leader, new_term = raft3.leader(exclude=(leader,), timeout=20)
    assert new_term > term
    # The zombie still believes it leads, but can no longer reach a quorum.
    zombie = {}

    def zombie_publish():
        try:
            publish(ch, "pedidos.log", "pedido.pago", b"zombie", agg="z", expected=1)
            zombie["ok"] = True
        except Exception as e:
            zombie["err"] = e

    t = threading.Thread(target=zombie_publish, daemon=True)
    t.start()
    t.join(2)
    assert "ok" not in zombie, "zombie leader must not confirm writes"
    c2 = connect_retry(new_leader)
    ch2 = c2.channel()
    ch2.confirm_delivery()
    publish(ch2, "pedidos.log", "pedido.pago", b"v2", agg="z", expected=1)
    for n in raft3.nodes:
        chaos(n, [])
    # After healing, the old leader sees the higher term and abdicates.
    assert leader.proc.wait(timeout=15) == 75
    msgs = drain(ch2, "q.raft", 3, timeout=3)
    assert [b for _, _, b in msgs] == [b"v1", b"v2"], "no zombie writes in the replicated log"
    c2.close()


def test_ambiguous_write_after_leader_kill_is_idempotent(raft3):
    leader, _ = raft3.leader()
    follower = raft3.followers(leader)[0]
    conn = connect_retry(follower)
    ch = conn.channel()
    setup_direct(ch, queue="q.amb")
    ch.basic_publish("pedidos.log", "pedido.pago", b"x",
                     properties=pika.BasicProperties(headers={"x-aggregate-id": "amb"}))  # warm-up v1
    conn.close()
    time.sleep(0.5)
    mid = str(uuid.uuid4())
    conn = connect_retry(leader)
    ch = conn.channel()
    # Fire without waiting for the confirm, then kill the leader right away.
    ch.basic_publish("pedidos.log", "pedido.pago", b"ambiguous",
                     properties=pika.BasicProperties(message_id=mid, headers={
                         "x-aggregate-id": "amb", "x-expected-version": 1, "x-message-id": mid}))
    leader.kill(signal.SIGKILL)
    new_leader, _ = raft3.leader(exclude=(leader,))
    c2 = connect_retry(new_leader)
    ch2 = c2.channel()
    ch2.confirm_delivery()
    # Retry with the same expected_version + x-message-id: always confirmed.
    publish(ch2, "pedidos.log", "pedido.pago", b"ambiguous", agg="amb", expected=1, msg_id=mid)
    msgs = drain(ch2, "q.amb", 5, timeout=3)
    assert [b for _, _, b in msgs] == [b"x", b"ambiguous"], "exactly one copy of the ambiguous write"
    c2.close()


def test_keda_503_during_election(raft3):
    leader, _ = raft3.leader()
    f = raft3.followers(leader)[0]
    conn, ch = setup(f, queue="q.keda.raft")
    conn.close()
    assert f.http("/keda/queues/q.keda.raft")[0] == 200
    os.kill(leader.proc.pid, signal.SIGSTOP)
    try:
        seen = set()
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                status, _ = f.http("/keda/queues/q.keda.raft")
            except Exception:
                status = None
            seen.add(status)
            if 503 in seen and status == 200:
                break
            time.sleep(0.05)
        assert 503 in seen and status == 200, seen
        assert 0 not in seen
    finally:
        os.kill(leader.proc.pid, signal.SIGCONT)


def test_lagging_follower_catches_up_via_snapshot():
    c = RaftCluster(3, extra=("--raft-snapshot-every", "20"))
    try:
        leader, _ = c.leader()
        lag = c.followers(leader)[0]
        lag.kill(signal.SIGKILL)
        conn, ch = setup(leader, queue="q.snap")
        for v in range(80):
            publish(ch, "pedidos.log", "pedido.pago", f"s{v}".encode(), agg="snap", expected=v)
        conn.close()
        time.sleep(1)
        lag.start()
        deadline = time.time() + 15
        while "raft snapshot installed" not in lag.log() and time.time() < deadline:
            time.sleep(0.2)
        assert "raft snapshot installed" in lag.log(), "follower must catch up through InstallSnapshot"
        # Make the recovered node the only possible leader: kill the others one
        # at a time so it must have the full history.
        others = [n for n in c.nodes if n is not lag]
        survivor = [n for n in others if n is not c.leader()[0]][0]
        c.leader()[0].kill(signal.SIGKILL)
        new_leader, _ = c.leader(exclude=tuple(n for n in c.nodes if n.proc.poll() is not None))
        if new_leader is not lag:
            survivor.kill(signal.SIGKILL)
            survivor.start()
            new_leader, _ = c.leader()
        c2 = connect_retry(lag)
        ch2 = c2.channel()
        ch2.basic_qos(prefetch_count=100)
        msgs = drain(ch2, "q.snap", 80, timeout=15)
        assert [p.headers["x-event-version"] for _, p, _ in msgs] == list(range(1, 81))
        c2.close()
    finally:
        c.close()


def test_five_nodes_tolerate_two_failures():
    c = RaftCluster(5)
    try:
        leader, _ = c.leader()
        conn, ch = setup(leader, queue="q.five")
        publish(ch, "pedidos.log", "pedido.pago", b"v1", agg="f", expected=0)
        conn.close()
        victims = c.followers(leader)[:1] + [leader]
        for v in victims:
            v.kill(signal.SIGKILL)
        new_leader, _ = c.leader(exclude=tuple(victims))
        conn, ch = setup(new_leader, queue="q.five")
        publish(ch, "pedidos.log", "pedido.pago", b"v2", agg="f", expected=1)
        msgs = drain(ch, "q.five", 2)
        assert [b for _, _, b in msgs] == [b"v1", b"v2"]
        conn.close()
    finally:
        c.close()


class SlowLink:
    """TCP proxy in front of a node's Raft port that forwards what the node
    receives at `rate` bytes/s, shared by its connections (None: no limit)."""

    def __init__(self, port, target):
        self.port = port
        self.target = target
        self.rate = None
        self.lock = threading.Lock()
        self.free_at = 0.0
        self.srv = socket.create_server(("127.0.0.1", port))
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                down, _ = self.srv.accept()
            except OSError:
                return
            try:
                up = socket.create_connection(("127.0.0.1", self.target), timeout=3)
            except OSError:
                down.close()
                continue
            up.settimeout(None)
            for s in (down, up):
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            threading.Thread(target=self._pump, args=(down, up, True), daemon=True).start()
            threading.Thread(target=self._pump, args=(up, down, False), daemon=True).start()

    def _pump(self, src, dst, limited):
        try:
            while data := src.recv(64 * 1024):
                if limited and self.rate:
                    with self.lock:
                        now = time.monotonic()
                        self.free_at = max(self.free_at, now) + len(data) / self.rate
                        wait = self.free_at - now
                    time.sleep(wait)
                dst.sendall(data)
        except OSError:
            pass
        for s in (src, dst):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def close(self):
        self.srv.close()


def has_on_disk(node, marker):
    """Whether `marker` reached any data file of the node."""
    for root, _, files in os.walk(node.data_dir):
        for f in files:
            if f == "broker.log":
                continue
            try:
                with open(os.path.join(root, f), "rb") as fh:
                    if marker in fh.read():
                        return True
            except OSError:
                continue
    return False


@pytest.mark.parametrize("window", [32, 0], ids=["pipelined", "sequential"])
def test_lagging_follower_catches_up_over_a_slow_link(window):
    """A follower several MB behind catches up even when the link takes many
    heartbeats to carry the backlog. An append must not be given up (and
    resent from the start) while it is still making progress."""
    c = RaftCluster(3, extra=("--raft-append-window", str(window)), links=True)
    try:
        leader, term = c.leader()
        lagging = c.followers(leader)[0]
        conn, ch = setup(leader)
        publish(ch, "pedidos.log", "pedido.pago", b"first", agg="lag")
        chaos(lagging, [n.raft_id for n in c.nodes if n is not lagging])
        body = os.urandom(32 * 1024)
        for _ in range(250):  # 8 MB, in one append (up to 300 entries)
            publish(ch, "pedidos.log", "pedido.pago", body, agg="lag")
        marker = uuid.uuid4().hex.encode()
        publish(ch, "pedidos.log", "pedido.pago", marker, agg="lag")
        assert not has_on_disk(lagging, marker)
        c.links[lagging.raft_id].rate = 4_000_000
        chaos(lagging, [])
        deadline = time.time() + 30
        while time.time() < deadline and not has_on_disk(lagging, marker):
            time.sleep(0.5)
        assert has_on_disk(lagging, marker), leader.log()
        again, term2 = c.leader()
        assert (again, term2) == (leader, term), "catching up must not cost an election"
        conn.close()
    finally:
        c.close()


def test_a_leader_without_a_majority_does_not_answer_reads(raft3):
    """#138: it may have been replaced already."""
    leader, _ = raft3.leader()
    conn, ch = setup(leader, queue="q.fresh")
    publish(ch, "pedidos.log", "pedido.pago", b"x", agg="fresh", expected=0)
    urls = ["/admin/exchanges/pedidos.log/events", "/admin/exchanges/pedidos.log/events/1",
            "/admin/exchanges/pedidos.log/aggregates/fresh"]
    assert [leader.http(u)[0] for u in urls] == [200] * 3
    others = raft3.followers(leader)
    try:
        for n in others:
            os.kill(n.proc.pid, signal.SIGSTOP)
        for u in urls:
            assert leader.http(u)[0] == 503, u
        assert leader.http(urls[0] + "?stale=true")[0] == 200
    finally:
        for n in others:
            os.kill(n.proc.pid, signal.SIGCONT)
    conn.close()
