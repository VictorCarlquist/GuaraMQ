"""Phase 2 chaos suite: 3 broker replicas sharing PostgreSQL HA, with
leadership by lease (sections 9.7, 11.1 stage 5 and 11.3).

Requires the `guaramq-pg` Docker container (see README). Skipped otherwise.
"""

import os
import signal
import subprocess
import tempfile
import shutil
import threading
import time
import uuid

import pika
import pytest
from pika.exceptions import NackError

from conftest import BrokerProcess
from test_pika import drain, publish, setup_direct

PG_CONTAINER = os.environ.get("GUARAMQ_PG_CONTAINER", "guaramq-pg")
PG_URL = os.environ.get("GUARAMQ_PG_URL", "postgres://guaramq:guaramq@127.0.0.1:55432")
TTL_MS, RENEW_MS = 1500, 400


def psql(sql, db="guaramq"):
    return subprocess.run(
        ["docker", "exec", PG_CONTAINER, "psql", "-U", "guaramq", "-d", db, "-tAc", sql],
        capture_output=True, text=True, check=True,
    ).stdout.strip()


def pg_available():
    try:
        psql("SELECT 1")
        return True
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not pg_available(), reason="PostgreSQL container not available")


class Cluster:
    def __init__(self, n=3, extra=()):
        self.db = f"gmq_{uuid.uuid4().hex[:10]}"
        psql(f"CREATE DATABASE {self.db}")
        self.nodes = []
        for i in range(n):
            d = tempfile.mkdtemp(prefix=f"guaramq-node{i}-")
            node = BrokerProcess(d)
            node.extra_args = [
                "--storage-backend", "postgres",
                "--postgres-url", f"{PG_URL}/{self.db}",
                "--node-id", f"n{i}",
                "--advertise-amqp", f"127.0.0.1:{node.amqp_port}",
                "--advertise-admin", f"127.0.0.1:{node.admin_port}",
                "--advertise-grpc", f"127.0.0.1:{node.grpc_port}",
                "--lease-ttl-ms", str(TTL_MS),
                "--lease-renew-ms", str(RENEW_MS),
                *extra,
            ]
            self.nodes.append(node)
        for node in self.nodes:
            node.start()

    def leader(self, timeout=10, exclude=()):
        """Returns (node, epoch) of the current leader as seen through the
        proxied admin endpoint of any live node."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            for node in self.nodes:
                if node in exclude or node.proc.poll() is not None:
                    continue
                try:
                    status, info = node.http("/admin/cluster")
                except Exception:
                    continue
                if status == 200:
                    lid = info["leader_node_id"]
                    leader = self.nodes[int(lid[1:])]
                    if leader not in exclude:
                        return leader, info["leader_epoch"]
            time.sleep(0.1)
        raise AssertionError("no leader elected")

    def followers(self, leader):
        return [n for n in self.nodes if n is not leader and n.proc.poll() is None]

    def close(self):
        for n in self.nodes:
            if n.proc and n.proc.poll() is None:
                try:
                    os.kill(n.proc.pid, signal.SIGCONT)
                except OSError:
                    pass
            n.kill()
            shutil.rmtree(n.data_dir, ignore_errors=True)
        try:
            psql(f"DROP DATABASE IF EXISTS {self.db} WITH (FORCE)")
        except Exception:
            pass


@pytest.fixture
def cluster():
    c = Cluster(3)
    yield c
    c.close()


def connect_retry(node, attempts=50):
    last = None
    for _ in range(attempts):
        try:
            return node.connect()
        except Exception as e:
            last = e
            time.sleep(0.2)
    raise last


def test_lease_cluster_status(cluster):
    leader, epoch = cluster.leader()
    status, info = leader.http("/admin/cluster")
    assert status == 200 and info["mode"] == "postgres"
    assert info["node_id"] == info["leader_node_id"] == f"n{cluster.nodes.index(leader)}"
    assert info["leader_epoch"] == epoch


def test_three_replicas_proxy_publish_and_consume(cluster):
    leader, epoch = cluster.leader()
    a, b = cluster.followers(leader)
    pub = connect_retry(a)  # proxied to the leader
    ch = pub.channel()
    setup_direct(ch, queue="q.cluster", backend="postgres")
    ch.confirm_delivery()
    for v in range(5):
        publish(ch, "pedidos.log", "pedido.pago", f"v{v + 1}".encode(), agg="c1", expected=v)
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "pedido.pago", b"dup", agg="c1", expected=2)
    cons = connect_retry(b)
    cch = cons.channel()
    msgs = drain(cch, "q.cluster", 5)
    assert [x for _, _, x in msgs] == [b"v1", b"v2", b"v3", b"v4", b"v5"]
    assert all(p.headers["x-lock-epoch"] >> 32 == epoch for _, p, _ in msgs)
    # Auditable in SQL: events persisted once, with contiguous offsets/versions.
    rows = psql("SELECT string_agg(global_offset || ':' || version, ',' ORDER BY global_offset) "
                "FROM events WHERE exchange_name='pedidos.log'", cluster.db)
    assert rows == "1:1,2:2,3:3,4:4,5:5"
    status, m = a.http("/keda/queues/q.cluster")  # KEDA through a follower
    assert status == 200 and m["queue"] == "q.cluster"
    pub.close()
    cons.close()


def test_leader_kill_failover_preserves_state(cluster):
    leader, epoch = cluster.leader()
    survivor = cluster.followers(leader)[0]
    conn = connect_retry(survivor)
    ch = conn.channel()
    setup_direct(ch, queue="q.failover", backend="postgres")
    ch.confirm_delivery()
    for v in range(10):
        publish(ch, "pedidos.log", "pedido.pago", f"v{v + 1}".encode(), agg="f1", expected=v)
    ch.basic_qos(prefetch_count=1)
    got = []
    for method, props, body in ch.consume("q.failover", inactivity_timeout=0.2):
        if method is None:
            continue
        got.append(body)
        if len(got) <= 3:
            ch.basic_ack(method.delivery_tag)
        else:
            break  # v4 stays unacked when the leader dies
    assert got == [b"v1", b"v2", b"v3", b"v4"]
    time.sleep(0.3)

    leader.kill(signal.SIGKILL)
    t0 = time.time()
    new_leader, new_epoch = cluster.leader(timeout=15, exclude=(leader,))
    failover_s = time.time() - t0
    assert new_epoch > epoch
    assert failover_s < 10, failover_s

    conn = connect_retry(survivor)
    ch = conn.channel()
    ch.confirm_delivery()
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "pedido.pago", b"stale", agg="f1", expected=5)
    publish(ch, "pedidos.log", "pedido.pago", b"v11", agg="f1", expected=10)
    msgs = drain(ch, "q.failover", 8)
    assert [x for _, _, x in msgs] == [f"v{i}".encode() for i in range(4, 12)]
    assert all(p.headers["x-lock-epoch"] >> 32 == new_epoch for _, p, _ in msgs)
    conn.close()

    # The killed node rejoins as a follower and proxies to the new leader.
    leader.start()
    again = connect_retry(leader)
    again.channel().queue_declare("q.failover", passive=True)
    again.close()
    assert cluster.leader()[0] is new_leader


def test_sigstop_leader_is_fenced_and_self_fences(cluster):
    leader, epoch = cluster.leader()
    other = cluster.followers(leader)[0]
    conn = connect_retry(other)
    ch = conn.channel()
    setup_direct(ch, queue="q.zombie", backend="postgres")
    ch.confirm_delivery()
    publish(ch, "pedidos.log", "pedido.pago", b"v1", agg="z", expected=0)
    conn.close()

    os.kill(leader.proc.pid, signal.SIGSTOP)  # pause longer than the lease TTL
    try:
        new_leader, new_epoch = cluster.leader(timeout=15, exclude=(leader,))
        assert new_epoch > epoch
        conn = connect_retry(new_leader)
        ch = conn.channel()
        ch.confirm_delivery()
        publish(ch, "pedidos.log", "pedido.pago", b"v2", agg="z", expected=1)
        conn.close()
    finally:
        os.kill(leader.proc.pid, signal.SIGCONT)
    # The zombie notices its lease is gone and abdicates (fail-stop, exit 75).
    assert leader.proc.wait(timeout=10) == 75
    rows = psql("SELECT string_agg(global_offset || ':' || version, ',' ORDER BY global_offset) "
                "FROM events WHERE exchange_name='pedidos.log'", cluster.db)
    assert rows == "1:1,2:2", "no zombie writes, no offset gaps"


def test_keda_returns_503_during_handover(cluster):
    leader, _ = cluster.leader()
    follower = cluster.followers(leader)[0]
    conn = connect_retry(follower)
    conn.channel().queue_declare("q.keda.ha", durable=True)
    conn.close()
    assert follower.http("/keda/queues/q.keda.ha")[0] == 200
    os.kill(leader.proc.pid, signal.SIGSTOP)
    try:
        saw_503 = False
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                status, _ = follower.http("/keda/queues/q.keda.ha")
            except Exception:
                status = None
            if status == 503:
                saw_503 = True
            if saw_503 and status == 200:
                break
            assert status != 0
            time.sleep(0.05)
        assert saw_503, "KEDA must see 503 (never 0) while there is no leader"
        assert status == 200, "a new leader must serve metrics again"
    finally:
        os.kill(leader.proc.pid, signal.SIGCONT)


def test_concurrent_publishers_through_all_nodes_no_offset_gaps(cluster):
    cluster.leader()
    conn = connect_retry(cluster.nodes[0])
    ch = conn.channel()
    ch.exchange_declare("ha.log", "fanout", durable=True, arguments={"x-storage-backend": "postgres"})
    conn.close()
    errors = []

    def producer(node, agg):
        try:
            c = connect_retry(node)
            pch = c.channel()
            pch.confirm_delivery()
            for v in range(40):
                publish(pch, "ha.log", "", b"x", agg=agg, expected=v)
            c.close()
        except Exception as e:  # pragma: no cover - reported below
            errors.append(e)

    threads = [threading.Thread(target=producer, args=(n, f"p{i}")) for i, n in enumerate(cluster.nodes)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    assert not errors, errors
    offsets = psql("SELECT string_agg(global_offset::text, ',' ORDER BY global_offset) FROM events "
                   "WHERE exchange_name='ha.log'", cluster.db)
    assert offsets == ",".join(str(i) for i in range(1, 121))
    # Replay through a follower sees the full, gap-free history.
    leader, _ = cluster.leader()
    c = connect_retry(cluster.followers(leader)[0])
    rch = c.channel()
    rch.queue_declare("q.ha.replay", durable=True)
    rch.queue_bind("q.ha.replay", "ha.log", "", arguments={"x-replay-from": 0})
    rch.basic_qos(prefetch_count=100)
    msgs = drain(rch, "q.ha.replay", 120, timeout=20)
    assert sorted(p.headers["x-global-offset"] for _, p, _ in msgs) == list(range(1, 121))
    c.close()
