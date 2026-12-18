"""KEDA External Scaler (gRPC) tests, including push-based scale-from-zero
through `StreamIsActive` and the behaviour through a cluster follower, in
single-group Raft (followers and leader failover) and in Multi-Raft (every
node, queues of every group, leadership moving under an open stream)."""

import os
import queue
import signal
import subprocess
import sys
import tempfile
import threading
import time

import grpc
import pytest

from test_pika import drain, publish, setup_direct

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_STUBS = tempfile.mkdtemp(prefix="keda-stubs-")
subprocess.run(
    [sys.executable, "-m", "grpc_tools.protoc", f"-I{ROOT}/proto", f"--python_out={_STUBS}",
     f"--grpc_python_out={_STUBS}", "externalscaler.proto"],
    check=True,
)
sys.path.insert(0, _STUBS)
import externalscaler_pb2 as pb  # noqa: E402
import externalscaler_pb2_grpc as pbg  # noqa: E402


def ref(q, target="5"):
    return pb.ScaledObjectRef(name="faturamento", namespace="default",
                              scalerMetadata={"queue": q, "targetValue": target})


def stub(node):
    ch = grpc.insecure_channel(f"127.0.0.1:{node.grpc_port}")
    grpc.channel_ready_future(ch).result(timeout=5)
    return pbg.ExternalScalerStub(ch)


def test_external_scaler_unary_and_push(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch, queue="q.grpc")
    ch.confirm_delivery()
    s = stub(broker)
    assert s.IsActive(ref("q.grpc")).result is False
    spec = s.GetMetricSpec(ref("q.grpc", "7"))
    assert spec.metricSpecs[0].targetSize == 7
    with pytest.raises(grpc.RpcError) as e:
        s.IsActive(ref("nope"))
    assert e.value.code() == grpc.StatusCode.NOT_FOUND

    # StreamIsActive: first message reflects the idle queue; the push for the
    # first event must arrive well before KEDA's polling interval.
    events = queue.Queue()
    stream = s.StreamIsActive(ref("q.grpc"))
    threading.Thread(target=lambda: [events.put((time.time(), r.result)) for r in stream], daemon=True).start()
    assert events.get(timeout=5)[1] is False
    t0 = time.time()
    publish(ch, "pedidos.log", "pedido.pago", b"x", agg="a1")
    ts, active = events.get(timeout=5)
    assert active is True
    assert ts - t0 < 0.5, f"push took {ts - t0:.3f}s"
    for i in range(4):
        publish(ch, "pedidos.log", "pedido.pago", b"x", agg=f"a{i + 2}")
    time.sleep(0.3)
    m = s.GetMetrics(pb.GetMetricsRequest(scaledObjectRef=ref("q.grpc"), metricName="active_aggregates-q.grpc"))
    assert m.metricValues[0].metricValue == 5
    stream.cancel()
    conn.close()


def test_external_scaler_through_cluster_follower():
    from test_cluster_pg import Cluster, connect_retry, pg_available
    if not pg_available():
        pytest.skip("PostgreSQL container not available")
    c = Cluster(3)
    try:
        leader, _ = c.leader()
        follower = c.followers(leader)[0]
        conn = connect_retry(follower)
        ch = conn.channel()
        setup_direct(ch, queue="q.grpc.ha", backend="postgres")
        ch.confirm_delivery()
        publish(ch, "pedidos.log", "pedido.pago", b"x", agg="h1")
        time.sleep(0.3)
        assert stub(follower).IsActive(ref("q.grpc.ha")).result is True
        conn.close()
    finally:
        c.close()


def watch(s, q):
    """Background StreamIsActive: a queue of (time, result)."""
    events = queue.Queue()
    stream = s.StreamIsActive(ref(q))

    def pump():
        try:
            for r in stream:
                events.put((time.time(), r.result))
        except grpc.RpcError:
            pass

    threading.Thread(target=pump, daemon=True).start()
    return stream, events


def scaled(node, q):
    """(IsActive, GetMetrics, /keda, /api/queues) of `q` as seen from `node`."""
    s = stub(node)
    m = s.GetMetrics(pb.GetMetricsRequest(scaledObjectRef=ref(q), metricName=f"active_aggregates-{q}"))
    _, keda = node.http(f"/keda/queues/{q}")
    _, rmq = node.http(f"/api/queues/%2F/{q}")
    return s.IsActive(ref(q)).result, m.metricValues[0].metricValue, keda["active_aggregates"], rmq["messages_ready"]


def test_external_scaler_in_raft_through_followers_and_failover():
    from test_raft import RaftCluster, setup
    c = RaftCluster(3)
    try:
        leader, _ = c.leader()
        f1, f2 = c.followers(leader)
        conn, ch = setup(f1, queue="q.keda.raft")
        stream, events = watch(stub(f2), "q.keda.raft")
        assert events.get(timeout=5)[1] is False
        t0 = time.time()
        publish(ch, "pedidos.log", "pedido.pago", b"x", agg="a0")
        ts, active = events.get(timeout=5)
        assert active is True and ts - t0 < 0.5, f"push through a follower took {ts - t0:.3f}s"
        for i in range(1, 5):
            publish(ch, "pedidos.log", "pedido.pago", b"x", agg=f"a{i}")
        conn.close()
        time.sleep(0.3)
        for n in c.nodes:
            assert scaled(n, "q.keda.raft") == (True, 5, 5, 5), n.raft_id
        stream.cancel()

        # The queue state is replicated: the new leader reports the same.
        leader.kill()
        c.leader(exclude=(leader,))
        for n in (f1, f2):
            deadline = time.time() + 10
            while True:
                try:
                    assert scaled(n, "q.keda.raft") == (True, 5, 5, 5), n.raft_id
                    break
                except (grpc.RpcError, AssertionError, OSError):
                    if time.time() > deadline:
                        raise
                    time.sleep(0.3)
    finally:
        c.close()


def test_external_scaler_in_multi_raft_on_every_node():
    from test_multi_raft import MultiCluster, declare_group
    from test_raft import connect_retry
    c = MultiCluster(3, groups=3)
    try:
        leaders = c.leaders()
        entry = c.nodes[0]
        tags = {g: c.tag_for(entry, g) for g in range(3)}
        conn = connect_retry(entry)
        ch = conn.channel()
        ch.confirm_delivery()
        for g, t in tags.items():
            declare_group(ch, t)
            for i in range(g + 1):
                publish(ch, f"{{{t}}}.log", "k", b"x", agg=f"a{i}")
        time.sleep(0.3)
        for g, t in tags.items():
            for n in c.nodes:
                assert scaled(n, f"{{{t}}}.q") == (True, g + 1, g + 1, g + 1), (g, n.raft_id)
        with pytest.raises(grpc.RpcError) as e:
            stub(entry).IsActive(ref("{t0}.nope"))
        assert e.value.code() == grpc.StatusCode.NOT_FOUND
        assert entry.http("/keda/queues/{t0}.nope")[0] == 404
        assert entry.http("/api/queues/%2F/{t0}.nope")[0] == 404

        # Push from a node that does not lead the queue's group (polled),
        # then from the same stream once that node leads it (notified).
        g, t = 0, tags[0]
        q = f"{{{t}}}.q"
        here = next(n for n in c.nodes if n is not leaders[g])
        stream, events = watch(stub(here), q)
        assert events.get(timeout=5)[1] is True
        drain(ch, q, 1)
        ts, active = events.get(timeout=5)
        assert active is False
        t0 = time.time()
        publish(ch, f"{{{t}}}.log", "k", b"x", agg="b0")
        ts, active = events.get(timeout=5)
        assert active is True and ts - t0 < 1.0, f"push from a non-leader took {ts - t0:.3f}s"

        status, body = leaders[g].http(f"/admin/groups/{g}/transfer-leader/{here.raft_id}", method="POST", body={})
        assert status == 200, body
        deadline = time.time() + 10
        while c.leaders()[g] is not here:
            assert time.time() < deadline, "leadership did not move"
            time.sleep(0.2)
        drain(connect_retry(here).channel(), q, 1)
        assert events.get(timeout=5)[1] is False
        t0 = time.time()
        publish(ch, f"{{{t}}}.log", "k", b"x", agg="b1")
        ts, active = events.get(timeout=5)
        assert active is True and ts - t0 < 0.5, f"push from the new leader took {ts - t0:.3f}s"
        stream.cancel()
        conn.close()
    finally:
        c.close()
