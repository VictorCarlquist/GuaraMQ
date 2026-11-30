"""KEDA External Scaler (gRPC) tests, including push-based scale-from-zero
through `StreamIsActive` and the behaviour through a cluster follower."""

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

from test_pika import publish, setup_direct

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
