"""Phase 3 tiered storage on S3 (MinIO): closed segments are uploaded,
verified (size + CRC32) and only then removed locally; reads hydrate them
transparently; S3 outages never cause local deletion (section 11.1 stage 2)."""

import glob
import os
import socket
import time
import uuid

import pytest

from test_pika import drain, publish

S3 = os.environ.get("GUARAMQ_TEST_S3", "http://127.0.0.1:59000")


def s3_available():
    host, port = S3.removeprefix("http://").split(":")
    try:
        socket.create_connection((host, int(port)), timeout=1).close()
        return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(not s3_available(), reason="MinIO not available")


def args(endpoint=S3, bucket=None):
    return [
        "--s3-endpoint", endpoint, "--s3-bucket", bucket or f"gmq-{uuid.uuid4().hex[:8]}",
        "--s3-access-key", "guaramq", "--s3-secret-key", "guaramq123",
        "--tiering-keep-local-segments", "1", "--cold-compaction-interval-ms", "200",
    ]


def segs(b, ext):
    return sorted(glob.glob(os.path.join(b.data_dir, "exchanges", "tier.log", "segments", f"*.{ext}")))


def fill(b, n=200):
    conn = b.connect()
    ch = conn.channel()
    ch.exchange_declare("tier.log", "fanout", durable=True,
                        arguments={"x-segment-max-bytes": 8192, "x-cold-compression-codec": "zstd"})
    ch.confirm_delivery()
    payload = b'{"evento":"PedidoPago","valor":150.00}' * 8
    for v in range(n):
        publish(ch, "tier.log", "", payload, agg="t", expected=v)
    conn.close()
    return payload


def test_segments_tiered_and_hydrated_on_replay(make_broker):
    b = make_broker(*args())
    payload = fill(b)
    deadline = time.time() + 20
    while time.time() < deadline and len(segs(b, "s3")) < 3:
        time.sleep(0.2)
    markers = segs(b, "s3")
    assert len(markers) >= 3, "old closed segments must be tiered"
    for m in markers:
        assert not os.path.exists(m[:-3] + ".log"), "local copy removed only after verified upload"
    # Replay reads tiered segments transparently (hydration from S3).
    conn = b.connect()
    ch = conn.channel()
    ch.queue_declare("q.tier", durable=True)
    ch.queue_bind("q.tier", "tier.log", "", arguments={"x-replay-from": 0})
    ch.basic_qos(prefetch_count=250)
    msgs = drain(ch, "q.tier", 200, timeout=30)
    assert [p.headers["x-event-version"] for _, p, _ in msgs] == list(range(1, 201))
    assert all(body == payload for _, _, body in msgs)
    conn.close()
    # Restart: boot recovery works with tiered segments.
    b.restart()
    conn = b.connect()
    ch = conn.channel()
    ch.confirm_delivery()
    publish(ch, "tier.log", "", b"after-restart", agg="t", expected=200)
    status, r = b.http("/admin/exchanges/tier.log/aggregates/t?from_version=1&limit=3")
    assert status == 200 and [e["version"] for e in r["events"]] == [1, 2, 3]
    conn.close()


def test_s3_outage_never_deletes_local_segments(make_broker):
    # Unreachable endpoint: uploads fail, every segment must stay local.
    b = make_broker(*args(endpoint="http://127.0.0.1:1"))
    fill(b)
    time.sleep(2)
    assert segs(b, "s3") == []
    assert len(segs(b, "log")) >= 4
    conn = b.connect()
    ch = conn.channel()
    ch.queue_declare("q.local", durable=True)
    ch.queue_bind("q.local", "tier.log", "", arguments={"x-replay-from": 0})
    ch.basic_qos(prefetch_count=250)
    assert len(drain(ch, "q.local", 200, timeout=30)) == 200
    conn.close()
