"""Phase 3 tiered storage on S3 (MinIO): closed segments are uploaded,
verified (size + CRC32) and only then removed locally; reads fetch them back
transparently without restoring them as local files (#49); S3 outages never
cause local deletion (section 11.1 stage 2)."""

import glob
import os
import socket
import threading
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


def fill(b, n=200, cold="zstd"):
    conn = b.connect()
    ch = conn.channel()
    arguments = {"x-segment-max-bytes": 8192}
    if cold:
        arguments["x-cold-compression-codec"] = cold
    ch.exchange_declare("tier.log", "fanout", durable=True, arguments=arguments)
    ch.confirm_delivery()
    payload = b'{"evento":"PedidoPago","valor":150.00}' * 8
    for v in range(n):
        publish(ch, "tier.log", "", payload, agg="t", expected=v)
    conn.close()
    return payload


def still_local(b):
    """Tiered segments whose local .log is still there. The marker is written
    and synced before the local copy is deleted (crash safety), so a segment
    has both for a moment; on slow disks a test can see that window."""
    return [m for m in segs(b, "s3") if os.path.exists(m[:-3] + ".log")]


def wait_tiered(b, at_least=3):
    # Decide and assert on the same sample: tiering keeps running after
    # `at_least` markers exist, so a fresh look could catch the next segment
    # in its marker-written/.log-not-yet-removed window.
    deadline = time.time() + 20
    while True:
        markers, local = segs(b, "s3"), still_local(b)
        if (len(markers) >= at_least and not local) or time.time() > deadline:
            break
        time.sleep(0.2)
    assert len(markers) >= at_least, "old closed segments must be tiered"
    assert not local, "local copy removed only after verified upload"
    return markers


def metrics(b):
    _, text = b.http("/metrics")
    return {
        name: int(value)
        for name, value in (line.split() for line in text.splitlines() if line.startswith("broker_tiering_"))
    }


def downloads_on_disk(b):
    """Bytes of the broker's S3 downloads: unlinked temporary files it still
    holds open (the cold cache), seen through /proc."""
    fd_dir = f"/proc/{b.proc.pid}/fd"
    total = 0
    for fd in os.listdir(fd_dir):
        path = os.path.join(fd_dir, fd)
        try:
            if ".log.download." in os.readlink(path):
                total += os.stat(path).st_size
        except OSError:
            pass  # closed meanwhile
    return total


def test_segments_tiered_and_read_back_on_replay(make_broker):
    b = make_broker(*args())
    payload = fill(b)
    tiered = set(wait_tiered(b))
    # Replay reads tiered segments transparently (downloads from S3).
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
    # Only segments tiered before the reads: the restart may be tiering a newer
    # one right now (see still_local).
    restored = [m for m in still_local(b) if m in tiered]
    assert not restored, "reads never restore tiered segments as local files"


@pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="needs /proc")
def test_replay_of_tiered_history_keeps_disk_bounded(make_broker):
    # One 8 KiB segment fits in the cache: a replay of the whole history must
    # never hold much more than that on disk, nor write local segment files.
    cache = 8192
    b = make_broker(*args(), "--tiering-cache-bytes", str(cache))
    payload = fill(b, n=300, cold=None)
    markers = wait_tiered(b, at_least=8)

    peak, local, done = [0], [], threading.Event()
    tiered = set(markers)

    def sample():
        while not done.is_set():
            peak[0] = max(peak[0], downloads_on_disk(b))
            # Only segments tiered before the replay: newer ones are being
            # tiered meanwhile and briefly have both files (see still_local).
            local.extend(m for m in still_local(b) if m in tiered)
            time.sleep(0.005)

    sampler = threading.Thread(target=sample)
    sampler.start()
    try:
        conn = b.connect()
        ch = conn.channel()
        ch.queue_declare("q.replay", durable=True)
        ch.queue_bind("q.replay", "tier.log", "", arguments={"x-replay-from": 0})
        ch.basic_qos(prefetch_count=50)
        msgs = drain(ch, "q.replay", 300, timeout=30)
        conn.close()
    finally:
        done.set()
        sampler.join()

    assert [p.headers["x-event-version"] for _, p, _ in msgs] == list(range(1, 301))
    assert all(body == payload for _, _, body in msgs)
    assert not local, f"tiered segments restored as local files: {sorted(set(local))}"
    m = metrics(b)
    assert m["broker_tiering_downloads_total"] >= len(markers) - 1
    assert m["broker_tiering_cache_capacity_bytes"] == cache
    assert m["broker_tiering_cache_segments"] <= 1
    # The cached segment, plus the ones readers are going through right now.
    assert 0 < peak[0] <= cache + 2 * 8192, peak[0]


def test_aggregate_reads_of_tiered_history_use_range_requests(make_broker):
    b = make_broker(*args())
    fill(b, cold=None)
    wait_tiered(b)
    before = metrics(b)
    for v in (1, 40, 80, 120):
        status, r = b.http(f"/admin/exchanges/tier.log/aggregates/t?from_version={v}&limit=2")
        assert status == 200 and [e["version"] for e in r["events"]] == [v, v + 1]
    m = metrics(b)
    assert m["broker_tiering_range_reads_total"] > before["broker_tiering_range_reads_total"]
    assert m["broker_tiering_downloads_total"] == before["broker_tiering_downloads_total"], \
        "a few point reads fetch their batches, not whole segments"
    assert not still_local(b)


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
