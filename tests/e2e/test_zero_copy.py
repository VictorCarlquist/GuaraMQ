"""Zero-copy payloads (#67): bodies travel as shared buffers from the socket
to the log to the consumer. These tests check that every byte survives,
whatever path a body takes: one frame or many, the batch cache or the disk,
compressed or not, live delivery or replay, before and after a crash.
"""

import hashlib
import os
import signal

import pika
import pytest

SIZES = [0, 1, 7, 1000, 8184, 8185, 70_000, 300_000]  # 8184 = one 8 KiB frame


def bodies():
    out = []
    for i, n in enumerate(SIZES):
        out.append(os.urandom(n))
        out.append(bytes([i]) * n)  # compressible
    return out


def publish_all(b, exchange, payloads, frame_max=None, ex_args=None):
    params = b.params(frame_max=frame_max) if frame_max else b.params()
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.exchange_declare(exchange, "direct", durable=True,
                        arguments={"x-require-aggregate-id": False, **(ex_args or {})})
    ch.queue_declare(exchange + ".q", durable=True)
    ch.queue_bind(exchange + ".q", exchange, "k")
    ch.confirm_delivery()
    for i, p in enumerate(payloads):
        ch.basic_publish(exchange, "k", p, properties=pika.BasicProperties(message_id=str(i)))
    conn.close()


def consume(b, queue, n, frame_max=None):
    params = b.params(frame_max=frame_max) if frame_max else b.params()
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    got = {}
    for method, props, body in ch.consume(queue, inactivity_timeout=10):
        assert method is not None, f"only {len(got)} of {n} arrived"
        got[int(props.message_id)] = hashlib.sha256(body).hexdigest()
        ch.basic_ack(method.delivery_tag)
        if len(got) == n:
            break
    conn.close()
    return got


def digests(payloads):
    return {i: hashlib.sha256(p).hexdigest() for i, p in enumerate(payloads)}


def replay(b, exchange, queue, n):
    conn = b.connect()
    ch = conn.channel()
    ch.queue_declare(queue, durable=True)
    ch.queue_bind(queue, exchange, "k", arguments={"x-replay-from": 1})
    conn.close()
    return consume(b, queue, n)


@pytest.mark.parametrize("frame_max", [None, 8192])
@pytest.mark.parametrize("ex_args", [{}, {"x-compression-codec": "lz4", "x-compression-min-batch-bytes": 64}],
                         ids=["raw", "lz4"])
def test_every_byte_survives_live_delivery_and_replay(make_broker, frame_max, ex_args):
    b = make_broker()
    payloads = bodies()
    publish_all(b, "zc.log", payloads, frame_max=frame_max, ex_args=ex_args)
    want = digests(payloads)
    assert consume(b, "zc.log.q", len(payloads), frame_max=frame_max) == want
    assert replay(b, "zc.log", "zc.replay", len(payloads)) == want


@pytest.mark.parametrize("cache", ["67108864", "0"], ids=["cache", "no-cache"])
def test_payloads_after_kill9_come_back_from_disk_intact(make_broker, cache):
    b = make_broker("--batch-cache-bytes", cache)
    payloads = bodies()
    publish_all(b, "zc.crash", payloads, frame_max=8192)
    b.kill(signal.SIGKILL)
    b.start()  # the batch cache starts empty: every read hits the log files
    want = digests(payloads)
    assert consume(b, "zc.crash.q", len(payloads)) == want
    assert replay(b, "zc.crash", "zc.crash.replay", len(payloads)) == want
    status, text = b.http("/metrics")
    assert status == 200
    metrics = dict(line.rsplit(" ", 1) for line in text.splitlines() if line.startswith("broker_batch_cache_"))
    if cache == "0":
        assert float(metrics["broker_batch_cache_bytes"]) == 0
        assert float(metrics["broker_batch_cache_hits_total"]) == 0
    else:
        assert float(metrics["broker_batch_cache_hits_total"]) > 0


OLD = os.environ.get("GUARAMQ_OLD_BIN")


@pytest.mark.skipif(not OLD, reason="set GUARAMQ_OLD_BIN to a previous release's binary")
def test_logs_written_by_the_previous_version_read_unchanged(tmp_path):
    """No format change: a data directory written by the previous release
    (raw and LZ4 batches) is read byte for byte by this one."""
    from conftest import BrokerProcess

    old = BrokerProcess(str(tmp_path), binary=OLD).start()
    payloads = bodies()
    publish_all(old, "zc.old", payloads, frame_max=8192)
    publish_all(old, "zc.old.lz4", payloads, ex_args={"x-compression-codec": "lz4", "x-compression-min-batch-bytes": 64})
    old.kill(signal.SIGTERM)

    new = BrokerProcess(str(tmp_path)).start()
    try:
        want = digests(payloads)
        for ex in ("zc.old", "zc.old.lz4"):
            assert consume(new, ex + ".q", len(payloads)) == want, ex
            assert replay(new, ex, ex + ".replay", len(payloads)) == want, ex
    finally:
        new.kill()
