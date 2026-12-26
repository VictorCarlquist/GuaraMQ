"""Retention (`x-retention-ms` / `x-retention-bytes`): safe mode never
deletes what a queue still needs; forced mode deletes and queues drop the
pointers; size limits; Raft replicas truncate at the same point."""

import time
import urllib.parse

import pytest

from test_pika import drain, publish

FAST = ("--retention-interval-ms", "300")


def q(s):
    return urllib.parse.quote(s, safe="")


def log_view(b, x, **params):
    query = "&".join(f"{k}={v}" for k, v in {"from": 1, "limit": 1, **params}.items())
    status, body = b.http(f"/admin/exchanges/{q(x)}/events?{query}")
    assert status == 200, body
    return body


def wait_start(b, x, cond, timeout=15):
    deadline = time.time() + timeout
    v = log_view(b, x)
    while time.time() < deadline:
        v = log_view(b, x)
        if cond(v["log_start"]):
            return v
        time.sleep(0.3)
    raise AssertionError(f"log_start stuck at {v['log_start']}")


def setup(b, x, args, queue="q"):
    c = b.connect()
    ch = c.channel()
    ch.exchange_declare(x, "direct", durable=True, arguments={"x-segment-max-bytes": 4096, **args})
    ch.queue_declare(queue, durable=True)
    ch.queue_bind(queue, x, "k")
    ch.confirm_delivery()
    return c, ch


def fill(ch, x, n, prefix="e"):
    for i in range(n):
        publish(ch, x, "k", f"{prefix}{i}".encode() + b"." * 150, agg=f"{prefix}{i}", expected=0)


def test_safe_retention_stops_at_the_oldest_pending_pointer(make_broker):
    b = make_broker(*FAST)
    c, ch = setup(b, "ret.safe", {"x-retention-ms": 1500})
    fill(ch, "ret.safe", 120)
    # Consume and ack the first 60 events only.
    got = drain(ch, "q", 60, timeout=10)
    assert len(got) == 60
    head = log_view(b, "ret.safe")["head"]
    time.sleep(2.0)  # every event is now older than the retention
    v = wait_start(b, "ret.safe", lambda s: s > 1)
    oldest_pending = 61
    assert 1 < v["log_start"] <= oldest_pending, v
    assert v["events"][0]["offset"] == v["log_start"]
    status, page = b.http("/admin/queues/q/pending?limit=500")
    assert page["total"] == 60 and min(e["offset"] for e in page["entries"]) == oldest_pending
    # Everything pending is still deliverable.
    rest = drain(ch, "q", 60, timeout=10)
    assert len(rest) == 60
    # Nothing pending any more: retention goes all the way (newest event kept).
    v = wait_start(b, "ret.safe", lambda s: s > oldest_pending)
    assert v["log_start"] <= head and log_view(b, "ret.safe")["head"] == head
    c.close()


def test_forced_retention_deletes_and_queues_drop_the_pointers(make_broker):
    b = make_broker(*FAST)
    c, ch = setup(b, "ret.force", {"x-retention-ms": 1000, "x-retention-force": True})
    fill(ch, "ret.force", 100, "old")
    time.sleep(1.5)
    fill(ch, "ret.force", 5, "new")
    v = wait_start(b, "ret.force", lambda s: s > 50)
    status, page = b.http("/admin/queues/q/pending?limit=500")
    assert all(e["offset"] >= v["log_start"] for e in page["entries"])
    got = drain(ch, "q", 200, timeout=6)
    bodies = [m[2].split(b".")[0].decode() for m in got]
    assert bodies[-5:] == [f"new{i}" for i in range(5)], "recent events survive and are delivered"
    assert len(got) < 105, "deleted events are skipped, not redelivered"
    assert "forced retention: pointers to deleted events dropped" in b.log()
    c.close()


def test_size_retention_bounds_the_log(make_broker):
    b = make_broker(*FAST)
    c, ch = setup(b, "ret.size", {"x-retention-bytes": 12_000})
    fill(ch, "ret.size", 300)
    drain(ch, "q", 300, timeout=15)
    v = wait_start(b, "ret.size", lambda s: s > 100)
    status, ov = b.http("/admin/overview")
    head = log_view(b, "ret.size")["head"]
    assert head == 300 and v["log_start"] > 100
    c.close()


def test_retention_can_be_turned_on_at_runtime(make_broker):
    b = make_broker(*FAST)
    c, ch = setup(b, "ret.rt", {})
    fill(ch, "ret.rt", 80)
    drain(ch, "q", 80, timeout=10)
    time.sleep(1.0)
    assert log_view(b, "ret.rt")["log_start"] == 1, "no policy, nothing deleted"
    status, body = b.http("/admin/exchanges/ret.rt/config", method="PATCH", body={"x-retention-ms": 500})
    assert status == 200, body
    wait_start(b, "ret.rt", lambda s: s > 1)
    c.close()


def test_safe_retention_waits_for_a_replay_in_progress(make_broker):
    """The replay reads ~1 MB/s, much slower than retention could delete."""
    b = make_broker(*FAST, "--replay-io-limit-mbps", "1")
    n = 4000
    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    ch.exchange_declare("ret.replay", "direct", durable=True, arguments={"x-segment-max-bytes": 16384})
    burst = b.connect().channel()  # no confirms: fast, and pages of many batches
    for i in range(n):
        publish(burst, "ret.replay", "k", b"%06d" % i + b"." * 1000, agg=f"a{i % 50}")
        if i % 20 == 19:
            burst.connection.process_data_events(0)
    deadline = time.time() + 30
    while log_view(b, "ret.replay")["head"] < n and time.time() < deadline:
        burst.connection.process_data_events(0.1)
    ch.queue_declare("q", durable=True)
    ch.queue_bind("q", "ret.replay", "k", arguments={"x-replay-from": 1})
    status, body = b.http("/admin/exchanges/ret.replay/config", method="PATCH", body={"x-retention-ms": 500})
    assert status == 200, body
    got = [int(m[2][:6]) for m in drain(ch, "q", n, timeout=40)]
    assert sorted(got) == list(range(n))
    assert all(got_a == sorted(got_a) for got_a in ([i for i in got if i % 50 == a] for a in range(50)))
    wait_start(b, "ret.replay", lambda s: s > n // 2)  # nothing holds the log any more
    c.close()


def returned_deliveries(b, x, queue, give_back):
    """Two events are with a consumer when forced retention deletes them, and
    come back: their aggregates go on with newer events, right away."""
    from test_raft import connect_retry
    ch = connect_retry(b).channel()
    ch.confirm_delivery()
    ch.exchange_declare(x, "direct", durable=True, arguments={
        "x-segment-max-bytes": 4096, "x-retention-ms": 4000, "x-retention-force": True})
    ch.queue_declare(queue, durable=True)
    ch.queue_bind(queue, x, "k")
    for i in range(100):
        publish(ch, x, "k", b"%06d" % i + b"." * 150, agg=f"a{i % 5}")
    ch.basic_qos(prefetch_count=2)
    held = []
    for m, _, _ in ch.consume(queue, inactivity_timeout=10):
        assert m, "nothing delivered"
        held.append(m.delivery_tag)
        if len(held) == 2:
            break
    wait_start(b, x, lambda s: s > 50, timeout=20)
    time.sleep(0.5)  # the queue is told right after the cut
    if give_back == "disconnect":
        ch.connection.close()
    else:
        for tag in held:
            ch.basic_nack(tag, requeue=give_back == "requeue")
        ch.connection.process_data_events(0.2)
        ch.connection.close()
    ch = connect_retry(b).channel()
    ch.confirm_delivery()
    for i in range(100, 110):
        publish(ch, x, "k", b"%06d" % i + b"." * 150, agg=f"a{i % 5}")
    begin, got = time.time(), []
    for m, _, body in ch.consume(queue, inactivity_timeout=0.2):
        if m:
            got.append(int(body[:6]))
            ch.basic_ack(m.delivery_tag)
        if set(range(100, 110)) <= set(got) or time.time() - begin > 20:
            break
    took = time.time() - begin
    ch.connection.close()
    assert [i for i in got if i >= 100 and i % 5 < 2] and set(range(100, 110)) <= set(got), got
    assert not {0, 1} & set(got), "deleted events are not delivered again"
    assert took < 2.5, f"the queue waited for deleted events ({took:.1f} s)"
    status, i = b.http(f"/admin/queues/{q(queue)}/inspect")
    assert (i["dlq_count"], i["pending"]) == (0, 0), i


@pytest.mark.parametrize("give_back", ["disconnect", "requeue", "reject"])
def test_forced_retention_drops_returned_deliveries(make_broker, give_back):
    returned_deliveries(make_broker(*FAST), "ret.back", "q", give_back)


def test_forced_retention_drops_returned_deliveries_multi_raft():
    from test_multi_raft import MultiCluster
    c = MultiCluster(3, extra=FAST)
    try:
        leader = c.leaders()[1]
        tag = c.tag_for(leader, 1)
        returned_deliveries(leader, f"{{{tag}}}.back", f"{{{tag}}}.q", "disconnect")
    finally:
        c.close()


def test_raft_replicas_truncate_at_the_same_point():
    from test_multi_raft import MultiCluster
    from test_raft import connect_retry
    c = MultiCluster(3, extra=FAST)
    try:
        leaders = c.leaders()
        g = 0
        entry = leaders[g]
        tag = c.tag_for(entry, g)
        x = f"{{{tag}}}.ret"
        conn = connect_retry(entry)
        ch = conn.channel()
        ch.exchange_declare(x, "direct", durable=True, arguments={"x-segment-max-bytes": 4096, "x-retention-ms": 1000})
        ch.queue_declare(f"{{{tag}}}.q", durable=True)
        ch.queue_bind(f"{{{tag}}}.q", x, "k")
        ch.confirm_delivery()
        fill(ch, x, 80)
        drain(ch, f"{{{tag}}}.q", 80, timeout=15)
        conn.close()
        time.sleep(1.5)
        starts = {}
        deadline = time.time() + 20
        while time.time() < deadline:
            starts = {n.raft_id: log_view(n, x)["log_start"] for n in c.nodes}
            if len(set(starts.values())) == 1 and next(iter(starts.values())) > 1:
                break
            time.sleep(0.5)
        assert len(set(starts.values())) == 1 and next(iter(starts.values())) > 1, starts
    finally:
        c.close()
