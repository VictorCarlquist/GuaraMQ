"""Retention (`x-retention-ms` / `x-retention-bytes`): safe mode never
deletes what a queue still needs; forced mode deletes and queues drop the
pointers; size limits; Raft replicas truncate at the same point."""

import os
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


def wait_start(b, x, cond, timeout=15, **params):
    deadline = time.time() + timeout
    v = log_view(b, x, **params)
    while time.time() < deadline:
        v = log_view(b, x, **params)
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
    # Nothing pending any more: retention goes all the way.
    v = wait_start(b, "ret.safe", lambda s: s == head + 1)
    assert v["head"] == head and v["events"] == []
    c.close()


def test_a_quiet_exchange_expires(make_broker):
    """The events do not fill a segment, and nothing is published after them:
    they expire anyway, except what a queue still needs."""
    b = make_broker(*FAST)
    x = "ret.quiet"
    c, ch = setup(b, x, {"x-segment-max-bytes": 64 << 20, "x-retention-ms": 1000})
    for v in range(10):
        publish(ch, x, "k", b"e%d" % v, agg="a", expected=v)
    assert len(drain(ch, "q", 9, timeout=10)) == 9
    time.sleep(2.5)
    assert log_view(b, x)["log_start"] <= 10, "event 10 is still pending"
    assert [m[2] for m in drain(ch, "q", 1, timeout=10)] == [b"e9"]
    v = wait_start(b, x, lambda s: s == 11)
    assert (v["head"], v["events"], v["next"]) == (10, [], None)
    status, newest = b.http(f"/admin/exchanges/{x}/events")
    assert (newest["events"], newest["next"]) == ([], None)
    c.close()
    # Offsets and versions go on from there, also after a restart.
    b.restart()
    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    assert log_view(b, x)["head"] == 10
    publish(ch, x, "k", b"later", agg="a", expected=10)
    (m, props, body), = drain(ch, "q", 1, timeout=10)
    assert (body, props.headers["x-event-version"], props.headers["x-global-offset"]) == (b"later", 11, 11)
    c.close()


def test_slow_traffic_expires_while_it_goes_on(make_broker):
    """Never quiet and never a full segment: what expired is still deleted,
    and nothing recent is."""
    b = make_broker(*FAST)
    x = "ret.slow"
    c, ch = setup(b, x, {"x-segment-max-bytes": 64 << 20, "x-retention-ms": 1500})
    ch.queue_unbind("q", x, "k")
    begin, at, oldest = time.time(), [], 0
    while time.time() - begin < 10:
        at.append(time.time())
        publish(ch, x, "k", b"e", agg=f"a{len(at)}")
        start = log_view(b, x)["log_start"]
        now = time.time()
        assert start == 1 or now - at[start - 2] > 1.4, "a recent event was deleted"
        oldest = max(oldest, now - at[start - 1] if start <= len(at) else 0)
        time.sleep(0.1)
    # At most twice the retention, plus a few passes.
    assert start > 1 and oldest < 5.0, (start, oldest)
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


def sizes(b, x):
    """[(first offset, bytes)] of the segments that hold events."""
    d = os.path.join(b.data_dir, "exchanges", x, "segments")
    logs = [(int(f[:-4]), os.path.getsize(os.path.join(d, f))) for f in os.listdir(d) if f.endswith(".log")]
    return sorted((base, n) for base, n in logs if n)


def wait_size(b, x, limit):
    """Waits until the log fits in `limit`, or is down to one segment, and
    stays the same for a few passes."""
    deadline, before = time.time() + 15, None
    while time.time() < deadline:
        try:
            now = sizes(b, x)
        except FileNotFoundError:  # deleted while it was being listed
            continue
        if now == before and (len(now) == 1 or sum(n for _, n in now) <= limit):
            return now
        before = now
        time.sleep(1.0)
    raise AssertionError(f"{x}: over {limit} bytes: {before}")


def test_size_retention_bounds_the_log(make_broker):
    b = make_broker(*FAST)
    c, ch = setup(b, "ret.size", {"x-retention-bytes": 12_000})
    fill(ch, "ret.size", 300)
    assert len(drain(ch, "q", 300, timeout=15)) == 300
    left = wait_size(b, "ret.size", 12_000)
    v = log_view(b, "ret.size")
    assert v["head"] == 300 and v["log_start"] == left[0][0] > 100
    # No more than needed: one more segment would not have fit.
    assert sum(n for _, n in left) > 12_000 - 2 * 4096, left
    c.close()


def test_size_retention_keeps_the_newest_segment(make_broker):
    """A limit smaller than a segment, on a quiet exchange: unlike an age
    limit, it never empties the log."""
    b = make_broker(*FAST)
    c, ch = setup(b, "ret.small", {"x-retention-bytes": 1})
    fill(ch, "ret.small", 100)
    assert len(drain(ch, "q", 100, timeout=15)) == 100
    (base, _), = wait_size(b, "ret.small", 1)
    v = log_view(b, "ret.small", limit=500)
    assert v["log_start"] == base and [e["offset"] for e in v["events"]] == list(range(base, 101)), v
    # The segment being written is not cut short either.
    ch.exchange_declare("ret.one", "direct", durable=True, arguments={"x-retention-bytes": 1})
    fill(ch, "ret.one", 30)
    time.sleep(2)
    assert len(log_view(b, "ret.one", limit=500)["events"]) == 30
    c.close()
    b.restart()
    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    assert log_view(b, "ret.small")["log_start"] == base
    publish(ch, "ret.small", "k", b"later", agg="e0", expected=1)
    (_, props, body), = drain(ch, "q", 1, timeout=10)
    assert (body, props.headers["x-global-offset"]) == (b"later", 101)
    c.close()


def test_safe_size_retention_keeps_what_a_queue_needs(make_broker):
    b = make_broker(*FAST)
    c, ch = setup(b, "ret.sizesafe", {"x-retention-bytes": 8000})
    fill(ch, "ret.sizesafe", 200)
    assert len(drain(ch, "q", 60, timeout=10)) == 60
    wait_start(b, "ret.sizesafe", lambda s: s > 1)
    time.sleep(1.5)
    assert 1 < log_view(b, "ret.sizesafe")["log_start"] <= 61, "over the limit, but event 61 is still pending"
    got = drain(ch, "q", 140, timeout=15)
    assert sorted(m[1].headers["x-global-offset"] for m in got) == list(range(61, 201))
    left = wait_size(b, "ret.sizesafe", 8000)
    assert log_view(b, "ret.sizesafe")["log_start"] == left[0][0] > 61
    c.close()


def test_forced_size_retention_drops_the_pointers(make_broker):
    b = make_broker(*FAST)
    c, ch = setup(b, "ret.sizeforce", {"x-retention-bytes": 8000, "x-retention-force": True})
    fill(ch, "ret.sizeforce", 200)
    start = wait_size(b, "ret.sizeforce", 8000)[0][0]
    assert start > 100 and log_view(b, "ret.sizeforce")["log_start"] == start
    status, page = b.http("/admin/queues/q/pending?limit=500")
    assert sorted(e["offset"] for e in page["entries"]) == list(range(start, 201))
    got = drain(ch, "q", 201 - start, timeout=10)
    assert sorted(m[1].headers["x-global-offset"] for m in got) == list(range(start, 201))
    status, i = b.http("/admin/queues")
    (i,) = [s for s in i if s["queue"] == "q"]
    assert (i["messages_ready"], i["in_flight"], i["dlq_pointers"]) == (0, 0, 0), i
    c.close()


@pytest.mark.parametrize("first", ["age", "size"])
def test_age_and_size_together(make_broker, first):
    """Whichever limit is reached first deletes."""
    b = make_broker(*FAST)
    x = f"ret.both.{first}"
    limits = {"age": {"x-retention-ms": 1000, "x-retention-bytes": 1 << 30},
              "size": {"x-retention-ms": 3_600_000, "x-retention-bytes": 8000}}[first]
    c, ch = setup(b, x, limits)
    fill(ch, x, 100)
    assert len(drain(ch, "q", 100, timeout=15)) == 100
    if first == "age":
        assert wait_start(b, x, lambda s: s == 101)["events"] == []
    else:
        left = wait_size(b, x, 8000)
        assert 1 < log_view(b, x)["log_start"] == left[0][0] < 100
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


@pytest.mark.parametrize("limit", [{"x-retention-ms": 1000}, {"x-retention-bytes": 8000},
                                   {"x-retention-bytes": 8000, "x-retention-force": True}],
                         ids=["age", "size", "size-forced"])
@pytest.mark.parametrize("groups", ["raft", "multi-raft"])
def test_raft_replicas_truncate_at_the_same_point(groups, limit):
    from test_multi_raft import MultiCluster
    from test_raft import RaftCluster, connect_retry
    multi, forced = groups == "multi-raft", "x-retention-force" in limit
    c = MultiCluster(3, extra=FAST) if multi else RaftCluster(3, extra=FAST)
    try:
        if multi:
            entry = c.leaders()[0]
            tag = f"{{{c.tag_for(entry, 0)}}}."
        else:
            entry, tag = c.leader()[0], ""
        x, queue = f"{tag}ret", f"{tag}q"
        conn = connect_retry(entry)
        ch = conn.channel()
        ch.exchange_declare(x, "direct", durable=True, arguments={"x-segment-max-bytes": 4096, **limit})
        ch.queue_declare(queue, durable=True)
        ch.queue_bind(queue, x, "k")
        ch.confirm_delivery()
        fill(ch, x, 80)
        if not forced:
            assert len(drain(ch, queue, 80, timeout=15)) == 80
        conn.close()
        starts, before = {}, None
        deadline = time.time() + 20
        while time.time() < deadline:
            starts = {n.raft_id: log_view(n, x)["log_start"] for n in c.nodes}
            if starts == before and len(set(starts.values())) == 1 and min(starts.values()) > 1:
                break
            before = starts
            time.sleep(1.0)
        start = min(starts.values())
        assert len(set(starts.values())) == 1 and start > 1, starts
        if "x-retention-ms" in limit:
            return
        assert start < 80, "a size limit never empties the log"
        # Another leader goes on from there: nothing comes back, nothing more is lost.
        entry.kill()
        entry = c.leaders(exclude=(entry,))[0] if multi else c.leader(exclude=(entry,))[0]
        conn = connect_retry(entry)
        ch = conn.channel()
        ch.confirm_delivery()
        assert log_view(entry, x)["log_start"] == start
        if forced:
            got = drain(ch, queue, 81 - start, timeout=15)
            assert sorted({m[1].headers["x-global-offset"] for m in got}) == list(range(start, 81))
        fill(ch, x, 80, "more")
        if not forced:
            assert len(drain(ch, queue, 80, timeout=15)) == 80
        wait_start(entry, x, lambda s: s > 80)
        conn.close()
    finally:
        c.close()


def test_multi_raft_configures_an_exchange_from_any_node():
    from test_multi_raft import MultiCluster
    from test_raft import connect_retry
    c = MultiCluster(3, extra=FAST)
    try:
        leaders = c.leaders()
        names = {}
        for g, leader in leaders.items():
            tag = c.tag_for(leader, g)
            x, queue = names[g] = f"{{{tag}}}.cfg", f"{{{tag}}}.q"
            conn = connect_retry(leader)
            ch = conn.channel()
            ch.confirm_delivery()
            ch.exchange_declare(x, "direct", durable=True, arguments={"x-partitions": 2} if g == 1 else {})
            ch.queue_declare(queue, durable=True)
            ch.queue_bind(queue, x, "k")
            fill(ch, x, 10)
            assert len(drain(ch, queue, 10, timeout=15)) == 10
            conn.close()
        for n in c.nodes:
            status, body = n.http("/admin/queues")
            assert status == 200 and {m["queue"] for m in body} == {queue for _, queue in names.values()}, body
        for g, (x, _) in names.items():
            other = next(n for n in c.nodes if n is not leaders[g])
            path = f"/admin/exchanges/{q(x)}/config"
            assert other.http(path, "PATCH", {"x-partitions": 3})[0] == 400
            assert other.http(path, "PATCH", {"x-retention-ms": "soon"})[0] == 400
            status, body = other.http(path, "PATCH", {"x-retention-ms": 1000})
            assert status == 200 and body["exchange"] == x and "x-retention-ms" in str(body["arguments"]), body
        assert c.nodes[0].http("/admin/exchanges/nope/config", "PATCH", {"x-retention-ms": 1})[0] == 404
        # Applied by the leader, and every replica empties its log.
        for g, (x, _) in names.items():
            for n in c.nodes:
                for p in range(2 if g == 1 else 1):
                    v = wait_start(n, x, lambda s: s > 1, partition=p)
                    assert v["log_start"] == v["head"] + 1, v
        # A size limit too, together with the age limit.
        x, queue = names[0]
        other = next(n for n in c.nodes if n is not leaders[0])
        path = f"/admin/exchanges/{q(x)}/config"
        status, body = other.http(path, "PATCH", {"x-retention-ms": 3_600_000, "x-retention-bytes": 1})
        assert status == 200 and "x-retention-bytes" in str(body["arguments"]), body
    finally:
        c.close()


@pytest.mark.parametrize("groups", ["raft", "multi-raft"])
def test_a_replica_joins_after_everything_expired(groups):
    """The node comes back when retention already deleted every event it
    missed, also those written after the last Raft snapshot (#16)."""
    from test_multi_raft import MultiCluster
    from test_raft import RaftCluster, connect_retry
    multi, args = groups == "multi-raft", (*FAST, "--raft-snapshot-every", "40")
    c = MultiCluster(3, extra=(*args, "--raft-balance-interval-ms", "0")) if multi else RaftCluster(3, extra=args)
    try:
        leader = c.leaders()[0] if multi else c.leader()[0]
        victim = next(n for n in c.nodes if n is not leader)
        x = f"{{{c.tag_for(leader, 0)}}}.late" if multi else "late"
        victim.kill()
        leader = c.leaders(exclude=(victim,))[0] if multi else c.leader(exclude=(victim,))[0]
        conn = connect_retry(leader)
        ch = conn.channel()
        ch.confirm_delivery()
        ch.exchange_declare(x, "direct", durable=True, arguments={"x-retention-ms": 1000})
        for v in range(100):
            publish(ch, x, "k", b"e", agg="a", expected=v)
        wait_start(leader, x, lambda s: s == 101)
        for v in range(100, 105):  # not enough for another snapshot
            publish(ch, x, "k", b"e", agg="a", expected=v)
        wait_start(leader, x, lambda s: s == 106)
        victim.start()
        deadline = time.time() + 30
        view = {}
        while time.time() < deadline and view.get("log_start") != 106:
            time.sleep(0.3)
            status, view = victim.http(f"/admin/exchanges/{q(x)}/events?from=1&limit=1")
        assert view.get("log_start") == 106, (view, victim.log()[-3000:])
        publish(ch, x, "k", b"e", agg="a", expected=105)
        conn.close()
        wait_head = time.time() + 10
        while time.time() < wait_head and log_view(victim, x)["head"] != 106:
            time.sleep(0.2)
        assert log_view(victim, x)["head"] == 106
    finally:
        c.close()


SIZED = {"x-storage-backend": "embedded_kv", "x-retention-bytes": 8000}


def stable_start(b, x, above):
    """The log once its start is past `above` and passes delete no more: they
    also run while it is being filled."""
    start, v = 0, wait_start(b, x, lambda s: s > above)
    while v["log_start"] != start:
        start = v["log_start"]
        time.sleep(1)
        v = log_view(b, x, limit=500)
    return v


def size_limit_by_event(b, x, queue, args, forced=False):
    """`x-retention-bytes` on a backend that deletes events, not segments."""
    from test_raft import connect_retry
    c = connect_retry(b)
    ch = c.channel()
    ch.confirm_delivery()
    ch.exchange_declare(x, "direct", durable=True, arguments={**args, "x-retention-force": forced})
    ch.queue_declare(queue, durable=True)
    ch.queue_bind(queue, x, "k")
    fill(ch, x, 100)
    if not forced:
        assert len(drain(ch, queue, 30, timeout=15)) == 30
        wait_start(b, x, lambda s: s == 31)
        time.sleep(1)
        assert log_view(b, x)["log_start"] == 31, "event 31 is still pending"
        assert len(drain(ch, queue, 70, timeout=15)) == 70
    # An event takes 160 bytes and its metadata: at most 50 fit, and no fewer
    # than 15 are left.
    v = stable_start(b, x, 50)
    start = v["log_start"]
    assert v["log_start"] == start <= 86 and [e["offset"] for e in v["events"]] == list(range(start, 101)), v
    if forced:
        got = drain(ch, queue, 101 - start, timeout=15)
        assert sorted(m[1].headers["x-global-offset"] for m in got) == list(range(start, 101))
    # What comes later pushes out as much, and versions go on.
    fill(ch, x, 10, "later")
    publish(ch, x, "k", b"e", agg="e0", expected=1)
    assert len(drain(ch, queue, 11, timeout=15)) == 11
    v = stable_start(b, x, start + 5)
    assert v["head"] == 111 and v["log_start"] <= start + 15, (start, v)
    c.close()
    return v["log_start"]


@pytest.mark.parametrize("forced", [False, True], ids=["safe", "forced"])
def test_size_limit_on_embedded_kv(make_broker, forced):
    """#132"""
    b = make_broker(*FAST)
    start = size_limit_by_event(b, "ret.kv", "q", SIZED, forced)
    b.restart()  # the size is added up again
    time.sleep(1)
    assert log_view(b, "ret.kv")["log_start"] == start
    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    # A limit smaller than an event keeps the newest one.
    status, body = b.http("/admin/exchanges/ret.kv/config", "PATCH", {"x-retention-bytes": 1})
    assert status == 200, body
    assert [e["offset"] for e in wait_start(b, "ret.kv", lambda s: s == 111)["events"]] == [111]
    time.sleep(1)
    assert log_view(b, "ret.kv")["log_start"] == 111
    # Deleted and declared again: nothing is remembered from the old one.
    ch.exchange_delete("ret.kv")
    ch.exchange_declare("ret.kv", "direct", durable=True, arguments=SIZED)
    fill(ch, "ret.kv", 20)
    time.sleep(1)
    assert log_view(b, "ret.kv")["log_start"] == 1
    c.close()


def test_size_limit_on_embedded_kv_multi_raft():
    from test_multi_raft import MultiCluster
    c = MultiCluster(3, extra=FAST)
    try:
        leader = c.leaders()[1]
        tag = c.tag_for(leader, 1)
        x = f"{{{tag}}}.kv"
        start = size_limit_by_event(leader, x, f"{{{tag}}}.q", SIZED)
        for n in c.nodes:
            assert wait_start(n, x, lambda s: s == start)["head"] == 111
    finally:
        c.close()


@pytest.mark.parametrize("forced", [False, True], ids=["safe", "forced"])
def test_size_limit_on_postgres(forced):
    from test_cluster_pg import Cluster, pg_available
    from test_raft import connect_retry
    if not pg_available():
        pytest.skip("PostgreSQL container not available")
    c = Cluster(3, extra=FAST)
    try:
        leader, _ = c.leader()
        args = {"x-storage-backend": "postgres", "x-retention-bytes": 8000}
        start = size_limit_by_event(leader, "ret.pg", "q", args, forced)
        # The next leader adds up the size on its own.
        leader.kill()
        leader, _ = c.leader(exclude=(leader,))
        conn = connect_retry(leader)
        ch = conn.channel()
        ch.confirm_delivery()
        fill(ch, "ret.pg", 40, "after")
        assert len(drain(ch, "q", 40, timeout=15)) == 40
        v = wait_start(leader, "ret.pg", lambda s: s > start + 30)
        time.sleep(1)
        assert v["head"] == 151 and log_view(leader, "ret.pg")["log_start"] <= start + 45, (start, v)
        conn.close()
    finally:
        c.close()
