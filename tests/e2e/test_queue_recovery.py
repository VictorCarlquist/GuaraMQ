"""What a queue still has to deliver survives replays, purges, retention and
crashes: #103, #104, #105, #106, #135 and #136."""

import os
import time

import pika
import pytest

from test_paging import consume as consume_from
from test_phase2 import MODES, backend_args
from test_pika import drain, publish

X, Q = "x", "q"


def queue(b, name=Q):
    return next(s for s in b.http("/admin/queues")[1] if s["queue"] == name)


def consume(b, n, **kw):
    return consume_from(b, n, queue=Q, **kw)


def until(cond, timeout=15):
    end = time.time() + timeout
    while not (r := cond()) and time.time() < end:
        time.sleep(0.1)
    return r


def declare(ch, ex_args=None, q_args=None, x=X, q=Q):
    ch.confirm_delivery()
    ch.exchange_declare(x, "direct", durable=True, arguments=ex_args or {})
    ch.queue_declare(q, durable=True, arguments=q_args or {})
    ch.queue_bind(q, x, "k")


def checkpoint(b, q=Q, x=X):
    _, r = b.http(f"/admin/queues/{q}/inspect")
    return next((v["checkpoint"] for v in r["backlog"] if v["exchange"] == x), 0)


def replay(ch, start, x=X, q=Q):
    ch.queue_unbind(q, x, "k")
    ch.queue_bind(q, x, "k", arguments={"x-replay-from": start})


# ---------------------------------------------------------------- #103


@pytest.mark.parametrize("limit", [0, 10])
@pytest.mark.parametrize("mode", MODES)
def test_a_replay_on_a_used_queue_survives_restarts(make_broker, mode, limit):
    args, ex_args = backend_args(mode)
    b = make_broker(*args, "--queue-resident-limit", str(limit))
    c = b.connect()
    ch = c.channel()
    declare(ch, ex_args)
    n, history = 60, []
    for i in range(n):
        publish(ch, X, "k", b"e", agg=f"a{i % 4}", expected=i // 4)
        history.append((f"a{i % 4}", i // 4 + 1))
    assert len(consume(b, n)) == n
    assert until(lambda: checkpoint(b) > n)
    replay(ch, 21)
    c.close()
    assert until(lambda: queue(b)["messages_ready"] == n - 20)
    b.restart()  # before anything is acknowledged
    assert queue(b)["messages_ready"] == n - 20
    got = consume(b, 15, prefetch=1)
    time.sleep(1.5)  # a checkpoint
    b.restart()  # after part of it is
    assert queue(b)["messages_ready"] == n - 20 - 15
    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    publish(ch, X, "k", b"e", agg="a0", expected=n // 4)
    c.close()
    got += consume(b, n, timeout=2)
    assert sorted(got) == sorted(history[20:] + [("a0", n // 4 + 1)])
    for a in range(4):
        versions = [v for agg, v in got if agg == f"a{a}"]
        assert versions == sorted(versions), (a, versions)
    time.sleep(1.5)
    b.restart()
    assert queue(b)["messages_ready"] == 0 and consume(b, 1, timeout=1) == []


def test_acking_a_newer_event_does_not_cover_the_replayed_ones(make_broker):
    """The newer event of the aggregate was pending when the replay began."""
    b = make_broker()
    c = b.connect()
    ch = c.channel()
    declare(ch)
    for v in range(3):
        publish(ch, X, "k", b"e%d" % (v + 1), agg="a", expected=v)
    assert len(drain(ch, Q, 2)) == 2
    replay(ch, 1)
    assert until(lambda: queue(b)["messages_ready"] == 3)
    assert [m[2] for m in drain(ch, Q, 1)] == [b"e3"]
    c.close()
    time.sleep(1)
    b.restart()
    assert [v for _, v in consume(b, 5, timeout=2)] == [1, 2]


def test_a_replay_only_repeats_what_its_binding_matches(make_broker):
    """The other binding's events were acknowledged, and stay so."""
    b = make_broker()
    c = b.connect()
    ch = c.channel()
    declare(ch)
    ch.queue_bind(Q, X, "other")
    for i in range(10):
        publish(ch, X, "k", b"k%d" % i, agg="a")
        publish(ch, X, "other", b"o%d" % i, agg="a")
    assert len(drain(ch, Q, 20)) == 20
    replay(ch, 1)
    assert until(lambda: queue(b)["messages_ready"] == 10)
    c.close()
    b.restart()
    c = b.connect()
    got = [m[2] for m in drain(c.channel(), Q, 20, timeout=3)]
    assert got == [b"k%d" % i for i in range(10)]
    c.close()


@pytest.mark.parametrize("groups", ["raft", "multi-raft"])
def test_a_replay_survives_a_change_of_leader(groups):
    from test_multi_raft import MultiCluster
    from test_raft import RaftCluster, connect_retry
    multi = groups == "multi-raft"
    c = MultiCluster(3) if multi else RaftCluster(3)
    try:
        leader = c.leaders()[0] if multi else c.leader()[0]
        tag = f"{{{c.tag_for(leader, 0)}}}." if multi else ""
        x, q = f"{tag}x", f"{tag}q"
        conn = connect_retry(leader)
        ch = conn.channel()
        declare(ch, x=x, q=q)
        for i in range(30):
            publish(ch, x, "k", b"%d" % i, agg=f"a{i % 3}")
        assert len(drain(ch, q, 30, timeout=15)) == 30
        time.sleep(1.5)  # a checkpoint
        replay(ch, 1, x, q)
        first = [m[2] for m in drain(ch, q, 10, timeout=15)]
        assert len(first) == 10
        conn.close()
        time.sleep(1)
        leader.kill()
        leader = c.leaders(exclude=(leader,))[0] if multi else c.leader(exclude=(leader,))[0]
        conn = connect_retry(leader)
        rest = [m[2] for m in drain(conn.channel(), q, 20, timeout=15)]
        assert sorted(first + rest, key=int) == [b"%d" % i for i in range(30)]
        conn.close()
    finally:
        c.close()


# ---------------------------------------------------------- #104, #105


def dead_letter(b, ch, x=X):
    """One event of aggregate `a` in the DLQ."""
    publish(ch, x, "k", b"bad", agg="a", expected=0)
    method, _, _ = next(ch.consume(Q, inactivity_timeout=5))
    ch.basic_reject(method.delivery_tag, requeue=False)
    ch.cancel()
    assert until(lambda: queue(b)["dlq_pointers"] == 1)


def purge_during_redrive(b, ch):
    dead_letter(b, ch)
    assert b.http(f"/admin/queues/{Q}/redrive", "POST", {})[0] == 200
    ch.queue_purge(Q)


@pytest.mark.parametrize("restart", [False, True])
def test_a_purge_during_a_redrive_frees_the_aggregate(make_broker, restart):
    b = make_broker()
    c = b.connect()
    ch = c.channel()
    declare(ch, q_args={"x-dlq-policy": "message-only"})
    purge_during_redrive(b, ch)
    if restart:
        c.close()
        b.restart()
        c = b.connect()
        ch = c.channel()
        ch.confirm_delivery()
    publish(ch, X, "k", b"next", agg="a", expected=1)
    publish(ch, X, "k", b"z", agg="z")
    assert sorted(m[2] for m in drain(ch, Q, 2, timeout=5)) == [b"next", b"z"]
    assert queue(b)["dlq_pointers"] == 0
    c.close()


@pytest.mark.skipif(not os.environ.get("GUARAMQ_OLD_BIN"), reason="needs GUARAMQ_OLD_BIN (0.3.1 or earlier)")
def test_an_aggregate_stuck_by_an_earlier_version_recovers(make_broker):
    b = make_broker()
    b.kill()
    current, b.binary = b.binary, os.environ["GUARAMQ_OLD_BIN"]
    b.start()
    c = b.connect()
    ch = c.channel()
    declare(ch, q_args={"x-dlq-policy": "message-only"})
    purge_during_redrive(b, ch)
    publish(ch, X, "k", b"stuck", agg="a", expected=1)
    assert drain(ch, Q, 1, timeout=2) == [], "this version is already fixed: the test proves nothing"
    c.close()
    b.kill()
    b.binary = current
    b.start()
    c = b.connect()
    assert [m[2] for m in drain(c.channel(), Q, 1, timeout=5)] == [b"stuck"]
    c.close()


def test_forced_retention_during_a_redrive_frees_the_aggregate(make_broker):
    b = make_broker("--retention-interval-ms", "200")
    c = b.connect()
    ch = c.channel()
    declare(ch, q_args={"x-dlq-policy": "message-only"})
    dead_letter(b, ch)
    assert b.http(f"/admin/queues/{Q}/redrive", "POST", {})[0] == 200
    limits = {"x-retention-ms": 300, "x-retention-force": True}
    assert b.http(f"/admin/exchanges/{X}/config", "PATCH", limits)[0] == 200
    assert until(lambda: b.http(f"/admin/exchanges/{X}/events?from=1&limit=1")[1]["log_start"] == 2)
    assert b.http(f"/admin/exchanges/{X}/config", "PATCH", {"x-retention-ms": 3_600_000})[0] == 200
    time.sleep(0.5)
    publish(ch, X, "k", b"next", agg="a", expected=1)
    assert [m[2] for m in drain(ch, Q, 1, timeout=5)] == [b"next"]
    assert queue(b)["dlq_pointers"] == 0
    c.close()


# ---------------------------------------------------------------- #106


def test_a_recovered_ack_reaches_an_event_left_in_the_log(make_broker, monkeypatch):
    """The process dies before a transaction's ack is applied, and at the
    restart the event is past the resident limit."""
    monkeypatch.setenv("GUARAMQ_CRASH_POINT", "tx-after-publish:4")
    b = make_broker("--queue-resident-limit", "2")
    monkeypatch.delenv("GUARAMQ_CRASH_POINT")
    c = b.connect()
    ch = c.channel()
    declare(ch)
    for i in range(1, 9):
        publish(ch, X, "k", b"%d" % i, agg=f"a{i}")
    holder = c.channel()
    holder.basic_qos(prefetch_count=1)
    held = next(holder.consume(Q, inactivity_timeout=3))[2]  # never acknowledged
    w = c.channel()
    w.basic_qos(prefetch_count=1)
    w.tx_select()
    acked = []
    with pytest.raises(Exception):
        for method, _, body in w.consume(Q, inactivity_timeout=3):
            assert method is not None
            acked.append(body)
            w.basic_ack(method.delivery_tag)
            w.tx_commit()
    assert len(acked) == 4 and held not in acked, (held, acked)
    assert b.proc.wait(timeout=10) == 99
    b.start()  # without the crash point
    assert "transação pendente após falha: concluindo" in b.log()
    c = b.connect()
    got = [m[2] for m in drain(c.channel(), Q, 8, timeout=3)]
    assert sorted(got) == sorted({b"%d" % i for i in range(1, 9)} - set(acked)), (acked, got)
    c.close()


# ---------------------------------------------------------------- #135


@pytest.mark.parametrize("mode", MODES)
def test_an_exchange_declared_again_starts_over(make_broker, mode):
    args, ex_args = backend_args(mode)
    b = make_broker(*args, "--queue-resident-limit", "5")
    c = b.connect()
    ch = c.channel()
    declare(ch, ex_args)
    ch.exchange_declare("kept", "direct", durable=True, arguments=ex_args)
    ch.queue_bind(Q, "kept", "k")
    for i in range(20):
        publish(ch, X, "k", b"old", agg=f"a{i % 3}")
        publish(ch, "kept", "k", b"kept", agg=f"k{i % 3}")
    assert len(consume(b, 30)) == 30
    time.sleep(1.5)  # a checkpoint
    for size in (12, 8):  # twice, and shorter each time
        begin = time.time()
        ch.exchange_delete(X)
        assert time.time() - begin < 3, "the deletion waited for something"
        assert until(lambda: queue(b)["messages_ready"] <= 10)
        declare(ch, ex_args)
        for i in range(size):
            publish(ch, X, "k", b"new", agg=f"a{i % 3}", expected=i // 3)
    ready = queue(b)["messages_ready"]
    c.close()
    b.restart()
    assert queue(b)["messages_ready"] == ready >= 8
    got = consume(b, 30, timeout=2)
    new = [d for d in got if d[0].startswith("a")]
    assert sorted(new) == sorted((f"a{i % 3}", i // 3 + 1) for i in range(8))
    assert len(got) == ready
    time.sleep(1.5)
    b.restart()
    assert queue(b)["messages_ready"] == 0


@pytest.mark.parametrize("groups", ["raft", "multi-raft"])
def test_an_exchange_declared_again_survives_a_change_of_leader(groups):
    from test_multi_raft import MultiCluster
    from test_raft import RaftCluster, connect_retry
    multi = groups == "multi-raft"
    c = MultiCluster(3) if multi else RaftCluster(3)
    try:
        leader = c.leaders()[0] if multi else c.leader()[0]
        tag = f"{{{c.tag_for(leader, 0)}}}." if multi else ""
        x, q = f"{tag}x", f"{tag}q"
        conn = connect_retry(leader)
        ch = conn.channel()
        declare(ch, x=x, q=q)
        for i in range(20):
            publish(ch, x, "k", b"old", agg=f"a{i % 3}")
        assert len(drain(ch, q, 20, timeout=15)) == 20
        time.sleep(1.5)  # a checkpoint
        ch.exchange_delete(x)
        declare(ch, x=x, q=q)
        for i in range(9):
            publish(ch, x, "k", b"%d" % i, agg=f"a{i % 3}")
        conn.close()
        leader.kill()
        leader = c.leaders(exclude=(leader,))[0] if multi else c.leader(exclude=(leader,))[0]
        conn = connect_retry(leader)
        got = drain(conn.channel(), q, 9, timeout=15)
        assert sorted(m[2] for m in got) == [b"%d" % i for i in range(9)]
        conn.close()
    finally:
        c.close()


# ---------------------------------------------------------------- #136


@pytest.mark.parametrize("mode", MODES)
def test_events_of_a_removed_binding_survive_restarts(make_broker, mode):
    args, ex_args = backend_args(mode)
    b = make_broker(*args, "--queue-resident-limit", "5")
    c = b.connect()
    ch = c.channel()
    declare(ch, ex_args)
    ch.exchange_declare("h", "headers", durable=True, arguments=ex_args)
    match = {"x-match": "all", "type": "a", "n": 7}
    ch.queue_bind(Q, "h", "", arguments=match)
    for i in range(12):
        publish(ch, X, "k", b"%d" % i, agg=f"a{i % 3}")
        ch.basic_publish("h", "", b"h%d" % i, pika.BasicProperties(headers={"type": "a", "n": 7, "x-aggregate-id": f"h{i % 3}"}))
    ch.queue_unbind(Q, X, "k")
    ch.queue_unbind(Q, "h", "", arguments=match)
    publish(ch, X, "k", b"after the unbind", agg="a0")
    c.close()
    assert queue(b)["messages_ready"] == 24
    b.restart()
    assert queue(b)["messages_ready"] == 24
    first = consume(b, 10)
    assert len(first) == 10
    b.kill()
    b.start()
    # Bound again: only what is published from now on is new.
    c = b.connect()
    ch = c.channel()
    ch.queue_bind(Q, X, "k")
    publish(ch, X, "k", b"new", agg="a0")
    c.close()
    assert until(lambda: queue(b)["messages_ready"] == 15), queue(b)
    got = first + consume(b, 30, timeout=2)
    assert len(got) == 25 and len(set(got)) == 25
    time.sleep(1.5)
    b.restart()
    assert queue(b)["messages_ready"] == 0
