"""Persistent idempotency index (x-message-id) end-to-end tests.

The in-memory LRU is shrunk to a single entry (`--idempotency-cache-capacity
1`), so every retry below can only be recognized by the connector's
persistent index — across restarts, SIGKILL and Raft failover.
"""

import signal
import threading
import time
import uuid

import pytest
from pika.exceptions import NackError

from test_phase2 import MODES, backend_args
from test_pika import drain, publish
from test_raft import RaftCluster, connect_retry

TINY_CACHE = ("--idempotency-cache-capacity", "1")


def declare(ch, ex_args, exchange="pedidos.log", queue="q", extra=None):
    ch.exchange_declare(exchange, "direct", durable=True, arguments={**ex_args, **(extra or {})})
    ch.queue_declare(queue, durable=True)
    ch.queue_bind(queue, exchange, "k")


def bodies(ch, queue, n=50, timeout=2.0):
    return sorted(b.decode() for _, _, b in drain(ch, queue, n, timeout=timeout))


@pytest.mark.parametrize("mode", MODES)
def test_aggregate_retry_survives_cache_eviction_and_sigkill(make_broker, mode):
    args, ex_args = backend_args(mode)
    b = make_broker(*args, *TINY_CACHE)
    conn = b.connect()
    ch = conn.channel()
    declare(ch, ex_args)
    ch.confirm_delivery()
    mid = str(uuid.uuid4())
    publish(ch, "pedidos.log", "k", b"p1-v1", agg="p1", msg_id=mid)
    for i in range(3):  # evict `mid` from the 1-entry LRU
        publish(ch, "pedidos.log", "k", f"o{i}".encode(), agg=f"o{i}", msg_id=str(uuid.uuid4()))
    # Retry without expected_version: must not become p1 v2.
    publish(ch, "pedidos.log", "k", b"p1-v1", agg="p1", msg_id=mid)
    conn.close()

    b.restart()  # SIGKILL + boot: the LRU starts empty except the warm-up tail
    conn = b.connect()
    ch = conn.channel()
    ch.confirm_delivery()
    for i in range(3, 6):
        publish(ch, "pedidos.log", "k", f"o{i}".encode(), agg=f"o{i}", msg_id=str(uuid.uuid4()))
    # Stale expected_version + same id: idempotent ACK, not a conflict.
    publish(ch, "pedidos.log", "k", b"p1-v1", agg="p1", expected=0, msg_id=mid)
    publish(ch, "pedidos.log", "k", b"p1-v1", agg="p1", msg_id=mid)
    # A different id with the stale version is still a real conflict.
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "k", b"other", agg="p1", expected=0, msg_id=str(uuid.uuid4()))
    ch = conn.channel()
    assert bodies(ch, "q") == sorted(["p1-v1"] + [f"o{i}" for i in range(6)])
    status, agg = b.http("/admin/exchanges/pedidos.log/aggregates/p1")
    assert status == 200 and len(agg["events"]) == 1, agg
    conn.close()


@pytest.mark.parametrize("mode", MODES)
def test_expected_version_retry_is_recognized_after_the_window(make_broker, mode):
    """With x-expected-version the retry is checked against the aggregate's
    `expected + 1` event, so it is recognized even after the message-id
    index forgot it. Without it, once the window expired it is no longer a
    retry: a reuse of the id, refused while the broker remembers the id and,
    on Postgres, forever (spec-mandated UNIQUE constraint)."""
    args, ex_args = backend_args(mode)
    b = make_broker(*args, *TINY_CACHE)
    conn = b.connect()
    ch = conn.channel()
    declare(ch, ex_args, extra={"x-idempotency-window-ms": 1000})
    ch.confirm_delivery()
    mid = str(uuid.uuid4())
    publish(ch, "pedidos.log", "k", b"p1-v1", agg="p1", expected=0, msg_id=mid)
    conn.close()
    time.sleep(1.5)
    b.restart()
    conn = b.connect()
    ch = conn.channel()
    ch.confirm_delivery()
    publish(ch, "pedidos.log", "k", b"filler", agg="f", msg_id=str(uuid.uuid4()))  # evict the LRU
    publish(ch, "pedidos.log", "k", b"p1-v1", agg="p1", expected=0, msg_id=mid)  # idempotent ACK
    with pytest.raises(NackError):  # a different producer is still a real conflict
        publish(ch, "pedidos.log", "k", b"other", agg="p1", expected=0, msg_id=str(uuid.uuid4()))
    # No version and the window expired: not a retry. The idempotent ACK
    # above put the id back in the cache, so every connector refuses it.
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "k", b"p1-v1", agg="p1", msg_id=mid)
    publish(ch, "pedidos.log", "k", b"filler2", agg="f", msg_id=str(uuid.uuid4()))  # evict it
    # Forgotten by the cache and outside the window: only the Postgres
    # constraint still knows it; the other connectors write a new event.
    if mode == "postgres-single":
        with pytest.raises(NackError):
            publish(ch, "pedidos.log", "k", b"p1-v1", agg="p1", msg_id=mid)
        expected = ["filler", "filler2", "p1-v1"]
    else:
        publish(ch, "pedidos.log", "k", b"p1-v1", agg="p1", msg_id=mid)
        expected = ["filler", "filler2", "p1-v1", "p1-v1"]
    ch = conn.channel()
    got = bodies(ch, "q")
    assert got == sorted(expected), got
    conn.close()


@pytest.mark.parametrize("mode", MODES)
def test_aggregate_less_retry_deduplicated_within_window(make_broker, mode):
    args, ex_args = backend_args(mode)
    b = make_broker(*args, *TINY_CACHE)
    conn = b.connect()
    ch = conn.channel()
    declare(ch, ex_args, exchange="lane", queue="q.lane",
            extra={"x-require-aggregate-id": False})
    declare(ch, ex_args, exchange="lane.short", queue="q.short",
            extra={"x-require-aggregate-id": False, "x-idempotency-window-ms": 1500})
    ch.confirm_delivery()
    mid, short = str(uuid.uuid4()), str(uuid.uuid4())
    publish(ch, "lane", "k", b"L1", msg_id=mid)
    publish(ch, "lane.short", "k", b"S1", msg_id=short)
    for i in range(3):
        publish(ch, "lane", "k", f"n{i}".encode(), msg_id=str(uuid.uuid4()))
    publish(ch, "lane", "k", b"L1", msg_id=mid)  # retry: deduplicated
    publish(ch, "lane", "k", b"anon")  # no x-message-id: never deduplicated
    publish(ch, "lane", "k", b"anon")
    conn.close()

    b.restart()
    conn = b.connect()
    ch = conn.channel()
    ch.confirm_delivery()
    publish(ch, "lane", "k", b"L1", msg_id=mid)  # still inside the 1 h default window
    publish(ch, "lane.short", "k", b"S1", msg_id=short)  # inside 1.5 s: deduplicated
    time.sleep(2.0)
    publish(ch, "lane.short", "k", b"S1", msg_id=short)  # window expired: new event
    ch = conn.channel()
    assert bodies(ch, "q.lane") == sorted(["L1", "n0", "n1", "n2", "anon", "anon"])
    assert bodies(ch, "q.short") == ["S1", "S1"]
    conn.close()


@pytest.mark.parametrize("mode", MODES)
def test_message_id_reused_for_a_new_transition_is_refused(make_broker, mode):
    """Same id, same aggregate, another expected version: not a retry. Every
    connector refuses it while the broker remembers the id (PostgreSQL also
    has the UNIQUE constraint), instead of fs_log writing it."""
    args, ex_args = backend_args(mode)
    b = make_broker(*args)
    conn = b.connect()
    ch = conn.channel()
    declare(ch, ex_args)
    ch.confirm_delivery()
    mid = str(uuid.uuid4())
    publish(ch, "pedidos.log", "k", b"v1", agg="p1", expected=0, msg_id=mid)
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "k", b"v2", agg="p1", expected=1, msg_id=mid)
    publish(ch, "pedidos.log", "k", b"v1", agg="p1", expected=0, msg_id=mid)  # a real retry
    publish(ch, "pedidos.log", "k", b"v2", agg="p1", expected=1, msg_id=str(uuid.uuid4()))
    conn.close()
    status, agg = b.http("/admin/exchanges/pedidos.log/aggregates/p1")
    assert status == 200 and [e["payload"] for e in agg["events"]] == ["v1", "v2"], agg


@pytest.mark.skipif("postgres-single" not in MODES, reason="needs PostgreSQL")
def test_postgres_reuse_fails_only_its_own_publish(make_broker):
    """A reuse the broker no longer remembers (window expired, cache
    evicted) reaches the UNIQUE constraint, which refuses the whole group
    commit. Only that publish may fail, not the concurrent ones."""
    args, ex_args = backend_args("postgres-single")
    b = make_broker(*args, *TINY_CACHE)
    conn = b.connect()
    ch = conn.channel()
    declare(ch, ex_args, extra={"x-idempotency-window-ms": 500})
    ch.confirm_delivery()
    mid = str(uuid.uuid4())
    publish(ch, "pedidos.log", "k", b"p1-v1", agg="p1", expected=0, msg_id=mid)
    publish(ch, "pedidos.log", "k", b"filler", agg="f", msg_id=str(uuid.uuid4()))  # evict the LRU
    conn.close()
    time.sleep(1)

    start = threading.Barrier(9)
    failures, reused = [], []

    def others(n):
        c = b.connect()
        cch = c.channel()
        cch.confirm_delivery()
        start.wait()
        for i in range(30):
            try:
                publish(cch, "pedidos.log", "k", b"ok", agg=f"w{n}-{i}", msg_id=str(uuid.uuid4()))
            except NackError as e:
                failures.append(e)
        c.close()

    def offender():
        c = b.connect()
        cch = c.channel()
        cch.confirm_delivery()
        start.wait()
        for _ in range(10):
            try:
                publish(cch, "pedidos.log", "k", b"reuse", agg="p1", msg_id=mid)
                reused.append("accepted")
            except NackError:
                reused.append("refused")
                cch = c.channel()
                cch.confirm_delivery()
        c.close()

    threads = [threading.Thread(target=others, args=(n,)) for n in range(8)]
    threads.append(threading.Thread(target=offender))
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    assert not failures, f"{len(failures)} innocent publishes were nacked"
    assert reused == ["refused"] * 10, reused
    _, agg = b.http("/admin/exchanges/pedidos.log/aggregates/p1")
    assert len(agg["events"]) == 1, agg


def test_same_message_id_twice_in_one_batch(make_broker):
    """Publishes pipelined without waiting for confirms land in the same group
    commit: the second copy shares the first one's receipt."""
    b = make_broker(*TINY_CACHE)
    conn = b.connect()
    ch = conn.channel()
    declare(ch, {}, exchange="lane", queue="q.lane", extra={"x-require-aggregate-id": False})
    mids = [str(uuid.uuid4()) for _ in range(20)]
    for m in mids:  # no confirm mode: fire-and-forget pipeline
        publish(ch, "lane", "k", m.encode(), msg_id=m)
        publish(ch, "lane", "k", m.encode(), msg_id=m)
        publish(ch, "lane", "k", m.encode(), agg="a", msg_id=m)
        publish(ch, "lane", "k", m.encode(), agg="a", msg_id=m)
    ch.confirm_delivery()
    publish(ch, "lane", "k", b"barrier", msg_id="barrier")
    got = bodies(ch, "q.lane", n=200)
    assert got.count("barrier") == 1
    for m in mids:
        assert got.count(m) == 2, f"{m}: one aggregate-less + one aggregate copy"
    conn.close()


def test_partitioned_aggregate_less_retry_reaches_same_partition(make_broker):
    """Aggregate-less events are spread over partitions; a retry with the same
    x-message-id must land on the partition that indexed it."""
    b = make_broker(*TINY_CACHE)
    conn = b.connect()
    ch = conn.channel()
    declare(ch, {}, exchange="lane.part", queue="q.part",
            extra={"x-require-aggregate-id": False, "x-partitions": 4})
    ch.confirm_delivery()
    mids = [str(uuid.uuid4()) for _ in range(12)]
    for m in mids:
        publish(ch, "lane.part", "k", m.encode(), msg_id=m)
    for m in mids:  # retries interleaved with fresh traffic
        publish(ch, "lane.part", "k", b"fresh", msg_id=str(uuid.uuid4()))
        publish(ch, "lane.part", "k", m.encode(), msg_id=m)
    ch = conn.channel()
    got = bodies(ch, "q.part", n=100)
    assert sorted(got) == sorted(mids + ["fresh"] * len(mids))
    conn.close()


def test_raft_failover_retry_uses_replicated_index():
    c = RaftCluster(3, extra=TINY_CACHE)
    try:
        leader, _ = c.leader()
        conn = connect_retry(leader)
        ch = conn.channel()
        declare(ch, {}, exchange="lane", queue="q.lane", extra={"x-require-aggregate-id": False})
        declare(ch, {})
        ch.confirm_delivery()
        lane_mid, agg_mid = str(uuid.uuid4()), str(uuid.uuid4())
        publish(ch, "lane", "k", b"L1", msg_id=lane_mid)
        publish(ch, "pedidos.log", "k", b"a1", agg="a", expected=0, msg_id=agg_mid)
        for i in range(3):
            publish(ch, "lane", "k", f"n{i}".encode(), msg_id=str(uuid.uuid4()))
            publish(ch, "pedidos.log", "k", f"o{i}".encode(), agg=f"o{i}", msg_id=str(uuid.uuid4()))
        conn.close()
        time.sleep(0.5)
        leader.kill(signal.SIGKILL)
        new_leader, _ = c.leader(exclude=(leader,))
        conn = connect_retry(new_leader)
        ch = conn.channel()
        ch.confirm_delivery()
        publish(ch, "lane", "k", b"L1", msg_id=lane_mid)
        publish(ch, "pedidos.log", "k", b"a1", agg="a", expected=0, msg_id=agg_mid)
        publish(ch, "pedidos.log", "k", b"a1", agg="a", msg_id=agg_mid)
        ch = conn.channel()
        assert bodies(ch, "q.lane") == ["L1", "n0", "n1", "n2"]
        assert bodies(ch, "q") == ["a1", "o0", "o1", "o2"]
        conn.close()
    finally:
        c.close()
