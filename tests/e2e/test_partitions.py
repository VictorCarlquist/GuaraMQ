"""Exchange partitioning by AggregateId hash (`x-partitions`): each partition
is an independent log + ExchangeActor; an aggregate never changes partition,
so ordering and optimistic version control are preserved (Phase 3)."""

import os
import threading

import pytest
from pika.exceptions import ChannelClosedByBroker, NackError

from test_pika import drain, publish


def declare(ch, n=4):
    ch.exchange_declare("pedidos.part", "direct", durable=True, arguments={"x-partitions": n})
    ch.queue_declare("q.part", durable=True)
    ch.queue_bind("q.part", "pedidos.part", "k")


def test_partitioned_exchange_preserves_per_aggregate_order(broker):
    conn = broker.connect()
    ch = conn.channel()
    declare(ch)
    ch.confirm_delivery()
    aggs = [f"agg-{i}" for i in range(16)]
    for v in range(5):
        for a in aggs:
            publish(ch, "pedidos.part", "k", f"{a}:{v + 1}".encode(), agg=a, expected=v)
    with pytest.raises(NackError):
        publish(ch, "pedidos.part", "k", b"dup", agg="agg-3", expected=2)
    # Four physical logs exist on disk; clients never see them.
    root = os.path.join(broker.data_dir, "exchanges")
    parts = sorted(d for d in os.listdir(root) if d.startswith("pedidos.part"))
    assert len(parts) == 4, parts
    with pytest.raises(ChannelClosedByBroker):
        c2 = broker.connect().channel()
        c2.confirm_delivery()
        publish(c2, "pedidos.part~p0", "k", b"x", agg="a")  # internal partition
    ch.basic_qos(prefetch_count=100)
    msgs = drain(ch, "q.part", 80, timeout=15)
    assert len(msgs) == 80
    seen = {}
    for m, p, body in msgs:
        assert m.exchange == "pedidos.part", "deliveries show the logical exchange"
        a = p.headers["x-aggregate-id"]
        seen.setdefault(a, []).append(p.headers["x-event-version"])
    assert all(v == [1, 2, 3, 4, 5] for v in seen.values()), seen
    # ReadAggregate routes to the aggregate's partition.
    status, r = broker.http("/admin/exchanges/pedidos.part/aggregates/agg-7")
    assert status == 200 and [e["version"] for e in r["events"]] == [1, 2, 3, 4, 5]
    conn.close()


def test_partitioned_replay_restart_and_parallel_writers(make_broker):
    b = make_broker()
    conn = b.connect()
    ch = conn.channel()
    declare(ch, n=8)
    conn.close()
    errors = []

    def writer(w):
        try:
            c = b.connect()
            wch = c.channel()
            wch.confirm_delivery()
            for v in range(25):
                publish(wch, "pedidos.part", "k", b"x", agg=f"w{w}", expected=v)
            c.close()
        except Exception as e:  # pragma: no cover
            errors.append(e)

    threads = [threading.Thread(target=writer, args=(w,)) for w in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    assert not errors, errors
    b.restart()
    conn = b.connect()
    ch = conn.channel()
    ch.queue_declare("q.part.replay", durable=True)
    ch.queue_bind("q.part.replay", "pedidos.part", "k", arguments={"x-replay-from": 0})
    ch.basic_qos(prefetch_count=300)
    msgs = drain(ch, "q.part.replay", 200, timeout=20)
    assert len(msgs) == 200
    per = {}
    for _, p, _ in msgs:
        per.setdefault(p.headers["x-aggregate-id"], []).append(p.headers["x-event-version"])
    assert all(v == list(range(1, 26)) for v in per.values())
    # The original queue still holds the 200 events after the restart.
    assert len(drain(ch, "q.part", 200, timeout=20)) == 200
    conn.close()
