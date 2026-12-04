"""Queue backlog past `--queue-resident-limit`: the rest stays in the log and
is read back as consumers drain the queue."""

import re
import time

import pytest

from test_phase2 import MODES, backend_args
from test_pika import publish

LIMIT = 20
Q = "fila.faturamento"


def metric(b, name, queue=Q):
    _, text = b.http("/metrics")
    m = re.search(rf'^{name}{{queue="{re.escape(queue)}"}} (\d+)$', text, re.M)
    return int(m.group(1)) if m else None


def fill(b, n, aggregates=7, start=None, bind=True, ex_args=None, exchange="pedidos.log"):
    """Publishes `n` events spread over `aggregates`, with expected versions."""
    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    if bind:
        ch.exchange_declare(exchange, "direct", durable=True, arguments=ex_args or {})
        ch.queue_declare(Q, durable=True)
        ch.queue_bind(Q, exchange, "pedido.pago")
    versions = dict(start or {})
    for i in range(n):
        agg = f"p-{i % aggregates}"
        v = versions.get(agg, 0)
        publish(ch, exchange, "pedido.pago", f"{agg}:{v}".encode(), agg=agg, expected=v)
        versions[agg] = v + 1
    c.close()
    return versions


def consume(b, n, prefetch=50, timeout=3, queue=Q):
    """Acks up to `n` deliveries; returns `(aggregate, version)` in delivery order."""
    c = b.connect()
    ch = c.channel()
    ch.basic_qos(prefetch_count=prefetch)
    out = []
    for method, props, _ in ch.consume(queue, inactivity_timeout=timeout):
        if method is None:
            break
        out.append((props.headers["x-aggregate-id"], props.headers["x-event-version"]))
        ch.basic_ack(method.delivery_tag)
        if len(out) >= n:
            break
    ch.cancel()
    c.close()
    return out


def assert_in_order(deliveries, first=None):
    """Each aggregate's versions arrive consecutively, without repeats."""
    nxt = dict(first or {})
    for agg, v in deliveries:
        assert v == nxt.get(agg, 1), f"{agg}: got version {v}, expected {nxt.get(agg, 1)}"
        nxt[agg] = v + 1
    return nxt


@pytest.mark.parametrize("mode", MODES)
def test_backlog_past_the_limit_is_read_back_from_the_log(make_broker, mode):
    args, ex_args = backend_args(mode)
    b = make_broker(*args, "--queue-resident-limit", str(LIMIT))
    fill(b, 300, ex_args=ex_args)
    assert metric(b, "broker_queue_messages_ready") == 300
    assert metric(b, "broker_queue_paged_out") >= 300 - LIMIT

    got = consume(b, 300)
    assert len(got) == 300
    assert_in_order(got)
    assert metric(b, "broker_queue_paged_out") == 0
    assert metric(b, "broker_queue_messages_ready") == 0


@pytest.mark.parametrize("mode", MODES)
def test_restart_loads_only_the_limit(make_broker, mode):
    args, ex_args = backend_args(mode)
    b = make_broker(*args, "--queue-resident-limit", str(LIMIT))
    fill(b, 300, ex_args=ex_args)
    first = consume(b, 100)
    nxt = assert_in_order(first)

    b.restart()
    assert metric(b, "broker_queue_messages_ready") == 200
    recovered = [l for l in b.log().splitlines() if "queue recovered" in l and Q in l][-1]
    assert int(re.search(r"loaded=(\d+)", recovered).group(1)) <= LIMIT

    rest = consume(b, 200)
    assert len(rest) == 200
    assert_in_order(rest, nxt)


def test_purge_covers_the_part_in_the_log(make_broker):
    b = make_broker("--queue-resident-limit", str(LIMIT))
    versions = fill(b, 200)
    c = b.connect()
    ch = c.channel()
    assert ch.queue_purge(Q).method.message_count == 200
    c.close()
    assert metric(b, "broker_queue_messages_ready") == 0

    # The purge was durable: nothing comes back after a restart.
    b.restart()
    assert metric(b, "broker_queue_messages_ready") == 0
    fill(b, 1, start=versions)
    got = consume(b, 10, timeout=2)
    assert got == [("p-0", versions["p-0"] + 1)]


def test_unbind_keeps_what_the_binding_already_routed(make_broker):
    b = make_broker("--queue-resident-limit", str(LIMIT))
    versions = fill(b, 100)
    c = b.connect()
    ch = c.channel()
    ch.queue_unbind(Q, "pedidos.log", "pedido.pago")
    c.close()
    fill(b, 50, start=versions, bind=False)  # no longer routed to the queue
    got = consume(b, 200, timeout=2)
    assert len(got) == 100
    assert_in_order(got)


def test_replay_larger_than_the_limit(make_broker):
    b = make_broker("--queue-resident-limit", str(LIMIT))
    fill(b, 300)
    c = b.connect()
    ch = c.channel()
    ch.queue_declare("q.replay", durable=True)
    ch.queue_bind("q.replay", "pedidos.log", "pedido.pago", arguments={"x-replay-from": 1})
    c.close()
    deadline = time.time() + 10
    while metric(b, "broker_queue_messages_ready", "q.replay") != 300 and time.time() < deadline:
        time.sleep(0.1)
    assert metric(b, "broker_queue_messages_ready", "q.replay") == 300
    assert metric(b, "broker_queue_paged_out", "q.replay") >= 300 - LIMIT
    got = consume(b, 300, queue="q.replay")
    assert len(got) == 300
    assert_in_order(got)


def test_partitioned_exchange(make_broker):
    b = make_broker("--queue-resident-limit", str(LIMIT))
    fill(b, 300, ex_args={"x-partitions": 4}, exchange="pedidos.part")
    assert metric(b, "broker_queue_paged_out") > 0
    got = consume(b, 300)
    assert len(got) == 300
    assert_in_order(got)
