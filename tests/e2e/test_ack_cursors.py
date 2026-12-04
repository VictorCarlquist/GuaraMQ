"""ACK cursors below the checkpoint are pruned (#47): a queue does not keep
one entry per aggregate it ever consumed."""

import time
from pathlib import Path

import pytest

from test_paging import consume
from test_phase2 import MODES, backend_args
from test_pika import publish

Q = "fila.faturamento"


def declare(ch, ex_args, key="pedido.pago"):
    ch.exchange_declare("pedidos.log", "direct", durable=True, arguments=ex_args)
    ch.queue_declare(Q, durable=True)
    ch.queue_bind(Q, "pedidos.log", key)


@pytest.mark.parametrize("mode", MODES)
def test_consumed_aggregates_leave_no_state_behind(make_broker, mode):
    args, ex_args = backend_args(mode)
    b = make_broker(*args, "--wal-snapshot-every", "100")
    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    declare(ch, ex_args)
    n = 2000
    for i in range(n):
        publish(ch, "pedidos.log", "pedido.pago", b"v0", agg=f"order-{i}", expected=0)
    c.close()
    assert len(consume(b, n, prefetch=500)) == n
    time.sleep(1)  # the sweeper tick writes the checkpoint

    if mode == "fs_log":
        # The snapshot no longer holds a cursor per consumed aggregate
        # (about 25 bytes each: ~50 KB here). It may still hold the few
        # written since the last checkpoint.
        snap = next(Path(b.data_dir, "queues").glob("*/snapshots/snapshot.bin"))
        assert snap.stat().st_size < n * 25 // 5, snap.stat().st_size

    b.restart()
    assert consume(b, 10, timeout=1.5) == [], "nothing is redelivered after the restart"

    # The aggregates keep working: their next events arrive once.
    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    for i in range(0, n, 400):
        publish(ch, "pedidos.log", "pedido.pago", b"v1", agg=f"order-{i}", expected=1)
    c.close()
    got = consume(b, 100, timeout=2)
    assert sorted(got) == sorted((f"order-{i}", 2) for i in range(0, n, 400))


def test_replay_delivers_events_the_queue_never_received(make_broker):
    """The cursor is the highest acknowledged offset, not the set of them:
    before #47 it hid older events that only a new binding matches."""
    b = make_broker()
    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    declare(ch, {}, key="k1")
    publish(ch, "pedidos.log", "k2", b"a-v1", agg="A", expected=0)  # offset 1, not routed
    publish(ch, "pedidos.log", "k1", b"a-v2", agg="A", expected=1)  # offset 2, routed
    c.close()
    assert consume(b, 1) == [("A", 2)]
    time.sleep(1)  # checkpoint past offset 2

    c = b.connect()
    ch = c.channel()
    ch.queue_bind(Q, "pedidos.log", "k2", arguments={"x-replay-from": 1})
    c.close()
    assert consume(b, 5, timeout=2) == [("A", 1)]
