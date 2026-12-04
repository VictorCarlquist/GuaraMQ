"""ACK cursors below the checkpoint are pruned (#47): a queue does not keep
one entry per aggregate it ever consumed."""

import time
from pathlib import Path

import pytest

from test_paging import consume
from test_phase2 import MODES, backend_args
from test_pika import publish

Q = "fila.faturamento"


def checkpoint(b, exchange="pedidos.log"):
    _, ins = b.http(f"/admin/queues/{Q}/inspect")
    return next((x["checkpoint"] for x in ins["backlog"] if x["exchange"] == exchange), 0)


def wait_checkpoint_past(b, offset, timeout=10):
    """Waits for the sweeper tick to checkpoint the queue past `offset`
    (the checkpoint is what prunes the cursors)."""
    deadline = time.time() + timeout
    while (cp := checkpoint(b)) <= offset:
        assert time.time() < deadline, f"checkpoint stuck at {cp}, expected past {offset}"
        time.sleep(0.05)


def declare(ch, ex_args, key="pedido.pago"):
    ch.exchange_declare("pedidos.log", "direct", durable=True, arguments=ex_args)
    ch.queue_declare(Q, durable=True)
    ch.queue_bind(Q, "pedidos.log", key)


@pytest.mark.parametrize("mode", MODES)
def test_consumed_aggregates_leave_no_state_behind(make_broker, mode):
    args, ex_args = backend_args(mode)
    # Snapshot on every WAL append: the checkpoint's own record rewrites
    # it, so the file reflects the pruned state rather than whatever was
    # acknowledged since the previous checkpoint.
    b = make_broker(*args, "--wal-snapshot-every", "1")
    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    declare(ch, ex_args)
    n = 2000
    for i in range(n):
        publish(ch, "pedidos.log", "pedido.pago", b"v0", agg=f"order-{i}", expected=0)
    c.close()
    assert len(consume(b, n, prefetch=500)) == n
    wait_checkpoint_past(b, n)  # everything acknowledged: checkpoint at n + 1

    if mode == "fs_log":
        # No cursor survives the checkpoint (before #47: one per consumed
        # aggregate, about 25 bytes each, ~50 KB here). The snapshot is
        # written after the checkpoint is visible, hence the short wait.
        snap = next(Path(b.data_dir, "queues").glob("*/snapshots/snapshot.bin"))
        deadline = time.time() + 5
        while snap.stat().st_size >= 1024 and time.time() < deadline:
            time.sleep(0.05)
        assert snap.stat().st_size < 1024, snap.stat().st_size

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
    wait_checkpoint_past(b, 2)  # prunes the cursor of A at offset 2

    c = b.connect()
    ch = c.channel()
    ch.queue_bind(Q, "pedidos.log", "k2", arguments={"x-replay-from": 1})
    c.close()
    assert consume(b, 5, timeout=2) == [("A", 1)]
