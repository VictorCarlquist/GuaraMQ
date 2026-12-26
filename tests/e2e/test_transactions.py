"""AMQP transactions (tx.select / tx.commit / tx.rollback): atomic publish
+ ack, exactly-once consume→transform→produce, recovery of a commit cut by
a crash, expired locks and Multi-Raft group rules."""

import signal
import threading
import time

import pika
import pytest
from pika.exceptions import ChannelClosedByBroker

from test_multi_raft import MultiCluster
from test_pika import drain, publish
from test_raft import connect_retry


def setup(ch, qargs=None):
    ch.exchange_declare("tx.in", "direct", durable=True)
    ch.exchange_declare("tx.out", "direct", durable=True)
    ch.queue_declare("tx.in.q", durable=True, arguments=qargs or {})
    ch.queue_declare("tx.out.q", durable=True)
    ch.queue_bind("tx.in.q", "tx.in", "k")
    ch.queue_bind("tx.out.q", "tx.out", "k")


def bodies(ch, q, n, timeout=8):
    return sorted(b.decode() for _, _, b in drain(ch, q, n, timeout=timeout))


def test_commit_publishes_and_rollback_discards(broker):
    c = broker.connect()
    ch = c.channel()
    setup(ch)
    ch.tx_select()
    for i in range(3):
        publish(ch, "tx.out", "k", f"rolled-{i}".encode(), agg=f"r{i}")
    ch.tx_rollback()
    for i in range(2):
        publish(ch, "tx.out", "k", f"kept-{i}".encode(), agg=f"k{i}")
    ch.tx_commit()
    other = c.channel()
    assert bodies(other, "tx.out.q", 5, timeout=3) == ["kept-0", "kept-1"]
    # confirm.select is refused on a transactional channel.
    with pytest.raises(ChannelClosedByBroker) as e:
        ch.confirm_delivery()
    assert e.value.reply_code == 406
    c.close()


def test_consume_transform_produce_is_exactly_once(broker):
    c = broker.connect()
    ch = c.channel()
    setup(ch)
    ch.confirm_delivery()
    for i in range(20):
        publish(ch, "tx.in", "k", f"in-{i}".encode(), agg=f"in-{i}")
    work = c.channel()
    work.basic_qos(prefetch_count=1)
    work.tx_select()
    done = 0
    rolled_back = False
    for method, props, body in work.consume("tx.in.q", inactivity_timeout=2):
        if method is None:
            break
        publish(work, "tx.out", "k", b"out-" + body, agg="out-" + body.decode())
        work.basic_ack(method.delivery_tag)
        if not rolled_back and done == 5:
            # Undone: no output, the input is still unacked; reject it so it
            # comes back.
            work.tx_rollback()
            rolled_back = True
            work.basic_nack(method.delivery_tag, requeue=True)
            work.tx_commit()
            continue
        work.tx_commit()
        done += 1
        if done == 20:
            break
    work.cancel()
    other = c.channel()
    outs = bodies(other, "tx.out.q", 25, timeout=3)
    assert outs == sorted(f"out-in-{i}" for i in range(20)), outs
    assert drain(other, "tx.in.q", 1, timeout=1) == []
    c.close()


def test_expired_lock_fails_the_commit_and_publishes_nothing(broker):
    c = broker.connect()
    ch = c.channel()
    setup(ch, qargs={"x-ack-timeout-ms": 300})
    ch.confirm_delivery()
    publish(ch, "tx.in", "k", b"slow", agg="slow")
    work = c.channel()
    work.tx_select()
    method, _, body = next(work.consume("tx.in.q", inactivity_timeout=3))
    time.sleep(1.0)  # the lock expires and the event goes back to the queue
    publish(work, "tx.out", "k", b"out-slow", agg="out-slow")
    work.basic_ack(method.delivery_tag)
    with pytest.raises(ChannelClosedByBroker) as e:
        work.tx_commit()
    assert e.value.reply_code == 406
    c2 = broker.connect()  # pika re-raises the closed channel on `c`
    other = c2.channel()
    assert drain(other, "tx.out.q", 1, timeout=1.5) == []
    assert bodies(other, "tx.in.q", 1) == ["slow"]
    c2.close()


def test_commits_cut_by_a_crash_are_completed_or_absent(make_broker):
    """SIGKILL in the middle of a stream of commits: after the restart every
    input is either fully processed (output present once, input acked) or
    untouched (redelivered); reprocessing the rest yields each output once."""
    b = make_broker()
    c = b.connect()
    ch = c.channel()
    setup(ch)
    ch.confirm_delivery()
    n = 300
    for i in range(n):
        publish(ch, "tx.in", "k", f"in-{i}".encode(), agg=f"in-{i}")
    c.close()

    def worker():
        try:
            conn = b.connect()
            w = conn.channel()
            w.basic_qos(prefetch_count=10)
            w.tx_select()
            for method, _, body in w.consume("tx.in.q", inactivity_timeout=2):
                if method is None:
                    break
                publish(w, "tx.out", "k", b"out-" + body, agg="out-" + body.decode())
                w.basic_ack(method.delivery_tag)
                w.tx_commit()
        except Exception:
            pass  # the broker is killed underneath

    t = threading.Thread(target=worker, daemon=True)
    t.start()
    time.sleep(1.5)
    b.kill(signal.SIGKILL)
    t.join(timeout=10)
    b.start()

    conn = b.connect()
    w = conn.channel()
    w.tx_select()
    for method, _, body in w.consume("tx.in.q", inactivity_timeout=2):
        if method is None:
            break
        publish(w, "tx.out", "k", b"out-" + body, agg="out-" + body.decode())
        w.basic_ack(method.delivery_tag)
        w.tx_commit()
    w.cancel()
    other = conn.channel()
    outs = [x.decode() for _, _, x in drain(other, "tx.out.q", n + 50, timeout=5)]
    assert len(outs) == len(set(outs)), "duplicate outputs"
    assert sorted(outs) == sorted(f"out-in-{i}" for i in range(n))
    conn.close()


def test_multi_raft_transactions_stay_inside_one_group():
    c = MultiCluster(3)
    try:
        leaders = c.leaders()
        node = c.nodes[0]
        g = next(g for g, l in leaders.items() if l is not node)  # remote leader
        tag = c.tag_for(node, g)
        other = c.tag_for(node, (g + 1) % c.groups)
        conn = connect_retry(node)
        ch = conn.channel()
        for t in (tag, other):
            ch.exchange_declare(f"{{{t}}}.x", "direct", durable=True)
            ch.queue_declare(f"{{{t}}}.q", durable=True)
            ch.queue_bind(f"{{{t}}}.q", f"{{{t}}}.x", "k")
        ch.tx_select()
        publish(ch, f"{{{tag}}}.x", "k", b"same-group", agg="a1")
        ch.tx_commit()
        assert bodies(conn.channel(), f"{{{tag}}}.q", 1) == ["same-group"]
        publish(ch, f"{{{tag}}}.x", "k", b"x", agg="a2")
        publish(ch, f"{{{other}}}.x", "k", b"y", agg="a3")
        with pytest.raises(ChannelClosedByBroker) as e:
            ch.tx_commit()
        assert e.value.reply_code == 406
        conn.close()
    finally:
        c.close()


@pytest.mark.parametrize("point", ["tx-after-intent:4", "tx-after-publish:4"])
def test_pending_intent_is_completed_on_restart(make_broker, point):
    """The process dies right after the intent (nothing applied) or right
    after the publishes (acks not applied): the restart completes the
    commit — outputs once, inputs acked."""
    import os
    os.environ["GUARAMQ_CRASH_POINT"] = point
    try:
        b = make_broker()
    finally:
        del os.environ["GUARAMQ_CRASH_POINT"]
    c = b.connect()
    ch = c.channel()
    setup(ch)
    ch.confirm_delivery()
    for i in range(10):
        publish(ch, "tx.in", "k", f"in-{i}".encode(), agg=f"in-{i}")
    w = c.channel()
    w.basic_qos(prefetch_count=1)
    w.tx_select()
    committed = 0
    with pytest.raises(Exception):
        for method, _, body in w.consume("tx.in.q", inactivity_timeout=3):
            assert method is not None
            publish(w, "tx.out", "k", b"out-" + body, agg="out-" + body.decode())
            w.basic_ack(method.delivery_tag)
            w.tx_commit()
            committed += 1
    assert committed == 3, committed
    assert b.proc.wait(timeout=10) == 99
    b.start()  # without the crash point
    assert "transação pendente após falha: concluindo" in b.log()
    conn = b.connect()
    w = conn.channel()
    w.tx_select()
    for method, _, body in w.consume("tx.in.q", inactivity_timeout=2):
        if method is None:
            break
        publish(w, "tx.out", "k", b"out-" + body, agg="out-" + body.decode())
        w.basic_ack(method.delivery_tag)
        w.tx_commit()
    w.cancel()
    other = conn.channel()
    outs = [x.decode() for _, _, x in drain(other, "tx.out.q", 30, timeout=4)]
    assert sorted(outs) == sorted(f"out-in-{i}" for i in range(10)), outs
    conn.close()


def test_reapplied_ack_spares_the_same_offset_of_another_exchange(make_broker, monkeypatch):
    """The process dies after the acks and before the `done` marker, so the
    restart applies the ack again. The queue is bound to two exchanges and
    the pending event has the aggregate and the offset of the acked one: it
    must still be delivered."""
    monkeypatch.setenv("GUARAMQ_CRASH_POINT", "tx-after-acks:1")
    b = make_broker()
    monkeypatch.delenv("GUARAMQ_CRASH_POINT")
    c = b.connect()
    ch = c.channel()
    ch.queue_declare("tx.two.q", durable=True)
    for x in ("tx.a", "tx.b"):
        ch.exchange_declare(x, "direct", durable=True)
        ch.queue_bind("tx.two.q", x, "k")
    ch.confirm_delivery()
    for x in ("tx.a", "tx.b"):  # offset 1 in each exchange
        publish(ch, x, "k", x.encode(), agg="same")
    w = c.channel()
    w.basic_qos(prefetch_count=1)
    w.tx_select()
    method, _, body = next(w.consume("tx.two.q", inactivity_timeout=3))
    assert body == b"tx.a"
    w.basic_ack(method.delivery_tag)
    with pytest.raises(Exception):
        w.tx_commit()
    assert b.proc.wait(timeout=10) == 99
    b.start()  # without the crash point
    assert "transação pendente após falha: concluindo" in b.log()
    conn = b.connect()
    assert bodies(conn.channel(), "tx.two.q", 2, timeout=3) == ["tx.b"]
    conn.close()
