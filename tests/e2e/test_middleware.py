"""Tests for the Python consumer middleware (clients/python)."""

import os
import signal
import sqlite3
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "clients", "python"))

from guaramq_consumer import GuaraConsumer, StaleDelivery  # noqa: E402
from test_pika import publish, setup_direct  # noqa: E402


class Props:
    def __init__(self, headers):
        self.headers = headers


def test_rejects_zombie_and_duplicates():
    db = sqlite3.connect(":memory:")
    seen = []
    c = GuaraConsumer.__new__(GuaraConsumer)
    c.queue, c.db, c.contiguous, c.p = "q", db, False, "?"
    c.handler = lambda cur, agg, v, props, body: seen.append((agg, v))
    from guaramq_consumer import SCHEMA
    for s in SCHEMA:
        db.execute(s)
    assert c.process(None, Props({"x-aggregate-id": "a", "x-event-version": 1, "x-lock-epoch": 10}), b"")
    assert not c.process(None, Props({"x-aggregate-id": "a", "x-event-version": 1, "x-lock-epoch": 11}), b"")
    # Version gap (filtered exchange) is accepted with monotonic validation.
    assert c.process(None, Props({"x-aggregate-id": "a", "x-event-version": 3, "x-lock-epoch": 12}), b"")
    for bad in ({"x-event-version": 2, "x-lock-epoch": 13}, {"x-event-version": 4, "x-lock-epoch": 5}):
        try:
            c.process(None, Props({"x-aggregate-id": "a", **bad}), b"")
            raise AssertionError("zombie write accepted")
        except StaleDelivery:
            pass
    assert seen == [("a", 1), ("a", 3)]


def test_end_to_end_with_graceful_sigterm(broker, tmp_path):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch, queue="q.mw")
    ch.confirm_delivery()
    for v in range(10):
        publish(ch, "pedidos.log", "pedido.pago", b"x", agg="m", expected=v)
    conn.close()

    db = sqlite3.connect(str(tmp_path / "proj.db"), check_same_thread=False)
    db.execute("CREATE TABLE totals (aggregate_id TEXT PRIMARY KEY, n INT)")
    db.commit()

    def handler(cur, agg, version, props, body):
        cur.execute("INSERT INTO totals VALUES (?, 1) ON CONFLICT(aggregate_id) DO UPDATE SET n = n + 1", (agg,))

    wconn = broker.connect()
    consumer = GuaraConsumer(wconn.channel(), "q.mw", db, handler)
    t = threading.Thread(target=consumer.run, kwargs={"install_sigterm": False})
    t.start()
    deadline = time.time() + 10
    while time.time() < deadline:
        if db.execute("SELECT n FROM totals").fetchone() == (10,):
            break
        time.sleep(0.1)
    consumer.stop(signal.SIGTERM, None)
    t.join(10)
    assert not t.is_alive()
    assert db.execute("SELECT n FROM totals").fetchone() == (10,)
    assert db.execute("SELECT last_version FROM aggregate_cursor").fetchone() == (10,)
    time.sleep(0.3)
    _, m = broker.http("/keda/queues/q.mw")
    assert m["in_flight"] == 0 and m["messages_ready"] == 0
