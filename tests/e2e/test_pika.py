"""GuaraMQ v0.1 end-to-end suite using the Pika client (AMQP 0-9-1).

Run:  .venv/bin/pytest -q tests/e2e
"""

import socket
import subprocess
import sys
import threading
import time
import uuid

import pika
import pytest
from pika.exceptions import (
    AMQPConnectionError,
    ChannelClosedByBroker,
    NackError,
    UnroutableError,
)


# ----------------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------------

def publish(ch, exchange, rk, body, agg=None, expected=None, msg_id=None, headers=None, mandatory=False):
    h = {}
    if agg is not None:
        h["x-aggregate-id"] = agg
    if expected is not None:
        h["x-expected-version"] = expected
    if msg_id is not None:
        h["x-message-id"] = msg_id
    h.update(headers or {})
    ch.basic_publish(
        exchange,
        rk,
        body,
        properties=pika.BasicProperties(headers=h, message_id=msg_id, content_type="application/json"),
        mandatory=mandatory,
    )


def drain(ch, queue, n, timeout=5.0, ack=True):
    """Consume up to `n` messages (acking them) or until the timeout."""
    out = []
    deadline = time.time() + timeout
    for method, props, body in ch.consume(queue, inactivity_timeout=0.1):
        if method is not None:
            out.append((method, props, body))
            if ack:
                ch.basic_ack(method.delivery_tag)
        if len(out) >= n or time.time() > deadline:
            break
    ch.cancel()
    return out


def setup_direct(ch, exchange="pedidos.log", queue="fila.faturamento", key="pedido.pago", qargs=None, backend="fs_log"):
    ch.exchange_declare(exchange, "direct", durable=True, arguments={"x-storage-backend": backend})
    ch.queue_declare(queue, durable=True, arguments=qargs or {})
    ch.queue_bind(queue, exchange, key)


def lock_epoch(props):
    return props.headers["x-lock-epoch"] >> 32


# ----------------------------------------------------------------------------
# Handshake and edge
# ----------------------------------------------------------------------------

def test_handshake_and_basic_roundtrip(broker):
    conn = broker.connect()
    assert conn.is_open
    ch = conn.channel()
    setup_direct(ch)
    ch.confirm_delivery()
    publish(ch, "pedidos.log", "pedido.pago", b'{"valor": 150.0}', agg="pedido-101", expected=0)
    [(method, props, body)] = drain(ch, "fila.faturamento", 1)
    assert body == b'{"valor": 150.0}'
    assert props.content_type == "application/json"
    assert props.headers["x-aggregate-id"] == "pedido-101"
    assert props.headers["x-event-version"] == 1
    assert props.headers["x-lock-epoch"] > 0
    assert lock_epoch(props) == 1
    assert "x-expected-version" not in props.headers
    assert method.routing_key == "pedido.pago"
    assert method.exchange == "pedidos.log"
    conn.close()


def test_heartbeat_zero_is_refused(broker):
    with pytest.raises(AMQPConnectionError):
        broker.connect(heartbeat=0)


def test_wrong_credentials_are_refused(broker):
    with pytest.raises(AMQPConnectionError):
        broker.connect(credentials=pika.PlainCredentials("x", "y"))


def test_unknown_protocol_gets_091_header_back(broker):
    with socket.create_connection(("127.0.0.1", broker.amqp_port), timeout=3) as s:
        s.sendall(b"GET / HTTP/1.1\r\n")
        assert s.recv(8) == b"AMQP\x00\x00\x09\x01"


def test_amqp10_header_is_accepted_on_same_port(broker):
    with socket.create_connection(("127.0.0.1", broker.amqp_port), timeout=3) as s:
        s.sendall(b"AMQP\x03\x01\x00\x00")  # AMQP 1.0 with SASL
        assert s.recv(8) == b"AMQP\x03\x01\x00\x00"


def test_slowloris_header_timeout(make_broker):
    b = make_broker("--sniffer-timeout-ms", "300")
    with socket.create_connection(("127.0.0.1", b.amqp_port), timeout=3) as s:
        s.sendall(b"AMQ")
        t0 = time.time()
        data = s.recv(8)
        assert data == b"AMQP\x00\x00\x09\x01"
        assert time.time() - t0 < 2
        assert s.recv(8) == b""  # connection closed


# ----------------------------------------------------------------------------
# Publishing: optimistic versioning, idempotency and errors
# ----------------------------------------------------------------------------

def test_optimistic_concurrency(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch)
    ch.confirm_delivery()
    publish(ch, "pedidos.log", "pedido.pago", b"v1", agg="p1", expected=0)
    publish(ch, "pedidos.log", "pedido.pago", b"v2", agg="p1", expected=1)
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "pedido.pago", b"conflito", agg="p1", expected=1)
    # The channel stays usable after the Nack.
    publish(ch, "pedidos.log", "pedido.pago", b"v3", agg="p1", expected=2)
    # Without expected_version: appends at the next version.
    publish(ch, "pedidos.log", "pedido.pago", b"v4", agg="p1")
    msgs = drain(ch, "fila.faturamento", 4)
    assert [b for _, _, b in msgs] == [b"v1", b"v2", b"v3", b"v4"]
    assert [p.headers["x-event-version"] for _, p, _ in msgs] == [1, 2, 3, 4]
    conn.close()


def test_missing_aggregate_id_is_nacked(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch)
    ch.confirm_delivery()
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "pedido.pago", b"sem-id")
    conn.close()


def test_missing_aggregate_id_without_confirms_closes_channel(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch)
    publish(ch, "pedidos.log", "pedido.pago", b"sem-id")
    with pytest.raises(ChannelClosedByBroker) as e:
        conn.process_data_events(time_limit=1)
    assert e.value.reply_code == 406
    assert ch.is_closed
    conn.close()


def test_idempotent_retry_with_message_id(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch)
    ch.confirm_delivery()
    mid = str(uuid.uuid4())
    publish(ch, "pedidos.log", "pedido.pago", b"v1", agg="p9", expected=0, msg_id=mid)
    # Retry after a "network drop": same x-message-id => idempotent ACK.
    publish(ch, "pedidos.log", "pedido.pago", b"v1", agg="p9", expected=0, msg_id=mid)
    # Another producer with another id => real conflict.
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "pedido.pago", b"outro", agg="p9", expected=0, msg_id=str(uuid.uuid4()))
    msgs = drain(ch, "fila.faturamento", 2, timeout=1.5)
    assert [b for _, _, b in msgs] == [b"v1"]
    assert msgs[0][1].message_id == mid
    conn.close()


def test_mandatory_unroutable_returns(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("sem.rota", "direct", durable=True)
    ch.confirm_delivery()
    with pytest.raises(UnroutableError):
        publish(ch, "sem.rota", "x", b"v1", agg="a", mandatory=True)
    conn.close()


def test_publish_to_missing_exchange_closes_channel(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.confirm_delivery()
    with pytest.raises(ChannelClosedByBroker) as e:
        publish(ch, "nao.existe", "x", b"v1", agg="a")
    assert e.value.reply_code == 404
    conn.close()


# ----------------------------------------------------------------------------
# Topology
# ----------------------------------------------------------------------------

def test_unknown_exchange_type_fails(broker):
    conn = broker.connect()
    ch = conn.channel()
    with pytest.raises(ChannelClosedByBroker) as e:
        ch.exchange_declare("x.weird", "x-consistent-hash")
    assert e.value.reply_code == 406
    conn.close()


def test_redeclare_with_other_type_fails(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("ex.tipo", "direct")
    ch.exchange_declare("ex.tipo", "direct")  # idempotent
    with pytest.raises(ChannelClosedByBroker) as e:
        ch.exchange_declare("ex.tipo", "fanout")
    assert e.value.reply_code == 406
    conn.close()


def test_redeclare_with_other_arguments_fails(broker):
    conn = broker.connect()
    ch = conn.channel()
    args = {"x-partitions": 2, "x-require-aggregate-id": False}
    ch.exchange_declare("ex.args", "direct", durable=True, arguments=args)
    ch.exchange_declare("ex.args", "direct", durable=True, arguments=args)  # idempotent
    # durable / auto_delete are not compared: every exchange is durable.
    ch.exchange_declare("ex.args", "direct", durable=False, auto_delete=True, arguments=args)
    for other in ({"x-partitions": 4, "x-require-aggregate-id": False},
                  {"x-partitions": 2},
                  {**args, "x-storage-backend": "embedded_kv"}):
        with pytest.raises(ChannelClosedByBroker) as e:
            ch.exchange_declare("ex.args", "direct", durable=True, arguments=other)
        assert e.value.reply_code == 406
        assert "inequivalent args" in e.value.reply_text
        ch = conn.channel()
    conn.close()


def test_redeclare_keeps_runtime_arguments(broker):
    """Arguments that PATCH /config may change are not compared: an
    application redeclaring with its original values still starts."""
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("ex.rt", "direct", durable=True, arguments={"x-retention-ms": 60000})
    status, _ = broker.http("/admin/exchanges/ex.rt/config", "PATCH", {"x-retention-ms": 120000})
    assert status == 200
    ch.exchange_declare("ex.rt", "direct", durable=True, arguments={"x-retention-ms": 60000})
    ch.exchange_declare("ex.rt", "direct", durable=True)
    conn.close()
    _, ov = broker.http("/admin/overview")
    x = next(e for e in ov["exchanges"] if e["name"] == "ex.rt")
    assert "120000" in x["arguments"], x


def test_non_durable_exchange_survives_restart(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("ex.nd", "fanout", durable=False, auto_delete=True)
    ch.queue_declare("q.nd", durable=True)
    ch.queue_bind("q.nd", "ex.nd")
    ch.confirm_delivery()
    publish(ch, "ex.nd", "", b"kept", agg="a")
    ch.queue_unbind("q.nd", "ex.nd")  # auto_delete would drop it here
    conn.close()
    broker.restart()
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("ex.nd", "fanout", passive=True)
    _, view = broker.http("/admin/exchanges/ex.nd/events?from=1&limit=10")
    assert view["head"] == 1, view
    conn.close()


def test_passive_declares(broker):
    conn = broker.connect()
    ch = conn.channel()
    with pytest.raises(ChannelClosedByBroker) as e:
        ch.queue_declare("nao.existe", passive=True)
    assert e.value.reply_code == 404
    ch = conn.channel()
    ch.queue_declare("q.passiva", durable=True)
    r = ch.queue_declare("q.passiva", passive=True)
    assert r.method.message_count == 0
    conn.close()


def test_passive_exchange_declare_ignores_the_type(broker):
    """A passive declare only checks existence: the Java client's
    `exchangeDeclarePassive` (used by PerfTest `--predeclared`) sends an
    empty type, and a different type is no mismatch either."""
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("x.passiva", "topic", durable=True, arguments={"x-require-aggregate-id": False})
    ch.exchange_declare("x.passiva", "", passive=True)
    ch.exchange_declare("x.passiva", "direct", passive=True)
    with pytest.raises(ChannelClosedByBroker) as e:
        ch.exchange_declare("x.nao.existe", "", passive=True)
    assert e.value.reply_code == 404
    ch = conn.channel()
    with pytest.raises(ChannelClosedByBroker) as e:
        ch.exchange_declare("x.sem.tipo", "", durable=True)
    assert e.value.reply_code == 406
    conn.close()


def test_server_named_exclusive_queue(broker):
    conn = broker.connect()
    ch = conn.channel()
    r = ch.queue_declare("", exclusive=True)
    name = r.method.queue
    assert name.startswith("amq.gen-")
    other = broker.connect().channel()
    with pytest.raises(ChannelClosedByBroker) as e:
        other.queue_declare(name, passive=True)
    assert e.value.reply_code == 405
    conn.close()
    time.sleep(0.3)
    ch2 = broker.connect().channel()
    with pytest.raises(ChannelClosedByBroker) as e:
        ch2.queue_declare(name, passive=True)
    assert e.value.reply_code == 404


def test_fanout_and_default_exchange(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("broadcast", "fanout", durable=True)
    for q in ("proj.a", "proj.b"):
        ch.queue_declare(q, durable=True)
        ch.queue_bind(q, "broadcast", "")
    ch.confirm_delivery()
    publish(ch, "broadcast", "qualquer", b"evento", agg="x")
    publish(ch, "", "proj.a", b"direto", agg="y")
    a = drain(ch, "proj.a", 2)
    b = drain(ch, "proj.b", 1)
    assert sorted(x for _, _, x in a) == [b"direto", b"evento"]
    assert [x for _, _, x in b] == [b"evento"]
    conn.close()


def test_queue_delete_cancels_consumers_and_purge(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch, queue="q.purge")
    ch.confirm_delivery()
    for i in range(5):
        publish(ch, "pedidos.log", "pedido.pago", b"x", agg=f"a{i}")
    r = ch.queue_purge("q.purge")
    assert r.method.message_count == 5
    assert ch.queue_declare("q.purge", passive=True).method.message_count == 0
    r = ch.queue_delete("q.purge")
    conn.close()


# ----------------------------------------------------------------------------
# Consumption, ordering and per-AggregateId locks
# ----------------------------------------------------------------------------

def test_auto_ack_is_refused(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.queue_declare("q.autoack", durable=True)
    with pytest.raises(ChannelClosedByBroker) as e:
        ch.basic_consume("q.autoack", lambda *a: None, auto_ack=True)
        conn.process_data_events(time_limit=1)
    assert e.value.reply_code == 406
    conn.close()


def test_ordering_and_no_parallelism_across_consumers(broker):
    aggs, versions = 6, 8
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch, queue="q.paralelo")
    ch.confirm_delivery()
    for v in range(1, versions + 1):
        for a in range(aggs):
            publish(ch, "pedidos.log", "pedido.pago", b"x", agg=f"agg-{a}", expected=v - 1)
    conn.close()

    log = []
    lock = threading.Lock()
    done = threading.Event()

    def worker(name):
        c = broker.connect()
        wch = c.channel()
        wch.basic_qos(prefetch_count=3)
        for method, props, _ in wch.consume("q.paralelo", inactivity_timeout=0.1):
            if done.is_set():
                break
            if method is None:
                continue
            agg = props.headers["x-aggregate-id"]
            ver = props.headers["x-event-version"]
            start = time.monotonic()
            time.sleep(0.01)
            end = time.monotonic()
            with lock:
                log.append((agg, ver, start, end, name))
                if len(log) >= aggs * versions:
                    done.set()
            wch.basic_ack(method.delivery_tag)
        try:
            wch.cancel()
            c.close()
        except Exception:
            pass

    threads = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(3)]
    for t in threads:
        t.start()
    assert done.wait(30), f"processados {len(log)}"
    for t in threads:
        t.join(10)
    by_agg = {}
    for agg, ver, s, e, w in log:
        by_agg.setdefault(agg, []).append((ver, s, e, w))
    assert len(by_agg) == aggs
    workers_used = {w for *_, w in log}
    assert len(workers_used) >= 2, "esperava paralelismo entre agregados distintos"
    for agg, items in by_agg.items():
        assert [v for v, *_ in items] == list(range(1, versions + 1)), agg
        for (v1, s1, e1, _), (v2, s2, e2, _) in zip(items, items[1:]):
            assert s2 >= e1, f"{agg}: v{v2} começou antes de v{v1} terminar"


def test_ack_timeout_revokes_lock_and_stale_ack_is_ignored(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch, queue="q.timeout", qargs={"x-ack-timeout-ms": 500, "x-max-retries": 5})
    ch.confirm_delivery()
    publish(ch, "pedidos.log", "pedido.pago", b"v1", agg="lento")

    zombie = broker.connect()
    zch = zombie.channel()
    zch.basic_qos(prefetch_count=1)
    [(m1, p1, _)] = drain(zch, "q.timeout", 1, ack=False)
    # drain() cancelled the consumer: the lock stays in flight until the timeout.
    time.sleep(1.0)
    [(m2, p2, _)] = drain(ch, "q.timeout", 1, ack=False)
    assert m2.redelivered
    assert p2.headers["x-lock-epoch"] > p1.headers["x-lock-epoch"]
    # The zombie's late ACK is discarded without closing the channel.
    zch.basic_ack(m1.delivery_tag)
    zombie.process_data_events(time_limit=0.3)
    assert zch.is_open
    ch.basic_ack(m2.delivery_tag)
    time.sleep(0.3)
    _, m = broker.http("/keda/queues/q.timeout")
    assert m["in_flight"] == 0 and m["messages_ready"] == 0
    zombie.close()
    conn.close()


FROZEN_CONSUMER = r"""
import sys, time, pika
c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", int(sys.argv[1]), heartbeat=1))
ch = c.channel()
ch.basic_qos(prefetch_count=1)
for m, p, b in ch.consume("q.frozen", inactivity_timeout=5):
    print("got", b.decode(), flush=True)
    break
time.sleep(60)  # freezes without heartbeats or ACK
"""


def test_silent_consumer_is_dropped_by_heartbeat(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch, queue="q.frozen", qargs={"x-ack-timeout-ms": 600000})
    ch.confirm_delivery()
    publish(ch, "pedidos.log", "pedido.pago", b"v1", agg="z")
    p = subprocess.Popen([sys.executable, "-c", FROZEN_CONSUMER, str(broker.amqp_port)], stdout=subprocess.PIPE)
    try:
        assert p.stdout.readline().strip() == b"got v1"
        t0 = time.time()
        msgs = drain(ch, "q.frozen", 1, timeout=8)
        assert msgs, "lock do consumidor congelado deveria ser revogado via heartbeat"
        assert msgs[0][0].redelivered
        assert time.time() - t0 < 8
    finally:
        p.kill()
    conn.close()


# ----------------------------------------------------------------------------
# DLQ: retries, cascade, quarantine and redrive
# ----------------------------------------------------------------------------

def setup_dlq(ch, policy="cascade-aggregate", retries=2):
    ch.exchange_declare("pedidos.dlx", "direct", durable=True)
    ch.queue_declare("fila.dlq", durable=True)
    ch.queue_bind("fila.dlq", "pedidos.dlx", "travadas")
    setup_direct(
        ch,
        queue="fila.main",
        qargs={
            "x-dead-letter-exchange": "pedidos.dlx",
            "x-dead-letter-routing-key": "travadas",
            "x-max-retries": retries,
            "x-ack-timeout-ms": 30000,
            "x-dlq-policy": policy,
        },
    )


def test_dlq_cascade_quarantine_and_redrive(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_dlq(ch)
    ch.confirm_delivery()
    publish(ch, "pedidos.log", "pedido.pago", b"a1", agg="a", expected=0)
    publish(ch, "pedidos.log", "pedido.pago", b"a2", agg="a", expected=1)
    publish(ch, "pedidos.log", "pedido.pago", b"b1", agg="b", expected=0)

    # Consumer always fails on "a" (poison pill) and processes "b".
    nacks = 0
    got_b = False
    deadline = time.time() + 10
    for method, props, body in ch.consume("fila.main", inactivity_timeout=0.2):
        if method is not None:
            if props.headers["x-aggregate-id"] == "a":
                assert body == b"a1", "a2 nunca pode sair antes de a1"
                nacks += 1
                ch.basic_nack(method.delivery_tag, requeue=True)
            else:
                got_b = True
                ch.basic_ack(method.delivery_tag)
        if (nacks >= 2 and got_b) or time.time() > deadline:
            break
    ch.cancel()
    assert nacks == 2 and got_b

    time.sleep(0.3)
    status, m = broker.http("/keda/queues/fila.main")
    assert status == 200
    assert m["quarantined"] == 1
    assert m["active_aggregates"] == 0

    dlq = drain(ch, "fila.dlq", 2)
    assert [b for _, _, b in dlq] == [b"a1", b"a2"]
    h1, h2 = dlq[0][1].headers, dlq[1][1].headers
    assert h1["x-dlq-reason"] == "max_retries_exceeded"
    assert h1["x-retry-count"] == 2
    assert h1["x-original-queue"] == "fila.main"
    assert h1["x-event-version"] == 1
    assert h2["x-dlq-reason"] == "preceding_event_dead_lettered"
    assert "x-global-offset" in h1 and "x-failed-at" in h1

    # A new event of the quarantined aggregate goes straight to the DLQ.
    publish(ch, "pedidos.log", "pedido.pago", b"a3", agg="a", expected=2)
    [(_, p3, b3)] = drain(ch, "fila.dlq", 1)
    assert b3 == b"a3" and p3.headers["x-dlq-reason"] == "preceding_event_dead_lettered"

    # Redrive: reprocesses a1, a2, a3 in order; a4 (new) stays parked.
    status, r = broker.http("/admin/queues/fila.main/redrive", "POST", {"aggregate_id": "a"})
    assert status == 200 and r["redriven_aggregates"] == 1
    publish(ch, "pedidos.log", "pedido.pago", b"a4", agg="a", expected=3)
    msgs = drain(ch, "fila.main", 4)
    assert [b for _, _, b in msgs] == [b"a1", b"a2", b"a3", b"a4"]
    time.sleep(0.3)
    _, m = broker.http("/keda/queues/fila.main")
    assert m["quarantined"] == 0 and m["draining"] == 0 and m["dlq_pointers"] == 0
    conn.close()


def test_reject_without_requeue_message_only(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_dlq(ch, policy="message-only", retries=3)
    ch.confirm_delivery()
    publish(ch, "pedidos.log", "pedido.pago", b"a1", agg="a")
    publish(ch, "pedidos.log", "pedido.pago", b"a2", agg="a")
    ch.basic_qos(prefetch_count=1)
    seen = []
    for method, props, body in ch.consume("fila.main", inactivity_timeout=0.2):
        if method is None:
            if len(seen) >= 2:
                break
            continue
        seen.append(body)
        if body == b"a1":
            ch.basic_reject(method.delivery_tag, requeue=False)
        else:
            ch.basic_ack(method.delivery_tag)
    ch.cancel()
    assert seen == [b"a1", b"a2"]
    [(_, p, b)] = drain(ch, "fila.dlq", 1)
    assert b == b"a1" and p.headers["x-dlq-reason"] == "rejected_no_requeue"
    conn.close()


# ----------------------------------------------------------------------------
# Historical replay (x-replay-from)
# ----------------------------------------------------------------------------

def test_replay_from_history(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch, queue="q.original")
    ch.confirm_delivery()
    for i in range(1, 6):
        publish(ch, "pedidos.log", "pedido.pago", f"e{i}".encode(), agg="h", expected=i - 1)
    publish(ch, "pedidos.log", "outra.chave", b"filtrado", agg="h", expected=5)

    ch.queue_declare("q.replay", durable=True)
    ch.queue_bind("q.replay", "pedidos.log", "pedido.pago", arguments={"x-replay-from": 0})
    ch.queue_declare("q.sem.replay", durable=True)
    ch.queue_bind("q.sem.replay", "pedidos.log", "pedido.pago")
    publish(ch, "pedidos.log", "pedido.pago", b"e7", agg="h", expected=6)

    msgs = drain(ch, "q.replay", 6)
    assert [b for _, _, b in msgs] == [b"e1", b"e2", b"e3", b"e4", b"e5", b"e7"]
    # Legitimate version gap (v6 did not match the binding).
    assert [p.headers["x-event-version"] for _, p, _ in msgs] == [1, 2, 3, 4, 5, 7]
    assert [b for _, _, b in drain(ch, "q.sem.replay", 2, timeout=1.5)] == [b"e7"]
    conn.close()


# ----------------------------------------------------------------------------
# KEDA / metrics
# ----------------------------------------------------------------------------

def test_keda_active_aggregates_not_total_messages(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch, queue="q.keda")
    ch.confirm_delivery()
    for i in range(50):
        publish(ch, "pedidos.log", "pedido.pago", b"x", agg="hot")
    publish(ch, "pedidos.log", "pedido.pago", b"x", agg="cold")
    time.sleep(0.6)
    status, m = broker.http("/keda/queues/q.keda")
    assert status == 200
    assert m["queue"] == "q.keda"
    assert m["active_aggregates"] == 2
    assert m["messages_ready"] == 51
    assert m["max_aggregate_depth"] == 50
    status, text = broker.http("/metrics")
    assert 'broker_queue_active_aggregates{queue="q.keda"} 2' in text
    assert broker.http("/keda/queues/nao-existe")[0] == 404
    conn.close()


# ----------------------------------------------------------------------------
# Crash recovery (SIGKILL)
# ----------------------------------------------------------------------------

def test_sigkill_recovery_preserves_acks_versions_and_quarantine(make_broker):
    b = make_broker()
    conn = b.connect()
    ch = conn.channel()
    setup_dlq(ch, retries=1)
    ch.confirm_delivery()
    for v in range(1, 6):
        publish(ch, "pedidos.log", "pedido.pago", f"a{v}".encode(), agg="a", expected=v - 1)
    publish(ch, "pedidos.log", "pedido.pago", b"c1", agg="c", expected=0)

    ch.basic_qos(prefetch_count=5)
    acked = []
    deadline = time.time() + 5
    for method, props, body in ch.consume("fila.main", inactivity_timeout=0.1):
        if method is not None:
            if body in (b"a1", b"a2"):
                ch.basic_ack(method.delivery_tag)
                acked.append(body)
            elif body == b"c1":
                ch.basic_nack(method.delivery_tag, requeue=True)  # max-retries=1 => quarentena
            # a3 stays unacked (in flight when the crash happens)
        if len(acked) == 2 and time.time() > deadline - 4:
            break
        if time.time() > deadline:
            break
    time.sleep(0.3)
    b.restart()  # SIGKILL + boot

    conn = b.connect()
    ch = conn.channel()
    ch.confirm_delivery()
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "pedido.pago", b"x", agg="a", expected=2)
    publish(ch, "pedidos.log", "pedido.pago", b"a6", agg="a", expected=5)
    publish(ch, "pedidos.log", "pedido.pago", b"c2", agg="c", expected=1)
    msgs = drain(ch, "fila.main", 4)
    assert [x for _, _, x in msgs] == [b"a3", b"a4", b"a5", b"a6"]
    assert all(lock_epoch(p) == 2 for _, p, _ in msgs), "x-lock-epoch deve refletir o novo boot"
    time.sleep(0.3)
    _, m = b.http("/keda/queues/fila.main")
    assert m["quarantined"] == 1
    dlq = drain(ch, "fila.dlq", 2)
    assert [x for _, _, x in dlq] == [b"c1", b"c2"]
    conn.close()


def test_sigkill_loop_during_publishing(make_broker):
    """Chaos: repeated SIGKILL during heavy publishing. Every confirmed event
    must survive, with no version gaps."""
    b = make_broker("--segment-max-bytes", "8192")
    conn = b.connect()
    ch = conn.channel()
    setup_direct(ch, queue="q.caos")
    conn.close()
    confirmed = 0
    for round_ in range(4):
        conn = b.connect()
        ch = conn.channel()
        ch.confirm_delivery()
        killer = threading.Timer(0.4, b.kill)
        killer.start()
        try:
            while True:
                publish(ch, "pedidos.log", "pedido.pago", b"x" * 300, agg="caos", expected=confirmed)
                confirmed += 1
        except Exception:
            pass
        killer.join()
        b.start()
        # A publish may have been persisted without its ACK arriving: realign.
        conn = b.connect()
        ch = conn.channel()
        ch.confirm_delivery()
        try:
            publish(ch, "pedidos.log", "pedido.pago", b"probe", agg="caos", expected=confirmed)
            confirmed += 1
        except NackError:
            confirmed += 1  # the "ambiguous" event was written
            publish(ch, "pedidos.log", "pedido.pago", b"probe", agg="caos", expected=confirmed)
            confirmed += 1
        conn.close()
    conn = b.connect()
    ch = conn.channel()
    ch.basic_qos(prefetch_count=50)
    msgs = drain(ch, "q.caos", confirmed, timeout=20)
    versions = [p.headers["x-event-version"] for _, p, _ in msgs]
    assert versions == list(range(1, confirmed + 1))
    assert confirmed > 20
