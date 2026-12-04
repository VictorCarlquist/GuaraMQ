"""Phase 2 single-node end-to-end tests: storage connectors (same scenario on
every backend), sticky dispatch, ReadAggregate/snapshots, per-exchange
backends, replay throttling and the RabbitMQ API emulation."""

import threading
import time
import uuid

import pytest
from pika.exceptions import ChannelClosedByBroker, NackError

from test_cluster_pg import PG_URL, pg_available, psql
from test_pika import drain, publish, setup_direct


def backend_args(mode):
    if mode == "postgres-single":
        db = f"gmq_{uuid.uuid4().hex[:10]}"
        psql(f"CREATE DATABASE {db}")
        return ["--postgres-url", f"{PG_URL}/{db}"], {"x-storage-backend": "postgres"}
    return ["--storage-backend", mode], {}


MODES = ["fs_log", "embedded_kv", "hybrid"] + (["postgres-single"] if pg_available() else [])


@pytest.mark.parametrize("mode", MODES)
def test_same_scenario_on_every_connector(make_broker, mode):
    """Conformance at the protocol level: publish/version guard, DLQ cascade,
    quarantine and SIGKILL recovery behave identically on every backend."""
    args, ex_args = backend_args(mode)
    b = make_broker(*args)
    conn = b.connect()
    ch = conn.channel()
    ch.exchange_declare("pedidos.log", "direct", durable=True, arguments=ex_args)
    ch.exchange_declare("dlx", "direct", durable=True, arguments=ex_args)
    ch.queue_declare("dlq", durable=True)
    ch.queue_bind("dlq", "dlx", "x")
    ch.queue_declare("q", durable=True, arguments={
        "x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "x", "x-max-retries": 1,
    })
    ch.queue_bind("q", "pedidos.log", "k")
    ch.confirm_delivery()
    for v in range(4):
        publish(ch, "pedidos.log", "k", f"a{v + 1}".encode(), agg="a", expected=v)
    publish(ch, "pedidos.log", "k", b"p1", agg="poison", expected=0)
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "k", b"dup", agg="a", expected=1)
    ch.basic_qos(prefetch_count=10)
    seen = []
    for method, props, body in ch.consume("q", inactivity_timeout=0.3):
        if method is None:
            break
        if body == b"p1":
            ch.basic_nack(method.delivery_tag, requeue=True)  # max-retries 1 => DLQ
        elif body in (b"a1", b"a2"):
            ch.basic_ack(method.delivery_tag)
            seen.append(body)
        else:
            seen.append(body)  # a3 left unacked
            break
    ch.cancel()
    assert seen[:2] == [b"a1", b"a2"]
    time.sleep(0.4)
    before = b.boot_epoch()
    b.restart()
    assert b.boot_epoch() > before
    conn = b.connect()
    ch = conn.channel()
    ch.confirm_delivery()
    publish(ch, "pedidos.log", "k", b"a5", agg="a", expected=4)
    publish(ch, "pedidos.log", "k", b"p2", agg="poison", expected=1)  # quarantined => DLQ
    msgs = drain(ch, "q", 3)
    assert [x for _, _, x in msgs] == [b"a3", b"a4", b"a5"]
    assert all(p.headers["x-lock-epoch"] >> 32 == b.boot_epoch() for _, p, _ in msgs)
    dlq = drain(ch, "dlq", 2)
    assert [x for _, _, x in dlq] == [b"p1", b"p2"]
    _, m = b.http("/keda/queues/q")
    assert m["quarantined"] == 1
    conn.close()


def test_sticky_dispatch_over_amqp(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch, queue="q.sticky", qargs={"x-dispatch-mode": "sticky"})
    ch.confirm_delivery()
    owners = {}
    lock = threading.Lock()
    done = threading.Event()
    total = 20 * 3

    def worker(name):
        c = broker.connect()
        w = c.channel()
        w.basic_qos(prefetch_count=5)
        for method, props, _ in w.consume("q.sticky", inactivity_timeout=0.1):
            if done.is_set():
                break
            if method is None:
                continue
            agg = props.headers["x-aggregate-id"]
            w.basic_ack(method.delivery_tag)
            with lock:
                owners.setdefault(agg, set()).add(name)
                counter[0] += 1
                if counter[0] >= total:
                    done.set()
        try:
            w.cancel()
            c.close()
        except Exception:
            pass

    counter = [0]
    threads = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(2)]
    for t in threads:
        t.start()
    time.sleep(0.5)  # both consumers registered before publishing
    for v in range(3):
        for a in range(20):
            publish(ch, "pedidos.log", "pedido.pago", b"x", agg=f"s{a}", expected=v)
    assert done.wait(20)
    for t in threads:
        t.join(10)
    assert all(len(v) == 1 for v in owners.values()), owners
    assert {next(iter(v)) for v in owners.values()} == {"w0", "w1"}
    conn.close()


def test_read_aggregate_and_snapshots(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("conta.log", "direct", durable=True)
    ch.confirm_delivery()
    for v in range(5):
        publish(ch, "conta.log", "mov", f'{{"delta": {v + 1}}}'.encode(), agg="conta-1", expected=v)
    publish(ch, "conta.log", "mov", b'{"delta": 100}', agg="conta-2", expected=0)
    status, r = broker.http("/admin/exchanges/conta.log/aggregates/conta-1")
    assert status == 200 and r["snapshot"] is None
    assert [e["version"] for e in r["events"]] == [1, 2, 3, 4, 5]
    assert r["events"][0]["payload"] == {"delta": 1}
    # Snapshot at v3: reads now return snapshot + v4, v5.
    status, _ = broker.http("/admin/exchanges/conta.log/aggregates/conta-1/snapshot", "PUT",
                            {"version": 3, "payload": {"saldo": 6}})
    assert status == 200
    _, r = broker.http("/admin/exchanges/conta.log/aggregates/conta-1")
    assert r["snapshot"]["version"] == 3 and r["snapshot"]["payload"] == {"saldo": 6}
    assert [e["version"] for e in r["events"]] == [4, 5]
    _, r = broker.http("/admin/exchanges/conta.log/aggregates/conta-1?from_version=2&limit=2")
    assert [e["version"] for e in r["events"]] == [2, 3]
    assert broker.http("/admin/exchanges/conta.log/aggregates/conta-1/snapshot", "PUT",
                       {"version": 99, "payload": {}})[0] == 400
    assert broker.http("/admin/exchanges/nope/aggregates/x")[0] == 404
    conn.close()


def test_per_exchange_backend_routing(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("kv.log", "fanout", durable=True, arguments={"x-storage-backend": "embedded_kv"})
    ch.queue_declare("q.kv", durable=True)
    ch.queue_bind("q.kv", "kv.log", "")
    ch.confirm_delivery()
    publish(ch, "kv.log", "", b"no-kv", agg="k1", expected=0)
    assert [x for _, _, x in drain(ch, "q.kv", 1)] == [b"no-kv"]
    import os
    assert os.path.exists(os.path.join(broker.data_dir, "kv", "guaramq.redb"))
    assert not os.path.exists(os.path.join(broker.data_dir, "exchanges", "kv.log"))
    ch2 = conn.channel()
    with pytest.raises(ChannelClosedByBroker) as e:
        ch2.exchange_declare("pg.log", "direct", arguments={"x-storage-backend": "postgres"})
    assert e.value.reply_code == 406  # no --postgres-url on this node
    conn.close()


def test_replay_io_throttling(make_broker):
    b = make_broker("--replay-io-limit-mbps", "1")
    conn = b.connect()
    ch = conn.channel()
    ch.exchange_declare("hist", "fanout", durable=True)
    ch.confirm_delivery()
    payload = b"x" * (64 * 1024)
    for i in range(40):  # ~2.5 MB of history
        publish(ch, "hist", "", payload, agg=f"h{i}")
    ch.queue_declare("q.hist", durable=True)
    t0 = time.time()
    ch.queue_bind("q.hist", "hist", "", arguments={"x-replay-from": 0})
    ch.basic_qos(prefetch_count=100)
    msgs = drain(ch, "q.hist", 40, timeout=30)
    elapsed = time.time() - t0
    assert len(msgs) == 40
    assert elapsed >= 1.0, f"replay was not throttled ({elapsed:.2f}s)"
    conn.close()


def test_rabbitmq_api_emulation(broker):
    conn = broker.connect()
    ch = conn.channel()
    setup_direct(ch, queue="q.legacy")
    ch.confirm_delivery()
    for _ in range(10):
        publish(ch, "pedidos.log", "pedido.pago", b"x", agg="one")
    publish(ch, "pedidos.log", "pedido.pago", b"x", agg="two")
    time.sleep(0.6)
    status, r = broker.http("/api/queues/%2F/q.legacy")
    assert status == 200
    assert r["messages_ready"] == 2, "messages_ready carries active_aggregates"
    assert broker.http("/api/queues/%2F/nope")[0] == 404
    conn.close()
