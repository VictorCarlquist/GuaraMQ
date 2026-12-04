"""Cross-protocol suite: AMQP 1.0 (qpid-proton) and AMQP 0-9-1 (Pika) on the
same broker and port (sections 4.1-4.5 and 11.1 stage 1)."""

import time
import uuid

import pytest
from proton import Message
from proton.reactor import AtMostOnce
from proton import ConnectionException
from proton.utils import BlockingConnection, LinkDetached, SendException

from test_pika import drain, publish, setup_direct


def amqp10(broker, heartbeat=10):
    return BlockingConnection(
        f"amqp://guest:guest@127.0.0.1:{broker.amqp_port}", timeout=5, heartbeat=heartbeat
    )


def test_publish_amqp10_consume_pika(broker):
    pconn = broker.connect()
    ch = pconn.channel()
    ch.exchange_declare("pedidos.log", "topic", durable=True)
    ch.queue_declare("fila.faturamento", durable=True)
    ch.queue_bind("fila.faturamento", "pedidos.log", "pedido.*.pago")

    c = amqp10(broker)
    s = c.create_sender("/exchanges/pedidos.log")
    for v in range(3):
        s.send(Message(
            id=f"m{v}", subject="pedido.br.pago", group_id="pedido-101", group_sequence=v,
            content_type="application/json", properties={"regiao": "br"},
            body=f'{{"v": {v + 1}}}'.encode(),
        ))
    # Optimistic concurrency through native group_sequence: Rejected outcome.
    with pytest.raises(SendException):
        s.send(Message(subject="pedido.br.pago", group_id="pedido-101", group_sequence=1, body=b"x"))
    # Missing AggregateId on a strict exchange: Rejected.
    with pytest.raises(SendException):
        s.send(Message(subject="pedido.br.pago", body=b"x"))
    c.close()

    msgs = drain(ch, "fila.faturamento", 3)
    assert [b for _, _, b in msgs] == [b'{"v": 1}', b'{"v": 2}', b'{"v": 3}']
    m, p, _ = msgs[0]
    assert m.routing_key == "pedido.br.pago"  # subject -> routing key
    assert p.headers["x-aggregate-id"] == "pedido-101"  # group_id
    assert p.headers["x-event-version"] == 1
    assert p.headers["regiao"] == "br"  # application_properties -> headers
    assert p.message_id == "m0"
    assert p.content_type == "application/json"
    pconn.close()


@pytest.mark.parametrize("properties", [
    {"x-expected-version": -1},
    {"x-expected-version": "abc"},
    {"x-expected-version": 1.5},
    {"x-expected-version": True},
    {"x-aggregate-id": 42},
    {"x-aggregate-id": ""},
])
def test_invalid_control_headers_are_rejected(broker, properties):
    """Like on AMQP 0-9-1: an unreadable x-expected-version must not turn
    into a publish without the version check."""
    pconn = broker.connect()
    ch = pconn.channel()
    ch.exchange_declare("ctl.log", "direct", durable=True)
    ch.queue_declare("ctl.q", durable=True)
    ch.queue_bind("ctl.q", "ctl.log", "k")

    c = amqp10(broker)
    s = c.create_sender("/exchanges/ctl.log")
    s.send(Message(subject="k", group_id="a", body=b"v1"))
    props = {"x-aggregate-id": "a", **properties}
    with pytest.raises(SendException):
        s.send(Message(subject="k", properties=props, body=b"refused"))
    # Numeric strings stay accepted, as on AMQP 0-9-1.
    s.send(Message(subject="k", properties={"x-aggregate-id": "a", "x-expected-version": "1"}, body=b"v2"))
    c.close()

    assert [b for _, _, b in drain(ch, "ctl.q", 2)] == [b"v1", b"v2"]
    pconn.close()


def test_empty_group_id_is_rejected(broker):
    pconn = broker.connect()
    ch = pconn.channel()
    ch.exchange_declare("ctl.log", "direct", durable=True)
    pconn.close()
    c = amqp10(broker)
    s = c.create_sender("/exchanges/ctl.log")
    with pytest.raises(SendException):
        s.send(Message(subject="k", group_id="", body=b"x"))
    c.close()


def test_publish_pika_consume_amqp10_with_outcomes(broker):
    pconn = broker.connect()
    ch = pconn.channel()
    ch.exchange_declare("dlx", "direct", durable=True)
    ch.queue_declare("dlq", durable=True)
    ch.queue_bind("dlq", "dlx", "x")
    setup_direct(ch, queue="q.x", qargs={
        "x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "x",
        "x-max-retries": 5, "x-dlq-policy": "message-only",
    })
    ch.confirm_delivery()
    publish(ch, "pedidos.log", "pedido.pago", b"a1", agg="a", expected=0, headers={"canal": "web"})
    publish(ch, "pedidos.log", "pedido.pago", b"a2", agg="a", expected=1)
    publish(ch, "pedidos.log", "pedido.pago", b"b1", agg="b", expected=0)

    c = amqp10(broker)
    r = c.create_receiver("/queues/q.x", credit=10)
    got = {}
    first_epoch = None
    epoch = broker.boot_epoch()
    deadline = time.time() + 10
    while not (got.get("a1-retry") and got.get("a2") and got.get("b1")) and time.time() < deadline:
        msg = r.receive(timeout=5)
        body = bytes(msg.body)
        assert msg.properties["x-lock-epoch"] >> 32 == epoch
        if body == b"a1" and "a1" not in got:
            assert msg.group_id == "a" and msg.group_sequence == 1
            assert msg.subject == "pedido.pago"
            assert msg.properties["canal"] == "web"
            first_epoch = msg.properties["x-lock-epoch"]
            got["a1-released"] = True
            r.release(delivered=True)  # recoverable failure: retry
            got["a1"] = None
            continue
        if body == b"a1":
            assert msg.properties["x-lock-epoch"] > first_epoch
            got["a1-retry"] = True
            r.accept()
        elif body == b"a2":
            r.reject()  # definitive failure: DLQ
            got["a2"] = True
        elif body == b"b1":
            r.accept()
            got["b1"] = True
    assert got.get("a1-retry") and got.get("a2") and got.get("b1")
    c.close()
    [(_, p, b)] = drain(ch, "dlq", 1)
    assert b == b"a2" and p.headers["x-dlq-reason"] == "rejected_no_requeue"
    time.sleep(0.3)
    _, m = broker.http("/keda/queues/q.x")
    assert m["in_flight"] == 0 and m["messages_ready"] == 0
    pconn.close()


def test_dlq_inspected_via_amqp10(broker):
    """Events rejected by a Pika consumer can be inspected by an AMQP 1.0
    audit service from `/queues/{dlq}` (section 4.5)."""
    pconn = broker.connect()
    ch = pconn.channel()
    ch.exchange_declare("dlx", "direct", durable=True)
    ch.queue_declare("fila.faturamento.dlq", durable=True)
    ch.queue_bind("fila.faturamento.dlq", "dlx", "travadas")
    setup_direct(ch, queue="q.src", qargs={"x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "travadas"})
    ch.confirm_delivery()
    publish(ch, "pedidos.log", "pedido.pago", b"poison", agg="p", expected=0)
    for method, _, _ in ch.consume("q.src", inactivity_timeout=5):
        assert method is not None
        ch.basic_reject(method.delivery_tag, requeue=False)
        break
    ch.cancel()
    c = amqp10(broker)
    r = c.create_receiver("/queues/fila.faturamento.dlq", credit=5)
    msg = r.receive(timeout=5)
    assert bytes(msg.body) == b"poison"
    assert msg.properties["x-dlq-reason"] in ("rejected_no_requeue", "max_retries_exceeded")
    assert msg.properties["x-original-queue"] == "q.src"
    r.accept()
    c.close()
    pconn.close()


def test_idle_timeout_is_mandatory(broker):
    with pytest.raises(ConnectionException):
        c = BlockingConnection(f"amqp://guest:guest@127.0.0.1:{broker.amqp_port}", timeout=5)
        c.create_sender("/exchanges/x")


def test_presettled_consumer_is_refused(broker):
    pconn = broker.connect()
    pconn.channel().queue_declare("q.presettled", durable=True)
    c = amqp10(broker)
    with pytest.raises((LinkDetached, ConnectionException)):
        c.create_receiver("/queues/q.presettled", options=AtMostOnce())
    pconn.close()


def test_dynamic_attach_autocreates_queue(broker):
    c = amqp10(broker)
    name = f"auto-{uuid.uuid4().hex[:6]}"
    r = c.create_receiver(f"/queues/{name}", dynamic=True)
    assert r is not None
    c.close()
    pconn = broker.connect()
    pconn.channel().queue_declare(name, passive=True)
    pconn.close()


def mgmt_call(c, sender, receiver, method, path, body=None):
    mid = str(uuid.uuid4())
    sender.send(Message(id=mid, subject=method, address=path, reply_to="$management", body=body or {}))
    resp = receiver.receive(timeout=5)
    receiver.accept()
    assert resp.correlation_id == mid
    return int(resp.subject), resp.body


def test_management_node_topology_and_flow(broker):
    c = amqp10(broker)
    ms = c.create_sender("$management")
    mr = c.create_receiver("$management", credit=10)
    assert mgmt_call(c, ms, mr, "PUT", "/exchanges/eventos.log", {"type": "fanout", "durable": True})[0] == 201
    status, info = mgmt_call(c, ms, mr, "PUT", "/queues/proj.mgmt", {"durable": True})
    assert status == 200 and info["name"] == "proj.mgmt"
    assert mgmt_call(c, ms, mr, "POST", "/bindings",
                     {"source": "eventos.log", "destination_queue": "proj.mgmt", "binding_key": ""})[0] == 204
    assert mgmt_call(c, ms, mr, "PUT", "/exchanges/bad", {"type": "nope"})[0] == 400
    assert mgmt_call(c, ms, mr, "GET", "/queues/nao-existe")[0] == 404

    s = c.create_sender("/exchanges/eventos.log")
    s.send(Message(group_id="e1", group_sequence=0, body=b"via-1.0"))
    r = c.create_receiver("/queues/proj.mgmt", credit=1)
    msg = r.receive(timeout=5)
    assert bytes(msg.body) == b"via-1.0" and msg.group_id == "e1"
    r.accept()
    status, info = mgmt_call(c, ms, mr, "GET", "/queues/proj.mgmt")
    assert status == 200
    c.close()
