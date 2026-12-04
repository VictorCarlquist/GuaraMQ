"""Memory circuit breaker (`--memory-high-watermark`)."""

import re

import pika
import pytest
from pika.exceptions import ChannelClosedByBroker, NackError
from proton import Message
from proton.utils import SendException

from test_amqp10 import amqp10
from test_pika import drain, publish, setup_direct


def metric(b, name):
    _, text = b.http("/metrics")
    return int(re.search(rf"^{name} (\d+)$", text, re.M).group(1))


def test_tripped_breaker_refuses_publishes_but_serves_consumers(make_broker):
    b = make_broker()
    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    setup_direct(ch)
    for v in range(3):
        publish(ch, "pedidos.log", "pedido.pago", f"v{v}".encode(), agg="p-1", expected=v)
    c.close()
    assert metric(b, "broker_memory_circuit_breaker_tripped") == 0
    assert metric(b, "broker_memory_anon_rss_bytes") > 0

    # A 1-byte watermark is always exceeded: the breaker trips at boot.
    b.extra_args = ["--memory-high-watermark", "1"]
    b.restart()
    assert metric(b, "broker_memory_circuit_breaker_tripped") == 1
    assert metric(b, "broker_memory_high_watermark_bytes") == 1

    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    with pytest.raises(NackError):
        publish(ch, "pedidos.log", "pedido.pago", b"v3", agg="p-1", expected=3)

    c.close()

    # Without confirms the channel is closed with the reason.
    rc = b.connect()
    raw = rc.channel()
    with pytest.raises(ChannelClosedByBroker) as e:
        for _ in range(50):
            raw.basic_publish("pedidos.log", "pedido.pago", b"x", pika.BasicProperties(headers={"x-aggregate-id": "p-2"}))
        raw.queue_declare("fila.faturamento", passive=True)  # round trip: surfaces the close
    assert e.value.reply_code == 406 and "MEMORY_HIGH" in e.value.reply_text
    rc.close()

    # AMQP 1.0 publishers get a rejected outcome.
    c10 = amqp10(b)
    s = c10.create_sender("/exchanges/pedidos.log")
    with pytest.raises(SendException):
        s.send(Message(subject="pedido.pago", group_id="p-3", body=b"x"))
    c10.close()

    # Consumers keep draining: that is how memory comes back down.
    c = b.connect()
    ch = c.channel()
    msgs = drain(ch, "fila.faturamento", 3)
    assert [m[2] for m in msgs] == [b"v0", b"v1", b"v2"]
    c.close()

    # Without the watermark the same data accepts publishes again.
    b.extra_args = ["--memory-high-watermark", "0"]
    b.restart()
    assert metric(b, "broker_memory_circuit_breaker_tripped") == 0
    assert metric(b, "broker_memory_high_watermark_bytes") == 0
    c = b.connect()
    ch = c.channel()
    ch.confirm_delivery()
    publish(ch, "pedidos.log", "pedido.pago", b"v3", agg="p-1", expected=3)
    c.close()
