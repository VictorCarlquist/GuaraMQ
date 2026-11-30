"""v0.2 (Phase 1B) end-to-end tests: Topic/Headers routing, lock-free lane,
dynamic LZ4/Zstd compression and the specification's Pika example (4.7)."""

import time
import uuid

import pika
import pytest
from pika.exceptions import ChannelClosedByBroker, NackError

from test_pika import drain, publish


def test_spec_section_4_7_example(broker):
    """The Pika example from section 4.7 of the specification, verbatim
    except for the host/port."""
    connection = broker.connect()
    channel = connection.channel()
    channel.exchange_declare(
        exchange="pedidos.log",
        exchange_type="topic",
        durable=True,
        arguments={
            "x-storage-backend": "fs_log",
            "x-require-aggregate-id": True,
            "x-segment-max-bytes": 134217728,
            "x-compression-codec": "lz4",
            "x-compression-min-batch-bytes": 4096,
            "x-cold-compression-codec": "zstd",
        },
    )
    channel.exchange_declare(
        exchange="auditoria.headers.log",
        exchange_type="headers",
        durable=True,
        arguments={"x-storage-backend": "fs_log", "x-require-aggregate-id": True},
    )
    channel.exchange_declare(exchange="pedidos.dlx", exchange_type="direct", durable=True)
    channel.queue_declare(queue="fila.faturamento.dlq", durable=True)
    channel.queue_bind(queue="fila.faturamento.dlq", exchange="pedidos.dlx", routing_key="faturamento.travadas")
    channel.queue_declare(
        queue="fila.faturamento",
        durable=True,
        arguments={
            "x-dispatch-mode": "dynamic",
            "x-dead-letter-exchange": "pedidos.dlx",
            "x-dead-letter-routing-key": "faturamento.travadas",
            "x-max-retries": 3,
            "x-ack-timeout-ms": 30000,
            "x-dlq-policy": "cascade-aggregate",
        },
    )
    channel.queue_bind(
        queue="fila.faturamento",
        exchange="pedidos.log",
        routing_key="pedido.*.pago",
        arguments={"x-replay-from": 0},
    )
    channel.queue_declare(queue="fila.vip.br", durable=True)
    channel.queue_bind(
        queue="fila.vip.br",
        exchange="auditoria.headers.log",
        routing_key="",
        arguments={"x-match": "all", "x-replay-from": 0, "regiao": "br", "prioridade": "alta"},
    )
    channel.confirm_delivery()
    msg_id = str(uuid.uuid4())
    channel.basic_publish(
        exchange="pedidos.log",
        routing_key="pedido.br.pago",
        body=b'{"valor": 150.00}',
        properties=pika.BasicProperties(
            message_id=msg_id,
            headers={
                "x-aggregate-id": "pedido-101",
                "x-expected-version": 0,
                "x-message-id": msg_id,
                "regiao": "br",
                "prioridade": "alta",
            },
        ),
    )
    channel.basic_publish(
        exchange="auditoria.headers.log",
        routing_key="",
        body=b"audit",
        properties=pika.BasicProperties(
            headers={"x-aggregate-id": "pedido-101", "regiao": "br", "prioridade": "alta"}
        ),
    )
    channel.basic_qos(prefetch_count=5)
    [(m, p, b)] = drain(channel, "fila.faturamento", 1)
    assert b == b'{"valor": 150.00}'
    assert m.routing_key == "pedido.br.pago"
    assert p.headers["x-aggregate-id"] == "pedido-101"
    assert p.headers["regiao"] == "br"
    [(_, _, b2)] = drain(channel, "fila.vip.br", 1)
    assert b2 == b"audit"
    connection.close()


def test_topic_wildcards_and_overlapping_bindings(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("dominio", "topic", durable=True)
    ch.queue_declare("q.topic", durable=True)
    # Overlapping bindings: "pedido.pago" matches both, must arrive once.
    ch.queue_bind("q.topic", "dominio", "pedido.*")
    ch.queue_bind("q.topic", "dominio", "*.pago")
    ch.queue_declare("q.hash", durable=True)
    ch.queue_bind("q.hash", "dominio", "faturamento.#")
    ch.confirm_delivery()
    for rk in ["pedido.pago", "pedido.criado", "estoque.pago", "a.b.pago", "faturamento", "faturamento.x.y"]:
        publish(ch, "dominio", rk, rk.encode(), agg="t")
    got = [b for _, _, b in drain(ch, "q.topic", 10, timeout=1.5)]
    assert got == [b"pedido.pago", b"pedido.criado", b"estoque.pago"]
    got = [b for _, _, b in drain(ch, "q.hash", 10, timeout=1.5)]
    assert got == [b"faturamento", b"faturamento.x.y"]
    conn.close()


def test_headers_any_and_replay_reevaluates_headers(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("attrs", "headers", durable=True)
    ch.confirm_delivery()
    publish(ch, "attrs", "", b"br-alta", agg="h1", headers={"regiao": "br", "prioridade": "alta"})
    publish(ch, "attrs", "", b"us-alta", agg="h2", headers={"regiao": "us", "prioridade": "alta"})
    publish(ch, "attrs", "", b"br-baixa", agg="h3", headers={"regiao": "br", "prioridade": "baixa"})
    # Bound after publishing: x-replay-from re-evaluates the persisted headers.
    ch.queue_declare("q.any", durable=True)
    ch.queue_bind("q.any", "attrs", "", arguments={"x-match": "any", "x-replay-from": 0, "regiao": "us", "prioridade": "baixa"})
    ch.queue_declare("q.all", durable=True)
    ch.queue_bind("q.all", "attrs", "", arguments={"x-match": "all", "x-replay-from": 0, "regiao": "br", "prioridade": "alta"})
    assert sorted(b for _, _, b in drain(ch, "q.any", 5, timeout=1.5)) == [b"br-baixa", b"us-alta"]
    assert [b for _, _, b in drain(ch, "q.all", 5, timeout=1.5)] == [b"br-alta"]
    conn.close()


def test_lock_free_lane_hybrid_mode(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("hibrida", "direct", durable=True, arguments={"x-require-aggregate-id": False})
    ch.queue_declare("q.lane", durable=True)
    ch.queue_bind("q.lane", "hibrida", "k")
    ch.confirm_delivery()
    for i in range(5):
        publish(ch, "hibrida", "k", f"free{i}".encode())  # no AggregateId
    publish(ch, "hibrida", "k", b"o1", agg="ord", expected=0)
    publish(ch, "hibrida", "k", b"o2", agg="ord", expected=1)
    with pytest.raises(NackError):
        publish(ch, "hibrida", "k", b"bad", agg="ord", expected=0)
    time.sleep(0.3)
    _, m = broker.http("/keda/queues/q.lane")
    # 5 lane messages count individually + 1 ordered aggregate.
    assert m["active_aggregates"] == 6
    # Lane messages are delivered in parallel (prefetch 10 => all at once),
    # while "ord" stays serial.
    ch.basic_qos(prefetch_count=10)
    batch = []
    for method, props, body in ch.consume("q.lane", inactivity_timeout=0.5):
        if method is None:
            break
        batch.append((method, props, body))
    bodies = [b for _, _, b in batch]
    assert set(bodies) == {b"free0", b"free1", b"free2", b"free3", b"free4", b"o1"}
    lane_props = [p for _, p, b in batch if b.startswith(b"free")]
    assert all("x-aggregate-id" not in (p.headers or {}) for p in lane_props)
    for m_, _, _ in batch:
        ch.basic_ack(m_.delivery_tag)
    ch.cancel()
    assert [b for _, _, b in drain(ch, "q.lane", 2, timeout=1.5)] == [b"o2"]
    conn.close()


def test_strict_exchange_still_rejects_missing_id(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("estrita", "topic", durable=True)
    ch.confirm_delivery()
    with pytest.raises(NackError):
        publish(ch, "estrita", "a.b", b"x")
    conn.close()


def segment_codecs(data_dir, exchange):
    """Reads the codec byte of every batch from the segment files."""
    import glob
    import os
    import struct

    out = []
    for path in sorted(glob.glob(os.path.join(data_dir, "exchanges", exchange, "segments", "*.log"))):
        with open(path, "rb") as f:
            data = f.read()
        pos = 0
        while pos + 21 <= len(data):
            codec = data[pos]
            stored = struct.unpack_from("<I", data, pos + 17)[0]
            out.append((os.path.basename(path), codec))
            pos += 21 + stored
    return out


def test_codec_toggle_at_runtime_and_mixed_replay(make_broker):
    b = make_broker("--cold-compaction-interval-ms", "0")
    conn = b.connect()
    ch = conn.channel()
    ch.exchange_declare("comprimida", "direct", durable=True, arguments={"x-compression-codec": "lz4", "x-compression-min-batch-bytes": 512})
    ch.queue_declare("q.z", durable=True)
    ch.queue_bind("q.z", "comprimida", "k")
    ch.confirm_delivery()
    payload = b'{"cliente":"ACME","itens":[1,2,3],"status":"pago"}' * 30
    n = 0

    def burst(count):
        nonlocal n
        for _ in range(count):
            publish(ch, "comprimida", "k", payload, agg="z", expected=n)
            n += 1

    burst(5)
    for codec in ["zstd", "none", "lz4"]:
        status, r = b.http("/admin/exchanges/comprimida/config", "PATCH", {"x-compression-codec": codec})
        assert status == 200, r
        burst(5)
    codecs = [c for _, c in segment_codecs(b.data_dir, "comprimida")]
    assert codecs == [1] * 5 + [2] * 5 + [0] * 5 + [1] * 5
    # Invalid codec is refused.
    assert b.http("/admin/exchanges/comprimida/config", "PATCH", {"x-compression-codec": "gzip"})[0] == 400
    b.restart()
    conn = b.connect()
    ch = conn.channel()
    ch.queue_declare("q.replay.z", durable=True)
    ch.queue_bind("q.replay.z", "comprimida", "k", arguments={"x-replay-from": 0})
    ch.basic_qos(prefetch_count=50)
    msgs = drain(ch, "q.replay.z", n, timeout=10)
    assert len(msgs) == n and all(body == payload for _, _, body in msgs)
    assert [p.headers["x-event-version"] for _, p, _ in msgs] == list(range(1, n + 1))
    conn.close()


def test_cold_compaction_with_zstd(make_broker):
    b = make_broker("--cold-compaction-interval-ms", "200")
    conn = b.connect()
    ch = conn.channel()
    ch.exchange_declare(
        "fria", "direct", durable=True,
        arguments={"x-segment-max-bytes": 8192, "x-cold-compression-codec": "zstd"},
    )
    ch.queue_declare("q.fria", durable=True)
    ch.queue_bind("q.fria", "fria", "k")
    ch.confirm_delivery()
    payload = b'{"evento":"PedidoPago","valor":150.00,"moeda":"BRL"}' * 10
    for v in range(60):
        publish(ch, "fria", "k", payload, agg="f", expected=v)
    deadline = time.time() + 10
    while time.time() < deadline:
        segs = segment_codecs(b.data_dir, "fria")
        files = sorted({f for f, _ in segs})
        closed = {f for f in files[:-1]}
        if closed and all(c == 2 for f, c in segs if f in closed):
            break
        time.sleep(0.2)
    else:
        pytest.fail(f"closed segments were not compacted: {segment_codecs(b.data_dir, 'fria')}")
    ch.basic_qos(prefetch_count=60)
    msgs = drain(ch, "q.fria", 60, timeout=10)
    assert len(msgs) == 60 and all(body == payload for _, _, body in msgs)
    conn.close()
