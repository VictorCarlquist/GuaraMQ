![GuaraMQ](image.png)

# GuaraMQ

A message broker focused on Event Sourcing, compatible with
**Pika (AMQP 0-9-1)** and **AMQP 1.0**.

It is inspired by RabbitMQ and Kafka. Exchanges store every message as a log, and queues are pointers to the data stored in the exchange.
> yes, the data is not duplicated in every queue like a fanout ;)

GuaraMQ automatically manages aggregates for a consumer.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/overview-dark.gif">
  <img alt="Animation: publishers write events to an exchange log; queues keep only offsets, one sub-queue per aggregate; consumers scale up and down with the number of active aggregates." src="docs/assets/overview-light.gif">
</picture>

📖 **Documentation: https://victorcarlquist.github.io/GuaraMQ/**

## Run

```bash
cargo build --release
./target/release/guaramq --data-dir ./data            # single-node (fs_log)
./target/release/guaramq --help                       # every option (also via GUARAMQ_*)
```

Modes (`--storage-backend`): `fs_log` (default), `embedded_kv`, `hybrid`, `postgres`
(N replicas over PostgreSQL HA with a lease) and `raft` (3/5-node Raft cluster; with
`--raft-groups N`, Multi-Raft). Architecture: [`ARCHITECTURE.md`](ARCHITECTURE.md).
Ports: 5672 AMQP, 8080 admin/KEDA/Prometheus, 9090 KEDA External Scaler gRPC.

# How to run GuaraMQ

With Docker:

```bash
docker run -d --name guaramq -p 5672:5672 -p 8080:8080 -v guaramq-data:/data ghcr.io/victorcarlquist/guaramq:latest
docker logs -f guaramq   # Ctrl+C stops following, not the broker
```

The image is distroless (about 17 MB to download), signed, and built for amd64 and arm64. Pin a version in production;
tags and the release policy are in [Releases and upgrades](https://victorcarlquist.github.io/GuaraMQ/releases.html).

A 3-node Raft cluster on the same machine (each node with its own ports and directory):

```bash
PEERS="1=127.0.0.1:7001@127.0.0.1:5672@127.0.0.1:8080@127.0.0.1:9090,\
2=127.0.0.1:7002@127.0.0.1:5673@127.0.0.1:8081@127.0.0.1:9091,\
3=127.0.0.1:7003@127.0.0.1:5674@127.0.0.1:8082@127.0.0.1:9092"

for i in 1 2 3; do
  ./target/release/guaramq --storage-backend raft --raft-node-id $i --raft-peers "$PEERS" \
    --raft-addr 127.0.0.1:700$i --amqp-addr 127.0.0.1:567$((1 + i)) \
    --admin-addr 127.0.0.1:808$((i - 1)) --grpc-addr 127.0.0.1:909$((i - 1)) \
    --data-dir ./data/n$i &
done
```

You can connect to any node; the ones that are not the leader forward to the leader.

# Python code example

Publishing the events of an order (Pika 1.5 or newer: `pip install "pika>=1.5"`):

```python
import queue
import pika

conn = pika.Connection(pika.ConnectionParameters("localhost"))
ch = conn.channel()
ch.exchange_declare("orders", "direct", durable=True)
ch.queue_declare("billing", durable=True)
ch.queue_bind("billing", "orders", "order.paid")

# Publisher confirms arrive on a pika thread; hand them to this one.
# GuaraMQ answers every publish with its own ack or nack.
confirms = queue.Queue()
ch.confirm_delivery(lambda frame: confirms.put(frame.method))

events = [b'{"status": "created"}', b'{"status": "paid"}']

# Every event belongs to an aggregate (here, the order). Events of the
# same aggregate are delivered in order, one at a time.
for version, event in enumerate(events):
    ch.basic_publish(
        "orders", "order.paid", event,
        pika.BasicProperties(headers={
            "x-aggregate-id": "order-42",
            "x-expected-version": version,  # optional: optimistic version control
        }),
    )
for _ in events:
    method = confirms.get(timeout=10)
    if not isinstance(method, pika.spec.Basic.Ack):
        raise SystemExit(f"refused by the broker (version conflict?): {method}")
conn.close()
```

And consuming:

```python
import threading
import pika

conn = pika.Connection(pika.ConnectionParameters("localhost"))
ch = conn.channel()
ch.basic_qos(prefetch_count=10)

def handle(ch, method, props, body):
    print(props.headers["x-aggregate-id"], props.headers["x-event-version"], body)
    ch.basic_ack(method.delivery_tag)

# Deliveries run on a pika thread; the main thread just stays alive.
ch.basic_consume("billing", handle)
threading.Event().wait()
```

Output:

```
order-42 1 b'{"status": "created"}'
order-42 2 b'{"status": "paid"}'
```

> if event 1 is not acked, event 2 waits. The other orders keep flowing normally.

# Web console URL

http://localhost:8080/ui

You can see exchanges, queues, consumer groups and the cluster, inspect any message in a queue (not just the oldest one ;) and redrive the DLQ. With `--users-file`, it asks for a login.

# Architecture

```mermaid
flowchart LR
    P[Publisher] -->|publishes| X[Exchange]
    X -->|fsync| L[(Log in files<br/>segments on disk)]
    X -->|pointer: offset| Q1[Queue billing]
    X -->|pointer: offset| Q2[Queue audit]
    Q1 -->|delivers| C1[Consumer]
    Q2 -->|delivers| C2[Consumer]
    L -.->|reads the event by offset| C1
    L -.->|reads the event by offset| C2
```

The publisher sends the event to the exchange, which writes it to the log (with fsync) and only then confirms. Queues
store only the event's offset in the log; at delivery time, the event is read straight from the file. That is why
a message routed to 10 queues takes up space only once. More details in [`ARCHITECTURE.md`](ARCHITECTURE.md).

# Other features

- Retention by time or size (`x-retention-ms`, `x-retention-bytes`)
- Partitions per exchange (`x-partitions`) for parallel writes
- Idempotency: resending with the same `x-message-id` does not duplicate
- DLQ with per-aggregate quarantine and redrive
- Transactions (`tx.select`), to consume → process → publish exactly once
- Consumer groups reading the exchange as a stream, Kafka style (`x-consumer-group`)
- Clustering with PostgreSQL or Raft/Multi-Raft, with dynamic membership
- Incremental backup and point-in-time restore
- Tiering of old segments to S3
- TLS, users and permissions, Prometheus metrics and a KEDA scaler
