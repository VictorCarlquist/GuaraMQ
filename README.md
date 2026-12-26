![GuaraMQ](image.png)

# GuaraMQ

An Event Sourcing–focused message broker compatible with **Pika (AMQP 0-9-1)** and **AMQP 1.0**.

GuaraMQ combines the developer ergonomics of RabbitMQ with the log-based architecture of Kafka. Exchanges store every event in an append-only log, while queues simply hold pointers (offsets) to that log.

> That means routing an event to ten queues never duplicates the payload ten times on disk.

GuaraMQ also manages **aggregates** out of the box: events for the same aggregate (such as an order, account, or user) are delivered strictly in order, one at a time, while different aggregates are processed in parallel across as many consumers as you need.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/overview-dark.gif">
  <img alt="Animation: publishers write events to an exchange log; queues keep only offsets organized into one sub-queue per aggregate; consumers scale up and down with the number of active aggregates." src="docs/assets/overview-light.gif">
</picture>

📖 **Documentation:** [English](https://victorcarlquist.github.io/GuaraMQ/) · [Português (Brasil)](https://victorcarlquist.github.io/GuaraMQ/pt-br/)

## Quick start

### Run with Docker

The fastest way to try GuaraMQ is with the official container image:

```bash
docker run -d --name guaramq -p 5672:5672 -p 8080:8080 -v guaramq-data:/data ghcr.io/victorcarlquist/guaramq:latest
docker logs -f guaramq   # Ctrl+C stops following logs; the broker keeps running
```

The image is distroless (~17 MB compressed), signed, and built for both `amd64` and `arm64`. For production deployments, pin a specific version tag — see [Releases and upgrades](https://victorcarlquist.github.io/GuaraMQ/releases.html) for tagging and release policies.

### Build from source

GuaraMQ compiles into a single Rust binary with no external runtime dependencies:

```bash
cargo build --release
./target/release/guaramq --data-dir ./data            # single-node broker (fs_log)
./target/release/guaramq --help                       # list all CLI flags (also configurable via GUARAMQ_*)
```

**Storage modes (`--storage-backend`):** `fs_log` (default), `embedded_kv`, `hybrid`, `postgres` (multiple replicas sharing PostgreSQL HA via a lease), and `raft` (3- or 5-node Raft cluster; add `--raft-groups N` for Multi-Raft). See [`ARCHITECTURE.md`](ARCHITECTURE.md) for deep architectural details.

**Default ports:** `5672` for AMQP (0-9-1 and 1.0), `8080` for the Admin API, web console, KEDA HTTP scaler, and Prometheus metrics, and `9090` for the KEDA External Scaler (gRPC).

### Run a local 3-node Raft cluster

You can spin up a 3-node Raft cluster on your own machine by giving each node its own ports and data directory:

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

Clients can connect to any node in the cluster — followers transparently forward writes to the current leader.

## Python example (Pika)

Install Pika 1.5 or newer (`pip install "pika>=1.5"`), then publish a sequence of events for an order:

```python
import queue
import pika

conn = pika.Connection(pika.ConnectionParameters("localhost"))
ch = conn.channel()
ch.exchange_declare("orders", "direct", durable=True)
ch.queue_declare("billing", durable=True)
ch.queue_bind("billing", "orders", "order.paid")

# Publisher confirms arrive on Pika's I/O thread; pass them back to this thread.
# GuaraMQ replies to every publish with an ack or nack.
confirms = queue.Queue()
ch.confirm_delivery(lambda frame: confirms.put(frame.method))

events = [b'{"status": "created"}', b'{"status": "paid"}']

# Every event belongs to an aggregate (here, an order). Events for the same
# aggregate are always delivered in order, one at a time.
for version, event in enumerate(events):
    ch.basic_publish(
        "orders", "order.paid", event,
        pika.BasicProperties(headers={
            "x-aggregate-id": "order-42",
            "x-expected-version": version,  # optional: optimistic concurrency check
        }),
    )

for _ in events:
    method = confirms.get(timeout=10)
    if not isinstance(method, pika.spec.Basic.Ack):
        raise SystemExit(f"Publish refused by broker (version conflict?): {method}")

conn.close()
```

Now consume those events from the `billing` queue:

```python
import threading
import pika

conn = pika.Connection(pika.ConnectionParameters("localhost"))
ch = conn.channel()
ch.basic_qos(prefetch_count=10)

def handle(ch, method, props, body):
    print(props.headers["x-aggregate-id"], props.headers["x-event-version"], body)
    ch.basic_ack(method.delivery_tag)

# Deliveries are dispatched on Pika's background thread; keep the main thread alive.
ch.basic_consume("billing", handle)
threading.Event().wait()
```

Expected output:

```
order-42 1 b'{"status": "created"}'
order-42 2 b'{"status": "paid"}'
```

> Until event 1 is acknowledged, event 2 waits in line. Meanwhile, events for other orders continue flowing without interruption.

## Web console

Open [http://localhost:8080/ui](http://localhost:8080/ui) while the broker is running.

From the console you can inspect exchanges, queues, consumer groups, and cluster status, browse any message in a queue (not just the head of the queue), and redrive dead-lettered messages. When `--users-file` is configured, the console prompts for login credentials.

## How it works

```mermaid
flowchart LR
    P[Publisher] -->|publishes| X[Exchange]
    X -->|fsync| L[(Append-only log<br/>segment files on disk)]
    X -->|pointer: offset| Q1[Queue: billing]
    X -->|pointer: offset| Q2[Queue: audit]
    Q1 -->|delivers| C1[Consumer]
    Q2 -->|delivers| C2[Consumer]
    L -.->|reads payload by offset| C1
    L -.->|reads payload by offset| C2
```

When a publisher sends an event, the exchange writes it to its append-only log, flushes it to disk with `fsync`, and only then confirms the publish. Matching queues store just the event's offset rather than copying its payload; when a consumer is ready for delivery, GuaraMQ reads the event straight from the log. That is why routing an event to ten queues still stores only a single copy on disk. For a deeper dive, see [`ARCHITECTURE.md`](ARCHITECTURE.md).

## Key features

- **Flexible retention:** Expire old events by age or total size (`x-retention-ms`, `x-retention-bytes`).
- **Partitioned exchanges:** Split an exchange into multiple parallel logs (`x-partitions`) to scale write throughput.
- **Idempotent publishing:** Retrying with the same `x-message-id` never creates duplicate events.
- **Dead-letter queues with quarantine:** Isolate failing aggregates in a DLQ and redrive them when ready.
- **AMQP transactions (`tx.select`):** Combine consume, process, and publish into an atomic, exactly-once workflow.
- **Kafka-style streams:** Read exchanges directly with server-tracked consumer groups (`x-consumer-group`).
- **High availability and clustering:** Run on PostgreSQL HA or a Raft / Multi-Raft cluster with dynamic membership.
- **Backup and recovery:** Take incremental backups and perform point-in-time restores.
- **S3 tiering:** Offload closed log segments to S3 while keeping older history readable.
- **Production-ready operations:** Built-in TLS, user permissions, Prometheus metrics, and a KEDA autoscaler.
