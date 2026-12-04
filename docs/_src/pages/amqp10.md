# AMQP 1.0

AMQP 1.0 clients (Qpid Proton, Azure SDKs, .NET AMQP Lite and friends) connect on the same port 5672. Both protocols share the same exchanges, queues, aggregates and DLQ: publish with AMQP 1.0, consume with Pika, it all works.

```python
from proton import Message
from proton.utils import BlockingConnection

conn = BlockingConnection("amqp://guest:guest@localhost:5672", heartbeat=10)
sender = conn.create_sender("/exchanges/orders/order.paid")
# group_sequence is the expected version: 0 for the first event of the aggregate.
sender.send(Message(body=b'{"status": "created"}', group_id="order-42", group_sequence=0))

receiver = conn.create_receiver("/queues/billing")
msg = receiver.receive(timeout=5)
receiver.accept()
conn.close()
```

## How the concepts map

| GuaraMQ | AMQP 1.0 |
|---|---|
| Publish to an exchange | Sender link to `/exchanges/{name}` or `/exchanges/{name}/{routing-key}` (also `/queues/{name}`) |
| Routing key | `subject` |
| Aggregate / expected version / message id | `group_id` / `group_sequence` / `message_id`, or `application_properties` `x-aggregate-id` / `x-expected-version` / `x-message-id` (the native properties win when both are set) |
| Business headers | `application_properties` (`x-` keys are control metadata) |
| Consume | Receiver link from `/queues/{name}` (created when the link is `dynamic`) |
| Prefetch | `link-credit` (credit 0 pauses deliveries) |
| Ack / retry / dead letter | `Accepted` / `Released` or `Modified` / `Rejected` |
| Publish result | `Accepted`, or `Rejected` with a reason (e.g. `guaramq:version-conflict`) |
| Fencing token | `application_properties["x-lock-epoch"]` |
| Topology | The `$management` node |

## Rules

- SASL `PLAIN` (or `ANONYMOUS` with the default guest credentials in development mode).
- The client must send an `idle-time-out` greater than zero (heartbeats).
- Pre-settled consumer links are refused: GuaraMQ always wants acks.
- A control property that cannot be read is refused (`Rejected`, `amqp:precondition-failed`), never ignored: `x-expected-version` must be an integer ≥ 0 (a numeric string such as `"5"` is accepted), `x-aggregate-id` and `group_id` a non-empty string. Same rules as on AMQP 0-9-1.

Transactions and stream offsets are AMQP 0-9-1 only, for now.

Next: [Python consumer middleware](consumer-middleware.html).
