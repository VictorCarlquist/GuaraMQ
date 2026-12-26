# AMQP 1.0

AMQP 1.0 clients — including Qpid Proton, Azure SDKs, and .NET AMQP Lite — connect on the same port `5672` as AMQP 0-9-1 clients. Both protocols share the exact same exchanges, queues, aggregates, and dead-letter queues (DLQs), so they interoperate seamlessly: you can publish events over AMQP 1.0 and consume them with Pika, or vice versa.

```python
from proton import Message
from proton.utils import BlockingConnection

conn = BlockingConnection("amqp://guest:guest@localhost:5672", heartbeat=10)
sender = conn.create_sender("/exchanges/orders/order.paid")
# group_sequence sets the expected version: 0 for the aggregate's first event.
sender.send(Message(body=b'{"status": "created"}', group_id="order-42", group_sequence=0))

receiver = conn.create_receiver("/queues/billing")
msg = receiver.receive(timeout=5)
receiver.accept()
conn.close()
```

## How the concepts map

AMQP 1.0 models messaging around links, target addresses, and message properties rather than AMQP 0-9-1's channel methods. The table below maps each GuaraMQ feature to its AMQP 1.0 equivalent:

| GuaraMQ concept | AMQP 1.0 equivalent |
|---|---|
| Publish to an exchange | Sender link to `/exchanges/{name}` or `/exchanges/{name}/{routing-key}` (or `/queues/{name}`) |
| Routing key | Message `subject` property |
| Aggregate / expected version / message ID | Native `group_id` / `group_sequence` / `message_id`, or `application_properties` `x-aggregate-id` / `x-expected-version` / `x-message-id` (native properties take precedence when both are set) |
| Business headers | `application_properties` (`x-` keys are reserved for control metadata) |
| Consume | Receiver link from `/queues/{name}` (created automatically when the link is `dynamic`) |
| Prefetch | `link-credit` (setting credit to `0` pauses deliveries) |
| Ack / retry / dead letter | `Accepted` / `Released` or `Modified` / `Rejected` |
| Publish result | `Accepted`, or `Rejected` with an error condition (for example, `guaramq:version-conflict`) |
| Fencing token | `application_properties["x-lock-epoch"]` |
| Topology | The `$management` node |

## Rules

Keep the following protocol requirements and validation rules in mind when connecting over AMQP 1.0:

- **Authentication**: SASL `PLAIN` (or `ANONYMOUS` with the default `guest` credentials in development mode).
- **Heartbeats**: Clients must advertise an `idle-time-out` greater than zero.
- **Explicit settlement**: Pre-settled consumer links are refused — GuaraMQ always requires explicit acknowledgments.
- **Strict control-property validation**: Unparseable or invalid control properties are rejected (`Rejected`, `amqp:precondition-failed`) rather than silently ignored. `x-expected-version` must be an integer ≥ 0 (numeric strings such as `"5"` are accepted), and `x-aggregate-id` and `group_id` must be non-empty strings — matching AMQP 0-9-1 behavior.

Transactions and stream offsets are currently supported on AMQP 0-9-1 only.

Next: [Python consumer middleware](consumer-middleware.html).
