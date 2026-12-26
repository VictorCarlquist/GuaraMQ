# Idempotent publishing

Suppose a publisher sends an event and the network connection drops before the confirmation arrives. You have no way to tell whether the broker persisted the event or lost it in transit, so the only safe option is to retry.

With GuaraMQ, retrying is safe. Attach a unique message ID (`x-message-id` or AMQP `message_id`) to each event, and the broker recognizes retries and confirms them without writing duplicates — even across broker restarts, a `SIGKILL`, or a cluster failover.

```python
import uuid

msg_id = str(uuid.uuid4())   # generate once, reuse on every retry
ch.basic_publish("orders", "order.paid", body,
    pika.BasicProperties(message_id=msg_id, headers={"x-aggregate-id": "order-42"}))
```

Both the standard AMQP `message_id` property and the `x-message-id` header are supported.

## How a retry is recognized

GuaraMQ detects retries differently depending on whether you publish with optimistic concurrency (`x-expected-version`):

| Publish mode | Detection mechanism | Retention scope |
|---|---|---|
| With `x-expected-version` | Checks whether the aggregate's event at version `expected + 1` has the same message ID | The entire log |
| Without `x-expected-version` | Looks up the message ID in a persistent deduplication index | `x-idempotency-window-ms` (default: 1 hour) |

Publishing with `x-expected-version` is the strongest guarantee: the version check itself distinguishes a safe retry from a genuine concurrency conflict for the entire lifetime of the log. A *different* message ID published with the same stale version is still rejected as a conflict.

## The window

For publishes without `x-expected-version`, the persistent message ID index expires entries by time, so its footprint scales with `throughput × window` rather than total log size. Configure the window per exchange on declaration:

```python
ch.exchange_declare("orders", "direct", durable=True,
                    arguments={"x-idempotency-window-ms": 24 * 3600 * 1000})
```

Setting `x-idempotency-window-ms` to `0` disables the persistent index. In front of the index, each exchange also maintains an in-memory cache (`--idempotency-cache-capacity`, `100000` IDs by default) to keep lookups fast.

## One id, one event

A message ID uniquely identifies a single event. Reusing the same ID on the same aggregate for a *new* event — for instance, with a different `x-expected-version`, or without a version after the window expires — is a producer bug. When detected, the broker rejects the publish with a `nack` (`PRECONDITION_FAILED`, `"x-message-id ... already used by version N of aggregate ..."`). Only the offending publish fails; other events in the same group commit are persisted normally.

How long the broker can detect accidental ID reuse depends on the storage connector:

| Connector | Reuse detection |
|---|---|
| PostgreSQL | Always enforced via a `UNIQUE (exchange, aggregate_id, message_id)` constraint |
| `fs_log`, `embedded_kv`, `hybrid` | Detected while the ID remains in the in-memory cache or, for publishes without `x-expected-version`, within the idempotency window; after that, it is written as a new event |

Always generate a fresh ID (such as a UUID) for every new event, and reuse an existing ID strictly when retrying that same publish.

Next: [exchange types and routing](routing.html).
