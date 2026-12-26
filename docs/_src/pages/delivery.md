# Delivery and acknowledgements

GuaraMQ provides **at-least-once** delivery. An event may be delivered more than once after a consumer crash, a lost acknowledgement, a lock timeout, or a cluster leader change. This is expected in distributed messaging, and the broker gives you the metadata you need to handle redeliveries safely.

## Acks, nacks and timeouts

| Consumer action | Broker behavior |
|---|---|
| `basic.ack` | Advances the aggregate and unlocks its next event for delivery |
| `basic.nack(requeue=True)` | Requeues and redelivers the event (counts as a retry) |
| `basic.nack(requeue=False)` / `basic.reject` | Immediately sends the event to the dead-letter queue |
| No response within `x-ack-timeout-ms` | Reclaims the event and redelivers it (counts as a retry) |
| Channel or connection closes | Immediately returns all unacknowledged events to the queue |

Once an event exceeds `x-max-retries` delivery attempts, it is moved to the dead-letter queue (see [Dead letters and redrive](dead-letters.html)).

## Headers on every delivery

Every delivered event includes the following AMQP headers:

| Header | Description |
|---|---|
| `x-aggregate-id` | The aggregate the event belongs to |
| `x-event-version` | The event's contiguous version within its aggregate |
| `x-global-offset` | The event's position in the exchange log |
| `x-lock-epoch` | The fencing token for this delivery (see below) |

If a delivery is a retry, the standard AMQP `redelivered` flag is also set to `true`.

## Zombie consumers and `x-lock-epoch`

Consider a classic distributed systems failure: a consumer stalls during a long garbage-collection pause, its acknowledgement timeout expires, and the broker hands the event to a second consumer. Moments later, the first consumer wakes up and tries to acknowledge — or finish writing to a database. Who wins?

To prevent stale consumers from corrupting state, every delivery carries a monotonically increasing fencing token: `x-lock-epoch = (leader_epoch << 32) | sequence`. The broker ignores any `ack` carrying a stale token, so a zombie consumer cannot settle work it no longer owns.

If your consumer writes to an external database, persist the `x-lock-epoch` alongside your progress and reject writes carrying an older token. The [Python consumer middleware](consumer-middleware.html) implements this fencing pattern out of the box.

## Deduplicating on the consumer side

Because GuaraMQ delivers events strictly in order per aggregate, consumer-side deduplication is lightweight and straightforward: store the last processed version for each aggregate and ignore any delivery whose version is less than or equal to it.

```python
last = db.last_version(props.headers["x-aggregate-id"])
if props.headers["x-event-version"] <= last:
    ch.basic_ack(method.delivery_tag)   # already processed, acknowledge and skip
    return
```

!!! tip
    If you need the output of your consumer to be published exactly once (a consume → process → publish pipeline), use [transactions](transactions.html) instead of relying on downstream deduplication.

Next: [dead letters and redrive](dead-letters.html).
