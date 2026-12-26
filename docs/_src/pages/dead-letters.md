# Dead letters and redrive

Sometimes an event simply cannot be processed — because of an application bug, malformed data, or a downstream dependency that stays unavailable for hours. After `x-max-retries` delivery attempts (or an explicit `basic.reject` / `basic.nack(requeue=False)`), the broker moves the event to the dead-letter queue (DLQ).

## Quarantine: why the aggregate stops

In Event Sourcing, ordering matters: if event 5 of `order-42` fails to apply, delivering event 6 would update state that never received event 5, silently corrupting the aggregate. To prevent that, GuaraMQ puts the entire aggregate into **quarantine** by default:

- Event 5 moves to the DLQ.
- Events 6, 7, and any future events for `order-42` also queue up in the DLQ in order.
- Every other aggregate in the queue continues flowing unaffected.

This default behavior is controlled by `x-dlq-policy: cascade-aggregate`. If events within an aggregate are independent and safe to process out of sequence, set `x-dlq-policy: message-only` on the queue instead: only the failing event moves to the DLQ, and the aggregate keeps advancing to the next event.

## The DLQ stores pointers too

Just like regular queues, the DLQ stores lightweight pointers back to the exchange log — never duplicate payloads — along with the failure reason, retry count, and timestamp. Failure reasons are:

- `max_retries_exceeded`: the event reached `x-max-retries` deliveries without being acknowledged.
- `rejected_no_requeue`: the consumer explicitly rejected the event without requeuing.
- `ack_timeout`: the event timed out on its final retry attempt.
- `preceding_event_dead_lettered`: the event was parked in the DLQ because an earlier event in the same aggregate was quarantined.

If you configure `x-dead-letter-exchange` on the queue, GuaraMQ also publishes a copy of the failed event to that exchange with these diagnostic headers:

| Header | Value |
|---|---|
| `x-original-queue` | The queue where the event failed |
| `x-original-exchange` | The exchange the event originated from |
| `x-dlq-reason` | The failure reason |
| `x-retry-count` | Total number of delivery attempts |
| `x-failed-at` | When the event was dead-lettered (AMQP timestamp) |

## Redrive

Once you fix the underlying bug or recover the dependency, redrive the quarantined aggregate — or the entire queue — via the Admin API:

```bash
curl -X POST localhost:8080/admin/queues/billing/redrive \
     -H 'content-type: application/json' -d '{"aggregate_id": "order-42"}'
```

The aggregate enters the `draining` state: its dead-lettered events are redelivered in their original order, and once its DLQ entries are cleared, the aggregate returns to normal operation. Omit `aggregate_id` from the request body to redrive every quarantined aggregate in the queue.

You can also inspect each queue's DLQ, view failure reasons, and trigger per-aggregate redrives from the [web console](console.html).

## Metrics to watch

Track `broker_queue_quarantined_aggregates`, `broker_queue_dlq_pointers`, and `broker_queue_dead_lettered_total` (see [Monitoring](monitoring.html)). Because a quarantined aggregate usually means a customer or workflow is stalled, set up an alert on `broker_queue_quarantined_aggregates`.

Next: [idempotent publishing](idempotency.html).
