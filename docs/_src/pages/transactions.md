# Transactions

Consider the classic consume-process-publish problem: your service reads an event, runs some business logic, publishes a resulting event, and acknowledges the input. If the process crashes between publishing and acking, the input is redelivered and the result gets published twice. If it crashes before publishing, the input *must* be redelivered so no work is lost.

AMQP transactions solve this by applying all publishes and acks on a channel atomically when you call `tx.commit`:

```python
ch.tx_select()
for method, props, body in ch.consume("orders.in", inactivity_timeout=1):
    if method is None:
        break
    ch.basic_publish("invoices", "created", make_invoice(body),
                     pika.BasicProperties(headers={"x-aggregate-id": props.headers["x-aggregate-id"]}))
    ch.basic_ack(method.delivery_tag)
    ch.tx_commit()          # or ch.tx_rollback(): nothing is published, and the input stays pending
```

Consume → process → publish, **exactly once**.

## What commit does

When `tx.commit` runs, GuaraMQ executes a six-step protocol to guarantee atomicity even across crashes:

1. Verifies that every acked delivery still belongs to this consumer (its lock has not expired).
2. Assigns a message ID to every publish that does not already have one, enabling safe deduplication during recovery.
3. Writes an *intent*—containing the publishes and the identity of the acked deliveries—to an internal log, `amq.gmq.tx`.
4. Applies the publishes and waits until they are durably persisted.
5. Only after the publishes are durable, applies the acks.
6. Marks the intent as done.

## If something breaks

| What happens | Result |
|---|---|
| Crash before step 3 | Nothing took effect: nothing was published, and the input is delivered again |
| Crash after step 3 | On recovery, the next startup (or the next Raft leader) completes the commit before accepting clients. Publishes are deduplicated, and acks are idempotent |
| A publish is refused (e.g. a version conflict) | Acks are not applied, so the input comes back. Data is never lost—at worst you fall back to at-least-once |
| The input's lock expired (`x-ack-timeout-ms`) | The commit fails (the channel closes with `406`) and nothing is published |
| `tx_rollback()` | Buffered publishes are discarded, and acked deliveries return to the unacked state |

## Rules

- `tx.select` and `confirm.select` cannot be used on the same channel (standard AMQP behavior).
- Nacks and rejects issued inside a transaction are applied after the commit.
- In [Multi-Raft](multi-raft.html), every exchange and queue participating in a transaction must reside in the same Raft group (share the same hash tag).
- Visibility is per exchange: another consumer may observe the first publish of a commit a brief moment before the second one appears.

Next: [AMQP 0-9-1 (Pika)](amqp091.html).
