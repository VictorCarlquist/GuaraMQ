# Streams and consumer groups

Queues are ideal for work distribution: each event is processed once, with built-in retries and DLQs. Sometimes, though, you need a different pattern—reading the entire event history from the beginning, or running several independent readers over the same events at their own pace, much like Kafka. For those workloads, you can consume an exchange's log directly as a stream.

```python
ch.basic_qos(prefetch_count=100)
ch.basic_consume("orders", on_message, arguments={
    "x-consumer-group": "billing",   # position tracked by the server
    "x-stream-offset": "first",      # where a new group starts
})
```

Notice the first argument to `basic_consume`: it is the **exchange name**, not a queue name. Passing `x-stream-offset` and/or `x-consumer-group` tells GuaraMQ to read directly from the exchange log instead of a queue.

## Where to start

`x-stream-offset` determines where reading begins:

| Value | Starts at |
|---|---|
| `"first"` | The oldest event still in the log |
| `"last"` | The newest event currently in the log |
| `"next"` (default) | Only events published from now on |
| an integer offset, e.g. `1200` | That exact offset |
| an AMQP timestamp | The first event at or after that timestamp |

Every delivered message carries an `x-global-offset` header, so your consumer always knows its exact position in the log.

## Consumer groups

When you specify `x-consumer-group`, the broker tracks the group's position: the first offset that has not yet been acknowledged. Disconnect, restart the broker, or come back a week later—the group picks up right where it left off, and `x-stream-offset` is only used the very first time the group is initialized.

- **Checkpointing:** Positions are persisted every 100 ms, during rebalances, and whenever a member leaves cleanly. After an unexpected crash, at most the last 100 ms of acked events are delivered again.
- **Replication:** In Raft modes, group positions are replicated alongside all other broker state.
- **Isolation:** Different groups are completely independent, so `billing` and `audit` can read the same exchange concurrently at their own pace.

## Partitions and members

Multiple consumers sharing the same consumer group automatically divide the exchange's [partitions](partitions.html) among themselves. Whenever a member joins or leaves, GuaraMQ rebalances the partitions, and any partition that moves to a new owner resumes from the group's committed position. Unacked events are redelivered, giving at-least-once semantics.

An unpartitioned exchange has only one partition, so a single member actively reads while any additional members in the group wait on standby to take over if it disconnects.

## Acks and nacks

| Action | Effect |
|---|---|
| `basic.ack` | Advances the group's position forward |
| `basic.nack(requeue=True)` | Delivers that event again |
| `basic.nack(requeue=False)` / `basic.reject` | Skips the event (counts it as processed) |
| `no_ack=True` | Commits immediately on send |

Calling `basic.cancel` stops new deliveries, while acks for events already in flight still count toward the group's position.

## Managing groups

You can inspect, reposition, and delete consumer groups through the HTTP admin API:

```bash
curl localhost:8080/admin/consumer-groups                       # members, owners, position, lag
curl -X PUT localhost:8080/admin/consumer-groups/billing/offsets \
     -H 'content-type: application/json' -d '{"exchange": "orders", "offset": "first"}'
curl -X DELETE "localhost:8080/admin/consumer-groups/billing?exchange=orders"   # only when no members are active
```

The `offset` field accepts `"first"`, `"last"`, `"next"`, a numeric offset, or `{"timestamp_ms": T}`. You can also pass `"partition": n` to move a single partition instead of all of them. Repositioning a group with active members works seamlessly: they immediately restart from the new position.

The [web console](console.html) includes a *Consumer groups* page showing per-partition lag and buttons for all of these operations.

Next: [transactions](transactions.html).
