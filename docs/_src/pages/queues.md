# Queues and aggregates

A queue in GuaraMQ is a set of pointers into exchange logs. It does not store payloads: when it is time to deliver, the event is read from the log. A message routed to 10 queues takes up space once.

## One sub-queue per aggregate

Inside a queue, events are grouped by `x-aggregate-id`. Each aggregate gets its own little sub-queue, and the rule is simple:

> only the head of each sub-queue can be in flight.

So the next event of `order-42` is delivered only after the previous one is acked. Meanwhile `order-43`, `order-44` and everyone else keep flowing to any free consumer. You get ordering where it matters (inside an aggregate) and parallelism everywhere else.

```
billing queue
├── order-42: [v3 in flight] → v4 → v5   (waits for the ack of v3)
├── order-43: [v1 in flight]
└── order-44: [v8 in flight] → v9
```

`basic.qos(prefetch_count=N)` limits how many **aggregates** a consumer has in flight at the same time.

## Dispatch modes

Set with the queue argument `x-dispatch-mode`:

| Mode | Behavior |
|---|---|
| `dynamic` (default) | The next event of an aggregate goes to any free consumer |
| `sticky` | Each aggregate keeps the same consumer (consistent hashing), good for local caches |

## Events without an aggregate

Not everything has an aggregate. Declare the exchange with `x-require-aggregate-id: false` and events without the header go through a lock-free lane: plain competing consumers, no ordering, no waiting.

```python
ch.exchange_declare("notifications", "fanout", durable=True,
                    arguments={"x-require-aggregate-id": False})
```

Events that do have an `x-aggregate-id` on that exchange still get per-aggregate ordering.

## Replaying history

A new queue normally starts with the events published after the bind. To get history, bind with `x-replay-from`:

```python
ch.queue_bind("audit", "orders", "order.paid", arguments={"x-replay-from": 1})
```

The queue gets every matching event from offset 1 on, in order, and then keeps up with new ones. Replays read the log in the background, in the historical read lane: at most `--io-historical-reads` historical reads run at once on the broker, however many queues replay, so publishing and live deliveries keep their pace (see [Writes, live reads and history](storage.html#writes-live-reads-and-history)). `--replay-io-limit-mbps` also caps their bytes per second.

Many replays at once share that lane, first come, first served: each one goes slower, and none of them slows the write path. Watch `broker_storage_reads_waiting{lane="historical"}` to see them queue.

On a queue that already consumed part of that history, the replay delivers it again: a queue does not remember every event it acknowledged, only what it still has pending. The replay keeps its own progress, so a restart or a change of leader in the middle of it resumes where it was.

## Memory

The payloads stay in the log. A queue keeps a pointer in RAM for each pending event, a few hundred bytes each, but only up to `--queue-resident-limit` pointers (100000 by default):

- Past the limit, the rest of the backlog stays in the log. The queue only remembers where it starts.
- As consumers drain the queue below half the limit, it reads the next part back from the log, through its bindings.
- Order per aggregate is the same as without the limit, and so are restarts: a restart loads at most the limit and counts the rest.
- `queue.purge` covers the part in the log too, and answers once it is all acknowledged.
- `broker_queue_messages_ready` counts the whole backlog; `broker_queue_paged_out` counts the part still in the log. While part of the backlog is in the log, `broker_queue_active_aggregates` counts each of those events as a possible aggregate, so autoscaling sees the backlog.

`0` removes the limit: every pending pointer stays in RAM. Acknowledged events cost nothing once the queue moves past them, however many aggregates it has consumed.

The limit is per queue, so many queues with large backlogs still add up. As a last line of defense, publishes are refused while the broker's memory (anonymous RSS: heap, not file pages) is above `--memory-high-watermark`:

- By default the watermark is 80% of the container's cgroup memory limit. Without a limit it is off; set it in bytes, or `0` to turn it off.
- Refused publishes get `MEMORY_HIGH`: a `basic.nack` with confirms, a channel close (406) without them, and `amqp:resource-limit-exceeded` on AMQP 1.0.
- Consumers keep being served. Once they drain the queues and memory falls below 90% of the watermark, publishes are accepted again.

Watch `broker_memory_anon_rss_bytes` and alert on `broker_memory_circuit_breaker_tripped` (see [Monitoring](monitoring.html)).

## Queue arguments

| Argument | Default | What it does |
|---|---|---|
| `x-max-retries` | 5 | Deliveries before the event goes to the dead letters |
| `x-ack-timeout-ms` | 30000 | How long a consumer can hold an event before it is redelivered |
| `x-dispatch-mode` | `dynamic` | `dynamic` or `sticky` |
| `x-dead-letter-exchange` | — | Where dead events are copied (see [Dead letters](dead-letters.html)) |
| `x-dead-letter-routing-key` | original key | Routing key of the copy |
| `x-dlq-policy` | `cascade-aggregate` | `cascade-aggregate` or `message-only` |

Queues survive restarts when they are durable; exclusive and non-durable queues do not (same as RabbitMQ).

Next: [delivery and acknowledgements](delivery.html).
