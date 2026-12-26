# Queues and aggregates

In GuaraMQ, a queue is a collection of lightweight pointers into exchange logs rather than a copy of the data. Queues never duplicate payloads: when it is time to deliver a message, the broker reads the event directly from the exchange log. An event routed to 10 queues is stored on disk only once.

## One sub-queue per aggregate

Inside a queue, events are grouped by `x-aggregate-id`. Each aggregate gets its own logical sub-queue, governed by one simple rule:

> Only the head of each sub-queue can be in flight at a time.

That means the next event for `order-42` is delivered only after the previous one is acknowledged. Meanwhile, `order-43`, `order-44`, and every other aggregate continue flowing in parallel to any available consumer. You get strict ordering where it matters (within an aggregate) and full parallelism everywhere else.

```
billing queue
├── order-42: [v3 in flight] → v4 → v5   (waits for the ack of v3)
├── order-43: [v1 in flight]
└── order-44: [v8 in flight] → v9
```

With `basic.qos(prefetch_count=N)`, you limit how many **aggregates** a single consumer can have in flight simultaneously.

## Dispatch modes

Control how aggregates are assigned to consumers using the `x-dispatch-mode` queue argument:

| Mode | Behavior |
|---|---|
| `dynamic` (default) | The next event of an aggregate can be delivered to any free consumer |
| `sticky` | Each aggregate stays pinned to the same consumer via consistent hashing, which is ideal for warm local caches |

## Events without an aggregate

Not every workload needs per-aggregate ordering. Declare an exchange with `x-require-aggregate-id: false`, and any event published without an `x-aggregate-id` header flows through a lock-free lane: standard competing consumers, with no ordering constraints and no waiting.

```python
ch.exchange_declare("notifications", "fanout", durable=True,
                    arguments={"x-require-aggregate-id": False})
```

Events on that same exchange that *do* include `x-aggregate-id` still receive strict per-aggregate ordering.

## Replaying history

By default, a newly bound queue receives only events published after the binding is created. To catch up on historical events, bind the queue with `x-replay-from`:

```python
ch.queue_bind("audit", "orders", "order.paid", arguments={"x-replay-from": 1})
```

The queue receives every matching event starting from offset 1, in order, and then seamlessly transitions to live events.

Replays read from the log in the background on the dedicated historical read lane: at most `--io-historical-reads` historical reads execute concurrently across the broker regardless of how many queues are replaying, so publishing and live deliveries keep their pace (see [Writes, live reads and history](storage.html#writes-live-reads-and-history)). You can also cap replay bandwidth with `--replay-io-limit-mbps`.

When multiple replays run at once, they share the historical lane on a first-come, first-served basis: each individual replay runs slower, while the write path stays unaffected. Watch `broker_storage_reads_waiting{lane="historical"}` to monitor queued historical reads.

Note that replaying into a queue that has already consumed part of that history will redeliver those events: a queue tracks only what is still pending, not a full history of previously acknowledged events. The replay keeps its own progress, so after a restart or a change of leader it resumes where it was.

## Memory

Because payloads remain in the exchange log, a queue only keeps a pointer in RAM for each pending event — a few hundred bytes per message — and even those pointers are bounded by `--queue-resident-limit` (default `100000` pointers per queue):

- Beyond that limit, the rest of the backlog stays in the log, and the queue only records where the paged-out portion begins.
- As consumers drain the queue below half the limit, the broker reads the next slice back from the log through the queue's bindings.
- Per-aggregate ordering and restart behavior remain identical: on restart, the queue loads at most `--queue-resident-limit` pointers into RAM and counts the remainder.
- `queue.purge` clears the paged-out portion in the log as well and replies once everything has been acknowledged.
- `broker_queue_messages_ready` reports the entire backlog, while `broker_queue_paged_out` tracks the portion still sitting in the log. While part of the backlog is paged out, `broker_queue_active_aggregates` conservatively counts each paged-out event as a potential aggregate so autoscalers still see the pending work.

Setting `--queue-resident-limit` to `0` disables the cap so every pending pointer stays in RAM. Once a queue moves past an acknowledged event, it consumes zero memory, no matter how many aggregates the queue has processed over its lifetime.

Because the resident limit is per queue, many queues holding large backlogs can still add up. As a last line of defense against out-of-memory crashes, the broker refuses new publishes whenever its anonymous RSS memory (heap usage, excluding OS file page cache) exceeds `--memory-high-watermark`:

- By default, the watermark is set to 80% of the container's cgroup memory limit. Outside a memory-limited container it is off; pass a value in bytes to configure it explicitly, or `0` to disable it.
- Refused publishes fail with `MEMORY_HIGH`: a `basic.nack` when publisher confirms are enabled, a channel close (`406`) when confirms are off, and `amqp:resource-limit-exceeded` on AMQP 1.0.
- Consumers continue to be served normally. Once consumers drain the queues and memory drops below 90% of the watermark, publishes are accepted again.

Monitor `broker_memory_anon_rss_bytes` and alert on `broker_memory_circuit_breaker_tripped` (see [Monitoring](monitoring.html)).

## Queue arguments

Configure queue behavior with these arguments on `queue.declare`:

| Argument | Default | What it does |
|---|---|---|
| `x-max-retries` | `5` | Number of delivery attempts before an event is sent to the dead-letter queue |
| `x-ack-timeout-ms` | `30000` | How long a consumer can hold an unacknowledged event before it is redelivered |
| `x-dispatch-mode` | `dynamic` | Consumer assignment strategy: `dynamic` or `sticky` |
| `x-dead-letter-exchange` | — | Optional exchange where copies of dead-lettered events are published (see [Dead letters](dead-letters.html)) |
| `x-dead-letter-routing-key` | original key | Routing key used for dead-lettered copies |
| `x-dlq-policy` | `cascade-aggregate` | Failure isolation strategy: `cascade-aggregate` or `message-only` |

Durable queues survive broker restarts; exclusive and non-durable queues do not (matching RabbitMQ semantics).

Next: [delivery and acknowledgements](delivery.html).
