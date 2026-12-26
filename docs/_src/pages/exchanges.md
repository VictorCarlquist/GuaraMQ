# Exchanges are logs

In RabbitMQ, an exchange is a stateless router: it decides where a message should go and immediately forgets it. In GuaraMQ, the exchange **owns the data**. Every exchange (`direct`, `fanout`, `topic`, or `headers`) is backed by an append-only log, and that log is the single source of truth for its events.

## What happens on publish

When a publisher sends an event to an exchange, the broker runs through five steps in order:

1. If you provided `x-expected-version`, the exchange verifies it against the aggregate's current version.
2. It checks whether this publish is a retry of an event that was already written (see [Idempotent publishing](idempotency.html)).
3. It appends the event to the log, batching up to 512 publishes into a single `fsync` (group commit).
4. It routes the event: every matching queue receives a lightweight pointer — the event's offset in the log — rather than a copy of the payload.
5. Only then does the publisher receive confirmation.

As a result, once your `basic.publish` is confirmed, the event is safely persisted — never buffered in memory to be flushed later, but committed to disk or replicated across a cluster quorum.

## Declaring

Every exchange in GuaraMQ is durable. Because an exchange stores the events that queues point to, it is never dropped on a broker restart or when its last binding is removed. For compatibility with standard AMQP clients that send them by default, `durable=false` and `auto_delete=true` are accepted and ignored. To remove an exchange, call `exchange.delete` explicitly. That also deletes its events, including those still pending in queues. If you declare it again with the same name, it is a new exchange: offsets start at 1, and queues have to be bound again.

Redeclaring an existing exchange is a no-op when its type and arguments match the existing definition. If the type or an argument differs — for example, a mismatched or missing `x-partitions` or `x-storage-backend` — the broker rejects the call with `PRECONDITION_FAILED` (406, `"inequivalent ..."`). Integers and booleans are compared by value, regardless of the AMQP encoding the client uses.

Arguments that can be changed at runtime via `PATCH /admin/exchanges/{x}/config` (codecs, `x-segment-max-bytes`, and `x-retention-*`) are the one exception: redeclaring an exchange with a different value for these arguments keeps the active runtime configuration and logs a warning. This lets applications keep redeclaring their exchanges on startup without breaking after an operator tunes storage or retention settings. To change those settings, use the `PATCH` endpoint.

## Offsets

Every event appended to an exchange receives a monotonically increasing `global_offset` (`1, 2, 3, ...`), scoped to that exchange. Offsets never change and are never reused, even after [retention](retention.html) deletes older events. Every delivery carries its offset in the `x-global-offset` header, which lets you:

- replay history into a new queue by binding with `x-replay-from: <offset>`;
- read the exchange directly as a stream from any offset or timestamp (see [Streams](streams.html));
- jump directly to a specific event in the [web console](console.html).

## Versions

Events that carry an `x-aggregate-id` also receive a per-aggregate version (`1, 2, 3, ...`). Because the exchange is the single writer for its log, aggregate versions are always contiguous with no gaps.

Include `x-expected-version: N` when publishing, and the broker accepts the event only if the aggregate is currently at version `N` (advancing it to `N+1`). This gives you Event Sourcing–style optimistic concurrency right in the broker, without needing an external database:

```python
ch.basic_publish("accounts", "deposit", body,
    pika.BasicProperties(headers={"x-aggregate-id": "acc-7", "x-expected-version": 41}))
```

If another writer already committed version 42, this publish is rejected. Reload the aggregate's latest state and retry.

## Reading an aggregate

The broker maintains a per-aggregate index of events, so you can rebuild an aggregate's state directly without scanning the entire log:

```bash
curl "localhost:8080/admin/exchanges/accounts/aggregates/acc-7?from_version=1&limit=100"
```

Aggregates can also store snapshots via `PUT /admin/exchanges/{x}/aggregates/{id}/snapshot`. When a snapshot exists, reading the aggregate returns the latest snapshot followed by the events written after it. Snapshots are purely an optimization cache — you can always reconstruct the aggregate from its raw events. See [aggregate snapshots](admin-api.html#aggregate-snapshots) for request and response formats.

## Storage options per exchange

Configure per-exchange storage behavior by passing these arguments to `exchange.declare`:

| Argument | What it does |
|---|---|
| `x-storage-backend` | Storage backend (`fs_log`, `embedded_kv`, or `postgres`) for this exchange (default: the broker's mode) |
| `x-segment-max-bytes` | Maximum size of each log segment file (default: 64 MiB) |
| `x-compression-codec` | Compression codec (`none` by default, `lz4`, or `zstd`) for newly written batches |
| `x-cold-compression-codec` | Compression codec (`none` by default, `lz4`, or `zstd`) used to recompress closed segments in the background before uploading them to S3 |
| `x-partitions` | Splits the exchange into `N` independent logs (see [Partitions](partitions.html)) |
| `x-retention-ms`, `x-retention-bytes` | Automatically deletes old events by age or size (see [Retention](retention.html)) |

Codec and segment settings can be updated at runtime with zero downtime via `PATCH /admin/exchanges/{name}/config`. Existing events are never mutated: changing the hot codec applies to new batches going forward, while changing the cold codec re-encodes closed segments still on local disk into smaller files containing the exact same events. See [Compression](storage.html#compression) for details.

Next: [queues and aggregates](queues.html).
