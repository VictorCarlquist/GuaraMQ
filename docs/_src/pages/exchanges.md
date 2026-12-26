# Exchanges are logs

In RabbitMQ an exchange is a router: it decides where a message goes and forgets it. In GuaraMQ the exchange **owns the data**. Every exchange (direct, fanout, topic or headers) has an append-only log, and that log is the source of truth.

## What happens on publish

1. The exchange checks `x-expected-version` against the aggregate's current version (if you sent one).
2. It checks whether this is a retry of something already written (see [Idempotent publishing](idempotency.html)).
3. It appends the event to the log, grouping up to 512 publishes per `fsync` (group commit).
4. It routes: the matching queues get a pointer to the event, its offset in the log.
5. Only then the publisher gets the confirm.

So when your `basic.publish` is confirmed, the event is durable. Not "in memory, flushed later". On disk, or committed by the cluster quorum.

## Declaring

Every exchange is durable. Since it holds the events that queues point to, it is never dropped on restart or when its last binding goes away: `durable=false` and `auto_delete=true` are accepted (many clients send them by default) and ignored. Remove an exchange with `exchange.delete`. That deletes its events, also the ones still pending in queues. Declared again with the same name, it is a new exchange: offsets start at 1, and queues have to be bound again.

Declaring an exchange that exists is a no-op when it matches, and fails with `PRECONDITION_FAILED` (406, "inequivalent ...") when the type or an argument differs, for example a different `x-partitions` or `x-storage-backend`, or one missing. Integers and booleans compare by value, whatever encoding the client uses.

The arguments you can change at runtime with `PATCH /admin/exchanges/{x}/config` (codecs, `x-segment-max-bytes`, `x-retention-*`) are the exception: a redeclaration with another value keeps the current one and logs a warning, so an application that redeclares its exchanges at start keeps working after an operator tuned them. To change them, use the `PATCH`.

## Offsets

Every event gets a `global_offset`: 1, 2, 3, ... per exchange. It never changes and it is never reused, not even after [retention](retention.html) deletes old events. Deliveries carry it in the `x-global-offset` header, and you can use it to:

- replay history into a new queue: bind with `x-replay-from: <offset>`;
- read the exchange directly as a stream, from any offset or time (see [Streams](streams.html));
- jump to an event in the [web console](console.html).

## Versions

Events with an `x-aggregate-id` get a version per aggregate: 1, 2, 3, ... The exchange is the single writer of its log, so versions are always contiguous. Publish with `x-expected-version: N` and the broker accepts the event only if the aggregate is at version N right now (it becomes N+1). It is optimistic concurrency, Event Sourcing style, without an extra database.

```python
ch.basic_publish("accounts", "deposit", body,
    pika.BasicProperties(headers={"x-aggregate-id": "acc-7", "x-expected-version": 41}))
```

If another writer got to version 42 first, this publish is refused. Read the aggregate again and retry.

## Reading an aggregate

The broker keeps an index of the events of each aggregate, so you can rebuild one without scanning the log:

```bash
curl "localhost:8080/admin/exchanges/accounts/aggregates/acc-7?from_version=1&limit=100"
```

Aggregates can also have a snapshot (`PUT /admin/exchanges/{x}/aggregates/{id}/snapshot`): reading returns the latest snapshot plus the events after it. Snapshots are a cache: you can always rebuild them from the events. Request and response formats: [aggregate snapshots](admin-api.html#aggregate-snapshots).

## Storage options per exchange

These are exchange arguments (set them on `exchange.declare`):

| Argument | What it does |
|---|---|
| `x-storage-backend` | `fs_log`, `embedded_kv` or `postgres` for this exchange (default: the broker's mode) |
| `x-segment-max-bytes` | Size of each log segment file (default 64 MiB) |
| `x-compression-codec` | `none` (default), `lz4` or `zstd` for new batches |
| `x-cold-compression-codec` | `none` (default), `lz4` or `zstd`: recompress closed segments in the background, before they go to S3 |
| `x-partitions` | Split the exchange into N logs (see [Partitions](partitions.html)) |
| `x-retention-ms`, `x-retention-bytes` | Delete old events (see [Retention](retention.html)) |

Codec and segment settings can change at runtime, with no downtime, through `PATCH /admin/exchanges/{name}/config`. Events are never rewritten: a new hot codec applies to new batches, and a new cold codec re-encodes the closed segments still on local disk (same events, smaller files). See [Compression](storage.html#compression).

Next: [queues and aggregates](queues.html).
