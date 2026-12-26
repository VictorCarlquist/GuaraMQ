# Arguments and headers

GuaraMQ extends standard AMQP with `x-` headers and declaration arguments for aggregate ordering, storage tuning, retention, dead-lettering, and stream consumption. This page is the complete reference for every header and argument the broker recognizes.

## Message headers (publishing)

Include these headers on outbound messages to control aggregate assignment, optimistic concurrency, and deduplication:

| Header | Type | Description |
|---|---|---|
| `x-aggregate-id` | string | Aggregate that owns this event. Required unless the exchange is declared with `x-require-aggregate-id: false`. |
| `x-expected-version` | integer ≥ 0 | Optimistic version check: accepts the event only if the aggregate is at this version (advancing it to `version + 1`). |
| `x-message-id` | string | Idempotency key for deduplicating publishes. The standard AMQP `message_id` property also works. |

## Delivery headers

GuaraMQ attaches these headers to messages delivered to consumers:

| Header | Description |
|---|---|
| `x-aggregate-id` | Aggregate identifier (absent for events published without an aggregate). |
| `x-event-version` | Event version within the aggregate. |
| `x-global-offset` | Event offset in the exchange log (scoped per partition). |
| `x-lock-epoch` | Fencing token formatted as `(leader_epoch << 32) \| sequence`. |

## Dead-letter copy headers

When a dead-lettered event is copied to `x-dead-letter-exchange`, GuaraMQ adds the following headers to the copy: `x-original-queue`, `x-original-exchange`, `x-dlq-reason`, `x-retry-count`, and `x-failed-at`.

## Exchange arguments

Pass these arguments when declaring an exchange to configure partitioning, storage, compression, retention, and deduplication:

| Argument | Default | Description |
|---|---|---|
| `x-partitions` | `1` | Splits the exchange into `N` logs, from `1` to `256` ([Partitions](partitions.html)). |
| `x-require-aggregate-id` | `true` | When `false`, events without an aggregate are accepted through a lock-free lane. |
| `x-storage-backend` | broker mode | Storage backend for the exchange: `fs_log`, `embedded_kv`, or `postgres`. |
| `x-segment-max-bytes` | `64 MiB` | Maximum size of each log segment. |
| `x-compression-codec` | `none` | Compression codec for newly written batches: `none`, `lz4`, or `zstd` ([Compression](storage.html#compression)). |
| `x-compression-min-batch-bytes` | `4096` | Batches smaller than this size in bytes are left uncompressed. |
| `x-cold-compression-codec` | `none` | Codec (`none`, `lz4`, or `zstd`) for background recompression of closed segments before upload to S3. |
| `x-cold-compression-level` | `3` | Zstd compression level for cold segments, from `1` to `19`. |
| `x-retention-ms` | — | Deletes events older than this duration in milliseconds ([Retention](retention.html)). |
| `x-retention-bytes` | — | Keeps the exchange log below this total byte size. |
| `x-retention-force` | `false` | Deletes expired events even if queues still need them. |
| `x-idempotency-window-ms` | `3600000` | How long message IDs are remembered for deduplication (in milliseconds); `0` disables deduplication. |

Compression codec, segment size, and retention settings can be updated at runtime via `PATCH /admin/exchanges/{name}/config`.

## Queue arguments

Pass these arguments when declaring a queue to configure retries, lock timeouts, consumer dispatch, and dead-letter handling:

| Argument | Default | Description |
|---|---|---|
| `x-max-retries` | `5` | Delivery attempts before the event is dead-lettered. |
| `x-ack-timeout-ms` | `30000` | Lock duration (in milliseconds) before an unacknowledged event is redelivered. |
| `x-dispatch-mode` | `dynamic` | Dispatch strategy across consumers: `dynamic` or `sticky`. |
| `x-dead-letter-exchange` | — | Exchange that receives a copy of dead-lettered events. |
| `x-dead-letter-routing-key` | original | Routing key used for the dead-lettered copy. |
| `x-dlq-policy` | `cascade-aggregate` | Policy when an event is dead-lettered: `cascade-aggregate` or `message-only`. |

## Binding arguments

| Argument | Description |
|---|---|
| `x-replay-from` | Starts the binding at this log offset to replay historical events. |
| `x-match` | Matching rule for `headers` exchanges: `all` or `any`. |

## Consume arguments

| Argument | Description |
|---|---|
| `x-stream-offset` | Reads the exchange log starting at `first`, `last`, `next`, a specific offset, or a timestamp ([Streams](streams.html)). |
| `x-consumer-group` | Reads the exchange log as part of a consumer group whose position is tracked by the server. |
