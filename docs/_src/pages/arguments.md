# Arguments and headers

Everything GuaraMQ adds to AMQP, in one place.

## Message headers (publishing)

| Header | Type | What |
|---|---|---|
| `x-aggregate-id` | string | The event's aggregate. Required unless the exchange has `x-require-aggregate-id: false` |
| `x-expected-version` | integer ≥ 0 | Accept only if the aggregate is at this version (it becomes version + 1) |
| `x-message-id` | string | Idempotency key; the AMQP `message_id` property works too |

## Delivery headers

| Header | What |
|---|---|
| `x-aggregate-id` | The aggregate (absent for events without one) |
| `x-event-version` | The event's version in the aggregate |
| `x-global-offset` | The event's offset in the exchange log (per partition) |
| `x-lock-epoch` | Fencing token: `(leader_epoch << 32) \| sequence` |

## Dead-letter copy headers

On the copy published to `x-dead-letter-exchange`: `x-original-queue`, `x-original-exchange`, `x-dlq-reason`, `x-retry-count`, `x-failed-at`.

## Exchange arguments

| Argument | Default | What |
|---|---|---|
| `x-partitions` | 1 | Split into N logs, 1 to 256 ([Partitions](partitions.html)) |
| `x-require-aggregate-id` | `true` | `false` lets events without an aggregate through a lock-free lane |
| `x-storage-backend` | broker mode | `fs_log`, `embedded_kv` or `postgres` |
| `x-segment-max-bytes` | 64 MiB | Segment size |
| `x-compression-codec` | `none` | `none`, `lz4`, `zstd` for new batches ([Compression](storage.html#compression)) |
| `x-compression-min-batch-bytes` | 4096 | Smaller batches are not compressed |
| `x-cold-compression-codec` | `none` | `none`, `lz4`, `zstd`: background recompression of closed segments, before they go to S3 |
| `x-cold-compression-level` | 3 | Zstd level, 1 to 19 |
| `x-retention-ms` | — | Delete events older than this ([Retention](retention.html)) |
| `x-retention-bytes` | — | Keep the log below this size |
| `x-retention-force` | `false` | Delete even what queues still need |
| `x-idempotency-window-ms` | 3600000 | How long message ids are remembered; `0` turns it off |

Codec, segment and retention arguments can change at runtime with `PATCH /admin/exchanges/{name}/config`.

## Queue arguments

| Argument | Default | What |
|---|---|---|
| `x-max-retries` | 5 | Deliveries before dead-lettering |
| `x-ack-timeout-ms` | 30000 | Lock duration before redelivery |
| `x-dispatch-mode` | `dynamic` | `dynamic` or `sticky` |
| `x-dead-letter-exchange` | — | Exchange that gets a copy of dead letters |
| `x-dead-letter-routing-key` | original | Routing key of the copy |
| `x-dlq-policy` | `cascade-aggregate` | `cascade-aggregate` or `message-only` |

## Binding arguments

| Argument | What |
|---|---|
| `x-replay-from` | Start the binding at this offset (replays history) |
| `x-match` | Headers exchange: `all` or `any` |

## Consume arguments

| Argument | What |
|---|---|
| `x-stream-offset` | Read the exchange log: `first`, `last`, `next`, an offset or a timestamp ([Streams](streams.html)) |
| `x-consumer-group` | Read the exchange log as a group, with the position kept by the server |
