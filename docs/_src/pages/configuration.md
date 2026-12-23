# Configuration

Everything is a command line option, and every option also works as an environment variable: uppercase, `-` becomes `_`, prefixed with `GUARAMQ_`.

```bash
guaramq --data-dir /var/lib/guaramq --storage-backend embedded_kv
# same thing:
GUARAMQ_DATA_DIR=/var/lib/guaramq GUARAMQ_STORAGE_BACKEND=embedded_kv guaramq
```

The command line wins over the environment. `guaramq --help` prints the full list. Defaults are in parentheses below.

## Network

| Option | What |
|---|---|
| `--amqp-addr` (`0.0.0.0:5672`) | AMQP 0-9-1 and 1.0 |
| `--admin-addr` (`0.0.0.0:8080`) | Admin API, console, metrics, KEDA HTTP |
| `--grpc-addr` (`0.0.0.0:9090`) | KEDA External Scaler; empty turns it off |
| `--max-connections` (10000) | Connection limit |
| `--heartbeat-sec` (15) / `--max-heartbeat-sec` (600) | Heartbeat proposed / largest accepted |
| `--frame-max` (131072) | Negotiated `frame_max` |
| `--sniffer-timeout-ms` (5000) | Time to send the protocol header |

## Storage

| Option | What |
|---|---|
| `--data-dir` (`./data`) | Where everything lives |
| `--storage-backend` (`fs_log`) | `fs_log`, `embedded_kv`, `hybrid`, `postgres` or `raft` (see [Storage](storage.html)) |
| `--segment-max-bytes` (64 MiB) | Default segment size |
| `--max-open-segments` (128) | Open segment files per exchange (LRU) |
| `--max-batch-raw-bytes` (16 MiB) | Largest write batch |
| `--disk-circuit-breaker-pct` (85) | Refuse publishes above this disk usage; 101 turns it off |
| `--queue-resident-limit` (100000) | Pending pointers per queue kept in RAM; the rest of the backlog is read back from the log. 0 = no limit (see [Memory](queues.html#memory)) |
| `--memory-high-watermark` (80% of the cgroup limit) | Refuse publishes above this memory, in bytes; 0 turns it off (see [Memory](queues.html#memory)) |
| `--wal-snapshot-every` (10000) | Queue state transitions between snapshots |
| `--cold-compaction-interval-ms` (30000) | Interval of the background round that recompresses closed segments (exchanges with `x-cold-compression-codec`), and uploads them to S3. At most 4 segments per round. 0 turns the round off, uploads to S3 included (see [S3 tiering](storage.html#s3-tiering)) |
| `--replay-io-limit-mbps` (0) | Throttle replays of history, and S3 downloads of tiered segments for reads; 0 = unlimited (see [Reading tiered history](storage.html#reading-tiered-history)) |
| `--batch-cache-bytes` (64 MiB) | Log batches kept in memory, decompressed, for the deliveries that read them; 0 turns it off (see [Batches in memory](storage.html#batches-in-memory)) |
| `--io-write-threads` (512) | Most threads that run only writes: log appends and fsyncs, queue WAL; started on demand (the shared Raft log has its own writer thread) (see [Writes, live reads and history](storage.html#writes-live-reads-and-history)) |
| `--io-tail-reads` (128) | Reads near the head of a log running at the same time: live deliveries, publish-path lookups; 0 = unlimited |
| `--io-historical-reads` (one per 4 CPUs, at least 1) | Historical reads running at the same time: replays, queues that fell behind, tiered segments; 0 = unlimited |
| `--retention-interval-ms` (30000) | How often [retention](retention.html) runs |
| `--postgres-url`, `--pg-hot-pool` (16), `--pg-replay-pool` (4) | PostgreSQL connector |
| `--s3-endpoint`, `--s3-bucket`, `--s3-region`, `--s3-access-key`, `--s3-secret-key` | S3 tiering of closed segments, uploaded as they are on disk (uncompressed unless the exchange sets a codec) |
| `--tiering-keep-local-segments` (4) | Closed segments kept on local disk |
| `--tiering-cache-bytes` (512 MiB) | Tiered segments downloaded for reads and kept for the next ones, across all exchanges; least recently used out first, and down to one segment when the disk nears its circuit breaker (see [Reading tiered history](storage.html#reading-tiered-history)) |
| `--index-cache-bytes` (32 MiB) | Page cache of each exchange's aggregate index (`fs_log`). It fills up to this size and never shrinks, so it is resident memory per exchange: lower it on a small `--memory-high-watermark` with several exchanges |
| `--s3-ca-file` | CA to validate `https://` S3 endpoints |

## Queues

| Option | What |
|---|---|
| `--default-max-retries` (5) | Default `x-max-retries` |
| `--default-ack-timeout-ms` (30000) | Default `x-ack-timeout-ms` |
| `--default-prefetch` (1000) | Limit used when a consumer asks for `prefetch_count=0` |
| `--sweeper-interval-ms` (500) | How often expired locks are checked |
| `--idempotency-cache-capacity` (100000) | In-memory message ids per exchange |

## Security

| Option | What |
|---|---|
| `--users-file` | Users, password hashes and permissions; turns on access control |
| `--username` / `--password` (`guest`/`guest`) | The single user of development mode |
| `--tls-cert`, `--tls-key` | Turns on AMQPS and HTTPS for the admin |
| `--tls-client-ca` | Require client certificates (mutual TLS) |
| `--amqps-addr` (`0.0.0.0:5671`) | AMQPS port |
| `--amqp-plain` (true) | Keep the plain AMQP port when TLS is on |
| `--admin-tls` (true) | Admin over HTTPS when TLS is on |

## Backup

| Option | What |
|---|---|
| `--backup-dir` | Root for `POST /admin/backup`; empty turns it off |
| `--restore-from`, `--restore-until-ms` | Restore at startup when there is no topology yet |

## Clustering

| Option | What |
|---|---|
| `--node-id`, `--advertise-amqp`, `--advertise-admin` | Identity and public addresses (PostgreSQL mode) |
| `--lease-ttl-ms` (10000) / `--lease-renew-ms` (3000) | Leader lease (PostgreSQL mode) |
| `--raft-node-id`, `--raft-addr`, `--raft-peers` | Raft identity, address and peers (`id=raft@amqp@admin@grpc,...`) |
| `--raft-heartbeat-ms` (50) | Raft heartbeat |
| `--raft-append-window` (32) | AppendEntries batches in flight per follower and group (0 = one per round trip) |
| `--raft-election-timeout-min-ms` / `-max-ms` (150 / 300) | Election timeouts |
| `--raft-snapshot-every` (50000) | Log entries between snapshots |
| `--raft-local-mode` (`fs_log`) | Local storage of each replica |
| `--raft-groups` (1) | More than 1 = [Multi-Raft](multi-raft.html) |
| `--raft-default-group` (0) | Group of names without a hash tag |
| `--raft-replicas` (0 = all) | Replicas per group (partial replicas) |
| `--raft-cache-budget-mb` (256) / `--raft-event-cache-mb` (64) | Memory budget |
| `--raft-balance-interval-ms` (3000) | Leader balancing |
| `--raft-resync-check-ms` (10000) | Replica integrity check; 0 turns off automatic resync |

## Offline commands

```bash
guaramq hash-password <password>                 # hash for --users-file
guaramq backup --to <dir> [storage options]      # broker stopped
guaramq restore --from <dir> [--until-ms <ms>] [storage options]
```
