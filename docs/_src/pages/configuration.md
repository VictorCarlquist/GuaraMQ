# Configuration

GuaraMQ does not use a configuration file. Every setting is passed as a command-line option and can also be provided as an environment variable: convert the flag name to uppercase, replace `-` with `_`, and add the `GUARAMQ_` prefix.

```bash
guaramq --data-dir /var/lib/guaramq --storage-backend embedded_kv
# equivalent using environment variables:
GUARAMQ_DATA_DIR=/var/lib/guaramq GUARAMQ_STORAGE_BACKEND=embedded_kv guaramq
```

Command-line flags take precedence over environment variables. Run `guaramq --help` for the complete list of options. Default values are shown in parentheses below.

## Network

Listening addresses, protocol negotiation, and connection limits.

| Option | Description |
|---|---|
| `--amqp-addr` (`0.0.0.0:5672`) | Listen address for AMQP 0-9-1 and AMQP 1.0 connections |
| `--admin-addr` (`0.0.0.0:8080`) | Listen address for the Admin HTTP API, web console, Prometheus metrics, and KEDA HTTP scaler |
| `--grpc-addr` (`0.0.0.0:9090`) | Listen address for the KEDA External Scaler gRPC server; pass an empty value to disable it |
| `--max-connections` (10000) | Maximum number of simultaneous client connections |
| `--heartbeat-sec` (15) / `--max-heartbeat-sec` (600) | Heartbeat interval proposed by the broker and largest interval accepted from clients |
| `--frame-max` (131072) | Maximum AMQP frame size (`frame_max`) negotiated on connection startup |
| `--sniffer-timeout-ms` (5000) | Maximum time a newly connected client has to send its protocol header before being disconnected |

## Storage

Local disk persistence, caches, I/O isolation, PostgreSQL pools, and S3 tiering.

| Option | Description |
|---|---|
| `--data-dir` (`./data`) | Root directory holding all logs and local broker state |
| `--storage-backend` (`fs_log`) | Default storage backend: `fs_log`, `embedded_kv`, `hybrid`, `postgres`, or `raft` (see [Storage backends](storage.html)) |
| `--segment-max-bytes` (64 MiB) | Default maximum size of a log segment before it is closed |
| `--max-open-segments` (128) | Maximum open segment files kept per exchange (LRU eviction) |
| `--max-batch-raw-bytes` (16 MiB) | Maximum uncompressed size of a single write batch |
| `--disk-circuit-breaker-pct` (85) | Disk usage percentage above which new publishes are refused; set to `101` to disable |
| `--queue-resident-limit` (100000) | Maximum pending pointers kept in RAM per queue; excess backlog stays in the log and is paged back in on demand. `0` = unlimited (see [Memory](queues.html#memory)) |
| `--memory-high-watermark` (80% of the cgroup limit) | Memory threshold in bytes above which new publishes are refused; `0` disables the protection (see [Memory](queues.html#memory)) |
| `--wal-snapshot-every` (10000) | Number of queue state transitions between WAL snapshots |
| `--cold-compaction-interval-ms` (30000) | Interval for the background round that recompresses closed segments (for exchanges using `x-cold-compression-codec`) and uploads eligible segments to S3. Processes at most 4 segments per round. `0` disables the entire round, including S3 uploads (see [S3 tiering](storage.html#s3-tiering)) |
| `--replay-io-limit-mbps` (0) | Bandwidth cap for history replays and S3 downloads of tiered segments during reads; `0` = unlimited (see [Reading tiered history](storage.html#reading-tiered-history)) |
| `--batch-cache-bytes` (64 MiB) | Broker-wide memory budget for caching decompressed log batches to speed up deliveries; `0` disables the cache (see [Batches in memory](storage.html#batches-in-memory)) |
| `--io-write-threads` (512) | Maximum number of threads dedicated exclusively to writes (log appends, `fsync`, queue WAL, snapshots), spawned on demand; the shared Raft log uses its own writer thread (see [Writes, live reads and history](storage.html#writes-live-reads-and-history)) |
| `--io-tail-reads` (128) | Maximum concurrent reads near the head of a log (live deliveries and publish-path lookups); `0` = unlimited |
| `--io-historical-reads` (1 per 4 CPUs, minimum 1) | Maximum concurrent historical reads (replays, lagging queues, and tiered S3 segments); `0` = unlimited |
| `--retention-interval-ms` (30000) | How often the [retention](retention.html) sweep runs |
| `--postgres-url`, `--pg-hot-pool` (16), `--pg-replay-pool` (4) | PostgreSQL connection URL and connection pool sizes for live traffic (`hot`) and history replays (`replay`) |
| `--s3-endpoint`, `--s3-bucket`, `--s3-region`, `--s3-access-key`, `--s3-secret-key` | S3 tiering configuration for closed segments, uploaded exactly as stored on disk (uncompressed unless the exchange sets a codec) |
| `--tiering-keep-local-segments` (4) | Number of most recent closed segments retained on local disk after older ones are tiered to S3 |
| `--tiering-cache-bytes` (512 MiB) | Shared local disk cache across all exchanges for tiered segments downloaded during reads; evicts least-recently-used entries first and shrinks to a single segment as disk usage nears the circuit breaker (see [Reading tiered history](storage.html#reading-tiered-history)) |
| `--index-cache-bytes` (32 MiB) | Page cache size for each exchange's aggregate index (`fs_log`). Because it fills up to this size and never shrinks, it counts as resident memory per exchange — lower it when running multiple exchanges under a tight `--memory-high-watermark` |
| `--s3-ca-file` | Custom CA bundle for validating `https://` S3 endpoints |

## Queues

Default delivery, retry, and deduplication settings applied when a queue or exchange does not override them.

| Option | Description |
|---|---|
| `--default-max-retries` (5) | Default `x-max-retries` before an event moves to the DLQ |
| `--default-ack-timeout-ms` (30000) | Default `x-ack-timeout-ms` before an unacknowledged message is redelivered |
| `--default-prefetch` (1000) | Prefetch cap applied when a consumer requests `prefetch_count=0` |
| `--sweeper-interval-ms` (500) | How often expired delivery locks are swept |
| `--idempotency-cache-capacity` (100000) | Number of message IDs kept in memory per exchange for deduplication |

## Security

Authentication, access control, and transport encryption settings.

| Option | Description |
|---|---|
| `--users-file` | Path to the JSON file containing users, password hashes, and permissions; enables access control |
| `--username` / `--password` (`guest`/`guest`) | Credentials for the single default user in development mode (when `--users-file` is omitted) |
| `--tls-cert`, `--tls-key` | PEM certificate and private key; enables AMQPS and HTTPS on the admin port |
| `--tls-client-ca` | CA bundle used to require and verify client certificates (mutual TLS) |
| `--amqps-addr` (`0.0.0.0:5671`) | Listen address for AMQPS connections |
| `--amqp-plain` (true) | Keep the unencrypted AMQP port open alongside AMQPS when TLS is enabled |
| `--admin-tls` (true) | Serve the Admin API and web console over HTTPS when TLS is enabled |

## Backup

Settings for online backups and restore-on-boot workflows.

| Option | Description |
|---|---|
| `--backup-dir` | Root directory for `POST /admin/backup`; leave empty to disable online backups |
| `--restore-from`, `--restore-until-ms` | Restore from a backup directory on startup (optionally up to a millisecond timestamp) when no topology exists yet |

## Clustering

Settings for PostgreSQL lease clustering, single-group Raft, and Multi-Raft.

| Option | Description |
|---|---|
| `--node-id`, `--advertise-amqp`, `--advertise-admin` | Node identity and advertised public addresses (PostgreSQL mode) |
| `--lease-ttl-ms` (10000) / `--lease-renew-ms` (3000) | Leader lease TTL and renewal interval (PostgreSQL mode) |
| `--raft-node-id`, `--raft-addr`, `--raft-peers` | Raft node ID, listen address, and peer list (`id=raft@amqp@admin@grpc,...`) |
| `--raft-heartbeat-ms` (50) | Raft leader heartbeat interval |
| `--raft-append-window` (32) | Maximum in-flight `AppendEntries` batches per follower and group (`0` = one batch per round trip) |
| `--raft-election-timeout-min-ms` / `-max-ms` (150 / 300) | Randomized Raft election timeout range |
| `--raft-snapshot-every` (50000) | Number of Raft log entries between snapshots |
| `--raft-local-mode` (`fs_log`) | Local storage backend used by each Raft replica |
| `--raft-groups` (1) | Number of Raft groups; values greater than 1 enable [Multi-Raft](multi-raft.html) |
| `--raft-default-group` (0) | Raft group assigned to resources whose names have no hash tag |
| `--raft-replicas` (0 = all) | Replicas per Raft group (`0` replicates on all nodes; smaller values enable partial replicas) |
| `--raft-cache-budget-mb` (256) / `--raft-event-cache-mb` (64) | Memory budgets for Raft caches and the Raft event cache |
| `--raft-balance-interval-ms` (3000) | Interval for automatic leader rebalancing across nodes |
| `--raft-resync-check-ms` (10000) | Interval for replica integrity checks; `0` disables automatic resync |

## Offline commands

Subcommands run directly from the CLI to hash passwords or operate on a data directory while the broker is stopped:

```bash
guaramq hash-password <password>                 # generate a password hash for --users-file
guaramq backup --to <dir> [storage options]      # take a backup while the broker is stopped
guaramq restore --from <dir> [--until-ms <ms>] [storage options]
```
