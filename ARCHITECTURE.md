# GuaraMQ Architecture Manifesto

GuaraMQ is an **Exchange-as-a-Log** message broker for event-sourced systems, written in Rust.
It speaks **AMQP 0-9-1** (Pika and every RabbitMQ client) and **AMQP 1.0** on the same port, and
gives each exchange the properties of an event store: an immutable, replayable log with optimistic
concurrency per aggregate.

This document is for engineers who build, extend or operate GuaraMQ. It states the principles the
code is held to, how the pieces fit together, what each failure does, and where the limits are.
The original specification (in Portuguese) lives in
[`especifica_o_arquitetural_broker_exchange_as_a_log_em_rust.md`](especifica_o_arquitetural_broker_exchange_as_a_log_em_rust.md).

---

## 1. Principles

1. **The log is the source of truth.** An exchange is an append-only log. Queues hold pointers
   (`exchange`, `global_offset`) into it, never copies of payloads. Replay is always possible.
2. **Order and consistency are per aggregate.** Every event may carry an `AggregateId` and a
   version. Writes are guarded by `x-expected-version`; deliveries of one aggregate are strictly
   ordered and never in flight twice at the same time.
3. **A confirm means durable.** `Basic.Ack` / AMQP 1.0 `Accepted` is sent only after `fsync`
   (single node), commit in PostgreSQL (lease cluster) or commit by a Raft quorum (Raft clusters).
4. **Safety over availability.** A node that cannot prove it is the leader does not write. Losing
   quorum stops writes; it never forks history.
5. **Nothing is lost silently.** Torn writes are truncated and reported, lost segments are detected
   and surfaced, and writes are blocked when aggregate versions can no longer be verified.
6. **Boundaries are contracts.** Protocol adapters, the broker core, storage connectors and
   leadership coordination only meet through narrow interfaces, so each can change on its own.
7. **Memory is bounded by configuration, not by data size.** Indexes live on disk with bounded page
   caches; caches are bounded by bytes; snapshots reference data instead of copying it.

---

## 2. System overview

```text
             AMQP 0-9-1 (Pika)          AMQP 1.0
                     \                   /
                  ┌───────────────────────────┐
  port 5672       │  sniffer + adapters       │  protocol/amqp091, protocol/amqp10
                  └─────────────┬─────────────┘
                                │  BrokerApi (core/api.rs)
                  ┌─────────────┴─────────────┐
                  │ Broker  (single group)    │  core/broker.rs
                  │   or Multi-Raft Router    │  cluster/multi/router.rs
                  └─────────────┬─────────────┘
          ┌─────────────────────┼──────────────────────┐
   ExchangeActor (1 per log)  QueueActor (1 per queue)  Sweeper / DLQ
   exchange/                  queue/                    queue/sweeper.rs, dlq.rs
          └─────────────────────┼──────────────────────┘
                                │  Storage traits (storage/traits.rs)
     ┌──────────────┬───────────┴──────┬──────────────┬─────────────────┐
   fs_log       embedded_kv        postgres       composite      Replicated (Raft)
   (segments)   (redb)             (sqlx)         (per exchange) cluster/metadata_group.rs
```

Ports: `5672` AMQP, `8080` admin/KEDA/Prometheus, `9090` KEDA External Scaler (gRPC), and in Raft
modes the Raft port (`--raft-addr`), which also carries the inter-node broker bus.

---

## 3. Core model

### 3.1 Exchanges are logs

Every exchange (direct, fanout, topic, headers) owns a log. A publish is validated by the
**`ExchangeActor`** — the single, serialized writer of that log — and then:

1. the `VersionGuard` checks `x-expected-version` against the aggregate's current version;
2. the idempotency layer recognizes producer retries (§6);
3. the batch is persisted with **group commit** (up to 512 publishes per `fsync`);
4. the router computes the matching queues and hands them pointers;
5. only then is the producer confirmed.

`x-partitions: N` splits a logical exchange into N physical logs by hash of the `AggregateId`, so
writes run in parallel while ordering per aggregate is preserved. Clients only see the logical name.

### 3.2 Queues are pointer sets

A **`QueueActor`** owns a pure state machine (`queue/engine.rs`) with one sub-queue per aggregate:

- **ordering:** only the head of each sub-queue may be in flight; the next event of an aggregate
  is delivered after the previous one is acked;
- **dispatch:** round-robin or `sticky` (an aggregate keeps its consumer — a consistent-hash
  ring);
- **locks:** each delivery carries a fencing token `x-lock-epoch = (leader_epoch << 32) | seq`; an
  ack with a stale token is ignored, so a "zombie" consumer cannot settle work it no longer owns;
- **timeouts:** a min-heap sweeper expires locks after `x-ack-timeout-ms` and redelivers;
- **dead letters:** after `x-max-retries` the event goes to the DLQ and the aggregate is
  **quarantined** (later events wait), until a redrive (`DrainingDLQ`) replays it in order;
- **lock-free lane:** events without `AggregateId` (`x-require-aggregate-id: false`) skip
  per-aggregate ordering and are delivered as plain competing-consumer messages.

Queue state transitions (acks, retries, quarantine, DLQ entries, checkpoints) are persisted
through `QueueStateStore` before they take effect. A restart rebuilds each queue from its state
plus a scan of the logs from the last checkpoint.

### 3.3 Delivery semantics

GuaraMQ is **at-least-once**. A delivery may be repeated after a consumer crash, a lost ack, a lock
timeout or a leader change; the redelivered flag, the retry count and the fencing token tell the
consumer. Consumers dedupe exactly by `(AggregateId, version)` — ordering makes "ignore any version
≤ the last processed one" sufficient.

---

## 4. Boundaries

| Boundary | Interface | Implementations |
|---|---|---|
| Protocols → core | `BrokerApi` (`core/api.rs`): `handle(CoreCommand)`, `ack/nack/release`, `read_events`, `queue_metrics` | `Broker` (one group), `Router` (Multi-Raft) |
| Core → storage | `EventLogStore`, `QueueStateStore`, `TopologyStore` (`storage/traits.rs`) | `fs_log`, `embedded_kv`, `postgres`, `composite`, `Replicated` |
| Core → leadership | `LeadershipCoordinator::leader_epoch()` | local boot counter, PostgreSQL lease epoch, Raft term |
| Edge → cluster | `LeaderSource` / directory (`cluster/proxy.rs`) | lease table, Raft metrics |

Rules: the core never touches files, SQL or Raft; adapters never touch storage directly (they read
delivered events through `BrokerApi::read_events`); connectors know nothing about AMQP.

---

## 5. Storage

### 5.1 `fs_log` (default)

```text
data/exchanges/{exchange}/
├── segments/{base}.log   batches: 21-byte header (codec, CRC32, base offset, raw/stored size)
├── segments/{base}.idx   sparse offset index (rebuilt if missing)
├── segments/{base}.sum   segment summary (closed segments)
├── segments/{base}.s3    marker of a segment tiered to S3 (CRC32, length)
├── aggregate_idx/        redb: versions, (aggregate, version) → offset, coarse ranges,
│                         snapshots, idempotency index
└── lost_ranges.json      lost offset ranges and operator decisions (only if any)
```

- **Writes:** one active segment per exchange; batch → `write` → `fdatasync` → in-memory index.
  Segments rotate at `x-segment-max-bytes`.
- **Recovery:** only the active segment is validated (CRC per batch); a torn tail is truncated.
  The aggregate index may lag the log (lazy commits) but never lead it; on boot it catches up by
  re-reading only the recent segments it has not covered.
- **Compression:** LZ4 for hot batches with *adaptive bypass* (incompressible data is stored raw);
  Zstd recompression of cold segments in the background. Codecs can be toggled at runtime; the
  header makes every batch self-describing.
- **Tiering:** closed segments beyond `--tiering-keep-local-segments` go to S3 (SigV4) and are
  deleted locally only after the remote copy is verified. Reads hydrate them on demand.
- **Bounded memory:** the aggregate index is on disk with a 32 MiB page cache; an LRU pool bounds
  open file handles. 10 million aggregates boot in ~0.4 s with ~38 MiB RSS.
- **Zero-copy payloads:** bodies are `bytes::Bytes` from the socket to the log to the consumer.
  An AMQP 0-9-1 body that fits in one frame is a slice of the read buffer; the batch encoder
  copies it once, into the batch buffer, and writes header and records from that one buffer.
  Reads slice payloads out of the decompressed batch and decode only the records asked for (the
  others are skipped by length). The batch cache (`fs_log::batch_cache`, `--batch-cache-bytes`)
  keeps decompressed batches keyed by (log id, generation, base offset): appends fill it, so live
  deliveries never touch the disk; a reset bumps the generation, so reused offsets never meet an
  old batch. On-disk, Raft and backup formats are unchanged (`payload_serde` encodes `Bytes`
  exactly like the former `Vec<u8>`).
- **I/O lanes** (`storage::io_lanes`): writes of the log and the queue WAL run on
  dedicated threads (the shared Raft log has its own writer thread, §7) (`--io-write-threads`), never queued behind reads on tokio's blocking pool.
  Reads take a FIFO semaphore permit first: the *tail* lane (active or newest closed segment,
  point lookups) is large, the *historical* lane (replays, lagging backlogs, tiered segments,
  cold compaction) small, one read per 4 CPUs by default. A permit covers one storage call and
  is never nested; it moves into the blocking task, so a caller that goes away cannot leak it or
  let the lane over-admit. Budgets are per process, shared by every exchange and Raft group.

### 5.2 Segment summaries

Each closed segment gets a `{base}.sum`, written atomically when it is rotated: offsets, event
count, timestamp range, dead-letter/aggregate-less counts and, per aggregate, the first and last
version. Summaries describe records, not bytes, so cold recompression keeps them valid. They stay
on local disk and are uploaded to S3 with their segment.

Boot and index rebuilds read **summaries only** — a closed segment is never read (or downloaded)
for that. Missing or corrupt summaries are regenerated in the background (from the S3 copy, or by
scanning the segment through a temporary file that is removed right after).

### 5.3 Lost data is a first-class state

| Detected at boot | State | Behavior |
|---|---|---|
| Segment lost, summary present | `degraded` | Versions preserved by the summary; writes continue; reads into the hole fail with `DATA_LOSS` |
| Segment and summary lost, aggregate index intact | `degraded` | The index still knows every version, so writes stay safe |
| Segment, summary and index lost | `writes_blocked` | Versions cannot be verified; this exchange rejects writes until an operator decides |
| Local copy of a tiered segment lost | healthy | Marker recreated from the S3 object |

`POST /admin/exchanges/{x}/storage/accept-loss` acknowledges the loss (reads skip the range,
writes resume, state `loss_accepted`). Decisions are persisted in `lost_ranges.json`. Queues
skip lost events (they no longer exist) with an error log and a metric, so a hole never prevents
the broker from starting or delivering the rest of the log.

### 5.4 Other connectors

- **`embedded_kv`** — one redb file for events, indexes, queue state and topology.
- **`postgres`** — events and state in PostgreSQL; `UNIQUE (exchange, aggregate_id, version)`
  and `UNIQUE (exchange, aggregate_id, message_id)` enforce the guard and idempotency in the
  database; offsets are serialized per exchange without gaps.
- **`hybrid` / `composite`** — `fs_log` events with KV state, or a backend per exchange
  (`x-storage-backend`).

---

### 5.5 Retention

Exchanges may declare `x-retention-ms` and/or `x-retention-bytes` (changeable at runtime). The broker
on the leader runs a pass every `--retention-interval-ms`:

1. **Cutoff by time** — binary search for the first event written at or after `now − retention`.
2. **Cutoff by size** — oldest segments are dropped while the log exceeds the limit
   (`EventLogStore::segment_sizes`).
3. **The newest event always stays**, so offsets keep counting from it.
4. **Safe mode (default)** — the cutoff never passes the oldest offset any queue still references
   (pending, in flight, parked or in the DLQ — a redrive reads the event again). With
   `x-retention-force` the cut happens anyway and queues drop the pointers to deleted events.
5. `EventLogStore::truncate_before` deletes: whole segments in `fs_log` (local and S3 copies;
   crash-safe — the retired aggregate versions and the new log start are recorded before any file is
   removed), events in `embedded_kv` and PostgreSQL. In Raft modes the cut is a replicated command,
   so every replica deletes the same range; a replica catching up past deleted events restarts its
   log at the leader's log start (`reset_log`).

On `fs_log` the same pass deletes the aggregate index rows of the deleted events (`(aggregate, version) -> offset` and the coarse segment ranges), keeping only each aggregate's current version. It visits only the aggregates the deleted segments' summaries name, in commits of at most 4,096 rows, so its cost follows what it deletes and appends never wait behind one long commit. A `pruned_below` marker in the index records that nothing lies below the log start; a boot whose marker is behind (an index from an older broker, or a failed pass) walks every aggregate once, in pages, and compacts the file when it deleted at least 100,000 rows.

Versions of deleted aggregates stay known (`retired_versions.bin`, the PostgreSQL `retired_versions`
table), so the version guard never reuses a version — even after an index rebuild. Reads below the
log start skip to it: deleted on purpose is not data loss.

`EventLogStore::retired_versions` / `seed_versions` expose and restore those version floors. Raft
snapshot manifests carry them, so a replica that restarts its log at the leader's log start still
rejects reused versions and accepts the next ones.

### 5.6 Backup and restore

Backups are **logical** and written only through the storage traits, so any connector can be
backed up and restored into any other. A backup directory holds `manifest.json` (exchanges, offset
ranges, chunk list), `state-<gen>.bin` (topology and queue states) and zstd-compressed chunks of
events (`events/<hex name>/<first>-<last>-g<gen>.zst`, CRC-checked).

- **Incremental by construction.** Logs are immutable, so a run against an existing directory only
  exports offsets above the previous head. The previous tail event is fingerprinted; a recreated
  exchange, or retention that deleted past the backup's end, triggers a full export of that log.
  Chunks below the live log start are kept: a backup can hold more history than the broker.
- **Consistent and crash-safe.** Queue states are read before log heads (no cursor points past the
  exported events). New files carry the run's generation; `manifest.json` is replaced atomically
  last; unreferenced files are collected afterwards.
- **Version floors.** Versions of aggregates below the backup's first offset are stored (capped below
  each aggregate's first exported version, to tolerate retention racing the export).
- **Restore** opens each exchange, restarts the log at the backup's start (`reset_log` +
  `seed_versions`) and appends the chunks, checking each assigned offset against the original. Queue
  states and the topology follow; the topology is written last, so an interrupted restore is
  resumed by running it again, and a target that already has topology is never touched.
- **Point in time.** `until_ms` restores each log up to its last event with
  `timestamp <= until_ms` (a prefix, never a hole). Ack cursors, retries, DLQ pointers, checkpoints
  and binding start offsets are clamped to the restored heads, so new events appended after the
  restore are never skipped.
- **Clusters.** `--restore-from` runs on the first leader before its broker starts, through the
  `Replicated` stores: the restore is a sequence of Raft proposals and reaches every replica.
  Multi-Raft backs up one directory per group and restores each into the same group (same group
  count, since placement depends on it).

## 6. Idempotent publishing

A producer that loses its connection before the confirm retries with the same `x-message-id`.

| Retry | How it is recognized | Horizon |
|---|---|---|
| With `x-expected-version` | The aggregate's event at version `expected + 1` has the same `message_id` (aggregate index lookup) | The whole log |
| Without it (with or without aggregate) | Persistent message-id index in the connector, behind an in-memory LRU | `x-idempotency-window-ms` (default 1 h) |

The message-id index is pruned by time, so its size is *throughput × window*, independent of log
size. Retries pipelined into the same group-commit batch share the first copy's receipt.
Aggregate-less events of partitioned exchanges are placed by `x-message-id`, so a retry reaches the
partition that indexed it.

---

## 6b. Transactions and stream consumers

### 6b.1 Transactions: exactly-once consume → transform → produce

`tx.select` buffers a channel's publishes and settlements; `tx.commit` hands them to the broker as
one `CommitTx`:

1. acked deliveries are resolved to their durable identity (`AckDesc`: queue, exchange, aggregate,
   offset) — a lock that expired meanwhile fails the commit before anything is written;
2. publishes without `x-message-id` get `<tx id>-<n>`;
3. an **intent** (publishes + ack identities) is appended to the internal `amq.gmq.tx` exchange log
   (in the topology, so it is replicated, snapshotted and backed up like any log; one writer);
4. publishes are applied and confirmed; **only then** the acks are applied, synchronously and by
   identity (a lock revoked meanwhile cannot produce a redelivery);
5. a `done` (or `failed`) marker closes the intent.

A crash after step 3 leaves a pending intent that the next broker start — or the next Raft leader —
completes before accepting clients: publishes are recognized by the idempotency index, acks are
idempotent. A crash before step 3 leaves nothing. A rejected publish leaves the acks unapplied:
the failure direction is at-least-once, never loss. Closed intents are compacted by the retention
loop. Visibility is per exchange as each publish is confirmed (no read-committed isolation across
exchanges). In Multi-Raft a transaction must stay inside one group; it is forwarded to that group's
leader over the bus.

### 6b.2 Stream consumers and consumer groups

An exchange log can be consumed directly, Kafka-style: `basic.consume` on the exchange name with
`x-stream-offset` (`first`, `last`, `next`, an offset or an AMQP timestamp) and/or
`x-consumer-group`. Per-partition readers stream events in offset order within the `basic.qos`
window; deliveries carry `x-global-offset` and use a synthetic queue name embedding the exchange
(`\u{1}stream:<exchange>#<consumer>`), so Multi-Raft routes their acks to the right group.

A **group** splits the exchange's partitions among its members (round robin by join order) and
rebalances on join/leave. Its position per partition is the first offset not yet acked, flushed
every 100 ms and on rebalance into the queue-state store (replicated in Raft modes), so a restart
redelivers at most the last 100 ms. A partition that changes owner restarts from the committed
position (at-least-once). `basic.cancel` stops deliveries but keeps acks of in-flight events valid;
closing the channel releases them. Positions can be listed (with lag), moved (seek/reset, also
under active members) and deleted through the admin API (in Multi-Raft each operation runs on the
group leader of the exchange, over the bus) and the console's *Consumer groups* page. Readers at
the tail sleep on the exchange actor's head watch (woken by each durable append), not on a timer.

## 7. Deployment modes

| Mode | Replication | Leader election | Typical use |
|---|---|---|---|
| Single node (`fs_log`, `embedded_kv`, `hybrid`) | none (local `fsync`) | — | dev, edge, single host |
| PostgreSQL lease (`--storage-backend postgres`) | PostgreSQL HA | lease with fencing epoch; zombies self-fence (exit 75) | teams already running PostgreSQL HA |
| Raft, one group (`--storage-backend raft`) | openraft over local connectors | Pre-Vote, randomized timeouts | 3–5 nodes, moderate write rate |
| **Multi-Raft** (`--raft-groups N`) | N openraft groups, one port | per group, leaders balanced | 3–5 nodes, write scaling across groups |

In every replicated mode the leader runs the actors and writes through `Replicated` storage:
each mutation is proposed to Raft (or committed in PostgreSQL) and acknowledged only once applied.

**Durability is written once, in the Raft log.** The state machine applies entries to its local
stores without `fsync` (`FsLogConfig::sync_appends = false`, `FsQueueStateStore::with_lazy_appends`)
and makes them durable in checkpoints, every second or 8,192 entries: `sync_all()` on the stores,
then the applied index is written durably (`raft/applied.json`). Invariants: the applied index
on disk never runs ahead of durable data (a restart resumes from the last checkpoint and
replays the rest of the Raft log, idempotently); the Raft log is never purged past a checkpoint
(`build_snapshot` checkpoints first); the aggregate index is never durable ahead of its log (no
index commit is durable on its own in this mode, only `flush()` after the log's `fsync`).

**Raft log and RPCs are binary (postcard)**, framed by a tag that JSON can never start with
(`0x00`, then a format version; `cluster/wire.rs`). Readers take both formats, so a log written
by an older node keeps working, and a rolling upgrade mixes versions safely: a client probes each
new peer connection with a binary `Ping`; an older peer drops it, and the client speaks JSON to
that peer for the next 30 s before probing again. The server answers in the request's format.
Postcard is not self-describing: enum variants are added at the end only, and any other change
to a replicated type needs a new format version.

**AppendEntries are pipelined** (`cluster/raft_pipeline.rs`, `RaftNetworkV2::stream_append`).
openraft's default sends one batch and waits for its response, so across machines each group
would commit at most one batch per round trip. Instead, each (peer, group) gets a connection of its
own, switched by `AppendStream`, that carries the batches as openraft's request stream yields
them: up to `--raft-append-window` batches (32) or 16 MiB in flight, responses back in order. On
the follower, `Raft::stream_append` takes batch N+1 before batch N is durable, so the shared Raft
log flushes them together. A conflict, a higher vote, a partial acknowledgement, an error or a
response overdue by the heartbeat interval ends the stream and closes the connection; openraft
restarts from the follower's matched index. Only a stream that ended cleanly leaves its connection
for the next one (heartbeats are one-request streams). Peers that answer JSON, or close the
connection on `AppendStream` (a binary release before it), get the sequential exchange; the client
probes them again after 30 s. `--raft-append-window 0` turns pipelining off.

**One Raft log per node, one `fdatasync` per round for every group** (`cluster/raft_wal.rs`).
Every group appends its entries, truncations, purges, votes and committed ids to one sequential
log; a single writer thread takes whatever every group has pending, writes it with one `pwrite`
and flushes it with one `fdatasync`, and only then signals each group's `IOFlushed` (group commit
across Raft groups). A node with six groups runs one flush stream instead of six competing ones.

- **Records**: `len`, `crc32`, `kind`, `group`, `incarnation`, `index`, payload (the entry in the
  binary format above). `append` returns once the entries are in the group's in-memory index
  (readable, as openraft requires); `save_vote` waits for the flush; `save_committed`, truncations
  and purges ride along with the next round, which is enough: they reach the file in order, before
  any later entry whose flush is acknowledged.
- **Per-group state** is an in-memory index (log index → entry bytes not written yet, or their
  segment and offset) plus vote, committed and purged. Opening replays every segment in order; a
  torn record at the end of the last segment (a crash mid-write, never acknowledged) is cut off,
  and a bad record anywhere else is corruption and stops the node.
- **Segments** roll at 64 MiB. A new segment starts with a `State` record per group restating its
  vote, committed and purged ids, so an older segment matters only for the entries it holds; it
  is deleted once every group has purged (or truncated) all of its entries there.
- **Incarnations**: a resync wipes the group's `raft/` directory, including `wal.id`, so the
  group comes back as a new incarnation and never sees its old records, which stop pinning
  segments as soon as the new incarnation registers.
- **Upgrade**: a per-group `log.redb` from an older version is copied into the shared log once
  (after a reset record, so a crash repeats it), then replaced by a guard file that is not a redb
  database: an older binary started on that data fails instead of running with an empty log and
  forgetting its vote. Single-group mode uses the same log (`raft/wal`), with one group.

---

## 8. Multi-Raft

### 8.1 Shape

```text
           node 1                     node 2                     node 3
  ┌────────────────────┐    ┌────────────────────┐    ┌────────────────────┐
  │ Router (BrokerApi) │    │ Router (BrokerApi) │    │ Router (BrokerApi) │
  │ g0: LEADER Broker  │    │ g0: follower       │    │ g0: follower       │
  │ g1: follower       │    │ g1: LEADER Broker  │    │ g1: follower       │
  │ g2: follower       │    │ g2: follower       │    │ g2: LEADER Broker  │
  │ raft-wal (shared)  │    │ raft-wal (shared)  │    │ raft-wal (shared)  │
  │ groups/{g}/raft    │    │ groups/{g}/raft    │    │ groups/{g}/raft    │
  │ groups/{g}/stores  │    │ groups/{g}/stores  │    │ groups/{g}/stores  │
  └─────────┬──────────┘    └─────────┬──────────┘    └─────────┬──────────┘
            └──────── raft port: AppendEntries/Vote per group + broker bus ─┘
```

Each Raft group is a **complete GuaraMQ shard**: its own Raft log (a stream in the node's shared
log, `raft-wal/`, §7), state machine, topology, exchange logs and queue state, in its own
directory. By default every node replicates every
group (`--raft-replicas R` creates each group on R nodes instead, see §8.10); each group has its
own leader, and leaders are spread over the nodes, so the write work (actors,
fsync coordination, replication) is shared instead of concentrated on one node.

### 8.2 Placement: a pure function of the name

`group_of(name) = fnv1a(tag) mod N`, where the tag is the text inside the first `{...}` of the
name (as in Redis Cluster). Names without a tag go to the default group.

- `{orders}.log`, `{orders}.billing` and `{orders}.dlx` always share a group, which is what
  bindings and dead-lettering require — **they never cross groups**, and the router rejects a
  binding or DLX that would (`PRECONDITION_FAILED`, with the hint to use a common tag).
- Every node computes placement locally: there is no metadata group, no placement race and no
  routing table that can go stale. Moving an entity between groups is a rename.
- Untagged names keep working unchanged — existing applications run on one group until they opt
  into tags.

### 8.3 Routing and the broker bus

Sessions talk to the node's `Router` through the same `BrokerApi` a single broker implements.
For each command the router finds the owning group and either calls the group's broker in-process
(this node leads it) or forwards over the **bus** to the current leader. The bus is one TCP
connection per pair of nodes on the Raft port (`BusHello`), with postcard frames multiplexed by
request id (commands, publish confirms, metrics) and subscription id (deliveries).

- **Publishes** are confirmed when the remote leader has committed by quorum. If the leader
  changes mid-flight the confirm fails with `NotLeader`; the producer retries with its
  `x-message-id` (§6).
- **Commands** are retried on `NotLeader` until the group has a leader (bounded by
  `6 × election timeout`).
- **Elections never turn clients away:** a node that does not know a leader yet waits (bounded)
  for the election to finish instead of closing new connections.
- **Connection-scoped state** (exclusive queues, consumers) uses cluster-unique connection ids
  (`node_id << 40 | n`). When a bus connection drops, the leader removes the consumers and
  exclusive queues it hosted for it.
- **Head-of-line blocking:** the bus reader never waits on one consumer's channel; a full channel
  is drained by a task (one in-flight delivery per aggregate keeps ordering intact).

### 8.4 Remote deliveries and the event cache

A consumer on node A of a queue led by node B receives deliveries through the bus. B ships the
**event with the pointer** (it has just read it from its applied log), and A parks it in a cache
bounded by bytes (`--raft-event-cache-mb`, oldest evicted first) until the session sends it.
Reading A's own replica instead could miss the event — followers apply after the leader commits —
and a missing payload turns into a `nack` and, eventually, a dead letter. On a cache miss the
router reads A's replica and waits for it to apply up to the offset.

### 8.5 Group lifecycle, fencing and transparent failover

A supervisor per group:

1. waits until this node leads the group and commits a blank entry of its term (everything
   earlier is then committed and applied);
2. starts the group's `Broker` with `x-lock-epoch = term << 32` and publishes it to the router;
3. on any change of role or term, withdraws it and **fences** it: consumers receive
   `ConsumerFenced`, queue and exchange actors stop, and later commands fail with `NotLeader`.

Losing one group never stops the process or the other groups (the single-group mode fail-stops
instead). Safety does not depend on fencing — a non-leader cannot commit — fencing stops stale
deliveries.

The router interposes every consumer's channel. On `ConsumerFenced`, or when the bus to the
serving leader drops, it subscribes again on the new leader with the same consumer tag: **the
client never sees the failover.** Unacked deliveries of the old leader are redelivered by the new
one; their stale fencing tokens make late acks harmless.

### 8.6 Leader balancing

Group *g* is bootstrapped by the *(g mod nodes)*-th node, so the first leaders are spread. A
balancer (every `--raft-balance-interval-ms`) hands one group per round from a node leading more
than its fair share to the node leading the fewest — only if the target is reachable and fully
caught up in that group, so a move costs no more than a normal election. Manual moves:
`POST /admin/groups/{g}/transfer-leader/{node}`.

### 8.7 Snapshots by reference

Raft snapshots carry a **manifest**: topology, queue states and the head offset of every exchange
— never events. Exchange logs are immutable and identical on every replica (same events at the
same offsets), so a follower installing a snapshot pulls only the offsets it is missing, in chunks
of 1,024 events, from the node that built it (falling back to other peers). Snapshot memory is
O(topology + queue state) instead of O(log size). Appends replayed after the install are
idempotent, including partial overlaps with pulled events. When the leader's log start is beyond
the replica's head (retention), the replica restarts its log there and seeds the aggregate version
floors carried by the manifest.

### 8.8 Memory budget

| Consumer | Bound |
|---|---|
| Local connector page caches (KV) | `--raft-cache-budget-mb` per node, split among groups |
| Aggregate index | `--index-cache-bytes` page cache per exchange log (32 MiB) |
| Remote delivery payloads | `--raft-event-cache-mb` |
| Snapshot | manifest only |
| Snapshot catch-up | 1,024 events per pull |
| In-flight deliveries | consumer prefetch (distinct aggregates in flight) |

### 8.9 Failure semantics

| Event | Effect |
|---|---|
| Node crash | Groups it led elect new leaders (≈ election timeout); other groups are unaffected; consumers resubscribe transparently; producers retry unconfirmed publishes idempotently |
| Partition of one group's traffic | Only that group re-elects on the majority side; the isolated leader cannot commit and is fenced when it learns the new term |
| Node isolated (Pre-Vote) | It cannot inflate terms or disturb healthy leaders |
| Quorum loss in a group | Writes to that group stop; reads of committed data and other groups continue |
| Follower far behind | Catches up by snapshot manifest + pulled events |
| Bus connection drop | Pending requests fail (`NotLeader`, retried); subscriptions resubscribe; the leader frees remote consumers and exclusive queues |
| Replica loses a segment | Its integrity check triggers a resync: removed from the group, wiped on restart, back as a learner through a snapshot, promoted |

### 8.10 Dynamic membership, resync and partial replicas

- **Peer book.** Peer addresses come from the replicated membership (openraft stores each node's
  `PeerInfo`), merged into a per-node book used by snapshot fetches, the broker bus and client
  redirects, so a node added at runtime is reachable everywhere.
- **Add** (`POST /admin/cluster/members`, per group `/admin/groups/{g}/members`): the node joins as a
  learner, catches up through the snapshot by reference without counting for the quorum, and is
  promoted. One voter changes per step, so no joint configuration is needed. The request runs on
  the group leader wherever it is (an `AddMember` RPC on the Raft port).
- **Remove**: refused unless the remaining voters still hold a live majority (voters that acked a
  heartbeat within an election timeout); the change itself is bounded by a timeout.
- **Why resync is not "wipe and restart".** A voter that loses its data forgets its vote and the
  entries it acknowledged: if it kept voting, committed entries could be lost. A replica with a
  data hole (segment summary check) therefore asks the leader to remove it, writes a `RESYNC`
  marker and fail-stops; on restart it wipes the group data and sends `Join` until it is a voter
  again. The leader only accepts joins from ids it already knows (static peers or any past
  membership); new ids need the operator.
- **Boot reopen.** A replica reopens every exchange of its local topology when its state machine
  starts (and on demand if a replayed append finds one closed), so a restarted follower keeps
  applying appends and builds complete snapshot manifests.
- **Partial replicas.** `--raft-replicas R` bootstraps group g on `R` consecutive nodes from its
  bootstrap node. A node that does not replicate a group finds its leader through the peers
  (`LeaderOf` RPC, refreshed every 500 ms) and the router forwards to it as for any remote leader;
  the balancer only transfers leadership to voters of the group.

---

## 8b. Security

- **Authentication.** Users come from a JSON file (`--users-file`), reloaded when it changes. Passwords
  are PBKDF2-HMAC-SHA256 with a random salt (`guaramq hash-password`); verified credentials are cached
  by a hash of name and password, so reconnect storms cannot turn the deliberately slow KDF into a
  denial of service. AMQP 0-9-1 uses `PLAIN`; AMQP 1.0 uses SASL `PLAIN` (`ANONYMOUS` only in
  development mode). Without a users file the broker runs in development mode: one static credential
  pair with full access.
- **Authorization** (`auth/broker.rs`). After login, each connection gets an `AuthorizedBroker` — a
  `BrokerApi` wrapping the node's broker or Multi-Raft router — that checks every command against the
  RabbitMQ permission model (`configure` / `write` / `read` regular expressions over resource names).
  One enforcement point covers both protocols and every deployment mode.
- **Admin** (`auth/http.rs`). HTTP Basic: `monitoring` may read, `administrator` may act; every action
  and every refusal is logged on the `audit` target with user, method, path and status.
- **TLS** (`tls.rs`, rustls with the ring provider). AMQPS on its own listener (TLS terminated before
  the protocol sniffer, so both AMQP versions work over it), optional mutual TLS, admin/console over
  HTTPS (single node and Multi-Raft; in lease / single-group Raft modes the public admin port is a
  byte-level proxy to the leader), and HTTPS to S3 with CA verification.
- **Not yet:** TLS between nodes (Raft RPCs and the broker bus) and on the KEDA gRPC scaler; vhosts
  and per-tenant quotas.

---

## 9. Observability and operations

- **Admin (single group / lease):** queue metrics for KEDA (`/keda/queues/{name}`), Prometheus
  (`/metrics`), topology, redrive, `ReadAggregate` and snapshots, runtime codec configuration,
  storage integrity (`/admin/exchanges/{x}/storage`), and the RabbitMQ management API subset used by
  KEDA's `rabbitmq` scaler.
- **Admin (Multi-Raft):** `/admin/cluster` (per group: leader, term, role, log/applied index; cache
  and router counters), `/admin/placement/{name}`, `/metrics`, manual leadership transfer, and the
  KEDA endpoints (`/keda/queues/{name}`, the `rabbitmq` scaler subset) from any node.
- **KEDA gRPC scaler** (`admin/keda_grpc.rs`) reads a `QueueSource`: the local broker (single node;
  in single-group Raft and lease modes followers forward the port to the leader) or the Multi-Raft
  router, which asks the leader of the queue's group. `StreamIsActive` waits for the queue's change
  notification where this node holds its live metrics, and polls them every 250 ms elsewhere, so a
  stream follows its group's leadership. Without a leader the scalers answer `UNAVAILABLE`/503,
  never 0.
- **Console (`/ui`):** a single-page dashboard embedded in the binary, backed by
  `admin/dashboard.rs` (`DashboardBackend`, implemented by `Broker` and by the Multi-Raft node).
  Every view is read-only: the **log browser** reads any position of a log in either direction, by
  offset, by time (binary search over the append-only log), by aggregate (aggregate index) or by
  bounded text search; the **queue inspector** asks the `QueueActor` for a snapshot
  (`QueueMsg::Inspect` / `Pending`) — sub-queues by depth, in-flight locks with their fencing token
  and expiry, consumers, quarantine, DLQ with reasons, retries, backlog per exchange. Nothing is
  delivered or requeued, unlike AMQP `basic.get`. In Multi-Raft, logs and topology come from the
  node's own replica and queue snapshots from the group leader over the bus (`AdminOp`).
- **Autoscaling:** scale on `active_aggregates` (aggregates with pending or in-flight work), never
  on message counts — an aggregate is processed by one consumer at a time.
- **Chaos hooks:** the Raft port accepts a `Chaos` frame that blocks traffic with given peers, for
  every group or only some groups, and a `Delay` frame that holds every Raft frame the node
  receives for some milliseconds (emulated network latency; pipelined frames are held from their
  arrival, so delays do not add up).

---

## 10. Testing

| Layer | What it proves |
|---|---|
| Unit (`cargo test`) | Engines, codecs, summaries, connectors (conformance suite on every backend, PostgreSQL and MinIO when available), placement, caches |
| End to end (`tests/e2e`, Pika and Qpid Proton) | Protocol compatibility, ordering, DLQ, idempotency on every backend, storage integrity |
| Chaos | `SIGKILL` loops, torn writes, PostgreSQL failover and zombie fencing, Raft quorum loss, Pre-Vote isolation, partitioned leaders, ambiguous writes, snapshot catch-up; Multi-Raft node loss isolation, per-group partitions, transparent consumer failover, remote exclusive-queue cleanup, catch-up by reference |
| Mutation checks | Critical paths (idempotency lookups, version checks) disabled on purpose to confirm the tests fail |

---

## 11. Benchmarks

Harness: [`bench/bench.py`](bench/bench.py) starts a fresh deployment from the release binary for
each mode. Load comes from [`examples/amqp_load.rs`](examples/amqp_load.rs): 48 AMQP connections,
32 unconfirmed publishes in flight per connection (pipelined publisher confirms), 1 KiB payloads,
one AggregateId per connection, six exchanges spread over hash tags, 15 s per mode. After the
load, the harness checks that every confirmed message is ready in its queue.

Environment: one 12-core workstation, NVMe, all three "nodes" on the same machine and disk, the
load generator on the same machine. Absolute numbers are therefore a floor; the relative picture
is what matters.

| Mode | Confirmed msg/s | p50 | p99 | All confirmed messages in queues |
|---|---:|---:|---:|---|
| Single node (`fs_log`, fsync per group commit) | 128,758 – 192,950 ¹ | 5.9 – 11.5 ms | 22 – 24 ms | yes |
| Raft, 3 nodes, 1 group | 16,728 | 92 ms | 133 ms | yes |
| Multi-Raft, 3 nodes, 3 groups | 22,010 (1.3×) | 69 ms | 104 ms | yes |
| Multi-Raft, 3 nodes, 6 groups | 28,960 (1.7×) | 53 ms | 75 ms | yes |

¹ range over two runs. Raw results: [`bench/results-rust.json`](bench/results-rust.json).

What the numbers say:

- **Multi-Raft scales writes** with the number of groups, and tightens tail latency (p99 133 ms →
  75 ms), because each group has its own log, commit pipeline and leader. On one shared machine the
  gain is capped by the shared disk and CPUs (three replicas plus the load generator); on separate
  machines each leader brings its own disk and cores.
- **A compact payload codec quadrupled Raft throughput.** Before it, payloads crossed the JSON Raft
  log and RPCs as arrays of numbers (~3.6 bytes of text per payload byte): 3,946 msg/s for one
  group and 14,360 msg/s for six, with a p99 of 1.8 s. Payloads are now raw bytes in binary formats
  and base64 in JSON (legacy arrays still decode) — see `storage/payload_serde.rs` and
  [`bench/results-rust-before-codec.json`](bench/results-rust-before-codec.json).
- **Replication costs an order of magnitude** against a single node: every commit is an fsync of
  the Raft log on a quorum plus the application to each replica's own log. That application no
  longer waits for the disk (§7, "Durability is written once"): on disk, Raft went from 18.8k to
  22.7k msg/s with one group and from 22.8k to 28.3k with six, p50 82 → 68 ms and 65 → 47 ms
  (same machine, both builds interleaved). On tmpfs the gain is 4–7%: there the ceiling was CPU.
- **A binary Raft log and RPCs removed that ceiling** (postcard instead of JSON, §7): on tmpfs one
  group went from 37k to 84k msg/s and six from 55k to 98k, p50 41 → 19 ms; on disk one group went
  from 21k to 33k (p50 66 → 46 ms) and six from 32k to 35k, now bound by the disk's `fsync`
  (~1.6 ms on this laptop's ZFS). Builds interleaved, two rounds each.
- **Synchronous clients hide all of this.** With 24 Pika producers (one confirm at a time) every
  Raft mode measured ~1,700 msg/s and the single node 7,500 msg/s: the clients were the
  bottleneck (they used ~8 cores; the brokers ~2). Benchmark with pipelined confirms.

---

## 12. Known limitations

- **Placement is by name.** Bindings, dead-letter exchanges and partitions never cross Raft
  groups; co-location is explicit through hash tags. A single hot tag cannot be spread over groups
  (use `x-partitions` within the group for parallel writes).
- **Partial replicas are placed at bootstrap** (`--raft-replicas`, round-robin) and changed by the
  operator; there is no automatic rebalancing of replicas across nodes yet.
- **Resync stops the whole node** in Multi-Raft (one marker per group, one process restart); its
  other groups simply catch up from their logs. A damaged single-group leader first fail-stops on
  losing leadership and resyncs on its next check as a follower.
- **Backups of Multi-Raft clusters are read from the requesting node's replicas** (committed and
  applied there, possibly a few entries behind the group leader). Aggregate snapshots are a cache
  and are not backed up.
- **AMQP 1.0** has no transactions or stream offsets yet (0-9-1 only).
- **Retention is by time or size**, not per aggregate (keep the last N events of each aggregate) and
  no key compaction yet.
- **Inter-node traffic is not encrypted** (Raft RPCs, broker bus) and the KEDA gRPC scaler has no
  authentication: keep them on an internal network.
- **Exclusive queues** do not survive a leader change of their group (as in RabbitMQ when the
  owning node fails).
- **No downgrade after the shared Raft log.** Once a node runs a version with the shared log (§7),
  an older binary refuses to start on its data (its per-group `log.redb` is replaced by a guard);
  roll back by resyncing that node from the others.

---

## 13. Code map

| Path | Responsibility |
|---|---|
| `src/server/` | TCP edge, connection limits, protocol sniffer |
| `src/protocol/amqp091`, `amqp10` | Protocol adapters → `CoreCommand` |
| `src/core/` | `Broker`, `BrokerApi`, commands, errors, values |
| `src/exchange/` | `ExchangeActor`, routers, `VersionGuard`, idempotency |
| `src/queue/` | `QueueActor`, engine, in-flight locks, sweeper, DLQ, metrics |
| `src/storage/` | Storage traits, compression, S3, cold compactor, connectors |
| `src/storage/connectors/fs_log/` | Segments, master log format, offset index, aggregate index, summaries, queue WAL |
| `src/cluster/` | Lease coordinator, proxy, Raft node/storage, `Replicated` stores |
| `src/cluster/multi/` | Multi-Raft: placement, router, bus, event cache, node lifecycle |
| `src/cluster/membership.rs` | Peer book, add/remove/join, resync marker and integrity monitor |
| `src/admin/` | HTTP admin, KEDA gRPC, Multi-Raft admin, dashboard backend and `ui/index.html` |
| `src/auth/` | Users, password hashing, permissions (`AuthorizedBroker`), admin Basic auth and audit |
| `src/tls.rs` | rustls server/client configuration, TLS listener for the admin server |
| `src/backup.rs` | Logical incremental backup, point-in-time and cluster restore |
| `src/core/tx.rs` | AMQP transactions: intent log, commit, crash recovery |
| `src/core/streams.rs` | Stream consumers and consumer groups (offsets, assignment, rebalancing) |
| `tests/e2e/` | End-to-end and chaos suites |
| `bench/` | Benchmark harness and results |
