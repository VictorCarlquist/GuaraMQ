# Storage backends

GuaraMQ stores two distinct kinds of data: immutable, append-only event logs (per exchange) and mutable operational state (queue pointers, acknowledgments, consumer group positions, and cluster topology). Both sit behind a small set of storage interfaces with several interchangeable implementations. Choose the default backend for the whole broker with `--storage-backend`, and optionally override it per exchange with `x-storage-backend`.

| Mode | Logs | Queue state and topology | Good for |
|---|---|---|---|
| `fs_log` (default) | Segment files | Local WAL files | Most workloads: fast, simple, supports S3 tiering |
| `embedded_kv` | Embedded key-value store | Same store | Many small exchanges and single-file backups |
| `hybrid` | Segment files | Embedded key-value store | Large event logs combined with heavy queue churn |
| `postgres` | PostgreSQL | PostgreSQL | Teams already operating PostgreSQL in HA (see [Clustering](clustering.html)) |
| `raft` | Local, replicated by Raft | Local, replicated by Raft | 3-to-5-node clusters with no external database (see [Raft](raft.html)) |

## fs_log

In `fs_log` mode, each exchange owns a directory of append-only segment files (64 MiB by default, configurable via `x-segment-max-bytes`). Writes are grouped into batches protected by CRC32 checksums and accompanied by an offset index. Whenever a segment fills up and closes, GuaraMQ writes a compact summary file (`.sum`) that speeds up startup and powers [integrity checks](integrity.html).

- **Compression**: disabled by default. `x-compression-codec` compresses batches inline as they are written, while `x-cold-compression-codec` recompresses closed segments in the background. See [Compression](#compression).
- **S3 tiering**: when `--s3-endpoint` and credentials are configured, closed segments are uploaded to S3 (with checksum verification) and only the newest `--tiering-keep-local-segments` stay on local disk. Segments are uploaded exactly as stored on disk — uncompressed unless a compression codec is configured. See [S3 tiering](#s3-tiering).
- **Crash safety**: any incomplete write at the tail of the active segment is truncated automatically at boot; nothing that received a publisher confirm is ever lost.

### Where a segment lives

Below is a [C4](https://c4model.com/) component view of a single exchange on `fs_log`, showing which components write, compress, upload, and read its segments. Click any box to inspect its role, toggle the switches to compare the default setup against a cold codec or a local-only deployment without S3, and press **Play** to watch the full lifecycle of a segment step by step.

<div class="arch" id="segments"><noscript>This diagram needs JavaScript. The same steps are described in <a href="#compression">Compression</a> and <a href="#s3-tiering">S3 tiering</a> below.</noscript></div>
<script src="assets/segments.js"></script>

In summary: incoming publishes are batched into the active segment, which closes once it reaches `x-segment-max-bytes`. Everything that happens afterward runs during the periodic background pass (`--cold-compaction-interval-ms`, 30 s by default): recompression requires `x-cold-compression-codec`, and tiering requires S3. When a reader needs events from a tiered segment, GuaraMQ fetches them from S3 on demand without restoring the segment back to local `.log` files.

### Compression

Both compression codecs default to `none`, meaning batches are written to disk — and uploaded to S3 — verbatim as published (wrapped in a small frame containing offsets and a CRC32 checksum). You can enable compression at two different stages of a segment's lifecycle:

| Argument | When it runs | What it compresses | Default |
|---|---|---|---|
| `x-compression-codec` (hot) | Inline, when a batch is written | The entire batch, if it is at least `x-compression-min-batch-bytes` | `none`, 4096 bytes |
| `x-cold-compression-codec` (cold) | In the background, after a segment closes | Every batch inside the closed segment, recompressed | `none` |
| `x-cold-compression-level` | Both | Zstd compression level, from 1 to 19 (the cold codec always uses at least 3) | 3 |

Valid codec values are `none`, `lz4`, and `zstd`. Configure them when declaring the exchange:

```python
ch.exchange_declare("orders", "direct", durable=True, arguments={
    "x-compression-codec": "lz4",        # fast, low CPU overhead on the publish path
    "x-cold-compression-codec": "zstd",  # tighter ratio, recompressed in the background
})
```

**A batch is everything an exchange commits in a single `fsync`** — up to 512 publishes combined via group commit. How large each batch gets depends on how your publishers send messages, not on a broker setting:

- A publisher that waits for each confirm before sending the next message produces one-event batches. Below 4096 bytes, the hot codec skips compression altogether, since compressing a few hundred bytes burns CPU for almost no space savings.
- Multiple concurrent publishers — or a single publisher that pipelines messages and processes confirms asynchronously — produce much larger batches where compression shines.

Because the offset index points directly to batch boundaries, the cold codec preserves existing batches and recompresses each one individually. As a result, small batches see smaller gains under cold compression as well.

Measured across 12,000 JSON order events of roughly 271 bytes each (stored bytes per event, framing included):

| Publisher | none | hot `lz4` | hot `zstd` | cold `zstd` |
|---|---|---|---|---|
| Waits for every confirm (1 event per batch) | 357 B | 357 B | 357 B | 292 B |
| Pipelines publishes (large batches) | 336 B | 97 B | 60 B | 64 B |

The takeaway is straightforward:

- With single-event batches, only the cold codec saves space, and only modestly.
- With pipelined traffic and large batches, hot and cold Zstd achieve similar ratios. The trade-off is where you spend CPU: on the publish path (hot) or asynchronously in the background (cold).

**What `x-segment-max-bytes` measures.** A segment closes when its on-disk size *after* hot compression would exceed `x-segment-max-bytes`. With a hot codec enabled, each segment still closes at roughly 64 MiB on disk — it simply packs more events into those 64 MiB. Only the cold codec shrinks an already-closed segment, which in turn shrinks the S3 object and every future download of it.

**Changing codecs at runtime.** Every batch header records the codec used to write it, so you can change codecs live via `PATCH /admin/exchanges/{x}/config` without breaking reads of older batches:

```bash
curl -X PATCH localhost:8080/admin/exchanges/orders/config \
  -H 'Content-Type: application/json' -d '{"x-cold-compression-codec": "zstd"}'
```

A new hot codec applies immediately to incoming batches. A new cold codec applies to closed segments still residing on local disk; segments already uploaded to S3 remain untouched.

### S3 tiering

To offload historical segments to object storage, start the broker with `--s3-endpoint`, `--s3-bucket`, `--s3-access-key`, and `--s3-secret-key`. On each background pass (every `--cold-compaction-interval-ms`), the broker:

1. Recompresses closed segments using the cold codec, if the exchange has one configured.
2. Uploads closed segments older than the newest `--tiering-keep-local-segments` (4 by default): the `.log`, its `.idx`, and its `.sum`, verifying both byte length and CRC32 after each upload. If a cold codec is enabled, a segment waits for recompression first so S3 never receives an uncompressed copy.
3. Writes a local `.s3` marker file and only then removes the local `.log` and `.idx`. The `.sum` file stays on disk so the broker can boot without downloading anything from S3.

Over time, a tiered exchange's directory looks like this:

```
data/exchanges/orders/segments/
  00000000000000000001.sum   # summary, kept locally
  00000000000000000001.s3    # marker: uploaded ("<crc32> <bytes> <key prefix>")
  00000000000000000001.cold  # recompressed (cold codec only)
  ...
  00000000000000214012.log   # newest closed segments, still local
  00000000000000214012.idx
  00000000000000268544.log   # active segment
```

**Each background pass processes at most 4 segments per broker** (or per Raft group in Multi-Raft), shared across all exchanges. Recompression and upload count as separate steps. With the defaults (64 MiB segments and 30 s passes), uploads keep up with roughly 8 MiB/s of incoming log data — or about half that when cold compression is enabled, because each segment takes two steps. If your broker writes faster than that, closed segments will accumulate on local disk; lower `--cold-compaction-interval-ms` to let the background pass keep pace.

**Setting `--cold-compaction-interval-ms 0` disables the entire pass**: no cold recompression and no S3 uploads occur. Even if S3 flags are configured, segments remain on local disk.

**Any S3-compatible object store works.** The client signs requests with AWS Signature V4 and uses path-style URLs (`<endpoint>/<bucket>/<key>`), which works with AWS S3, MinIO, Cloudflare R2, and other compatible stores. The broker creates the bucket if it is missing. For a pre-created bucket, the credentials need `s3:GetObject`, `s3:PutObject`, and `s3:DeleteObject` on its objects. Add `s3:ListBucket` on the bucket if you can: without it, AWS answers 403 instead of 404 for a missing object, so the broker cannot tell a lost object from a refused read. For Google Cloud Storage, point the client at its XML API with an HMAC key:

```bash
guaramq --s3-endpoint https://storage.googleapis.com --s3-region auto \
  --s3-bucket my-bucket --s3-access-key GOOG1E... --s3-secret-key ...
```

Create the bucket beforehand and grant the HMAC key's service account `roles/storage.objectAdmin` on it. Keep in mind that the organization policy `constraints/storage.restrictAuthTypes` can block HMAC keys.

**Brokers and Raft nodes can share a bucket.** Each copy of a log uploads under its own prefix, `{exchange}/{log id}/`, where the id is random and kept in the exchange's data directory. In a Raft cluster, every node uploads its own copy, so S3 holds one per node. A second broker started from a copy of a data directory would reuse the ids: give it another bucket.

**Upgrading from 0.3.1 or earlier.** Those versions named the objects `{exchange}/{base}.log`, the same for every node and broker. Segments already on S3 stay readable there, and new ones use the new names. **Going back is not possible once a segment was uploaded by the newer version**: 0.3.1 looks for it under the old name. To keep that option for a while, start the new version with `--cold-compaction-interval-ms 0`.

#### When S3 is down

- **Publishing goes on.** Closed segments stay on local disk until they are uploaded.
- **Deliveries wait.** An event that is only on S3 is tried again every few seconds. This does not count as a delivery attempt, so nothing goes to the [dead-letter queue](dead-letters.html) because of it. Other queues are not held back, and replays go on from where they stopped.
- **The broker starts.** A backlog that is on S3 is read when S3 is back. Until then, the queue's message count is an estimate.
- **Deletes are kept.** Objects that retention or a deleted exchange leaves behind are listed in `exchanges/.s3-deletes/` and deleted later, also after a restart.

A request that gets no answer for 10 seconds (60 for an upload) is given up, and S3 is left alone for the next 10 seconds.

### Reading tiered history

Queue deliveries, `x-replay-from` replays, aggregate reads, and the web console all look up events by offset. Reading from a tiered segment never rehydrates it back into a permanent `.log` file. Regardless of read volume, local disk only holds the newest `--tiering-keep-local-segments` segments plus the bounded cold cache (at most `--tiering-cache-bytes`). Instead, GuaraMQ picks one of two read strategies based on read size:

| Read | Example | What is fetched from S3 |
|---|---|---|
| Point read (16 events or fewer) | A queue delivery (reading a single event by offset), an aggregate lookup from the API or console | Only the specific batches needed, in a single range request. The segment's `.idx` gives their byte offsets (downloaded once and cached in memory, up to 64 MiB total) |
| Larger read | Pages scanned by an `x-replay-from` replay, a paged-out queue backlog, or a backup | The full segment, downloaded once into the cold cache |

**The cold cache** stores whole downloaded segments so multiple readers scanning the same history do not download the same object repeatedly. It is shared across all exchanges on the broker and bounded by `--tiering-cache-bytes` (512 MiB by default), evicting least recently used segments first. Cached segments are stored as temporary files unlinked immediately after creation: the open file descriptor keeps them readable, disk space is reclaimed as soon as both the cache and the last active reader release the handle, and a crash leaves no orphaned files behind. When disk usage comes within 5 percentage points of `--disk-circuit-breaker-pct`, the cache shrinks to hold only the single segment it just downloaded, minimizing disk footprint during historical reads.

**Repeated point reads promote a segment to the cold cache.** After 8 point reads against the same tiered segment, the next read downloads the whole segment into the cache. This prevents a consumer stepping through old history one event at a time from issuing a separate S3 request for every event.

**Every download is checksum-verified.** Whole segments are fetched in 4 MiB range requests and verified against the CRC32 stored in the local `.s3` marker. Point range reads verify the CRC32 of every batch returned.

**`--replay-io-limit-mbps` also throttles S3 reads.** In addition to pacing local replays, it caps the aggregate S3 download rate across all concurrent readers.

To put this in perspective: fetching the 3 latest events of an aggregate scattered across old segments downloads only a few KB per segment where that aggregate appears. Replaying 10 GiB of tiered history under the defaults downloads each 64 MiB segment exactly once and rarely uses much more than 512 MiB of local disk space at a time.

Monitor cache behavior using the `broker_tiering_*` metrics (see [Monitoring](monitoring.html)). When rebuilding `.sum` files or aggregate indexes at boot, GuaraMQ streams tiered segments through the same unlinked temporary-file mechanism, one segment at a time, bypassing the cold cache.

Retention deletes entire expired segments, removing their S3 objects as well (see [Retention](retention.html)).

### Batches in memory

Exchange logs store events in batches — often hundreds or thousands of events per write under load — while queues deliver one event at a time. Without an in-memory cache, every single delivery would have to re-read, verify, and decompress its entire batch from disk.

**Recent batches stay cached in memory, already decompressed.** Every append inserts the batch it just wrote into the cache, so consumers keeping up with live traffic never touch disk. When a read has to fetch an older batch from disk, it caches that batch as well so subsequent deliveries from the same batch hit memory. Events within a cached batch share a single backing buffer: delivering an event writes a slice straight to the socket without copying the payload.

**`--batch-cache-bytes` (64 MiB by default) caps the cache across the entire broker**, shared by all exchanges with least-recently-used eviction. Any single batch larger than one quarter of the budget is skipped. Setting it to `0` disables the cache so every read goes directly to the log files.

Because the log is the source of truth, losing the cache on restart has no durability impact. Track its effectiveness with the `broker_batch_cache_*` metrics (see [Monitoring](monitoring.html)): a hit count well below your delivery count indicates that consumers are reading older history or that the cache budget is too small for your active exchanges.

### Writes, live reads and history

Unthrottled historical replays read as fast as the disk and CPU allow. Left unchecked, a few dozen simultaneous replays can saturate the CPU and I/O threads that live publishing depends on. To protect publish latency, GuaraMQ isolates storage work into three separate lanes:

| Lane | Work that runs here | Concurrency limit |
|---|---|---|
| Writes | Log appends and `fsync`s, queue WAL writes, snapshots, and truncation (the shared Raft log has its own dedicated writer thread) | Dedicated threads spawned on demand, up to `--io-write-threads` (512). Never shared with reads |
| Tail reads | Reads targeting the active segment or the newest closed segment: deliveries for caught-up queues, publish-path idempotency lookups, and aggregate reads of 16 events or fewer | Up to `--io-tail-reads` (128) concurrent reads |
| Historical reads | Everything older: `x-replay-from` replays and their deliveries, paged-out queue backlogs, tiered segments (including S3 downloads), larger aggregate reads, and the cold compaction pass | Up to `--io-historical-reads` (one per 4 CPUs, minimum 1) concurrent reads |

**Every read acquires a permit from its lane** in FIFO order and holds it for the duration of that single read. During a replay storm, historical readers queue neatly behind the historical lane while writes and live tail deliveries keep moving. Replays slow down, and publishing stays responsive. Setting either read lane flag to `0` removes its concurrency limit.

**Lane budgets are broker-wide.** All exchanges — and all Raft groups on a Multi-Raft node — share the same pools. The default historical-read count respects container CPU limits: a pod capped at 2 CPUs defaults to 1 concurrent historical read.

**`--replay-io-limit-mbps` still works alongside the lanes.** The lanes bound *concurrency* (how many historical reads run simultaneously), while the throttle bounds *throughput* (bytes per second). Use both when disk bandwidth itself is the bottleneck.

Observe lane pressure with the `broker_storage_*` metrics (see [Monitoring](monitoring.html)). Seeing `broker_storage_reads_waiting{lane="historical"}` above zero means replays are queuing — which is the lane doing its job. If the same metric rises on the `tail` lane, live deliveries are waiting and you should raise `--io-tail-reads`.

For a concrete reference, on a 12-thread laptop publishing 1 KiB events with confirms, 64 consumers replaying 550k events dropped publish throughput from 82k to 5k events/s (with p99 latency at 250 ms) before I/O lanes were introduced. With the lanes enabled at their defaults (3 historical reads on that machine), publish throughput held at ~47k events/s with p99 at 37 ms; lowering `--io-historical-reads` to `1` brought publishing back up to 66k events/s. Replays absorb the difference, delivering about 1.2k events/s combined instead of 4.5k (see `bench/replay_storm.py`).

## Mixing backends

In single-node mode, you do not have to commit the entire broker to one backend — each exchange can declare its own:

```python
ch.exchange_declare("audit", "direct", durable=True, arguments={"x-storage-backend": "postgres"})
```

Using `postgres` on a per-exchange basis requires starting the broker with `--postgres-url`.

## Disk full

When local disk usage crosses `--disk-circuit-breaker-pct` (85% by default), GuaraMQ refuses new publishes until space is freed. Better a clear error than a corrupted log ;)
