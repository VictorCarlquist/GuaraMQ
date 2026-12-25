# Storage backends

Logs, queue state and topology live behind a small set of storage interfaces, with several implementations. Pick one for the whole broker with `--storage-backend`, and override it per exchange with `x-storage-backend` if you like.

| Mode | Logs | Queue state and topology | Good for |
|---|---|---|---|
| `fs_log` (default) | Segment files | Local WAL files | Most cases: fast, simple, S3 tiering |
| `embedded_kv` | Embedded key-value store | Same store | Many small exchanges, one file to back up |
| `hybrid` | Segment files | Embedded key-value store | Big logs with lots of queue churn |
| `postgres` | PostgreSQL | PostgreSQL | Teams already running PostgreSQL HA (see [Clustering](clustering.html)) |
| `raft` | Local, replicated by Raft | Local, replicated by Raft | 3 to 5 nodes, no external database (see [Raft](raft.html)) |

## fs_log

Each exchange gets a directory of segment files (64 MiB by default, `x-segment-max-bytes`). Writes are batched with CRC32 checksums and an offset index, and every closed segment gets a small summary file used at boot and for [integrity checks](integrity.html).

- **Compression**: off by default. `x-compression-codec` compresses batches as they are written, `x-cold-compression-codec` recompresses closed segments in the background. See [Compression](#compression).
- **S3 tiering**: with `--s3-endpoint` and friends, closed segments go to S3 (checksum verified) and only the newest `--tiering-keep-local-segments` stay on local disk. Segments go up as they are on disk: uncompressed unless a codec is set. See [S3 tiering](#s3-tiering).
- **Crash safety**: a torn write at the end of the active segment is truncated at boot; nothing confirmed is lost.

### Where a segment lives

A [C4](https://c4model.com/) component view of one exchange on `fs_log`: what writes, compresses, uploads and reads its segments. Click a box to read about it, use the switches to compare the defaults with a cold codec or without S3, and press **Play** for the dynamic view: the life of one segment, step by step.

<div class="arch" id="segments"><noscript>This diagram needs JavaScript. The same steps are described in <a href="#compression">Compression</a> and <a href="#s3-tiering">S3 tiering</a> below.</noscript></div>
<script src="assets/segments.js"></script>

In short: publishes are written in batches to the active segment, which closes at `x-segment-max-bytes`. Everything after that happens in the background round (`--cold-compaction-interval-ms`, 30 s by default): recompression needs `x-cold-compression-codec`, and uploads need S3. Reads of tiered segments fetch them from S3 on demand, without writing them back as segment files.

### Compression

Both codecs are `none` by default: batches are written, and uploaded to S3, as they were published (plus a small frame with offsets and a CRC32). There are two codecs, applied at different moments:

| Argument | When | What it compresses | Default |
|---|---|---|---|
| `x-compression-codec` (hot) | When the batch is written | The whole batch, if it has at least `x-compression-min-batch-bytes` | `none`, 4096 bytes |
| `x-cold-compression-codec` (cold) | In the background, after the segment is closed | Every batch of the closed segment, again | `none` |
| `x-cold-compression-level` | Both | The Zstd level, 1 to 19 (the cold codec uses at least 3) | 3 |

Each codec is `none`, `lz4` or `zstd`. Set them on the declare:

```python
ch.exchange_declare("orders", "direct", durable=True, arguments={
    "x-compression-codec": "lz4",        # cheap, on the publish path
    "x-cold-compression-codec": "zstd",  # smaller, in the background
})
```

**A batch is what the exchange writes in one `fsync`**: up to 512 publishes (group commit). How big it gets depends on your publishers, not on a setting:

- A publisher that waits for each confirm before sending the next one writes one event per batch. Below 4096 bytes, the hot codec skips the batch: compressing a few hundred bytes costs CPU and saves almost nothing.
- Several concurrent publishers, or one that keeps publishing and handles confirms asynchronously, fill the batches.

The cold codec keeps the batches as they are (the offset index points at batches), so it compresses each batch on its own too: it also gains less on small batches.

Measured with 12,000 JSON order events of about 271 bytes each (bytes stored per event, frames included):

| Publisher | none | hot `lz4` | hot `zstd` | cold `zstd` |
|---|---|---|---|---|
| Waits for every confirm (1 event per batch) | 357 B | 357 B | 357 B | 292 B |
| Pipelines publishes (large batches) | 336 B | 97 B | 60 B | 64 B |

So:

- With one-event batches, only the cold codec helps, and only a little.
- With large batches, hot and cold Zstd end up close. The hot codec spends CPU on the publish path, the cold one in the background.

**What `x-segment-max-bytes` measures.** A segment is closed when its bytes on disk, after the hot codec, would pass `x-segment-max-bytes`. With a hot codec, a segment still closes at about 64 MiB, just with more events in it. Only the cold codec makes a closed segment smaller, and with it the object on S3 and every download of it.

**Changing codecs.** Every batch records its own codec, so codecs can change at runtime (`PATCH /admin/exchanges/{x}/config`) and old batches stay readable:

```bash
curl -X PATCH localhost:8080/admin/exchanges/orders/config \
  -H 'Content-Type: application/json' -d '{"x-cold-compression-codec": "zstd"}'
```

A new hot codec applies to new batches. A new cold codec applies to closed segments still on local disk; segments already on S3 stay as they were uploaded.

### S3 tiering

Start the broker with `--s3-endpoint`, `--s3-bucket`, `--s3-access-key` and `--s3-secret-key`. Then each background round, every `--cold-compaction-interval-ms`:

1. Recompresses closed segments with the cold codec, if the exchange has one.
2. Uploads the closed segments older than the newest `--tiering-keep-local-segments` (4): the `.log`, its `.idx` and its `.sum`, each checked by size and CRC32 after the upload. With a cold codec, a segment waits until it is recompressed, so S3 never gets the uncompressed version.
3. Writes a `.s3` marker and only then deletes the local `.log` and `.idx`. The `.sum` stays, so the broker boots without downloading anything.

After a while, a tiered exchange looks like this on disk:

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

**Each round processes at most 4 segments per broker** (per Raft group in Multi-Raft), across all exchanges. A recompression and an upload count separately. With the defaults (64 MiB segments, 30 s rounds), uploads keep up with about 8 MiB/s of new log, and about half that with a cold codec, since each segment costs two steps. A broker that writes faster piles up closed segments on local disk, so lower `--cold-compaction-interval-ms` for it.

**`--cold-compaction-interval-ms 0` turns the whole round off**: no recompression and no uploads. With S3 configured, segments then stay local.

**Any S3-compatible storage works**: the client signs with AWS Signature V4 and uses path-style URLs (`<endpoint>/<bucket>/<key>`), so AWS S3, MinIO, Cloudflare R2 and other stores that accept both work. The broker creates the bucket if it is missing. For a bucket created beforehand, a key needs `s3:GetObject`, `s3:PutObject` and `s3:DeleteObject` on its objects. Add `s3:ListBucket` on the bucket if you can: without it, AWS answers 403 instead of 404 for a missing object, so the broker cannot tell a lost object from a refused read. For Google Cloud Storage, use its XML API with an HMAC key:

```bash
guaramq --s3-endpoint https://storage.googleapis.com --s3-region auto \
  --s3-bucket my-bucket --s3-access-key GOOG1E... --s3-secret-key ...
```

Create the bucket beforehand and give the HMAC key's service account `roles/storage.objectAdmin` on it. An organization policy `constraints/storage.restrictAuthTypes` can block HMAC keys.

**Brokers and Raft nodes can share a bucket.** Each copy of a log uploads under its own prefix, `{exchange}/{log id}/`, where the id is random and kept in the exchange's data directory. In a Raft cluster, every node uploads its own copy, so S3 holds one per node. A second broker started from a copy of a data directory would reuse the ids: give it another bucket.

**Upgrading from 0.3.1 or earlier.** Those versions named the objects `{exchange}/{base}.log`, the same for every node and broker. Segments already on S3 stay readable there, and new ones use the new names. **Going back is not possible once a segment was uploaded by the newer version**: 0.3.1 looks for it under the old name. To keep that option for a while, start the new version with `--cold-compaction-interval-ms 0`.

#### When S3 is down

- **Publishing goes on.** Closed segments stay on local disk until they are uploaded.
- **Deliveries wait.** An event that is only on S3 is tried again every few seconds. This does not count as a delivery attempt, so nothing goes to the [dead-letter queue](dead-letters.html) because of it. Other queues are not held back, and replays go on from where they stopped.
- **The broker starts.** A backlog that is on S3 is read when S3 is back. Until then, the queue's message count is an estimate.
- **Deletes are kept.** Objects that retention or a deleted exchange leaves behind are listed in `exchanges/.s3-deletes/` and deleted later, also after a restart.

A request that gets no answer for 10 seconds (60 for an upload) is given up, and S3 is left alone for the next 10 seconds.

### Reading tiered history

Queue delivery, `x-replay-from`, aggregate reads and the console read events by offset. In a tiered segment, a read never writes the segment back as a `.log` file. Whatever is read, local disk holds the newest `--tiering-keep-local-segments` segments plus the cold cache below, at most `--tiering-cache-bytes`. Instead, it takes one of two paths, depending on its size:

| Read | Example | What comes from S3 |
|---|---|---|
| Point read: 16 events or fewer | A queue delivery (each one reads its event by offset), an aggregate read from the API or the console | Only the batches it needs, with one range request. The segment's `.idx` gives their position (it is downloaded once and kept in memory, 64 MiB at most) |
| Larger read | The pages read by an `x-replay-from` replay or by a paged-out queue backlog, a backup | The whole segment, once, into the cold cache |

**The cold cache** holds whole downloaded segments, so readers going through the same history do not download it again. It is shared by all exchanges of the broker and bounded by `--tiering-cache-bytes` (512 MiB), least recently used segments out first. Its segments are temporary files deleted as soon as they are created: the open handle keeps them readable, the space comes back when the cache and its last reader let go, and a crash leaves nothing behind. When the disk gets within 5 points of `--disk-circuit-breaker-pct`, the cache keeps only the segment it just downloaded, so reading history takes as little disk as it can.

**A segment that keeps getting point reads is downloaded whole.** After 8 point reads of the same segment, the next read downloads it into the cache: a consumer working through old history one event at a time would otherwise send one request per event.

**Every download is checked.** A whole segment is fetched in 4 MiB range requests and checked against the CRC32 in its `.s3` marker. A range read checks the CRC32 of every batch it gets.

**`--replay-io-limit-mbps` also paces S3.** Besides throttling replays, it caps the bytes the broker downloads from S3 for reads, shared by every reader.

For example, reading the 3 latest events of an aggregate whose history is in old segments fetches a few KB per segment where the aggregate appears. Replaying 10 GiB of tiered history with the defaults downloads each 64 MiB segment once, and never has much more than 512 MiB of downloads on disk at the same time.

The cache is watched with the `broker_tiering_*` metrics (see [Monitoring](monitoring.html)). Rebuilding summaries and the aggregate index at boot streams tiered segments through the same kind of temporary file, one at a time, without the cache.

Retention deletes whole segments, including their copy on S3 (see [Retention](retention.html)).

### Batches in memory

The log stores events in batches, up to thousands of events per write under load, while a queue delivers one event at a time. A delivery would otherwise read, check and decompress the whole batch again for each event.

**Recent batches stay in memory, decompressed.** An append keeps the batch it just wrote, so consumers that keep up never read the disk. A read keeps the batch it had to fetch, so the next deliveries from it find it there. The events of one batch share its buffer: a delivery passes a slice of it to the socket, without copying the body.

**`--batch-cache-bytes` (64 MiB) bounds it for the whole broker**, across all exchanges, least recently used batches out first. A batch larger than a quarter of the budget is not kept. `0` turns the cache off: every read goes to the log files, as before.

The cache is lost on restart, which loses nothing: the log is the source of truth. Watch it with the `broker_batch_cache_*` metrics (see [Monitoring](monitoring.html)): hits well below deliveries mean consumers read history, or the budget is too small for the exchanges in use.

### Writes, live reads and history

A replay of a large history reads as fast as the machine allows. Without limits, a few dozen replays can take the CPU and the I/O threads that publishing needs. GuaraMQ keeps three lanes apart:

| Lane | What runs there | Size |
|---|---|---|
| Writes | Appends and fsyncs of the log and the queue WAL, snapshots, truncation (the shared Raft log has its own writer thread) | Dedicated threads, started on demand, at most `--io-write-threads` (512). Never shared with reads |
| Tail reads | Reads in the active segment or the newest closed one: deliveries of a queue that keeps up, idempotency lookups on the publish path, aggregate reads of 16 events or fewer | `--io-tail-reads` (128) reads at the same time |
| Historical reads | Everything older: `x-replay-from` replays and their deliveries, backlog of a queue that fell behind, tiered segments (S3 downloads included), larger aggregate reads, the cold compaction round | `--io-historical-reads` (one per 4 CPUs, at least 1) reads at the same time |

**A read waits for a permit of its lane**, first come, first served, and holds it for that one read. A replay storm then queues behind the historical lane, while writes and tail deliveries go on. Replays get slower; publishing does not. `0` lifts the limit of a read lane.

**The budgets are per broker.** Every exchange shares them, and so does every Raft group of a Multi-Raft node. The CPU count honours the container's CPU limit: a pod limited to 2 CPUs gets 1 historical read at a time.

**`--replay-io-limit-mbps` still applies**: the lanes cap how many historical reads run at once, the throttle caps their bytes per second. Use both on a broker whose disk is the bottleneck.

The lanes are watched with the `broker_storage_*` metrics (see [Monitoring](monitoring.html)). `broker_storage_reads_waiting{lane="historical"}` above zero means replays are queuing; that is the lane doing its job. The same number on the tail lane means live deliveries wait: raise `--io-tail-reads`.

For example, on a 12-thread laptop publishing 1 KiB events with confirms, 64 consumers replaying 550k events cut publishing from 82k to 5k events/s, with p99 at 250 ms, before the lanes. With the lanes and their defaults (3 historical reads on that machine) it stays at about 47k events/s with p99 at 37 ms; with `--io-historical-reads 1`, at 66k events/s. Replays pay for it: together they deliver about 1.2k events/s instead of 4.5k (see `bench/replay_storm.py`).

## Mixing backends

In single-node mode, each exchange can choose its own backend:

```python
ch.exchange_declare("audit", "direct", durable=True, arguments={"x-storage-backend": "postgres"})
```

`postgres` per exchange needs `--postgres-url`.

## Disk full

When disk usage passes `--disk-circuit-breaker-pct` (85%), publishes are refused until there is room again. Better a clear error than a corrupted log ;)
