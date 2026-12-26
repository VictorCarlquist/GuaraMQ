# Retention

Because GuaraMQ exchanges are append-only logs, they grow indefinitely unless you configure a retention policy. Retention automatically deletes old events once they exceed a time limit, a size limit, or both.

```python
ch.exchange_declare("metrics", "direct", durable=True, arguments={
    "x-retention-ms": 7 * 24 * 3600 * 1000,      # keep 7 days of events
    "x-retention-bytes": 50 * 1024 ** 3,          # and at most ~50 GB
})
```

You can also update an exchange's retention settings at runtime via the admin API:

```bash
curl -X PATCH localhost:8080/admin/exchanges/metrics/config \
     -H 'content-type: application/json' -d '{"x-retention-ms": 86400000}'
```

## Safe by default

| Argument | Effect |
|---|---|
| `x-retention-ms` | Deletes events written longer ago than this duration (in milliseconds) |
| `x-retention-bytes` | Keeps the log below this byte limit; the newest segment (or event) always stays |
| `x-retention-force` | `false` (default): never deletes an event that any queue still needs. `true`: enforces the limit regardless, like Kafka, and affected queues drop their pointers to the deleted events |

With the default (`x-retention-force: false`), GuaraMQ never deletes an event that is still pending in a queue, currently in flight, waiting behind a quarantined message, sitting in a DLQ, or not yet read by a [replay](queues.html). A slow or stalled consumer holds back log cleanup rather than silently losing data. When you set `x-retention-force: true`, storage bounds take priority and the retention limit wins: a consumer can still ack an event that was deleted while it held it, but if the event comes back to the queue (nack, reject, timeout, or lost connection), it is dropped rather than redelivered or sent to the DLQ.

## Details that matter

- **Schedule and continuity:** Retention runs every `--retention-interval-ms` (30 s by default) on the leader. When nothing new is published, every event eventually expires, including the newest one, and the log ends up empty. Offsets still continue from where they were.
- **Storage granularity:** On `fs_log`, retention deletes whole segments (including their copies on S3); on `embedded_kv` and PostgreSQL, it deletes individual events.
- **Time limit on `fs_log`:** `x-retention-ms` also closes the segment being written once its first event expires, and deletes it when its last one does. An event can therefore stay for up to twice `x-retention-ms`, plus a few passes: if you must delete data by a deadline, set half of it.
- **What the size limit counts:** `x-retention-bytes` counts what is stored: on `fs_log`, the segment files, compressed or not; on `embedded_kv` and PostgreSQL, the events, without the indexes and the free space of the database. These two add up the whole log once after a boot or a change of leader, then only what is new.
- **Version history stays intact:** Even after events are deleted, their versions remain known—version control never reuses a version number, and retrying an already-deleted event will not create a new event.
- **Aggregate index pruning (`fs_log`):** On `fs_log`, the aggregate index also drops entries for deleted events, keeping only each aggregate's current version. That keeps the index size (and the portion of the OS page cache it occupies) proportional to the retained log rather than every event ever written. Each pass only touches the aggregates present in the segments being deleted. If you start up with a data directory from an older broker that did not prune the index, GuaraMQ cleans it up once on the next boot (and compacts it when a large amount of space is freed).
- **Cluster consistency:** In Raft modes, the retention cutoff is replicated so every replica deletes the exact same range.
- **Reading past the start:** Attempting to read below the current start of the log automatically skips forward to the first retained event. Intentional retention cleanup is not treated as data loss.
- **Visibility:** The web console shows the current starting offset of each log.

!!! note
    Retention currently operates by time or size. Per-aggregate retention ("keep the last N events of each aggregate") and key compaction are not supported yet.

Next: [streams and consumer groups](streams.html).
