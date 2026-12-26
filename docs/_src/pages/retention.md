# Retention

Logs grow forever unless you tell them not to. Retention deletes old events, by time or by size.

```python
ch.exchange_declare("metrics", "direct", durable=True, arguments={
    "x-retention-ms": 7 * 24 * 3600 * 1000,      # keep a week
    "x-retention-bytes": 50 * 1024 ** 3,          # and at most ~50 GB
})
```

You can also change it at runtime:

```bash
curl -X PATCH localhost:8080/admin/exchanges/metrics/config \
     -H 'content-type: application/json' -d '{"x-retention-ms": 86400000}'
```

## Safe by default

| Argument | Effect |
|---|---|
| `x-retention-ms` | Delete events written longer ago than this |
| `x-retention-bytes` | Keep the log below this size; the newest segment (or event) always stays |
| `x-retention-force` | `false` (default): never delete what some queue still needs. `true`: delete anyway, like Kafka, and queues drop the pointers |

With the default, an event that is still pending, in flight, waiting behind a quarantine, sitting in a DLQ or not read yet by a [replay](queues.html) is never deleted. A slow consumer holds the log back instead of losing data. With `x-retention-force: true` the limit wins: a consumer can still ack an event deleted while it had it, but if the event comes back to the queue (nack, reject, timeout, lost connection) it is dropped, not redelivered or sent to the DLQ.

## Details that matter

- Retention runs every `--retention-interval-ms` (30 s) on the leader. When nothing new is published, every event expires, the newest one too, and the log ends up empty. Offsets still go on from where they were.
- On `fs_log` it deletes whole segments (including their copy on S3); on `embedded_kv` and PostgreSQL, events. `x-retention-ms` also closes the segment being written once its first event expires, and deletes it when its last one does. So an event can stay for up to twice `x-retention-ms`, plus a few passes: if you must delete data by a deadline, set half of it. `x-retention-bytes` always keeps the newest segment.
- `x-retention-bytes` counts what is stored: on `fs_log` the segment files, compressed or not; on `embedded_kv` and PostgreSQL the events, without the indexes and the free space of the database. These two add up the whole log once after a boot or a change of leader, then only what is new.
- Versions of deleted events stay known: the version control never reuses a version, and a retry of a deleted event is still not a new event.
- On `fs_log` the aggregate index forgets the deleted events too: only each aggregate's current version stays, so the index (and the share of its page cache it fills) follows the retained log, not every event ever written. Each pass only touches the aggregates of the segments it deletes. A data directory from a broker that did not prune it is cleaned up once at the next boot (and compacted when that freed a lot).
- In Raft modes the cut is replicated: every replica deletes the same range.
- Reading below the start of the log skips to it. Deleted on purpose is not data loss.
- The web console shows where each log starts.

!!! note
    Retention is by time or size. Per-aggregate retention ("keep the last N events of each aggregate") and key compaction are not there yet.

Next: [streams and consumer groups](streams.html).
