# Log integrity

Disks fail, files get deleted by mistake, and even S3 buckets can lose an object. Instead of silently ignoring missing data — or refusing to boot the entire broker — GuaraMQ pinpoints exactly what is missing, protects version integrity where needed, and keeps serving everything that remains intact.

## Segment summaries

Every closed segment in `fs_log` gets a compact summary file named `{base}.sum`. It records the offset range, event count, time span, and the first and last version of every aggregate contained in that segment.

Summaries live both on local disk and on S3 alongside their segments. Because startup and index rebuilds only need to read summaries, a broker with a large tiered history on S3 never has to download old segments just to boot.

## What happens when something is missing

When GuaraMQ starts up and detects missing or corrupted files, its behavior depends on which metadata is still intact:

| At boot | Behavior |
|---|---|
| Summary missing or corrupt | Regenerated in the background from S3 or from the local segment |
| Local copy of an S3 segment lost | Recreated automatically from the S3 object |
| Segment lost, summary present | `degraded`: aggregate versions remain protected by the summary and writes continue; reads inside the gap return `DATA_LOSS` |
| Segment and summary lost | `degraded` if the aggregate index covers the gap; otherwise `writes_blocked` until an operator decides |
| Object missing from the bucket | Detected when the segment is read: `degraded`, with `object_missing` in the report; its events are skipped and the rest is delivered |

The `writes_blocked` state exists to guarantee per-aggregate version monotonicity: without knowing the versions of the missing events, the broker cannot guarantee that a new publish won't reuse an earlier version. Rather than guessing, it pauses writes to that exchange until an operator intervenes.

## Checking and deciding

Use the admin API to inspect an exchange's storage integrity and, after reviewing the impact, explicitly acknowledge the lost range:

```bash
curl localhost:8080/admin/exchanges/orders/storage
curl -X POST localhost:8080/admin/exchanges/orders/storage/accept-loss
```

- `GET /admin/exchanges/orders/storage` reports the exchange's current state and lists any lost offset ranges.
- `POST /admin/exchanges/orders/storage/accept-loss` tells the broker that you acknowledge the gap and want to proceed: reads skip over the missing range and writes are unblocked.

This decision is persisted in `lost_ranges.json` and survives restarts. Any queue positioned inside a gap logs an error and skips past the missing events so it neither blocks startup nor stalls delivery for the rest of the log.

## In a cluster

In a Raft or Multi-Raft cluster, a replica with a gap in its log does not need manual intervention: it requests removal from the group, wipes its damaged local copy, and rejoins with a fresh snapshot from the healthy peers (see [Membership and resync](membership.html)). An object missing from S3 does not trigger this: with a wrong bucket in the configuration, every replica would wipe itself.

You can monitor storage integrity in Prometheus via `broker_exchange_lost_ranges`, `broker_exchange_writes_blocked`, and `broker_exchange_summaries_pending`.
