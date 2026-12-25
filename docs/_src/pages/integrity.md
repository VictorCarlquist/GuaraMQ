# Log integrity

Disks fail, files get deleted by mistake, an S3 bucket loses an object. GuaraMQ does not pretend it did not happen, and it does not refuse to start either: it tells you what is missing and keeps serving what it can.

## Segment summaries

Every closed segment of `fs_log` gets a small summary file, `{base}.sum`: offsets, number of events, time range and, per aggregate, the first and last version. Summaries live on local disk and on S3 next to their segment. Boot and index rebuilds read only the summaries, so a huge log on S3 is never downloaded just to start.

## What happens when something is missing

| At boot | Behavior |
|---|---|
| Summary missing or corrupt | Regenerated in the background (from S3 or from the segment) |
| Local copy of an S3 segment lost | Recreated from the S3 object |
| Segment lost, summary present | `degraded`: versions are preserved by the summary, writes continue; reads in the hole answer `DATA_LOSS` |
| Object missing from the bucket | Found when the segment is read: `degraded`, with `object_missing` in the report; its events are skipped, the rest is delivered |
| Segment and summary lost | `degraded` if the aggregate index covers the hole; otherwise `writes_blocked` until an operator decides |

`writes_blocked` exists because without the versions of the missing events, the broker cannot guarantee it will not reuse a version. It stops instead of guessing.

## Checking and deciding

```bash
curl localhost:8080/admin/exchanges/orders/storage
curl -X POST localhost:8080/admin/exchanges/orders/storage/accept-loss
```

The first shows the state and the lost ranges. The second is the operator saying "I know, move on": reads skip the range and writes are unblocked. The state is saved in `lost_ranges.json` and survives restarts. Queues positioned in a hole skip the missing events with an error in the log, so they do not block boot or the rest of the delivery.

## In a cluster

A replica with a hole does not need any of this: it asks to be removed, wipes its copy and comes back with a fresh snapshot from the others (see [Membership and resync](membership.html)). An object missing from S3 does not start this: with a wrong bucket in the configuration, every replica would wipe itself.

Metrics: `broker_exchange_lost_ranges`, `broker_exchange_writes_blocked`, `broker_exchange_summaries_pending`.
