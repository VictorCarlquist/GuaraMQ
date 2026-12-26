# Admin HTTP API

Everything the [web console](console.html) does goes through this API, on the admin port (8080). With `--users-file` it needs HTTP Basic login: `monitoring` users can call `GET`, `administrator` users can call everything (see [Security](security.html)). Requests and answers are JSON.

```bash
curl -u admin:secret localhost:8080/admin/overview
```

## Health and metrics

| Route | What |
|---|---|
| `GET /health` | `ok` (no login) |
| `GET /metrics` | Prometheus ([Monitoring](monitoring.html)) |
| `GET /keda/queues/{queue}` | Queue metrics for KEDA (`active_aggregates`, `in_flight`, ...) |
| `GET /api/queues/{vhost}/{queue}` | RabbitMQ API subset for KEDA's `rabbitmq` scaler |

## Topology and stats

| Route | What |
|---|---|
| `GET /admin/overview` | Exchanges, queues and their metrics |
| `GET /admin/topology` | Exchanges, queues and bindings |
| `GET /admin/queues` | Metrics of every queue |
| `GET /admin/stats/overview`, `/admin/stats/latest` | Time series and latest rates (last 10 minutes) |
| `GET /admin/stats/queues/{q}`, `/admin/stats/exchanges/{x}` | Time series of one queue or exchange |

## Exchanges and events

| Route | What |
|---|---|
| `GET /admin/exchanges/{x}/events` | Browse the log: `from`, `before`, `at_ms`, `aggregate`, `q` (text search), `partition`, `limit`, `stale` |
| `GET /admin/exchanges/{x}/events/{offset}` | One event with headers and payload |
| `GET /admin/exchanges/{x}/aggregates/{id}` | Rebuild an aggregate: latest snapshot plus the events after it (`from_version`, `limit`) |
| `PUT /admin/exchanges/{x}/aggregates/{id}/snapshot` | `{"version": n, "content_type": "...", "payload": ...}` |
| `PATCH /admin/exchanges/{x}/config` | Change codec, segment size or retention at runtime |
| `GET /admin/exchanges/{x}/storage` | Log integrity: state and lost ranges |
| `POST /admin/exchanges/{x}/storage/accept-loss` | Acknowledge lost ranges ([Log integrity](integrity.html)) |

### Reads in a cluster

Reading events or an aggregate shows every event that was confirmed before the request, whichever node answers. For that, the leader checks with a majority of the nodes that it still leads, so a read costs a round trip between nodes, and answers `503` while there is no majority. With `--raft-replicas`, ask a node that has the exchange's group: the others answer `503` for `events`.

`stale=true` on the two `events` routes skips the check and answers with what the node has, which may be behind. The console uses it, so it keeps working without a majority.

### Aggregate snapshots

A snapshot is the state of an aggregate at a version, computed by your application. The broker only stores it, so reads can start from it instead of from the first event.

Save one:

```bash
curl -X PUT localhost:8080/admin/exchanges/accounts/aggregates/acc-7/snapshot \
  -H 'Content-Type: application/json' \
  -d '{"version": 120, "payload": {"balance": 4200, "status": "active"}}'
```

```json
{"exchange": "accounts", "aggregate_id": "acc-7", "version": 120}
```

- `version` (required): the version of the last event the snapshot includes. It must be between 1 and the aggregate's current version; otherwise the answer is `400`. An unknown exchange is `404`.
- `payload` (required):
    - any JSON value (object, array, number...) is stored as JSON, and `content_type` defaults to `application/json`;
    - a JSON string is stored as its UTF-8 bytes, with the `content_type` you give (for example `text/plain`, or XML). Binary is not decoded: send base64 in a string if you need it, and decode it yourself.
- `content_type` (optional): see above.
- A new snapshot replaces the previous one of the aggregate.

Read the aggregate:

```bash
curl localhost:8080/admin/exchanges/accounts/aggregates/acc-7
```

```json
{
  "exchange": "accounts",
  "aggregate_id": "acc-7",
  "snapshot": {"version": 120, "content_type": "application/json",
               "payload": {"balance": 4200, "status": "active"}},
  "events": [
    {"global_offset": 9812, "version": 121, "routing_key": "account.debited",
     "timestamp_ms": 1764720000000, "message_id": "m-121",
     "content_type": "application/json", "payload": {"amount": 200}}
  ]
}
```

- Without `from_version`, the answer has the latest snapshot (or `null`) and the events after it.
- With `from_version`, the snapshot is skipped (`null`) and events start at that version, so `from_version=1` rebuilds from the beginning.
- `limit`: events per call, 1000 by default, 100000 at most. Ask again with `from_version` = last version + 1 to read the rest.
- In a Raft or Multi-Raft cluster any node answers: the read and the snapshot go to the leader (in Multi-Raft, of the exchange's group).
- An exchange that does not exist answers 404. An aggregate without events answers 200 with an empty list.
- Payloads are shown as JSON when the content type is JSON, as a string when they are UTF-8 text, and as `{"hex": "..."}` otherwise.

## Queues

| Route | What |
|---|---|
| `GET /admin/queues/{q}/inspect` | Snapshot: sub-queues, in-flight deliveries, consumers, DLQ (nothing is consumed) |
| `GET /admin/queues/{q}/pending` | Pending events in delivery order (`aggregate`, `skip`, `limit`) |
| `POST /admin/queues/{q}/purge` | Drop pending events |
| `POST /admin/queues/{q}/redrive` | Redrive the DLQ; optional `{"aggregate_id": "..."}` |

## Consumer groups

| Route | What |
|---|---|
| `GET /admin/consumer-groups` | Groups, members, partition owners, positions and lag |
| `PUT /admin/consumer-groups/{g}/offsets` | `{"exchange": "...", "partition": n?, "offset": "first" \| "last" \| "next" \| N \| {"timestamp_ms": T}}` |
| `DELETE /admin/consumer-groups/{g}?exchange=X` | Forget a group without members |

## Backups

| Route | What |
|---|---|
| `POST /admin/backup` | Incremental backup into `--backup-dir/<name>` (body `{"name": "..."}`, default `default`) |
| `GET /admin/backups` | Backups and their contents |

## Cluster

| Route | What |
|---|---|
| `GET /admin/cluster` | Mode (`single-node`, `postgres` or `raft`), serving node, leader and epoch (the Raft term); in Multi-Raft, every group with leader, term, indexes and replicas |
| `GET /admin/cluster/members` | Raft membership: leader, voters, learners, operations in progress |
| `POST /admin/cluster/members` | Add a node: `{"node_id", "raft", "amqp", "admin", "grpc"}` (answers 202) |
| `DELETE /admin/cluster/members/{id}` | Remove a node (refused without a live majority) |
| `POST /admin/cluster/members/{id}/resync` | Resync a node's replica |
| `GET`, `POST /admin/groups/{g}/members`, `DELETE`, `POST .../{id}/resync` | The same per group, in Multi-Raft |
| `GET /admin/placement/{name}` | Multi-Raft: hash tag, group and leader of a name |
| `POST /admin/groups/{g}/transfer-leader/{node}` | Multi-Raft: move a group's leader |
