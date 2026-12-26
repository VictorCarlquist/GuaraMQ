# Admin HTTP API

Everything the [web console](console.html) does goes through this HTTP API on the admin port (`8080`). All requests and responses use JSON.

When `--users-file` is configured, endpoints require HTTP Basic authentication: users with the `monitoring` role can call `GET` endpoints, while `administrator` users have full access (see [Security](security.html)).

```bash
curl -u admin:secret localhost:8080/admin/overview
```

## Health and metrics

| Route | Description |
|---|---|
| `GET /health` | Returns `ok` (no authentication required). |
| `GET /metrics` | Prometheus metrics ([Monitoring](monitoring.html)). |
| `GET /keda/queues/{queue}` | Queue metrics for KEDA (`active_aggregates`, `in_flight`, and more). |
| `GET /api/queues/{vhost}/{queue}` | Subset of the RabbitMQ HTTP API compatible with KEDA's `rabbitmq` scaler. |

## Topology and stats

| Route | Description |
|---|---|
| `GET /admin/overview` | Exchanges, queues, and their key metrics. |
| `GET /admin/topology` | Exchanges, queues, and bindings. |
| `GET /admin/queues` | Metrics for every queue. |
| `GET /admin/stats/overview`, `/admin/stats/latest` | Time series and latest rates over the last 10 minutes. |
| `GET /admin/stats/queues/{q}`, `/admin/stats/exchanges/{x}` | Time series for a single queue or exchange. |

## Exchanges and events

| Route | Description |
|---|---|
| `GET /admin/exchanges/{x}/events` | Browse the exchange log. Query parameters: `from`, `before`, `at_ms`, `aggregate`, `q` (text search), `partition`, `limit`, `stale`. |
| `GET /admin/exchanges/{x}/events/{offset}` | Fetch a single event with its headers and payload. |
| `GET /admin/exchanges/{x}/aggregates/{id}` | Rebuild an aggregate: returns the latest snapshot followed by subsequent events (`from_version`, `limit`). |
| `PUT /admin/exchanges/{x}/aggregates/{id}/snapshot` | Store a snapshot: `{"version": n, "content_type": "...", "payload": ...}`. |
| `PATCH /admin/exchanges/{x}/config` | Update compression codec, segment size, or retention settings at runtime. |
| `GET /admin/exchanges/{x}/storage` | Inspect log integrity state and any lost offset ranges. |
| `POST /admin/exchanges/{x}/storage/accept-loss` | Acknowledge lost offset ranges ([Log integrity](integrity.html)). |

### Reads in a cluster

Reading events or an aggregate shows every event that was confirmed before the request, whichever node answers. For that, the leader checks with a majority of the nodes that it still leads, so a read costs a round trip between nodes, and answers `503` while there is no majority. With `--raft-replicas`, ask a node that has the exchange's group: the others answer `503` for `events`.

`stale=true` on the two `events` routes skips the check and answers with what the node has, which may be behind. The console uses it, so it keeps working without a majority.

### Aggregate snapshots

A snapshot captures an aggregate's computed state at a specific version. GuaraMQ stores snapshots as opaque checkpoints so future reads can resume from the snapshot instead of replaying every event from version 1.

Save a snapshot:

```bash
curl -X PUT localhost:8080/admin/exchanges/accounts/aggregates/acc-7/snapshot \
  -H 'Content-Type: application/json' \
  -d '{"version": 120, "payload": {"balance": 4200, "status": "active"}}'
```

```json
{"exchange": "accounts", "aggregate_id": "acc-7", "version": 120}
```

- `version` (required): the version of the last event included in the snapshot. It must be between `1` and the aggregate's current version; otherwise the broker returns `400`. An unknown exchange returns `404`.
- `payload` (required):
    - any non-string JSON value (object, array, number, etc.) is stored as JSON, with `content_type` defaulting to `application/json`;
    - a JSON string is stored as its raw UTF-8 bytes using the `content_type` you specify (for example `text/plain` or XML). Binary payloads are not decoded automatically: encode binary data as base64 inside a string and decode it in your application.
- `content_type` (optional): payload media type (see rules above).
- Saving a new snapshot replaces the previous snapshot for that aggregate.

Read an aggregate:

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

- Without `from_version`, the response includes the latest snapshot (or `null` if none exists) followed by all events recorded after it.
- With `from_version`, the snapshot is skipped (`null`) and events start at that version — passing `from_version=1` replays the aggregate from the very beginning.
- `limit`: maximum number of events returned per call (`1000` by default, up to `100000`). To paginate further, request again with `from_version` set to the last returned version + 1.
- In a Raft or Multi-Raft cluster, any node can answer: the read and the snapshot go to the leader (in Multi-Raft, the leader of the exchange's group).
- An exchange that does not exist returns `404`. An aggregate without events returns `200` with an empty list.
- Payloads are returned as JSON when the content type is JSON, as a string when they are valid UTF-8 text, and as `{"hex": "..."}` otherwise.

## Queues

| Route | Description |
|---|---|
| `GET /admin/queues/{q}/inspect` | Non-destructive queue snapshot: sub-queues, in-flight deliveries, consumers, and DLQ (nothing is consumed). |
| `GET /admin/queues/{q}/pending` | Pending events in delivery order (`aggregate`, `skip`, `limit`). |
| `POST /admin/queues/{q}/purge` | Discard all pending events in the queue. |
| `POST /admin/queues/{q}/redrive` | Redrive DLQ events back to the queue; optional body `{"aggregate_id": "..."}` targets a single aggregate. |

## Consumer groups

| Route | Description |
|---|---|
| `GET /admin/consumer-groups` | Consumer groups, active members, partition ownership, committed offsets, and lag. |
| `PUT /admin/consumer-groups/{g}/offsets` | Reposition group offsets: `{"exchange": "...", "partition": n?, "offset": "first" \| "last" \| "next" \| N \| {"timestamp_ms": T}}`. |
| `DELETE /admin/consumer-groups/{g}?exchange=X` | Delete a consumer group that has no active members. |

## Backups

| Route | Description |
|---|---|
| `POST /admin/backup` | Trigger an incremental backup into `--backup-dir/<name>` (optional body `{"name": "..."}`, defaults to `default`). |
| `GET /admin/backups` | List existing backups and their contents. |

## Cluster

| Route | Description |
|---|---|
| `GET /admin/cluster` | Cluster mode (`single-node`, `postgres`, or `raft`), serving node, leader, and epoch (Raft term); in Multi-Raft, each group's leader, term, indexes, and replicas. |
| `GET /admin/cluster/members` | Raft membership: leader, voters, learners, and operations in progress. |
| `POST /admin/cluster/members` | Add a node: `{"node_id", "raft", "amqp", "admin", "grpc"}` (returns `202`). |
| `DELETE /admin/cluster/members/{id}` | Remove a node (refused unless a live majority remains). |
| `POST /admin/cluster/members/{id}/resync` | Resync a node's replica. |
| `GET`, `POST /admin/groups/{g}/members`, `DELETE`, `POST .../{id}/resync` | Per-group equivalents in Multi-Raft mode. |
| `GET /admin/placement/{name}` | Multi-Raft: inspect the hash tag, assigned group, and leader for a name. |
| `POST /admin/groups/{g}/transfer-leader/{node}` | Multi-Raft: transfer a group's leadership to another node. |
