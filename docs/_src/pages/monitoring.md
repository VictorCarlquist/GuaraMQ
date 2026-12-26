# Monitoring and autoscaling

GuaraMQ exposes Prometheus metrics for operational visibility, native KEDA scalers aligned with aggregate-level concurrency, and an unauthenticated health endpoint for orchestrator probes.

## Prometheus

Configure Prometheus to scrape `http://<broker>:8080/metrics`. The table below covers the core metrics to put on your dashboards, spanning queue backlog, storage I/O, caching, resource circuit breakers, and Raft consensus:

| Metric | What it measures |
|---|---|
| `broker_queue_messages_ready` | Events waiting to be delivered to consumers |
| `broker_queue_paged_out` | Ready events kept on disk in the log because they exceed `--queue-resident-limit` (see [Memory](queues.html#memory)) |
| `broker_queue_in_flight` | Events delivered to consumers and awaiting acknowledgment |
| `broker_queue_active_aggregates` | Aggregates that currently have pending or in-flight work |
| `broker_queue_consumers` | Active consumers attached to each queue |
| `broker_queue_max_aggregate_depth` | Depth of the deepest per-aggregate sub-queue (useful for spotting hot keys) |
| `broker_queue_quarantined_aggregates` | Aggregates paused behind a dead-lettered event |
| `broker_queue_draining_aggregates` | Aggregates currently being redriven from the DLQ |
| `broker_queue_dlq_pointers` | Events currently tracked in the dead-letter queue |
| `broker_queue_dead_lettered_total` | Cumulative count of dead-lettered events since broker startup |
| `broker_exchange_lost_ranges` | Missing log ranges detected on an exchange (see [Log integrity](integrity.html)) |
| `broker_exchange_writes_blocked` | Exchanges refusing new writes until an operator acknowledges data loss |
| `broker_disk_usage_pct`, `broker_disk_circuit_breaker_tripped` | Current disk utilization percentage and whether the disk safety circuit breaker is tripped |
| `broker_tiering_cache_bytes`, `broker_tiering_cache_segments`, `broker_tiering_cache_capacity_bytes` | Tiered segments downloaded from S3 and cached locally for reads, alongside the `--tiering-cache-bytes` budget (see [Reading tiered history](storage.html#reading-tiered-history)) |
| `broker_tiering_downloads_total`, `broker_tiering_range_reads_total`, `broker_tiering_downloaded_bytes_total`, `broker_tiering_cache_hits_total` | Tiered history read activity: full segment downloads, byte-range requests, bytes fetched from S3, and reads served directly from the local cache |
| `broker_storage_reads_in_flight{lane}`, `broker_storage_reads_waiting{lane}`, `broker_storage_reads_waited_total{lane}`, `broker_storage_read_permits{lane}` | Storage reads currently executing, reads queued for a permit, reads that have had to wait since startup, and total permits configured for each lane (`lane` is `tail` or `historical`; see [Writes, live reads and history](storage.html#writes-live-reads-and-history)) |
| `broker_storage_read_wait_seconds{lane}`, `broker_storage_reads_total{lane}` | Histogram of time storage reads spent waiting for a permit, and total reads completed since startup |
| `broker_batch_cache_bytes`, `broker_batch_cache_batches`, `broker_batch_cache_capacity_bytes`, `broker_batch_cache_hits_total`, `broker_batch_cache_misses_total` | Log batches held in memory to speed up deliveries, cache capacity, and hit/miss counts (see [Batches in memory](storage.html#batches-in-memory)) |
| `broker_storage_writes_in_flight`, `broker_storage_write_threads`, `broker_storage_writes_total`, `broker_storage_write_queue_seconds` | Writes running on dedicated storage writer threads, thread count, cumulative writes since startup, and a histogram of time spent waiting for an available writer thread |
| `broker_memory_anon_rss_bytes`, `broker_memory_high_watermark_bytes`, `broker_memory_circuit_breaker_tripped` | Anonymous RSS memory usage, configured high watermark, and memory circuit breaker state (see [Memory](queues.html#memory)) |
| `broker_leader_epoch` | Current leadership epoch |
| `broker_raft_group_leader`, `broker_raft_group_term`, `broker_raft_groups_led` | Per-group leadership status, Raft term, and number of Raft groups led by this node |
| `broker_raft_wal_fsyncs_total`, `broker_raft_wal_appends_total`, `broker_raft_wal_records_total`, `broker_raft_wal_bytes_total`, `broker_raft_wal_segments_deleted_total` | Shared Raft WAL activity across all groups: `fsync` calls (one per batch round), Raft appends, records and bytes written, and deleted segments. Fewer fsyncs than appends indicates that groups are effectively batching their fsyncs together |
| `broker_raft_append_streams_total{mode}` | Active replication streams to followers: `pipelined` for current peers, or `sequential` when replicating to peers on an older version |
| `broker_router_forwarded_total`, `broker_router_resubscribed_total` | Multi-Raft request forwarding and consumer resubscription counters |

### Recommended alerts

Set up alerts on the following conditions, as each signals either blocked work or refused writes:

- `broker_queue_quarantined_aggregates > 0`: at least one aggregate is halted behind a dead letter and waiting for intervention.
- `broker_exchange_writes_blocked > 0`: an exchange is rejecting writes until an operator inspects and accepts the missing log range.
- `broker_disk_circuit_breaker_tripped == 1` or `broker_memory_circuit_breaker_tripped == 1`: while either breaker is tripped, the broker rejects incoming publishes to protect storage or memory.

## KEDA

Scale consumer deployments on **active aggregates**, not on raw message counts. Because GuaraMQ preserves per-aggregate ordering by delivering each aggregate to only one consumer at a time, 10,000 queued events for a single aggregate can only be processed by one consumer—spinning up 50 replicas would leave 49 idle. Scaling on `active_aggregates` matches replica count to actual available parallelism.

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: billing-consumer
spec:
  scaleTargetRef:
    name: billing-worker
  minReplicaCount: 0
  maxReplicaCount: 20
  triggers:
    - type: metrics-api
      metadata:
        url: "http://guaramq:8080/keda/queues/billing"
        valueLocation: "active_aggregates"
        targetValue: "5"            # match the consumers' prefetch_count
        activationTargetValue: "1"
```

GuaraMQ supports three KEDA integration options:

- **HTTP Metrics API** (shown above): polls `http://guaramq:8080/keda/queues/<queue>` and reads `active_aggregates`. Set `targetValue` to match your consumers' `prefetch_count` and `activationTargetValue: "1"` to wake up from zero as soon as an aggregate has work.
- **gRPC External Push Scaler**: for instant scale-from-zero without waiting on a polling interval, connect to the gRPC scaler on port `9090` (`type: external-push`, `scalerAddress: guaramq:9090`, `queue: billing`).
- **RabbitMQ scaler compatibility**: KEDA's built-in `rabbitmq` scaler also works out of the box. GuaraMQ implements the subset of the RabbitMQ management API it queries (`/api/queues/{vhost}/{name}`), reporting active aggregates in the `messages_ready` field.

All three scalers work in every deployment mode. In a Raft or Multi-Raft cluster, you can point KEDA at any broker node: the request is answered by the leader of the queue's Raft group. While a group has no leader (for example, during an election), the scalers return an error (`UNAVAILABLE` or HTTP `503`) rather than `0`, ensuring KEDA preserves the current replica count instead of scaling consumers down prematurely.

## Health

`GET /health` returns `ok` and requires no authentication. Point Kubernetes liveness probes and load balancer health checks at this endpoint.
