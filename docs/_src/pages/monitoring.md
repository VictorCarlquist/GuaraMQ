# Monitoring and autoscaling

## Prometheus

Scrape `http://<broker>:8080/metrics`. The ones worth a dashboard:

| Metric | What |
|---|---|
| `broker_queue_messages_ready` | Events waiting to be delivered |
| `broker_queue_paged_out` | Part of them left in the log past `--queue-resident-limit` (see [Memory](queues.html#memory)) |
| `broker_queue_in_flight` | Events delivered and not acked yet |
| `broker_queue_active_aggregates` | Aggregates with pending or in-flight work |
| `broker_queue_consumers` | Consumers per queue |
| `broker_queue_max_aggregate_depth` | Deepest sub-queue (hot key detector) |
| `broker_queue_quarantined_aggregates` | Aggregates stopped by a dead letter |
| `broker_queue_draining_aggregates` | Aggregates being redriven |
| `broker_queue_dlq_pointers` | Events in the DLQ |
| `broker_queue_dead_lettered_total` | Dead letters since start |
| `broker_exchange_lost_ranges` | Missing log ranges (see [Log integrity](integrity.html)) |
| `broker_exchange_writes_blocked` | Exchanges refusing writes until an operator decides |
| `broker_disk_usage_pct`, `broker_disk_circuit_breaker_tripped` | Disk |
| `broker_tiering_cache_bytes`, `broker_tiering_cache_segments`, `broker_tiering_cache_capacity_bytes` | Tiered segments downloaded and kept for reads, and `--tiering-cache-bytes` (see [Reading tiered history](storage.html#reading-tiered-history)) |
| `broker_tiering_downloads_total`, `broker_tiering_range_reads_total`, `broker_tiering_downloaded_bytes_total`, `broker_tiering_cache_hits_total` | Reads of tiered history: whole segments downloaded, range requests, bytes from S3, and reads served by the cache |
| `broker_storage_reads_in_flight{lane}`, `broker_storage_reads_waiting{lane}`, `broker_storage_reads_waited_total{lane}`, `broker_storage_read_permits{lane}` | Storage reads running, waiting for a permit, and that had to wait since the start, and the lane's budget; `lane` is `tail` or `historical` (see [Writes, live reads and history](storage.html#writes-live-reads-and-history)) |
| `broker_storage_read_wait_seconds{lane}`, `broker_storage_reads_total{lane}` | Histogram of the time reads waited for a permit, and reads since start |
| `broker_batch_cache_bytes`, `broker_batch_cache_batches`, `broker_batch_cache_capacity_bytes`, `broker_batch_cache_hits_total`, `broker_batch_cache_misses_total` | Log batches kept in memory for deliveries, and how often a read found its batch there (see [Batches in memory](storage.html#batches-in-memory)) |
| `broker_storage_writes_in_flight`, `broker_storage_write_threads`, `broker_storage_writes_total`, `broker_storage_write_queue_seconds` | Writes running on the dedicated threads, their number, writes since start, and a histogram of the time a write waited for a thread |
| `broker_memory_anon_rss_bytes`, `broker_memory_high_watermark_bytes`, `broker_memory_circuit_breaker_tripped` | Memory (see [Memory](queues.html#memory)) |
| `broker_leader_epoch` | Current leadership epoch |
| `broker_raft_group_leader`, `broker_raft_group_term`, `broker_raft_groups_led` | Raft groups |
| `broker_raft_wal_fsyncs_total`, `broker_raft_wal_appends_total`, `broker_raft_wal_records_total`, `broker_raft_wal_bytes_total`, `broker_raft_wal_segments_deleted_total` | Shared Raft log: fsyncs (one per round, for every group), Raft appends of all groups, records and bytes written, segments deleted. Fewer fsyncs than appends means the groups share their fsyncs |
| `broker_raft_append_streams_total{mode}` | Replication streams to followers: `pipelined`, or `sequential` for peers on an older version |
| `broker_router_forwarded_total`, `broker_router_resubscribed_total` | Multi-Raft routing |

Alert on `broker_queue_quarantined_aggregates > 0` and on `broker_exchange_writes_blocked > 0`: both mean someone is waiting. Alert on `broker_disk_circuit_breaker_tripped` and `broker_memory_circuit_breaker_tripped` too: while either is 1, publishes are refused.

## KEDA

Scale consumers on **active aggregates**, not on message counts. An aggregate is processed by one consumer at a time, so 10,000 events of one aggregate need one consumer, not 50.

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

For instant scale-from-zero, use the gRPC External Scaler on port 9090 (`type: external-push`, `scalerAddress: guaramq:9090`, `queue: billing`). KEDA's `rabbitmq` scaler also works: GuaraMQ answers the subset of the RabbitMQ management API it uses (`/api/queues/{vhost}/{name}`), with `messages_ready` reporting active aggregates.

All three work in every mode. In a Raft or Multi-Raft cluster, point KEDA at any node: the answer comes from the leader of the queue's group. While a group has no leader, the scalers answer an error (`UNAVAILABLE` or 503), never 0, so KEDA keeps the current replica count.

## Health

`GET /health` answers `ok` and needs no login. Use it for liveness probes.
