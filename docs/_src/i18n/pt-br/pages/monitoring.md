<!-- source: 014b3b20fc2d -->
# Monitoramento e autoscaling {#monitoring-and-autoscaling}

## Prometheus {#prometheus}

Colete `http://<broker>:8080/metrics`. As que merecem um dashboard:

| Métrica | O quê |
|---|---|
| `broker_queue_messages_ready` | Eventos esperando para ser entregues |
| `broker_queue_paged_out` | A parte deles que ficou no log além de `--queue-resident-limit` (veja [Memória](queues.html#memory)) |
| `broker_queue_in_flight` | Eventos entregues e ainda sem ack |
| `broker_queue_active_aggregates` | Agregados com trabalho pendente ou em voo |
| `broker_queue_consumers` | Consumidores por fila |
| `broker_queue_max_aggregate_depth` | A subfila mais profunda (detector de chave quente) |
| `broker_queue_quarantined_aggregates` | Agregados parados por uma dead letter |
| `broker_queue_draining_aggregates` | Agregados passando por redrive |
| `broker_queue_dlq_pointers` | Eventos na DLQ |
| `broker_queue_dead_lettered_total` | Dead letters desde o início |
| `broker_exchange_lost_ranges` | Intervalos do log faltando (veja [Integridade do log](integrity.html)) |
| `broker_exchange_writes_blocked` | Exchanges recusando escritas até um operador decidir |
| `broker_disk_usage_pct`, `broker_disk_circuit_breaker_tripped` | Disco |
| `broker_tiering_cache_bytes`, `broker_tiering_cache_segments`, `broker_tiering_cache_capacity_bytes` | Segmentos do S3 baixados e guardados para leituras, e `--tiering-cache-bytes` (veja [Lendo o histórico no S3](storage.html#reading-tiered-history)) |
| `broker_tiering_downloads_total`, `broker_tiering_range_reads_total`, `broker_tiering_downloaded_bytes_total`, `broker_tiering_cache_hits_total` | Leituras do histórico no S3: segmentos inteiros baixados, range requests, bytes vindos do S3 e leituras atendidas pelo cache |
| `broker_storage_reads_in_flight{lane}`, `broker_storage_reads_waiting{lane}`, `broker_storage_reads_waited_total{lane}`, `broker_storage_read_permits{lane}` | Leituras do armazenamento em andamento, esperando uma permissão e que precisaram esperar desde o início, e o limite da faixa; `lane` é `tail` (leituras recentes) ou `historical` (histórico) |
| `broker_storage_read_wait_seconds{lane}`, `broker_storage_reads_total{lane}` | Histograma do tempo que as leituras esperaram por uma permissão, e leituras desde o início |
| `broker_batch_cache_bytes`, `broker_batch_cache_batches`, `broker_batch_cache_capacity_bytes`, `broker_batch_cache_hits_total`, `broker_batch_cache_misses_total` | Lotes do log mantidos em memória para as entregas, e quantas leituras encontraram o seu lote ali |
| `broker_storage_writes_in_flight`, `broker_storage_write_threads`, `broker_storage_writes_total`, `broker_storage_write_queue_seconds` | Escritas em andamento nas threads dedicadas, quantas threads são, escritas desde o início e um histograma do tempo que uma escrita esperou por uma thread |
| `broker_memory_anon_rss_bytes`, `broker_memory_high_watermark_bytes`, `broker_memory_circuit_breaker_tripped` | Memória (veja [Memória](queues.html#memory)) |
| `broker_leader_epoch` | Época de liderança atual |
| `broker_raft_group_leader`, `broker_raft_group_term`, `broker_raft_groups_led` | Grupos Raft |
| `broker_raft_wal_fsyncs_total`, `broker_raft_wal_appends_total`, `broker_raft_wal_records_total`, `broker_raft_wal_bytes_total`, `broker_raft_wal_segments_deleted_total` | Log do Raft compartilhado: fsyncs (um por rodada, para todos os grupos), appends do Raft de todos os grupos, registros e bytes gravados, segmentos apagados. Menos fsyncs que appends significa que os grupos dividem os fsyncs |
| `broker_raft_append_streams_total{mode}` | Streams de replicação para os seguidores: `pipelined`, ou `sequential` para peers numa versão anterior |
| `broker_router_forwarded_total`, `broker_router_resubscribed_total` | Roteamento do Multi-Raft |

Crie alertas para `broker_queue_quarantined_aggregates > 0` e `broker_exchange_writes_blocked > 0`: os dois significam que alguém está esperando. Crie alertas também para `broker_disk_circuit_breaker_tripped` e `broker_memory_circuit_breaker_tripped`: enquanto qualquer um deles for 1, as publicações são recusadas.

## KEDA {#keda}

Escale os consumidores pelos **agregados ativos**, não pela contagem de mensagens. Um agregado é processado por um consumidor de cada vez, então 10.000 eventos de um agregado precisam de um consumidor, não de 50.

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

Para escalar a partir de zero na hora, use o gRPC External Scaler na porta 9090 (`type: external-push`, `scalerAddress: guaramq:9090`, `queue: billing`). O scaler `rabbitmq` do KEDA também funciona: o GuaraMQ responde o subconjunto da API de gerenciamento do RabbitMQ que ele usa (`/api/queues/{vhost}/{name}`), com `messages_ready` informando os agregados ativos.

Os três funcionam em todos os modos. Num cluster Raft ou Multi-Raft, aponte o KEDA para qualquer nó: a resposta vem do líder do grupo da fila. Enquanto um grupo está sem líder, os scalers respondem com erro (`UNAVAILABLE` ou 503), nunca com 0, então o KEDA mantém o número atual de réplicas.

## Saúde {#health}

`GET /health` responde `ok` e não pede login. Use-o nas liveness probes.
