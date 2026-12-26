<!-- source: 9d63c153980c -->
# Monitoramento e autoscaling {#monitoring-and-autoscaling}

O GuaraMQ oferece métricas no formato Prometheus para visibilidade operacional, scalers nativos para KEDA alinhados ao paralelismo por agregado e um endpoint de saúde sem autenticação para probes de orquestradores.

## Prometheus {#prometheus}

Configure o Prometheus para coletar `http://<broker>:8080/metrics`. A tabela abaixo reúne as principais métricas para acompanhar nos seus dashboards, cobrindo filas, I/O de armazenamento, caches, circuit breakers de recursos e consenso Raft:

| Métrica | O que mede |
|---|---|
| `broker_queue_messages_ready` | Eventos aguardando entrega aos consumidores |
| `broker_queue_paged_out` | Eventos prontos que permaneceram em disco no log por ultrapassarem `--queue-resident-limit` (veja [Memória](queues.html#memory)) |
| `broker_queue_in_flight` | Eventos entregues aos consumidores e ainda aguardando confirmação (`ack`) |
| `broker_queue_active_aggregates` | Agregados que possuem trabalho pendente ou em processamento |
| `broker_queue_consumers` | Consumidores ativos conectados a cada fila |
| `broker_queue_max_aggregate_depth` | Profundidade da maior subfila de agregado (útil para detectar *hot keys*) |
| `broker_queue_quarantined_aggregates` | Agregados pausados por causa de um evento enviado à DLQ |
| `broker_queue_draining_aggregates` | Agregados atualmente em processo de *redrive* |
| `broker_queue_dlq_pointers` | Eventos atualmente referenciados na DLQ |
| `broker_queue_dead_lettered_total` | Total acumulado de eventos enviados à DLQ desde a inicialização do broker |
| `broker_exchange_lost_ranges` | Intervalos perdidos no log detectados em uma exchange (veja [Integridade do log](integrity.html)) |
| `broker_exchange_writes_blocked` | Exchanges recusando novas escritas até que um operador decida como proceder |
| `broker_disk_usage_pct`, `broker_disk_circuit_breaker_tripped` | Percentual de uso de disco e estado do circuit breaker de disco |
| `broker_tiering_cache_bytes`, `broker_tiering_cache_segments`, `broker_tiering_cache_capacity_bytes` | Segmentos do S3 baixados e mantidos em cache local para leitura, junto com o limite de `--tiering-cache-bytes` (veja [Lendo o histórico no S3](storage.html#reading-tiered-history)) |
| `broker_tiering_downloads_total`, `broker_tiering_range_reads_total`, `broker_tiering_downloaded_bytes_total`, `broker_tiering_cache_hits_total` | Leituras de histórico com tiering: segmentos inteiros baixados, *range requests*, bytes transferidos do S3 e leituras atendidas pelo cache local |
| `broker_storage_reads_in_flight{lane}`, `broker_storage_reads_waiting{lane}`, `broker_storage_reads_waited_total{lane}`, `broker_storage_read_permits{lane}` | Leituras de armazenamento em execução, leituras aguardando permissão, leituras que precisaram esperar desde a inicialização e limite configurado para cada faixa; `lane` é `tail` ou `historical` (veja [Escritas, leituras ao vivo e histórico](storage.html#writes-live-reads-and-history)) |
| `broker_storage_read_wait_seconds{lane}`, `broker_storage_reads_total{lane}` | Histograma do tempo que as leituras aguardaram por uma permissão e total de leituras concluídas desde a inicialização |
| `broker_batch_cache_bytes`, `broker_batch_cache_batches`, `broker_batch_cache_capacity_bytes`, `broker_batch_cache_hits_total`, `broker_batch_cache_misses_total` | Lotes do log mantidos em memória para acelerar entregas, capacidade do cache e contagem de acertos/erros (*hits* e *misses*) (veja [Lotes em memória](storage.html#batches-in-memory)) |
| `broker_storage_writes_in_flight`, `broker_storage_write_threads`, `broker_storage_writes_total`, `broker_storage_write_queue_seconds` | Escritas em execução nas threads dedicadas de armazenamento, número de threads, total de escritas desde a inicialização e histograma do tempo de espera por uma thread |
| `broker_memory_anon_rss_bytes`, `broker_memory_high_watermark_bytes`, `broker_memory_circuit_breaker_tripped` | Uso de memória RSS anônima, limite superior configurado (*high watermark*) e estado do circuit breaker de memória (veja [Memória](queues.html#memory)) |
| `broker_leader_epoch` | Época de liderança atual |
| `broker_raft_group_leader`, `broker_raft_group_term`, `broker_raft_groups_led` | Estado de liderança por grupo, termo do Raft e quantidade de grupos liderados por este nó |
| `broker_raft_wal_fsyncs_total`, `broker_raft_wal_appends_total`, `broker_raft_wal_records_total`, `broker_raft_wal_bytes_total`, `broker_raft_wal_segments_deleted_total` | Atividade do WAL compartilhado do Raft entre todos os grupos: chamadas de `fsync` (uma por rodada de lote), appends do Raft, registros e bytes gravados, e segmentos removidos. Menos `fsync`s do que appends indica que os grupos estão compartilhando os `fsync`s com eficiência |
| `broker_raft_append_streams_total{mode}` | Streams de replicação ativos para os seguidores: `pipelined` para peers na versão atual ou `sequential` para peers em uma versão anterior |
| `broker_router_forwarded_total`, `broker_router_resubscribed_total` | Contadores de encaminhamento de requisições e reinscrições no Multi-Raft |

### Alertas recomendados {#recommended-alerts}

Configure alertas para as situações abaixo, pois todas indicam trabalho bloqueado ou publicações sendo recusadas:

- `broker_queue_quarantined_aggregates > 0`: pelo menos um agregado está parado atrás de uma *dead letter* aguardando intervenção.
- `broker_exchange_writes_blocked > 0`: uma exchange está recusando escritas até que um operador inspecione e confirme o intervalo perdido no log.
- `broker_disk_circuit_breaker_tripped == 1` ou `broker_memory_circuit_breaker_tripped == 1`: enquanto qualquer um dos circuit breakers estiver acionado, o broker recusa novas publicações para proteger o disco ou a memória.

## KEDA {#keda}

Escale seus consumidores com base nos **agregados ativos**, e não na contagem total de mensagens. Como o GuaraMQ garante a ordenação por agregado entregando cada agregado para apenas um consumidor por vez, 10.000 eventos pertencentes a um único agregado só podem ser processados por um consumidor — subir 50 réplicas deixaria 49 ociosas. Escalar por `active_aggregates` alinha o número de réplicas ao paralelismo real disponível na fila.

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
        targetValue: "5"            # alinhe com o prefetch_count dos consumidores
        activationTargetValue: "1"
```

O GuaraMQ oferece três formas de integração com o KEDA:

- **HTTP Metrics API** (exemplo acima): consulta `http://guaramq:8080/keda/queues/<fila>` e lê o campo `active_aggregates`. Defina `targetValue` igual ao `prefetch_count` dos seus consumidores e `activationTargetValue: "1"` para ativar o workload a partir de zero assim que houver trabalho.
- **gRPC External Push Scaler**: para escalar a partir de zero instantaneamente sem depender de intervalos de polling, use o scaler gRPC na porta `9090` (`type: external-push`, `scalerAddress: guaramq:9090`, `queue: billing`).
- **Compatibilidade com o scaler `rabbitmq`**: o scaler nativo `rabbitmq` do KEDA também funciona diretamente. O GuaraMQ responde ao subconjunto da API de gerenciamento do RabbitMQ que ele utiliza (`/api/queues/{vhost}/{name}`), informando o número de agregados ativos no campo `messages_ready`.

As três opções funcionam em todos os modos de operação. Em um cluster Raft ou Multi-Raft, você pode apontar o KEDA para qualquer nó do cluster: a resposta vem do líder do grupo Raft da fila. Enquanto um grupo estiver sem líder (por exemplo, durante uma eleição), os scalers retornam erro (`UNAVAILABLE` ou HTTP `503`), nunca `0`, garantindo que o KEDA mantenha a quantidade atual de réplicas em vez de reduzir os consumidores indevidamente.

## Health check {#health}

`GET /health` responde `ok` e não exige autenticação. Use este endpoint nas liveness probes do Kubernetes e em verificações de saúde de load balancers.
