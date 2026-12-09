<!-- source: ab59e977bd24 -->
# Configuração {#configuration}

Tudo é uma opção de linha de comando, e toda opção também funciona como variável de ambiente: em maiúsculas, `-` vira `_`, com o prefixo `GUARAMQ_`.

```bash
guaramq --data-dir /var/lib/guaramq --storage-backend embedded_kv
# same thing:
GUARAMQ_DATA_DIR=/var/lib/guaramq GUARAMQ_STORAGE_BACKEND=embedded_kv guaramq
```

A linha de comando vence o ambiente. `guaramq --help` mostra a lista completa. Os padrões estão entre parênteses abaixo.

## Rede {#network}

| Opção | O quê |
|---|---|
| `--amqp-addr` (`0.0.0.0:5672`) | AMQP 0-9-1 e 1.0 |
| `--admin-addr` (`0.0.0.0:8080`) | API de administração, console, métricas, KEDA HTTP |
| `--grpc-addr` (`0.0.0.0:9090`) | KEDA External Scaler; vazio desliga |
| `--max-connections` (10000) | Limite de conexões |
| `--heartbeat-sec` (15) / `--max-heartbeat-sec` (600) | Heartbeat proposto / maior aceito |
| `--frame-max` (131072) | `frame_max` negociado |
| `--sniffer-timeout-ms` (5000) | Tempo para enviar o header do protocolo |

## Armazenamento {#storage}

| Opção | O quê |
|---|---|
| `--data-dir` (`./data`) | Onde tudo fica |
| `--storage-backend` (`fs_log`) | `fs_log`, `embedded_kv`, `hybrid`, `postgres` ou `raft` (veja [Armazenamento](storage.html)) |
| `--segment-max-bytes` (64 MiB) | Tamanho padrão de segmento |
| `--max-open-segments` (128) | Arquivos de segmento abertos por exchange (LRU) |
| `--max-batch-raw-bytes` (16 MiB) | Maior lote de escrita |
| `--disk-circuit-breaker-pct` (85) | Recusa publicações acima deste uso de disco; 101 desliga |
| `--queue-resident-limit` (100000) | Ponteiros pendentes por fila mantidos na RAM; o resto do backlog é lido de volta do log. 0 = sem limite (veja [Memória](queues.html#memory)) |
| `--memory-high-watermark` (80% do limite do cgroup) | Recusa publicações acima desta memória, em bytes; 0 desliga (veja [Memória](queues.html#memory)) |
| `--wal-snapshot-every` (10000) | Transições de estado das filas entre snapshots |
| `--cold-compaction-interval-ms` (30000) | Intervalo da rodada em segundo plano que recomprime os segmentos fechados (exchanges com `x-cold-compression-codec`) e os envia para o S3. No máximo 4 segmentos por rodada. 0 desliga a rodada, inclusive os uploads para o S3 (veja [Tiering no S3](storage.html#s3-tiering)) |
| `--replay-io-limit-mbps` (0) | Limita os replays do histórico e os downloads do S3 de segmentos enviados para lá, nas leituras; 0 = ilimitado (veja [Lendo o histórico no S3](storage.html#reading-tiered-history)) |
| `--retention-interval-ms` (30000) | Com que frequência a [retenção](retention.html) roda |
| `--postgres-url`, `--pg-hot-pool` (16), `--pg-replay-pool` (4) | Conector PostgreSQL |
| `--s3-endpoint`, `--s3-bucket`, `--s3-region`, `--s3-access-key`, `--s3-secret-key` | Tiering no S3 dos segmentos fechados, enviados como estão no disco (sem compressão, a menos que a exchange defina um codec) |
| `--tiering-keep-local-segments` (4) | Segmentos fechados mantidos no disco local |
| `--tiering-cache-bytes` (512 MiB) | Segmentos do S3 baixados para leitura e guardados para as próximas, somando todas as exchanges; sai primeiro o usado há mais tempo, e cai para um segmento quando o disco se aproxima do circuit breaker (veja [Lendo o histórico no S3](storage.html#reading-tiered-history)) |
| `--s3-ca-file` | CA para validar endpoints S3 `https://` |

## Filas {#queues}

| Opção | O quê |
|---|---|
| `--default-max-retries` (5) | `x-max-retries` padrão |
| `--default-ack-timeout-ms` (30000) | `x-ack-timeout-ms` padrão |
| `--default-prefetch` (1000) | Limite usado quando um consumidor pede `prefetch_count=0` |
| `--sweeper-interval-ms` (500) | Com que frequência as travas expiradas são verificadas |
| `--idempotency-cache-capacity` (100000) | Message ids em memória por exchange |

## Segurança {#security}

| Opção | O quê |
|---|---|
| `--users-file` | Usuários, hashes de senha e permissões; liga o controle de acesso |
| `--username` / `--password` (`guest`/`guest`) | O único usuário do modo de desenvolvimento |
| `--tls-cert`, `--tls-key` | Liga AMQPS e HTTPS na administração |
| `--tls-client-ca` | Exige certificados de cliente (TLS mútuo) |
| `--amqps-addr` (`0.0.0.0:5671`) | Porta AMQPS |
| `--amqp-plain` (true) | Mantém a porta AMQP sem TLS quando o TLS está ligado |
| `--admin-tls` (true) | Administração por HTTPS quando o TLS está ligado |

## Backup {#backup}

| Opção | O quê |
|---|---|
| `--backup-dir` | Raiz do `POST /admin/backup`; vazio desliga |
| `--restore-from`, `--restore-until-ms` | Restaura na inicialização quando ainda não há topologia |

## Cluster {#clustering}

| Opção | O quê |
|---|---|
| `--node-id`, `--advertise-amqp`, `--advertise-admin` | Identidade e endereços públicos (modo PostgreSQL) |
| `--lease-ttl-ms` (10000) / `--lease-renew-ms` (3000) | Lease do líder (modo PostgreSQL) |
| `--raft-node-id`, `--raft-addr`, `--raft-peers` | Identidade, endereço e peers do Raft (`id=raft@amqp@admin@grpc,...`) |
| `--raft-heartbeat-ms` (50) | Heartbeat do Raft |
| `--raft-election-timeout-min-ms` / `-max-ms` (150 / 300) | Timeouts de eleição |
| `--raft-snapshot-every` (50000) | Entradas do log entre snapshots |
| `--raft-local-mode` (`fs_log`) | Armazenamento local de cada réplica |
| `--raft-groups` (1) | Mais de 1 = [Multi-Raft](multi-raft.html) |
| `--raft-default-group` (0) | Grupo dos nomes sem hash tag |
| `--raft-replicas` (0 = todos) | Réplicas por grupo (réplicas parciais) |
| `--raft-cache-budget-mb` (256) / `--raft-event-cache-mb` (64) | Orçamento de memória |
| `--raft-balance-interval-ms` (3000) | Balanceamento de líderes |
| `--raft-resync-check-ms` (10000) | Verificação de integridade das réplicas; 0 desliga a ressincronização automática |

## Comandos offline {#offline-commands}

```bash
guaramq hash-password <password>                 # hash for --users-file
guaramq backup --to <dir> [storage options]      # broker stopped
guaramq restore --from <dir> [--until-ms <ms>] [storage options]
```
