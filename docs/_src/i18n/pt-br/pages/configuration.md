<!-- source: f3aa185f0ac3 -->
# Configuração {#configuration}

O GuaraMQ não usa arquivo de configuração. Todas as configurações são passadas por opções de linha de comando e também podem ser definidas via variáveis de ambiente: basta converter o nome da flag para maiúsculas, trocar `-` por `_` e adicionar o prefixo `GUARAMQ_`.

```bash
guaramq --data-dir /var/lib/guaramq --storage-backend embedded_kv
# equivalente usando variáveis de ambiente:
GUARAMQ_DATA_DIR=/var/lib/guaramq GUARAMQ_STORAGE_BACKEND=embedded_kv guaramq
```

As flags de linha de comando têm precedência sobre as variáveis de ambiente. Execute `guaramq --help` para ver a lista completa de opções. Os valores padrão estão indicados entre parênteses nas tabelas abaixo.

## Rede {#network}

Opções de escuta de rede, negociação de protocolo e limites de conexão.

| Opção | Descrição |
|---|---|
| `--amqp-addr` (`0.0.0.0:5672`) | Endereço de escuta para conexões AMQP 0-9-1 e AMQP 1.0 |
| `--admin-addr` (`0.0.0.0:8080`) | Endereço de escuta da API HTTP de administração, console web, métricas Prometheus e scaler HTTP do KEDA |
| `--grpc-addr` (`0.0.0.0:9090`) | Endereço de escuta do servidor gRPC do KEDA External Scaler; deixe vazio para desabilitar |
| `--max-connections` (10000) | Número máximo de conexões simultâneas de clientes |
| `--heartbeat-sec` (15) / `--max-heartbeat-sec` (600) | Intervalo de heartbeat proposto pelo broker e maior intervalo aceito dos clientes |
| `--frame-max` (131072) | Tamanho máximo de frame AMQP (`frame_max`) negociado na abertura da conexão |
| `--sniffer-timeout-ms` (5000) | Tempo máximo para um cliente recém-conectado enviar o header de protocolo antes de a conexão ser encerrada |

## Armazenamento {#storage}

Opções de persistência em disco local, caches, isolamento de I/O, PostgreSQL e tiering no S3.

| Opção | Descrição |
|---|---|
| `--data-dir` (`./data`) | Diretório raiz onde ficam todos os logs e o estado local do broker |
| `--storage-backend` (`fs_log`) | Backend de armazenamento padrão do broker: `fs_log`, `embedded_kv`, `hybrid`, `postgres` ou `raft` (veja [Armazenamento](storage.html)) |
| `--segment-max-bytes` (64 MiB) | Tamanho máximo padrão de um arquivo de segmento antes de ser fechado |
| `--max-open-segments` (128) | Limite de arquivos de segmento abertos simultaneamente por exchange (política LRU) |
| `--max-batch-raw-bytes` (16 MiB) | Tamanho máximo (sem compressão) de um único lote de escrita |
| `--disk-circuit-breaker-pct` (85) | Percentual de uso do disco acima do qual novas publicações são recusadas; `101` desabilita a proteção |
| `--queue-resident-limit` (100000) | Número máximo de ponteiros pendentes mantidos em RAM por fila; o restante do backlog é relido do log sob demanda. `0` = sem limite (veja [Memória](queues.html#memory)) |
| `--memory-high-watermark` (80% do limite do cgroup) | Limite de memória, em bytes, acima do qual novas publicações são recusadas; `0` desabilita (veja [Memória](queues.html#memory)) |
| `--wal-snapshot-every` (10000) | Número de transições de estado das filas entre snapshots do WAL |
| `--cold-compaction-interval-ms` (30000) | Intervalo da rodada em segundo plano que recomprime segmentos fechados (em exchanges com `x-cold-compression-codec`) e envia segmentos elegíveis para o S3. Processa no máximo 4 segmentos por rodada. `0` desabilita a rodada inteira, inclusive os uploads para o S3 (veja [Tiering no S3](storage.html#s3-tiering)) |
| `--replay-io-limit-mbps` (0) | Limite de banda para replays de histórico e downloads de segmentos do S3 durante leituras; `0` = ilimitado (veja [Lendo o histórico no S3](storage.html#reading-tiered-history)) |
| `--batch-cache-bytes` (64 MiB) | Limite global de memória do broker para manter lotes do log descomprimidos em cache e acelerar entregas; `0` desabilita (veja [Lotes em memória](storage.html#batches-in-memory)) |
| `--io-write-threads` (512) | Número máximo de threads dedicadas exclusivamente a escritas (appends no log, `fsync`, WAL das filas, snapshots), criadas sob demanda; o log compartilhado do Raft usa sua própria thread de escrita (veja [Escritas, leituras ao vivo e histórico](storage.html#writes-live-reads-and-history)) |
| `--io-tail-reads` (128) | Número máximo de leituras simultâneas próximas à ponta do log (entregas ao vivo e consultas no caminho de publicação); `0` = ilimitado |
| `--io-historical-reads` (1 a cada 4 CPUs, mínimo 1) | Número máximo de leituras históricas simultâneas (replays, filas atrasadas e segmentos no S3); `0` = ilimitado |
| `--retention-interval-ms` (30000) | Intervalo de execução da varredura de [retenção](retention.html) |
| `--postgres-url`, `--pg-hot-pool` (16), `--pg-replay-pool` (4) | URL de conexão do PostgreSQL e tamanhos dos pools para tráfego ao vivo (`hot`) e replays de histórico (`replay`) |
| `--s3-endpoint`, `--s3-bucket`, `--s3-region`, `--s3-access-key`, `--s3-secret-key` | Configuração de tiering no S3 para segmentos fechados, enviados exatamente como estão no disco (sem compressão, a menos que a exchange defina um codec) |
| `--tiering-keep-local-segments` (4) | Quantidade de segmentos fechados mais recentes mantidos no disco local após o envio dos mais antigos para o S3 |
| `--tiering-cache-bytes` (512 MiB) | Cache em disco compartilhado por todas as exchanges para segmentos baixados do S3 durante leituras; descarta primeiro os menos usados recentemente (LRU) e reduz para um único segmento quando o disco se aproxima do circuit breaker (veja [Lendo o histórico no S3](storage.html#reading-tiered-history)) |
| `--index-cache-bytes` (32 MiB) | Limite do cache de páginas do índice de agregados de cada exchange (`fs_log`). Como ele preenche até esse tamanho e não encolhe, conta como memória residente por exchange — reduza o valor se rodar várias exchanges com um `--memory-high-watermark` baixo |
| `--s3-ca-file` | Arquivo de CA customizado para validar endpoints S3 `https://` |

## Filas {#queues}

Valores padrão de entrega, retentativa e deduplicação aplicados quando a fila ou a exchange não define argumentos próprios.

| Opção | Descrição |
|---|---|
| `--default-max-retries` (5) | Valor padrão de `x-max-retries` antes de enviar um evento para a DLQ |
| `--default-ack-timeout-ms` (30000) | Valor padrão de `x-ack-timeout-ms` antes de reentregar uma mensagem sem ack |
| `--default-prefetch` (1000) | Limite de prefetch aplicado quando um consumidor solicita `prefetch_count=0` |
| `--sweeper-interval-ms` (500) | Intervalo de verificação de locks de entrega expirados |
| `--idempotency-cache-capacity` (100000) | Quantidade de IDs de mensagem mantidos em memória por exchange para deduplicação |

## Segurança {#security}

Opções de autenticação, controle de acesso e criptografia de transporte.

| Opção | Descrição |
|---|---|
| `--users-file` | Caminho para o arquivo JSON com usuários, hashes de senha e permissões; ativa o controle de acesso |
| `--username` / `--password` (`guest`/`guest`) | Credenciais do único usuário disponível no modo de desenvolvimento (quando `--users-file` não é informado) |
| `--tls-cert`, `--tls-key` | Certificado e chave privada em PEM; ativa AMQPS e HTTPS na porta de administração |
| `--tls-client-ca` | Bundle de CA usado para exigir e validar certificados de cliente (mTLS) |
| `--amqps-addr` (`0.0.0.0:5671`) | Endereço de escuta para conexões AMQPS |
| `--amqp-plain` (true) | Mantém a porta AMQP sem TLS aberta junto com AMQPS quando o TLS está ativo |
| `--admin-tls` (true) | Serve a API de administração e o console web via HTTPS quando o TLS está ativo |

## Backup {#backup}

Opções para backups online e restauração na inicialização.

| Opção | Descrição |
|---|---|
| `--backup-dir` | Diretório raiz usado por `POST /admin/backup`; deixe vazio para desabilitar backups online |
| `--restore-from`, `--restore-until-ms` | Restaura a partir de um diretório de backup na inicialização (opcionalmente até um timestamp em milissegundos) quando ainda não existe topologia |

## Cluster {#clustering}

Opções para clusterização via lease no PostgreSQL, Raft de grupo único e Multi-Raft.

| Opção | Descrição |
|---|---|
| `--node-id`, `--advertise-amqp`, `--advertise-admin` | Identidade do nó e endereços públicos anunciados (modo PostgreSQL) |
| `--lease-ttl-ms` (10000) / `--lease-renew-ms` (3000) | TTL e intervalo de renovação do lease do líder (modo PostgreSQL) |
| `--raft-node-id`, `--raft-addr`, `--raft-peers` | Identidade, endereço de escuta e lista de peers do Raft (`id=raft@amqp@admin@grpc,...`) |
| `--raft-heartbeat-ms` (50) | Intervalo de heartbeat do líder Raft |
| `--raft-append-window` (32) | Máximo de lotes `AppendEntries` simultâneos pendentes de confirmação por seguidor e por grupo (`0` = um lote por round-trip) |
| `--raft-election-timeout-min-ms` / `-max-ms` (150 / 300) | Faixa aleatória de timeout de eleição do Raft |
| `--raft-snapshot-every` (50000) | Número de entradas do log Raft entre snapshots |
| `--raft-local-mode` (`fs_log`) | Backend de armazenamento local usado por cada réplica Raft |
| `--raft-groups` (1) | Número de grupos Raft; valores maiores que 1 ativam o [Multi-Raft](multi-raft.html) |
| `--raft-default-group` (0) | Grupo Raft atribuído a recursos cujos nomes não têm hash tag |
| `--raft-replicas` (0 = todos) | Número de réplicas por grupo Raft (`0` replica em todos os nós; valores menores ativam replicação parcial) |
| `--raft-cache-budget-mb` (256) / `--raft-event-cache-mb` (64) | Limites de memória dos caches do Raft e do cache de eventos Raft |
| `--raft-balance-interval-ms` (3000) | Intervalo de balanceamento de líderes entre os nós |
| `--raft-resync-check-ms` (10000) | Intervalo da verificação de integridade das réplicas; `0` desabilita a ressincronização automática |

## Comandos offline {#offline-commands}

Subcomandos executados diretamente pela CLI para gerar credenciais ou operar sobre o diretório de dados com o broker parado.

```bash
guaramq hash-password <password>                 # gera o hash de senha para --users-file
guaramq backup --to <dir> [storage options]      # faz backup com o broker parado
guaramq restore --from <dir> [--until-ms <ms>] [storage options]
```
