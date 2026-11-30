# GuaraMQ

Broker de mensagens **Exchange-as-a-Log** para Event Sourcing, em Rust, compatível com
**Pika (AMQP 0-9-1)** e **AMQP 1.0** na mesma porta 5672. Especificação:
[`especifica_o_arquitetural_broker_exchange_as_a_log_em_rust.md`](especifica_o_arquitetural_broker_exchange_as_a_log_em_rust.md).

## Executar

```bash
cargo build --release
./target/release/guaramq --data-dir ./data            # single-node (fs_log)
./target/release/guaramq --help                       # todas as opções (também via GUARAMQ_*)
```

Modos (`--storage-backend`): `fs_log` (padrão), `embedded_kv`, `hybrid`, `postgres`
(N réplicas sobre PostgreSQL HA com lease) e `raft` (cluster Raft de 3/5 nós; com
`--raft-groups N`, Multi-Raft). Arquitetura: [`ARCHITECTURE.md`](ARCHITECTURE.md) (em inglês).
Portas: 5672 AMQP, 8080 admin/KEDA/Prometheus, 9090 KEDA External Scaler gRPC.

## O que está implementado (por fase da especificação)

| Fase | Itens |
|---|---|
| v0.1 | AMQP 0-9-1 (Pika), sniffer com timeout, `fs_log` (lotes de 21 bytes + CRC32, `.idx`, pool LRU, truncamento no boot), WAL por fila, sub-filas por `AggregateId`, `x-lock-epoch`, sweeper, DLQ em cascata + redrive `DrainingDLQ`, KEDA HTTP |
| v0.2 | Topic/Headers, raia sem lock (`x-require-aggregate-id: false`), LZ4 com Adaptive Bypass, Zstd frio, toggle de codec em runtime, middleware Python (`clients/python`) |
| Fase 2 | Conectores `postgres` (lease + fencing), `embedded_kv`, `hybrid` e roteamento por exchange; proxy transparente; AMQP 1.0 + `$management`; KEDA gRPC com push; modo `sticky`; `aggregate_idx` em disco; `ReadAggregate`/snapshots; throttling de replay; API RabbitMQ; manifests (`deploy/`) |
| Fase 3 | Raft (`openraft`, Pre-Vote, quórum, `x-lock-epoch = raft_term << 32`, snapshots), tiering S3 com verificação de checksum, particionamento por hash do `AggregateId` (`x-partitions`) |

## Transações (`tx.select` / `tx.commit`)

Publicações e acks de um canal transacional são aplicados juntos no `tx.commit` — o padrão
*consumir → transformar → publicar* fica **exatamente uma vez**:

```python
ch.tx_select()
for method, props, body in ch.consume("entrada", inactivity_timeout=1):
    ch.basic_publish("saida", "k", transformar(body), pika.BasicProperties(headers={"x-aggregate-id": "..."}))
    ch.basic_ack(method.delivery_tag)
    ch.tx_commit()          # ou ch.tx_rollback(): nada publicado, entrega continua pendente
```

O commit grava primeiro uma *intenção* (publicações + identidade das entregas confirmadas) no log interno
`amq.gmq.tx`, aplica as publicações (fsync/quórum) e só então os acks. Se o broker cair no meio, a próxima
inicialização (ou o próximo líder Raft) conclui a transação antes de aceitar clientes: publicações são
deduplicadas pelo `x-message-id` (gerado quando ausente) e acks são idempotentes. Se uma publicação for
recusada, os acks não são aplicados — as entradas voltam (nunca perda). Uma entrega cujo `x-ack-timeout-ms`
expirou faz o commit falhar (canal fechado com 406) sem publicar nada. No Multi-Raft a transação precisa ficar
em um grupo (mesma hash tag). `confirm.select` e `tx.select` são exclusivos no mesmo canal.

## Consumer groups e offsets (exchange como stream)

`basic.consume` no **nome da exchange**, com `x-stream-offset` e/ou `x-consumer-group`, lê o log diretamente:

```python
ch.basic_qos(prefetch_count=100)
ch.basic_consume("pedidos.log", on_message, arguments={
    "x-consumer-group": "faturamento",   # posição guardada no servidor
    "x-stream-offset": "first",          # first | last | next (padrão) | offset | timestamp AMQP
})
```

- Cada entrega traz `x-global-offset`; o ack avança a posição do grupo (primeiro offset não confirmado),
  gravada a cada 100 ms, no rebalance e na saída do consumidor — replicada nos modos Raft.
- Membros do mesmo grupo dividem as partições da exchange (`x-partitions`); entrada ou saída de um membro
  rebalanceia, e a partição movida recomeça da posição confirmada (pendentes são reentregues).
- `basic.nack(requeue=true)` reentrega; `requeue=false` pula. Um grupo novo começa em `x-stream-offset`;
  um grupo existente continua de onde parou (inclusive depois de reiniciar o broker).
- Admin: `GET /admin/consumer-groups` (membros, dono de cada partição, posição, lag),
  `PUT /admin/consumer-groups/{g}/offsets` com `{"exchange": "...", "offset": "first"|"last"|N|{"timestamp_ms": T}}`
  (reposiciona, inclusive com consumidores ativos) e `DELETE /admin/consumer-groups/{g}?exchange=...` —
  em todos os modos, inclusive Multi-Raft — e a página *Consumer groups* do console (lag por partição,
  dono de cada partição, reposicionar/excluir).

## Idempotência de reenvio (`x-message-id`)

Um reenvio do produtor com o mesmo `x-message-id` recebe ACK sem gravar de novo, inclusive depois
de restart, `SIGKILL` e failover:

| Reenvio | Como é reconhecido | Por quanto tempo |
|---|---|---|
| Com `x-expected-version` | O evento da versão `expected + 1` do agregado tem o mesmo `message_id` (índice de agregados) | O log inteiro |
| Sem `x-expected-version` (com ou sem `x-aggregate-id`) | Índice persistente de `x-message-id` no conector | `x-idempotency-window-ms` (padrão 3600000; `0` desliga) |

O índice de `x-message-id` é limpo por tempo, então o tamanho dele acompanha vazão × janela, e não
o tamanho do log. Na frente dele há um LRU em memória (`--idempotency-cache-capacity`, padrão 100000).
Na atualização de versões antigas, só a cauda do log dentro da janela é reindexada; segmentos que estão
no S3 nunca são baixados para isso. No Postgres, o `UNIQUE (exchange_name, aggregate_id, message_id)`
da especificação faz com que reaproveitar um ID no mesmo agregado depois da janela vire Nack.

## Integridade do log (resumos de segmento)

Cada segmento fechado do `fs_log` ganha um resumo `{base}.sum`, gravado na rotação: offsets, número de
eventos, faixa de timestamps e, por agregado, a primeira e a última versão. O resumo fica sempre no disco
local e também vai para o S3 junto com o segmento. O boot e a reconstrução do índice de agregados usam
só os resumos; segmentos fechados não são lidos (nem baixados do S3) para isso.

| Situação no boot | Comportamento |
|---|---|
| Resumo ausente ou corrompido | Regenerado em segundo plano (cópia do S3 ou leitura do segmento) |
| Cópia local de segmento do S3 perdida | Marcador recriado a partir do objeto no S3 |
| Segmento perdido, resumo presente | `degraded`: versões preservadas pelo resumo, escrita segue; leitura no buraco responde `DATA_LOSS` |
| Segmento e resumo perdidos | `degraded` se o índice de agregados cobre o buraco; senão `writes_blocked` até o operador decidir |

`GET /admin/exchanges/{x}/storage` mostra o estado e as faixas perdidas;
`POST /admin/exchanges/{x}/storage/accept-loss` confirma a perda (leituras pulam a faixa, escrita é
liberada). O estado é gravado em `lost_ranges.json` e sobrevive a restarts. Métricas:
`broker_exchange_lost_ranges`, `broker_exchange_writes_blocked`, `broker_exchange_summaries_pending`.
Filas posicionadas num buraco pulam os eventos perdidos (que não existem mais) com log de erro, para não
impedir o boot nem a entrega do resto.

## Retenção

Argumentos de exchange (também alteráveis em tempo real via `PATCH /admin/exchanges/{x}/config`):

| Argumento | Efeito |
|---|---|
| `x-retention-ms` | Apaga eventos gravados há mais tempo que isso |
| `x-retention-bytes` | Mantém o log abaixo desse tamanho (segmentos fechados) |
| `x-retention-force` | `false` (padrão): nunca apaga o que alguma fila ainda precisa (pendente, em voo, retido ou na DLQ). `true`: apaga mesmo assim (como no Kafka) e as filas descartam os ponteiros |

A retenção roda no líder a cada `--retention-interval-ms` (30 s) e sempre mantém o evento mais novo.
No `fs_log` apaga segmentos inteiros (inclusive a cópia no S3); no `embedded_kv` e no Postgres, eventos.
As versões dos agregados apagados continuam valendo (o controle de versão nunca reaproveita uma versão), e
nos modos Raft o corte é replicado: todas as réplicas apagam o mesmo intervalo. O console mostra o início do log.

## Backup e restore

Backup lógico e incremental, feito pelas Storage Traits: funciona com qualquer conector e restaura em
qualquer outro (ex.: backup de um `fs_log`, restore em `embedded_kv`).

```bash
# Com o broker rodando (--backup-dir /backups): incremental a cada chamada
curl -u admin:... -X POST localhost:8080/admin/backup -d '{"name":"noturno"}' -H 'content-type: application/json'
curl -u admin:... localhost:8080/admin/backups

# Offline (broker parado), com as mesmas opções de armazenamento do broker
guaramq backup  --to /backups/noturno --data-dir ./data
guaramq restore --from /backups/noturno --data-dir ./data-novo                    # backup inteiro
guaramq restore --from /backups/noturno --data-dir ./data-novo --until-ms 1764430000000  # ponto no tempo

# Cluster novo (Raft ou Multi-Raft): o líder restaura via Raft e todas as réplicas recebem os dados
guaramq --storage-backend raft ... --restore-from /backups/noturno
```

- **Incremental**: os logs são imutáveis, então cada execução só exporta os offsets acima do backup anterior.
  Se a exchange foi recriada ou a retenção apagou além do fim do backup, aquela exchange é exportada de novo.
  O backup pode guardar mais histórico que o log vivo (os trechos abaixo do início do log são mantidos).
- **Consistente e seguro contra falhas**: os estados das filas são lidos antes das cabeças dos logs; os arquivos
  novos levam o número da geração e o `manifest.json` é trocado atomicamente por último. Cada trecho tem CRC.
- **Ponto no tempo**: cada log volta até o último evento com `timestamp <= until`; cursores, retries, DLQ,
  checkpoints e o início dos bindings são ajustados para não apontar para offsets que não existem mais.
- **Versões preservadas**: as versões dos agregados abaixo do primeiro offset do backup são guardadas, então um
  log restaurado depois de uma retenção nunca reaproveita uma versão.
- O restore só acontece em destino sem topologia; se for interrompido, rodar de novo continua de onde parou.
  No Multi-Raft há um diretório por grupo (`group-<g>`) e o cluster novo precisa ter a mesma quantidade de grupos.
- Snapshots de agregados (`PUT .../snapshot`) são cache e não entram no backup.

## Segurança

**Usuários e permissões** (`--users-file users.json`, recarregado sozinho quando muda):

```json
{"users": [
  {"name": "admin", "password_hash": "<saída de guaramq hash-password>", "tags": ["administrator"],
   "permissions": {"configure": ".*", "write": ".*", "read": ".*"}},
  {"name": "faturamento", "password_hash": "...", "tags": ["monitoring"],
   "permissions": {"configure": "^faturamento\\.", "write": "^$", "read": "^(pedidos\\.log|faturamento\\..*)$"}}
]}
```

- `guaramq hash-password <senha>` gera o hash (PBKDF2-SHA256 com sal; credenciais já verificadas ficam em cache).
- Permissões no modelo do RabbitMQ (regex sobre o nome do recurso; a exchange padrão é `amq.default`):
  `configure` declara/apaga, `write` publica numa exchange e liga *a* uma fila, `read` consome/esvazia uma fila
  e liga *a partir de* uma exchange. Valem para AMQP 0-9-1, AMQP 1.0 (SASL PLAIN) e todos os modos de cluster.
- Admin e console: login HTTP Basic; `monitoring` lê, `administrator` age. Toda ação administrativa e toda
  recusa vão para o log com alvo `audit` (usuário, rota, resultado). `/health` fica aberto para sondas.
- Sem `--users-file`: modo de desenvolvimento (um usuário `--username`/`--password` com acesso total, admin aberto).

**TLS** (`--tls-cert` e `--tls-key`, PEM): AMQPS em `--amqps-addr` (padrão `0.0.0.0:5671`) e admin/console em
HTTPS (nó único e multi-raft). `--tls-client-ca` exige certificado de cliente (mTLS). `--amqp-plain false`
desliga a porta sem TLS. O tiering aceita `https://` (validação por `--s3-ca-file` ou CAs do sistema).
Ainda sem TLS: o tráfego entre nós (Raft e barramento) e o scaler gRPC do KEDA — mantenha-os em rede interna.

## Console web (`http://<admin>/ui`)

Painel embutido no binário (porta de admin, sem dependências externas), em todos os modos. Tudo nele é
leitura do log ou instantâneo da fila — nada é consumido nem reenfileirado (ao contrário do "Get messages"
do RabbitMQ, que tira a mensagem da cabeça da fila e a devolve como *redelivered*):

- **Navegador do log**: qualquer posição, mais recentes ou mais antigos primeiro, por offset, por data/hora
  (busca binária no log), por agregado (índice de agregados) e busca de texto em payloads/headers numa janela
  limitada; detalhe do evento com headers, propriedades e payload em JSON, texto ou hex; link direto por evento.
- **Inspetor de fila**: sub-filas por agregado ordenadas por profundidade (hot keys), mensagens pendentes na
  ordem de entrega, entregas em voo com `x-lock-epoch`, consumidor e tempo até expirar, consumidores, DLQ com
  motivo e redrive por agregado, retries e atraso por exchange (idade do evento pendente mais antigo).
- **Integridade e cluster**: faixas perdidas com confirmação de perda; grupos Raft, líderes e índices.
- **Abas Exchanges e Filas** com taxas por segundo, e **gráficos** (últimos 10 minutos, uma amostra a cada
  5 s, coletada no servidor): mensagens na fila (prontas, em voo, total) e taxas (publicação, entrega,
  reentrega, ack) na visão geral e em cada fila; publicação e tamanho do log em cada exchange.

APIs: `GET /admin/overview`, `GET /admin/exchanges/{x}/events` (`before`, `from`, `at_ms`, `aggregate`,
`q`/`scan`, `partition`), `GET /admin/exchanges/{x}/events/{offset}`, `GET /admin/queues/{q}/inspect`,
`GET /admin/queues/{q}/pending`, `POST /admin/queues/{q}/purge`, `POST /admin/queues/{q}/redrive`,
`GET /admin/stats/overview`, `GET /admin/stats/queues/{q}`, `GET /admin/stats/exchanges/{x}`, `GET /admin/stats/latest`.
Com `--users-file`, a porta de admin exige login (veja Segurança).

## Multi-Raft (`--storage-backend raft --raft-groups N`)

Cada grupo Raft é um shard completo (topologia, logs, estado de filas), com líder próprio; os líderes
são distribuídos e rebalanceados entre os nós. O grupo de uma exchange ou fila é definido pelo nome,
com *hash tag* no estilo Redis Cluster: `{pedidos}.log` e `{pedidos}.faturamento` ficam sempre no mesmo
grupo. Nomes sem tag vão para o grupo padrão (aplicações existentes funcionam sem mudança). Bindings e
DLX entre grupos diferentes são recusados com `PRECONDITION_FAILED`.

Qualquer nó aceita qualquer cliente: os comandos são encaminhados ao líder do grupo dono por um
barramento interno na porta Raft. Consumidores acompanham mudanças de líder sem perceber
(reinscrição automática). Perder a liderança de um grupo cerca só o broker daquele grupo. Snapshots
Raft levam só um manifesto; o nó atrasado puxa os eventos que faltam em blocos. Memória limitada por
`--raft-cache-budget-mb` (dividido entre grupos) e `--raft-event-cache-mb`.
Admin: `/admin/cluster`, `/admin/placement/{nome}`, `/keda/queues/{fila}`, `/metrics`,
`POST /admin/groups/{g}/transfer-leader/{nó}`.

Limitações conhecidas: o posicionamento é por nome (nada cruza grupos); retenção por agregado ainda não
existe; tráfego entre nós sem TLS; o scale-down em Kubernetes real não foi testado.

## Membership dinâmica, resync e réplicas parciais (modos Raft)

```bash
# Adicionar um nó (ele sobe com --raft-peers contendo a si mesmo e os demais)
curl -X POST localhost:8080/admin/cluster/members -H 'content-type: application/json' \
     -d '{"node_id":4,"raft":"10.0.0.4:7000","amqp":"10.0.0.4:5672","admin":"10.0.0.4:8080","grpc":"10.0.0.4:9090"}'
curl localhost:8080/admin/cluster/members                 # líder, voters, learners, operações em andamento
curl -X DELETE localhost:8080/admin/cluster/members/2     # recusado se não sobrar maioria viva
curl -X POST localhost:8080/admin/cluster/members/3/resync
# Multi-Raft: o mesmo por grupo, em qualquer nó: /admin/groups/{g}/members
```

- **Adicionar**: o nó entra como *learner* (não conta no quórum), alcança o líder pelo snapshot por referência
  e é promovido a voter. A chamada responde 202 e o progresso aparece em `GET .../members`.
- **Remover**: só acontece se os voters restantes ainda tiverem maioria viva; senão o pedido é recusado (409).
- **Resync automático**: cada nó verifica a própria réplica (`--raft-resync-check-ms`, 10 s). Se faltar um
  segmento, o nó pede ao líder para ser removido, grava o marcador `RESYNC` e para (código 75, o supervisor
  reinicia). Na volta, apaga os dados do grupo, pede para entrar de novo como learner, recebe o snapshot e é
  promovido — sem apagar nada de uma réplica que ainda conta no quórum. O operador pode forçar com
  `POST .../members/{id}/resync` ou criando o arquivo `RESYNC` no diretório de dados antes de reiniciar.
- **Réplicas parciais** (Multi-Raft): `--raft-replicas R` cria cada grupo com R réplicas (em vez de todos os
  nós). Um nó atende qualquer grupo mesmo sem replicá-lo: descobre o líder pelos pares e encaminha.
  Os grupos podem crescer ou encolher depois com `/admin/groups/{g}/members`.

## Testes

```bash
cargo test                                   # unitários (+ GUARAMQ_TEST_PG_URL / GUARAMQ_TEST_S3 opcionais)
python3 -m venv .venv && .venv/bin/pip install pika pytest grpcio grpcio-tools python-qpid-proton
.venv/bin/pytest tests/e2e                   # ponta a ponta e caos
```

Os testes de cluster usam containers Docker: Postgres em `127.0.0.1:55432`
(usuário/senha/db `guaramq`) e MinIO em `127.0.0.1:59000` (`guaramq`/`guaramq123`).
Carga: `cargo run --release --example load_aggregates -- 10000000`.
