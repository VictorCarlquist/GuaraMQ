<!-- source: e4e6ab515af2 -->
# API HTTP de administração {#admin-http-api}

Tudo o que o [console web](console.html) faz passa por esta API, na porta de administração (8080). Com `--users-file`, ela pede login HTTP Basic: usuários `monitoring` podem chamar `GET`, usuários `administrator` podem chamar tudo (veja [Segurança](security.html)). Requisições e respostas são JSON.

```bash
curl -u admin:secret localhost:8080/admin/overview
```

## Saúde e métricas {#health-and-metrics}

| Rota | O quê |
|---|---|
| `GET /health` | `ok` (sem login) |
| `GET /metrics` | Prometheus ([Monitoramento](monitoring.html)) |
| `GET /keda/queues/{queue}` | Métricas da fila para o KEDA (`active_aggregates`, `in_flight`, ...) |
| `GET /api/queues/{vhost}/{queue}` | Subconjunto da API do RabbitMQ para o scaler `rabbitmq` do KEDA |

## Topologia e estatísticas {#topology-and-stats}

| Rota | O quê |
|---|---|
| `GET /admin/overview` | Exchanges, filas e as suas métricas |
| `GET /admin/topology` | Exchanges, filas e bindings |
| `GET /admin/queues` | Métricas de todas as filas |
| `GET /admin/stats/overview`, `/admin/stats/latest` | Séries temporais e taxas mais recentes (últimos 10 minutos) |
| `GET /admin/stats/queues/{q}`, `/admin/stats/exchanges/{x}` | Séries temporais de uma fila ou exchange |

## Exchanges e eventos {#exchanges-and-events}

| Rota | O quê |
|---|---|
| `GET /admin/exchanges/{x}/events` | Navega pelo log: `from`, `before`, `at_ms`, `aggregate`, `q` (busca de texto), `partition`, `limit`, `stale` |
| `GET /admin/exchanges/{x}/events/{offset}` | Um evento com headers e payload |
| `GET /admin/exchanges/{x}/aggregates/{id}` | Reconstrói um agregado: o snapshot mais recente mais os eventos depois dele (`from_version`, `limit`) |
| `PUT /admin/exchanges/{x}/aggregates/{id}/snapshot` | `{"version": n, "content_type": "...", "payload": ...}` |
| `PATCH /admin/exchanges/{x}/config` | Muda o codec, o tamanho do segmento ou a retenção em tempo de execução |
| `GET /admin/exchanges/{x}/storage` | Integridade do log: estado e intervalos perdidos |
| `POST /admin/exchanges/{x}/storage/accept-loss` | Reconhece os intervalos perdidos ([Integridade do log](integrity.html)) |

### Leituras em um cluster

A leitura de eventos ou de um aggregate mostra todo evento confirmado antes da requisição, em qualquer nó que responda. Para isso, o líder confirma com a maioria dos nós que ainda lidera, então cada leitura custa uma ida e volta entre nós e responde `503` enquanto não houver maioria. Com `--raft-replicas`, pergunte a um nó que tenha o grupo da exchange: os outros respondem `503` para `events`.

`stale=true`, nas duas rotas `events`, pula essa confirmação e responde com o que o nó tem, que pode estar atrasado. O console usa essa opção, por isso continua funcionando sem maioria.

### Snapshots de agregado {#aggregate-snapshots}

Um snapshot é o estado de um agregado numa versão, calculado pela sua aplicação. O broker só o guarda, para que as leituras possam começar dele em vez do primeiro evento.

Salve um:

```bash
curl -X PUT localhost:8080/admin/exchanges/accounts/aggregates/acc-7/snapshot \
  -H 'Content-Type: application/json' \
  -d '{"version": 120, "payload": {"balance": 4200, "status": "active"}}'
```

```json
{"exchange": "accounts", "aggregate_id": "acc-7", "version": 120}
```

- `version` (obrigatório): a versão do último evento que o snapshot inclui. Ela precisa estar entre 1 e a versão atual do agregado; senão a resposta é `400`. Uma exchange desconhecida dá `404`.
- `payload` (obrigatório):
    - qualquer valor JSON (objeto, array, número...) é guardado como JSON, e o `content_type` padrão é `application/json`;
    - uma string JSON é guardada como os seus bytes UTF-8, com o `content_type` que você informar (por exemplo `text/plain`, ou XML). Binário não é decodificado: envie base64 numa string se precisar, e decodifique você mesmo.
- `content_type` (opcional): veja acima.
- Um snapshot novo substitui o anterior do agregado.

Leia o agregado:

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

- Sem `from_version`, a resposta traz o snapshot mais recente (ou `null`) e os eventos depois dele.
- Com `from_version`, o snapshot é pulado (`null`) e os eventos começam naquela versão, então `from_version=1` reconstrói desde o início.
- `limit`: eventos por chamada, 1000 por padrão, no máximo 100000. Peça de novo com `from_version` = última versão + 1 para ler o resto.
- Num cluster Raft ou Multi-Raft, qualquer nó responde: a leitura e o snapshot vão para o líder (no Multi-Raft, o do grupo da exchange).
- Uma exchange que não existe responde 404. Um aggregate sem eventos responde 200 com uma lista vazia.
- Os payloads aparecem como JSON quando o content type é JSON, como string quando são texto UTF-8, e como `{"hex": "..."}` nos outros casos.

## Filas {#queues}

| Rota | O quê |
|---|---|
| `GET /admin/queues/{q}/inspect` | Snapshot: subfilas, entregas em voo, consumidores, DLQ (nada é consumido) |
| `GET /admin/queues/{q}/pending` | Eventos pendentes em ordem de entrega (`aggregate`, `skip`, `limit`) |
| `POST /admin/queues/{q}/purge` | Descarta os eventos pendentes |
| `POST /admin/queues/{q}/redrive` | Faz o redrive da DLQ; opcional `{"aggregate_id": "..."}` |

## Grupos de consumidores {#consumer-groups}

| Rota | O quê |
|---|---|
| `GET /admin/consumer-groups` | Grupos, membros, donos das partições, posições e lag |
| `PUT /admin/consumer-groups/{g}/offsets` | `{"exchange": "...", "partition": n?, "offset": "first" \| "last" \| "next" \| N \| {"timestamp_ms": T}}` |
| `DELETE /admin/consumer-groups/{g}?exchange=X` | Esquece um grupo sem membros |

## Backups {#backups}

| Rota | O quê |
|---|---|
| `POST /admin/backup` | Backup incremental em `--backup-dir/<name>` (corpo `{"name": "..."}`, padrão `default`) |
| `GET /admin/backups` | Os backups e o conteúdo deles |

## Cluster {#cluster}

| Rota | O quê |
|---|---|
| `GET /admin/cluster` | Modo (`single-node`, `postgres` ou `raft`), nó que atende a requisição, líder e época (o termo do Raft); no Multi-Raft, cada grupo com líder, termo, índices e réplicas |
| `GET /admin/cluster/members` | Membros do Raft: líder, votantes, learners, operações em andamento |
| `POST /admin/cluster/members` | Adiciona um nó: `{"node_id", "raft", "amqp", "admin", "grpc"}` (responde 202) |
| `DELETE /admin/cluster/members/{id}` | Remove um nó (recusado sem uma maioria viva) |
| `POST /admin/cluster/members/{id}/resync` | Ressincroniza a réplica de um nó |
| `GET`, `POST /admin/groups/{g}/members`, `DELETE`, `POST .../{id}/resync` | O mesmo por grupo, no Multi-Raft |
| `GET /admin/placement/{name}` | Multi-Raft: hash tag, grupo e líder de um nome |
| `POST /admin/groups/{g}/transfer-leader/{node}` | Multi-Raft: move o líder de um grupo |
