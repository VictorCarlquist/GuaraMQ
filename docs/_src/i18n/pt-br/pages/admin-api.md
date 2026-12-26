<!-- source: 31a51af72fb8 -->
# API HTTP de administração {#admin-http-api}

Tudo o que o [console web](console.html) faz passa por esta API HTTP na porta de administração (`8080`). Todas as requisições e respostas usam JSON.

Quando `--users-file` está configurado, os endpoints exigem autenticação HTTP Basic: usuários com perfil `monitoring` podem chamar endpoints `GET`, enquanto usuários `administrator` têm acesso completo (veja [Segurança](security.html)).

```bash
curl -u admin:secret localhost:8080/admin/overview
```

## Saúde e métricas {#health-and-metrics}

| Endpoint | Descrição |
|---|---|
| `GET /health` | Retorna `ok` (sem autenticação). |
| `GET /metrics` | Métricas no formato Prometheus ([Monitoramento](monitoring.html)). |
| `GET /keda/queues/{queue}` | Métricas da fila para o KEDA (`active_aggregates`, `in_flight`, etc.). |
| `GET /api/queues/{vhost}/{queue}` | Subconjunto da API do RabbitMQ compatível com o scaler `rabbitmq` do KEDA. |

## Topologia e estatísticas {#topology-and-stats}

| Endpoint | Descrição |
|---|---|
| `GET /admin/overview` | Exchanges, filas e suas respectivas métricas. |
| `GET /admin/topology` | Exchanges, filas e bindings. |
| `GET /admin/queues` | Métricas de todas as filas. |
| `GET /admin/stats/overview`, `/admin/stats/latest` | Séries temporais e taxas mais recentes dos últimos 10 minutos. |
| `GET /admin/stats/queues/{q}`, `/admin/stats/exchanges/{x}` | Séries temporais de uma fila ou exchange específica. |

## Exchanges e eventos {#exchanges-and-events}

| Endpoint | Descrição |
|---|---|
| `GET /admin/exchanges/{x}/events` | Navega pelo log da exchange. Parâmetros de query: `from`, `before`, `at_ms`, `aggregate`, `q` (busca textual), `partition`, `limit`, `stale`. |
| `GET /admin/exchanges/{x}/events/{offset}` | Retorna um único evento com headers e payload. |
| `GET /admin/exchanges/{x}/aggregates/{id}` | Reconstrói um agregado: snapshot mais recente seguido dos eventos posteriores (`from_version`, `limit`). |
| `PUT /admin/exchanges/{x}/aggregates/{id}/snapshot` | Grava um snapshot: `{"version": n, "content_type": "...", "payload": ...}`. |
| `PATCH /admin/exchanges/{x}/config` | Altera codec de compressão, tamanho de segmento ou retenção em tempo de execução. |
| `GET /admin/exchanges/{x}/storage` | Consulta o estado de integridade do log e eventuais intervalos perdidos. |
| `POST /admin/exchanges/{x}/storage/accept-loss` | Reconhece intervalos perdidos ([Integridade do log](integrity.html)). |

### Leituras em um cluster {#reads-in-a-cluster}

A leitura de eventos ou de um agregado mostra todo evento confirmado antes da requisição, em qualquer nó que responda. Para isso, o líder confirma com a maioria dos nós que ainda lidera, então cada leitura custa uma ida e volta entre nós e responde `503` enquanto não houver maioria. Com `--raft-replicas`, pergunte a um nó que tenha o grupo da exchange: os outros respondem `503` para `events`.

`stale=true`, nas duas rotas `events`, pula essa confirmação e responde com o que o nó tem, que pode estar atrasado. O console usa essa opção, por isso continua funcionando sem maioria.

### Snapshots de agregado {#aggregate-snapshots}

Um snapshot representa o estado de um agregado em uma determinada versão, calculado pela sua aplicação. O GuaraMQ apenas armazena esse ponto de partida para que leituras futuras retomem a partir dele em vez de reprocessar desde o primeiro evento.

Para salvar um snapshot:

```bash
curl -X PUT localhost:8080/admin/exchanges/accounts/aggregates/acc-7/snapshot \
  -H 'Content-Type: application/json' \
  -d '{"version": 120, "payload": {"balance": 4200, "status": "active"}}'
```

```json
{"exchange": "accounts", "aggregate_id": "acc-7", "version": 120}
```

- `version` (obrigatório): versão do último evento incorporado ao snapshot. Deve estar entre `1` e a versão atual do agregado; caso contrário, a API retorna `400`. Para uma exchange inexistente, o retorno é `404`.
- `payload` (obrigatório):
    - qualquer valor JSON que não seja string (objeto, array, número, etc.) é salvo como JSON, com `content_type` padrão `application/json`;
    - uma string JSON é salva como seus bytes UTF-8 brutos, usando o `content_type` informado (por exemplo, `text/plain` ou XML). Dados binários não são decodificados automaticamente: se precisar gravar binário, envie em base64 dentro de uma string e decodifique na sua aplicação.
- `content_type` (opcional): tipo de conteúdo do payload (veja as regras acima).
- Salvar um novo snapshot substitui o snapshot anterior daquele agregado.

Para ler o agregado:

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

- Sem `from_version`, a resposta traz o snapshot mais recente (ou `null` se não houver) seguido dos eventos gravados depois dele.
- Com `from_version`, o snapshot é ignorado (`null`) e os eventos começam naquela versão — usar `from_version=1` reconstrói o agregado desde o início.
- `limit`: máximo de eventos por chamada (`1000` por padrão, até `100000`). Para ler o restante, faça uma nova requisição com `from_version` igual à última versão retornada + 1.
- Em um cluster Raft ou Multi-Raft, qualquer nó responde: a leitura e o snapshot vão para o líder (no Multi-Raft, o líder do grupo da exchange).
- Uma exchange que não existe retorna `404`. Um agregado sem eventos retorna `200` com uma lista vazia.
- Os payloads são retornados como JSON quando o content type é JSON, como string quando forem texto UTF-8 válido e como `{"hex": "..."}` nos demais casos.

## Filas {#queues}

| Endpoint | Descrição |
|---|---|
| `GET /admin/queues/{q}/inspect` | Inspeção não destrutiva da fila: subfilas, entregas em andamento (*in-flight*), consumidores e DLQ (nada é consumido). |
| `GET /admin/queues/{q}/pending` | Eventos pendentes em ordem de entrega (`aggregate`, `skip`, `limit`). |
| `POST /admin/queues/{q}/purge` | Descarta todos os eventos pendentes da fila. |
| `POST /admin/queues/{q}/redrive` | Faz o redrive dos eventos da DLQ; corpo opcional `{"aggregate_id": "..."}` para reprocessar apenas um agregado. |

## Grupos de consumidores {#consumer-groups}

| Endpoint | Descrição |
|---|---|
| `GET /admin/consumer-groups` | Grupos de consumidores, membros, atribuição de partições, offsets confirmados e lag. |
| `PUT /admin/consumer-groups/{g}/offsets` | Reposiciona offsets do grupo: `{"exchange": "...", "partition": n?, "offset": "first" \| "last" \| "next" \| N \| {"timestamp_ms": T}}`. |
| `DELETE /admin/consumer-groups/{g}?exchange=X` | Remove um grupo de consumidores sem membros ativos. |

## Backups {#backups}

| Endpoint | Descrição |
|---|---|
| `POST /admin/backup` | Dispara um backup incremental em `--backup-dir/<name>` (corpo opcional `{"name": "..."}`, padrão `default`). |
| `GET /admin/backups` | Lista os backups existentes e seu conteúdo. |

## Cluster {#cluster}

| Endpoint | Descrição |
|---|---|
| `GET /admin/cluster` | Modo do cluster (`single-node`, `postgres` ou `raft`), nó que atendeu à requisição, líder e época (termo do Raft); no Multi-Raft, cada grupo com líder, termo, índices e réplicas. |
| `GET /admin/cluster/members` | Membros do Raft: líder, votantes, *learners* e operações em andamento. |
| `POST /admin/cluster/members` | Adiciona um nó ao cluster: `{"node_id", "raft", "amqp", "admin", "grpc"}` (retorna `202`). |
| `DELETE /admin/cluster/members/{id}` | Remove um nó do cluster (recusado se não houver maioria ativa). |
| `POST /admin/cluster/members/{id}/resync` | Ressincroniza a réplica de um nó. |
| `GET`, `POST /admin/groups/{g}/members`, `DELETE`, `POST .../{id}/resync` | Endpoints equivalentes por grupo no modo Multi-Raft. |
| `GET /admin/placement/{name}` | Multi-Raft: retorna a hash tag, o grupo e o líder de um nome. |
| `POST /admin/groups/{g}/transfer-leader/{node}` | Multi-Raft: transfere a liderança de um grupo para outro nó. |
