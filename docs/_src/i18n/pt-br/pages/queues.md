<!-- source: 0e59d00e1644 -->
# Filas e agregados {#queues-and-aggregates}

No GuaraMQ, uma fila é um conjunto de ponteiros leves para logs de exchanges, e não uma cópia das mensagens. A fila nunca duplica payloads: na hora de entregar uma mensagem, o broker lê o evento diretamente do log da exchange. Um evento roteado para 10 filas ocupa espaço em disco uma única vez.

## Uma subfila por agregado {#one-sub-queue-per-aggregate}

Dentro de cada fila, os eventos são agrupados por `x-aggregate-id`. Cada agregado ganha sua própria subfila lógica, regida por uma regra simples:

> apenas o primeiro evento de cada subfila pode ficar em processamento (*in-flight*) por vez.

Assim, o próximo evento de `order-42` só é entregue depois que o anterior recebe `ack`. Enquanto isso, `order-43`, `order-44` e todos os demais agregados continuam fluindo em paralelo para qualquer consumidor livre. Você garante ordenação estrita onde ela importa (dentro do mesmo agregado) e paralelismo total no restante do sistema.

```
fila billing
├── order-42: [v3 em processamento] → v4 → v5   (aguarda o ack de v3)
├── order-43: [v1 em processamento]
└── order-44: [v8 em processamento] → v9
```

Com `basic.qos(prefetch_count=N)`, você limita quantos **agregados** um mesmo consumidor pode manter em processamento simultaneamente.

## Modos de despacho {#dispatch-modes}

Defina como os agregados são distribuídos entre consumidores usando o argumento de fila `x-dispatch-mode`:

| Modo | Comportamento |
|---|---|
| `dynamic` (padrão) | O próximo evento de um agregado pode ir para qualquer consumidor livre |
| `sticky` | Cada agregado permanece associado ao mesmo consumidor via hashing consistente, ideal para aproveitar caches locais |

## Eventos sem agregado {#events-without-an-aggregate}

Nem todo caso de uso exige ordenação por agregado. Ao declarar a exchange com `x-require-aggregate-id: false`, eventos publicados sem o header `x-aggregate-id` seguem por uma via sem travas: consumidores competindo livremente, sem ordenação nem espera.

```python
ch.exchange_declare("notifications", "fanout", durable=True,
                    arguments={"x-require-aggregate-id": False})
```

Eventos publicados nessa mesma exchange que *incluam* `x-aggregate-id` continuam recebendo ordenação estrita por agregado.

## Replay do histórico {#replaying-history}

Por padrão, uma fila recém-vinculada recebe apenas os eventos publicados depois da criação do binding. Para consumir o histórico anterior, crie o binding com `x-replay-from`:

```python
ch.queue_bind("audit", "orders", "order.paid", arguments={"x-replay-from": 1})
```

A fila recebe todos os eventos correspondentes ao binding a partir do offset 1, em ordem, e depois passa a acompanhar os novos eventos em tempo real.

Os replays leem o log em segundo plano por meio de uma fila dedicada de leitura histórica (*historical read lane*): no máximo `--io-historical-reads` leituras históricas executam simultaneamente no broker, independentemente de quantas filas estejam fazendo replay, preservando o desempenho das publicações e entregas ao vivo (veja [Escritas, leituras ao vivo e histórico](storage.html#writes-live-reads-and-history)). A flag `--replay-io-limit-mbps` também permite limitar a taxa de leitura em megabytes por segundo.

Quando vários replays rodam ao mesmo tempo, eles compartilham essa faixa por ordem de chegada (FIFO): cada replay avança mais devagar, sem prejudicar o caminho de escrita. Acompanhe a métrica `broker_storage_reads_waiting{lane="historical"}` para observar leituras históricas enfileiradas.

Em uma fila que já consumiu parte desse histórico, o replay entrega esses eventos novamente: uma fila guarda apenas o que ainda está pendente, não o histórico completo de tudo o que já recebeu `ack`. O replay guarda o próprio progresso: depois de um reinício ou de uma troca de líder, continua de onde parou.

## Memória {#memory}

Como os payloads ficam no log da exchange, a fila mantém em RAM apenas um ponteiro para cada evento pendente — algumas centenas de bytes por mensagem —, e mesmo esses ponteiros são limitados por `--queue-resident-limit` (padrão: `100000` ponteiros por fila):

- Acima desse limite, o restante do backlog permanece no log; a fila guarda apenas a posição onde a parte paginada começa.
- Conforme os consumidores esvaziam a fila abaixo da metade do limite, o broker carrega o próximo trecho de volta do log usando os bindings da fila.
- A ordenação por agregado e o comportamento em reinicializações não mudam: ao reiniciar, a fila carrega no máximo `--queue-resident-limit` ponteiros na RAM e contabiliza o restante.
- `queue.purge` também abrange a parte armazenada no log e só responde quando tudo tiver sido confirmado.
- `broker_queue_messages_ready` contabiliza o backlog completo, enquanto `broker_queue_paged_out` indica a parcela que ainda está no log. Enquanto houver eventos paginados no log, `broker_queue_active_aggregates` conta cada um desses eventos como um agregado em potencial, garantindo que o autoscaling enxergue o acúmulo.

Definir `--queue-resident-limit` como `0` remove o limite e mantém todos os ponteiros pendentes em RAM. Eventos já confirmados não consomem memória depois que a fila avança além deles, independentemente de quantos agregados a fila já tenha processado.

Como o limite é por fila, várias filas com backlogs grandes ainda podem somar um uso significativo de RAM. Como última linha de defesa contra falta de memória (OOM), o broker passa a recusar novas publicações enquanto a memória anônima RSS (heap do processo, desconsiderando o cache de páginas de arquivo do sistema operacional) estiver acima de `--memory-high-watermark`:

- Por padrão, o limite (*watermark*) corresponde a 80% do limite de memória do cgroup do contêiner. Sem limite de cgroup, o recurso fica desativado; informe um valor em bytes para configurá-lo ou `0` para desativá-lo.
- Publicações recusadas retornam `MEMORY_HIGH`: um `basic.nack` quando *publisher confirms* estão ativos, o fechamento do canal (`406`) quando não estão, e `amqp:resource-limit-exceeded` no AMQP 1.0.
- Os consumidores continuam sendo atendidos normalmente. Assim que eles drenarem as filas e a memória cair abaixo de 90% do limite configurado, as publicações voltam a ser aceitas.

Monitore `broker_memory_anon_rss_bytes` e configure alertas para `broker_memory_circuit_breaker_tripped` (veja [Monitoramento](monitoring.html)).

## Argumentos de fila {#queue-arguments}

Configure o comportamento de uma fila passando estes argumentos no `queue.declare`:

| Argumento | Padrão | O que faz |
|---|---|---|
| `x-max-retries` | `5` | Número de tentativas de entrega antes de mover o evento para a DLQ |
| `x-ack-timeout-ms` | `30000` | Tempo máximo que um consumidor pode manter um evento sem `ack` antes da reentrega |
| `x-dispatch-mode` | `dynamic` | Estratégia de atribuição aos consumidores: `dynamic` ou `sticky` |
| `x-dead-letter-exchange` | — | Exchange opcional para onde cópias de eventos enviados à DLQ são publicadas (veja [Dead letters](dead-letters.html)) |
| `x-dead-letter-routing-key` | chave original | Routing key usada nas cópias enviadas à dead-letter exchange |
| `x-dlq-policy` | `cascade-aggregate` | Política de isolamento de falhas: `cascade-aggregate` ou `message-only` |

Filas duráveis sobrevivem a reinicializações do broker; filas exclusivas e não duráveis, não (seguindo o mesmo comportamento do RabbitMQ).

Próximo: [entrega e confirmações](delivery.html).
