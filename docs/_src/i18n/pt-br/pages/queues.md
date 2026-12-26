<!-- source: 2b93f0cf51d6 -->
# Filas e agregados {#queues-and-aggregates}

Uma fila no GuaraMQ é um conjunto de ponteiros para logs de exchanges. Ela não guarda payloads: na hora de entregar, o evento é lido do log. Uma mensagem roteada para 10 filas ocupa espaço uma vez.

## Uma subfila por agregado {#one-sub-queue-per-aggregate}

Dentro de uma fila, os eventos são agrupados por `x-aggregate-id`. Cada agregado ganha a sua própria subfila, e a regra é simples:

> só a cabeça de cada subfila pode estar em voo.

Então o próximo evento de `order-42` só é entregue depois que o anterior recebe ack. Enquanto isso, `order-43`, `order-44` e todos os outros continuam fluindo para qualquer consumidor livre. Você tem ordem onde ela importa (dentro de um agregado) e paralelismo em todo o resto.

```
billing queue
├── order-42: [v3 in flight] → v4 → v5   (waits for the ack of v3)
├── order-43: [v1 in flight]
└── order-44: [v8 in flight] → v9
```

`basic.qos(prefetch_count=N)` limita quantos **agregados** um consumidor tem em voo ao mesmo tempo.

## Modos de despacho {#dispatch-modes}

Definidos com o argumento de fila `x-dispatch-mode`:

| Modo | Comportamento |
|---|---|
| `dynamic` (padrão) | O próximo evento de um agregado vai para qualquer consumidor livre |
| `sticky` | Cada agregado fica com o mesmo consumidor (hashing consistente), bom para caches locais |

## Eventos sem agregado {#events-without-an-aggregate}

Nem tudo tem um agregado. Declare a exchange com `x-require-aggregate-id: false` e os eventos sem o header passam por uma via sem trava: consumidores competindo, sem ordem, sem espera.

```python
ch.exchange_declare("notifications", "fanout", durable=True,
                    arguments={"x-require-aggregate-id": False})
```

Eventos que têm um `x-aggregate-id` nessa exchange continuam com ordem por agregado.

## Replay do histórico {#replaying-history}

Uma fila nova normalmente começa com os eventos publicados depois do bind. Para receber o histórico, ligue com `x-replay-from`:

```python
ch.queue_bind("audit", "orders", "order.paid", arguments={"x-replay-from": 1})
```

A fila recebe todos os eventos que combinam a partir do offset 1, em ordem, e depois acompanha os novos. Os replays leem o log em segundo plano; `--replay-io-limit-mbps` evita que eles atrapalhem o tráfego ao vivo.

Numa fila que já consumiu parte desse histórico, o replay o entrega de novo: uma fila não se lembra de cada evento que confirmou, só do que ainda tem pendente. O replay guarda o próprio progresso: um reinício ou uma troca de líder no meio dele continua de onde parou.

## Memória {#memory}

Os payloads ficam no log. Uma fila guarda na RAM um ponteiro para cada evento pendente, algumas centenas de bytes cada, mas só até `--queue-resident-limit` ponteiros (100000 por padrão):

- Além do limite, o resto do backlog fica no log. A fila só lembra onde ele começa.
- À medida que os consumidores esvaziam a fila abaixo da metade do limite, ela lê a próxima parte de volta do log, pelos seus bindings.
- A ordem por agregado é a mesma de sem limite, e os restarts também: um restart carrega no máximo o limite e conta o resto.
- `queue.purge` cobre também a parte no log, e responde quando tudo foi confirmado.
- `broker_queue_messages_ready` conta o backlog inteiro; `broker_queue_paged_out` conta a parte que ainda está no log. Enquanto parte do backlog está no log, `broker_queue_active_aggregates` conta cada um desses eventos como um possível agregado, para o autoscaling enxergar o backlog.

`0` remove o limite: todo ponteiro pendente fica na RAM. Eventos confirmados não custam nada depois que a fila passa por eles, por mais agregados que ela tenha consumido.

O limite é por fila, então muitas filas com backlogs grandes ainda somam. Como última linha de defesa, as publicações são recusadas enquanto a memória do broker (RSS anônima: heap, não páginas de arquivo) estiver acima de `--memory-high-watermark`:

- Por padrão, o watermark é 80% do limite de memória do cgroup do contêiner. Sem limite, ele fica desligado; defina-o em bytes, ou `0` para desligá-lo.
- Publicações recusadas recebem `MEMORY_HIGH`: um `basic.nack` com confirms, o fechamento do canal (406) sem eles, e `amqp:resource-limit-exceeded` no AMQP 1.0.
- Os consumidores continuam sendo atendidos. Quando eles esvaziam as filas e a memória cai abaixo de 90% do watermark, as publicações voltam a ser aceitas.

Acompanhe `broker_memory_anon_rss_bytes` e crie um alerta para `broker_memory_circuit_breaker_tripped` (veja [Monitoramento](monitoring.html)).

## Argumentos de fila {#queue-arguments}

| Argumento | Padrão | O que faz |
|---|---|---|
| `x-max-retries` | 5 | Entregas antes de o evento ir para as dead letters |
| `x-ack-timeout-ms` | 30000 | Quanto tempo um consumidor pode segurar um evento antes de ele ser reentregue |
| `x-dispatch-mode` | `dynamic` | `dynamic` ou `sticky` |
| `x-dead-letter-exchange` | — | Para onde os eventos mortos são copiados (veja [Dead letters](dead-letters.html)) |
| `x-dead-letter-routing-key` | chave original | Routing key da cópia |
| `x-dlq-policy` | `cascade-aggregate` | `cascade-aggregate` ou `message-only` |

Filas duráveis sobrevivem a restarts; filas exclusivas e não duráveis, não (igual ao RabbitMQ).

Próximo: [entrega e confirmações](delivery.html).
