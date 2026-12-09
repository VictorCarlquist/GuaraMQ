<!-- source: 95fd2e693a65 -->
# Dead letters e redrive {#dead-letters-and-redrive}

Alguns eventos simplesmente não funcionam: um bug, dados ruins, uma dependência fora do ar por horas. Depois de `x-max-retries` entregas (ou de um `basic.reject`), o evento vira uma dead letter.

## Quarentena: por que o agregado para {#quarantine-why-the-aggregate-stops}

Aqui está a pegadinha do Event Sourcing: se o evento 5 de `order-42` falhou, entregar o evento 6 aplicaria mudanças em cima de um estado que nunca recebeu o evento 5. Por isso, por padrão, o agregado inteiro entra em **quarentena**:

- o evento 5 vai para a DLQ;
- os eventos 6, 7, ... de `order-42`, inclusive os futuros, esperam na DLQ também, em ordem;
- todos os outros agregados continuam fluindo normalmente.

Essa é a política `cascade-aggregate` (padrão). Se os seus eventos são independentes, use `x-dlq-policy: message-only`: só o evento que falhou é movido e o agregado segue com o próximo.

## A DLQ também guarda ponteiros {#the-dlq-stores-pointers-too}

Dead letters são ponteiros para o log, como todo o resto, com o motivo, o número de tentativas e o horário. Os motivos são `max_retries_exceeded`, `rejected_no_requeue`, `ack_timeout` e `preceding_event_dead_lettered` (um evento que esperava atrás de um em quarentena). Se você definir `x-dead-letter-exchange`, uma cópia do evento também é publicada lá, com estes headers:

| Header | Valor |
|---|---|
| `x-original-queue` | A fila onde ele morreu |
| `x-original-exchange` | A exchange de onde ele veio |
| `x-dlq-reason` | Por quê |
| `x-retry-count` | Quantas entregas |
| `x-failed-at` | Quando (timestamp AMQP) |

## Redrive {#redrive}

Corrigiu o bug? Faça o redrive do agregado (ou da fila inteira):

```bash
curl -X POST localhost:8080/admin/queues/billing/redrive \
     -H 'content-type: application/json' -d '{"aggregate_id": "order-42"}'
```

O agregado vai para o estado `draining`: os seus eventos mortos são entregues de novo, em ordem, e quando a DLQ fica vazia para ele, ele volta ao normal. Sem `aggregate_id`, todos os agregados em quarentena da fila passam pelo redrive.

O [console web](console.html) mostra a DLQ de cada fila com os motivos, e tem um botão de redrive por agregado.

## Métricas para acompanhar {#metrics-to-watch}

`broker_queue_quarantined_aggregates`, `broker_queue_dlq_pointers` e `broker_queue_dead_lettered_total` (veja [Monitoramento](monitoring.html)). Um agregado em quarentena significa um cliente esperando, então crie um alerta para isso.

Próximo: [publicação idempotente](idempotency.html).
