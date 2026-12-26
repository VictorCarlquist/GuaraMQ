<!-- source: 32e7bb79a3ad -->
# Dead letters e redrive {#dead-letters-and-redrive}

Nem todo evento consegue ser processado com sucesso: um bug na aplicação, dados inválidos ou uma dependência fora do ar por horas podem impedir o consumo. Depois de `x-max-retries` tentativas de entrega — ou de um `basic.reject` / `basic.nack(requeue=False)` explícito —, o broker move o evento para a dead-letter queue (DLQ).

## Quarentena: por que o agregado para {#quarantine-why-the-aggregate-stops}

Em Event Sourcing, a ordem dos eventos é essencial: se o evento 5 de `order-42` falhou, entregar o evento 6 aplicaria mudanças sobre um estado que nunca recebeu o evento 5, corrompendo silenciosamente o agregado. Para evitar esse problema, o GuaraMQ coloca o agregado inteiro em **quarentena** por padrão:

- O evento 5 é movido para a DLQ.
- Os eventos 6, 7 e quaisquer novos eventos de `order-42` também ficam retidos na DLQ, em ordem.
- Todos os outros agregados da fila continuam fluindo normalmente.

Esse comportamento padrão é definido pela política `x-dlq-policy: cascade-aggregate`. Se os eventos de um mesmo agregado forem independentes e puderem ser processados fora de ordem sem risco, configure `x-dlq-policy: message-only` na fila: apenas o evento com falha vai para a DLQ, e o agregado segue normalmente para o próximo.

## A DLQ também guarda ponteiros {#the-dlq-stores-pointers-too}

Assim como as filas comuns, a DLQ armazena ponteiros leves para o log da exchange — sem duplicar payloads —, acompanhados do motivo da falha, do número de tentativas e do horário. Os motivos possíveis são:

- `max_retries_exceeded`: o evento atingiu `x-max-retries` entregas sem receber `ack`.
- `rejected_no_requeue`: o consumidor rejeitou o evento explicitamente sem reenfileirá-lo.
- `ack_timeout`: o tempo de `ack` expirou na última tentativa de entrega.
- `preceding_event_dead_lettered`: o evento foi retido na DLQ porque um evento anterior do mesmo agregado entrou em quarentena.

Se você configurar `x-dead-letter-exchange` na fila, o GuaraMQ também publica uma cópia do evento nessa exchange com estes headers de diagnóstico:

| Header | Valor |
|---|---|
| `x-original-queue` | A fila em que o evento falhou |
| `x-original-exchange` | A exchange de origem do evento |
| `x-dlq-reason` | O motivo da ida para a DLQ |
| `x-retry-count` | Quantidade total de tentativas de entrega |
| `x-failed-at` | Momento da falha (timestamp AMQP) |

## Redrive {#redrive}

Depois de corrigir o bug ou restabelecer a dependência, faça o redrive do agregado em quarentena — ou de toda a fila — pela Admin API:

```bash
curl -X POST localhost:8080/admin/queues/billing/redrive \
     -H 'content-type: application/json' -d '{"aggregate_id": "order-42"}'
```

O agregado entra no estado `draining`: seus eventos na DLQ são reentregues na ordem original e, assim que a DLQ esvazia para ele, o agregado retorna ao fluxo normal. Se você omitir `aggregate_id` do corpo da requisição, todos os agregados em quarentena da fila passam pelo redrive.

Você também pode inspecionar a DLQ de cada fila, consultar os motivos das falhas e acionar o redrive por agregado diretamente no [console web](console.html).

## Métricas para acompanhar {#metrics-to-watch}

Acompanhe `broker_queue_quarantined_aggregates`, `broker_queue_dlq_pointers` e `broker_queue_dead_lettered_total` (veja [Monitoramento](monitoring.html)). Como um agregado em quarentena geralmente significa um cliente ou fluxo parado, configure um alerta para `broker_queue_quarantined_aggregates`.

Próximo: [publicação idempotente](idempotency.html).
