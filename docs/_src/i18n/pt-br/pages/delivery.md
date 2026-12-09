<!-- source: fff1c4178231 -->
# Entrega e confirmações (acks) {#delivery-and-acknowledgements}

O GuaraMQ é **at-least-once**. Um evento pode ser entregue de novo depois da queda de um consumidor, de um ack perdido, de um timeout da trava ou de uma troca de líder. Isso é normal, e o broker avisa quando acontece.

## Acks, nacks e timeouts {#acks-nacks-and-timeouts}

| Você faz | O broker faz |
|---|---|
| `basic.ack` | Avança o agregado; o próximo evento dele pode ser entregue |
| `basic.nack(requeue=True)` | Entrega o evento de novo (conta como nova tentativa) |
| `basic.nack(requeue=False)` / `basic.reject` | Manda o evento para as dead letters na hora |
| Nada durante `x-ack-timeout-ms` | Pega o evento de volta e o entrega de novo (conta como nova tentativa) |
| O canal ou a conexão fecha | Os eventos sem ack voltam na hora |

Depois de `x-max-retries` entregas, o evento vira dead letter (veja [Dead letters e redrive](dead-letters.html)).

## Headers em toda entrega {#headers-on-every-delivery}

| Header | O que é |
|---|---|
| `x-aggregate-id` | O agregado |
| `x-event-version` | A versão do evento dentro do agregado |
| `x-global-offset` | A posição do evento no log da exchange |
| `x-lock-epoch` | Token de fencing desta entrega (veja abaixo) |

Uma entrega que é nova tentativa vem com a flag AMQP `redelivered` ligada.

## Consumidores zumbis e `x-lock-epoch` {#zombie-consumers-and-x-lock-epoch}

Imagine: um consumidor congela numa pausa longa de GC, a trava dele expira, o evento vai para outro consumidor, e então o primeiro acorda e manda o ack. Quem vence?

Cada entrega traz um token de fencing, `x-lock-epoch = (leader_epoch << 32) | sequence`. Um ack com um token antigo é ignorado, então um consumidor zumbi não consegue concluir um trabalho que não é mais dele. Se o seu consumidor grava num banco de dados, guarde o token junto com o seu progresso e recuse escritas com um token mais antigo. O [middleware de consumidor em Python](consumer-middleware.html) faz exatamente isso.

## Deduplicando no consumidor {#deduplicating-on-the-consumer-side}

Como a ordem é por agregado, deduplicar é barato: guarde a última versão processada de cada agregado e ignore tudo com versão menor ou igual a ela.

```python
last = db.last_version(props.headers["x-aggregate-id"])
if props.headers["x-event-version"] <= last:
    ch.basic_ack(method.delivery_tag)   # already done, just ack
    return
```

!!! tip "Dica"
    Se você precisa que o resultado do processamento seja publicado exatamente uma vez (consumir → processar → publicar), use [transações](transactions.html) em vez de deduplicar mais adiante.

Próximo: [dead letters e redrive](dead-letters.html).
