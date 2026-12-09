<!-- source: 4bd706bddb33 -->
# Transações {#transactions}

O problema clássico: você consome um evento, faz um trabalho, publica o resultado e confirma a entrada. Se cair entre a publicação e o ack, a entrada volta: o resultado é publicado duas vezes. Se cair antes da publicação, você precisa que a entrada volte. As transações AMQP resolvem isso: as publicações e os acks de um canal são aplicados juntos, no `tx.commit`.

```python
ch.tx_select()
for method, props, body in ch.consume("orders.in", inactivity_timeout=1):
    if method is None:
        break
    ch.basic_publish("invoices", "created", make_invoice(body),
                     pika.BasicProperties(headers={"x-aggregate-id": props.headers["x-aggregate-id"]}))
    ch.basic_ack(method.delivery_tag)
    ch.tx_commit()          # or ch.tx_rollback(): nothing published, the input stays pending
```

Consumir → processar → publicar, **exatamente uma vez**.

## O que o commit faz {#what-commit-does}

1. Confere se cada entrega confirmada ainda é sua (a trava dela não expirou).
2. Dá um message id a cada publicação que não tem um.
3. Grava uma *intenção* (as publicações mais a identidade das entregas confirmadas) num log interno, `amq.gmq.tx`.
4. Aplica as publicações e espera que fiquem duráveis.
5. Só então aplica os acks.
6. Marca a intenção como concluída.

## Se algo quebrar {#if-something-breaks}

| O que acontece | Resultado |
|---|---|
| Queda antes do passo 3 | Nada aconteceu: a entrada é entregue de novo, nada foi publicado |
| Queda depois do passo 3 | A próxima inicialização (ou o próximo líder Raft) termina o commit antes de aceitar clientes. As publicações são deduplicadas, os acks são idempotentes |
| Uma publicação é recusada (ex. um conflito de versão) | Os acks não são aplicados: a entrada volta. Nunca há perda; no pior caso, at-least-once |
| A trava da entrada expirou (`x-ack-timeout-ms`) | O commit falha (o canal fecha com 406) e nada é publicado |
| `tx_rollback()` | As publicações em buffer são descartadas, as entregas confirmadas voltam a ficar sem ack |

## Regras {#rules}

- `tx.select` e `confirm.select` não podem ser usados no mesmo canal (como no AMQP).
- Nacks e rejects dentro de uma transação são aplicados depois do commit.
- No [Multi-Raft](multi-raft.html), toda exchange e fila de uma transação precisa estar no mesmo grupo (mesma hash tag).
- A visibilidade é por exchange: outro consumidor pode ver a primeira publicação de um commit um instante antes da segunda.

Próximo: [AMQP 0-9-1 (Pika)](amqp091.html).
