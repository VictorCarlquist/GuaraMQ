<!-- source: 894835801914 -->
# Transações {#transactions}

Considere o problema clássico de consumir, processar e publicar: seu serviço lê um evento, executa uma lógica de negócio, publica o resultado e confirma a entrada com um ack. Se o processo cair entre a publicação e o ack, o evento de entrada volta a ser entregue e o resultado acaba sendo publicado duas vezes. Já se cair antes da publicação, a entrada *precisa* voltar para que o trabalho não se perca.

As transações AMQP resolvem isso aplicando todas as publicações e acks de um canal de forma atômica no momento do `tx.commit`:

```python
ch.tx_select()
for method, props, body in ch.consume("orders.in", inactivity_timeout=1):
    if method is None:
        break
    ch.basic_publish("invoices", "created", make_invoice(body),
                     pika.BasicProperties(headers={"x-aggregate-id": props.headers["x-aggregate-id"]}))
    ch.basic_ack(method.delivery_tag)
    ch.tx_commit()          # ou ch.tx_rollback(): nada é publicado e a entrada continua pendente
```

Consumir → processar → publicar, **exatamente uma vez**.

## O que o commit faz {#what-commit-does}

Quando `tx.commit` é chamado, o GuaraMQ executa um protocolo de seis etapas para garantir atomicidade mesmo em caso de falhas:

1. Verifica se cada entrega confirmada ainda pertence a este consumidor (ou seja, se o lock da entrega não expirou).
2. Atribui um message id a cada publicação que ainda não tenha um, permitindo deduplicação segura durante uma eventual recuperação.
3. Grava uma *intenção* — contendo as publicações e a identidade das entregas confirmadas — em um log interno, o `amq.gmq.tx`.
4. Aplica as publicações e aguarda até que sejam persistidas com segurança.
5. Somente depois que as publicações já estão persistidas, aplica os acks.
6. Marca a intenção como concluída.

## Se algo quebrar {#if-something-breaks}

| O que acontece | Resultado |
|---|---|
| Queda antes do passo 3 | Nada aconteceu: nenhuma publicação foi feita e a entrada é entregue novamente |
| Queda depois do passo 3 | Na recuperação, a próxima inicialização (ou o próximo líder Raft) conclui o commit antes de aceitar clientes. As publicações são deduplicadas e os acks são idempotentes |
| Uma publicação é recusada (ex.: conflito de versão) | Os acks não são aplicados e a entrada volta para a fila. Nunca há perda de dados — no pior caso, o comportamento cai para *at-least-once* |
| O lock da entrada expirou (`x-ack-timeout-ms`) | O commit falha (o canal fecha com erro `406`) e nada é publicado |
| `tx_rollback()` | As publicações acumuladas na transação são descartadas e as entregas confirmadas voltam ao estado sem ack |

## Regras {#rules}

- `tx.select` e `confirm.select` não podem ser usados no mesmo canal (regra padrão do AMQP).
- Nacks e rejects emitidos dentro de uma transação são aplicados depois do commit.
- No [Multi-Raft](multi-raft.html), todas as exchanges e filas envolvidas em uma transação precisam estar no mesmo grupo Raft (compartilhar a mesma hash tag).
- A visibilidade é por exchange: outro consumidor pode enxergar a primeira publicação de um commit um instante antes de a segunda aparecer.

Próximo: [AMQP 0-9-1 (Pika)](amqp091.html).
