<!-- source: a2c4f478f9b6 -->
# Publicação idempotente {#idempotent-publishing}

Um publicador envia um evento e a conexão cai antes de a confirmação chegar. Ele foi gravado? Você não sabe, então envia de novo. Com o GuaraMQ, reenviar é seguro: dê ao evento um `x-message-id` e o reenvio é reconhecido e confirmado sem gravar duas vezes. Mesmo depois de um restart, de um `SIGKILL` ou de um failover.

```python
import uuid

msg_id = str(uuid.uuid4())   # generate once, reuse on every retry
ch.basic_publish("orders", "order.paid", body,
    pika.BasicProperties(message_id=msg_id, headers={"x-aggregate-id": "order-42"}))
```

A propriedade AMQP `message_id` funciona, e o header `x-message-id` também.

## Como um reenvio é reconhecido {#how-a-retry-is-recognized}

| Reenvio | Como | Por quanto tempo |
|---|---|---|
| Com `x-expected-version` | O evento do agregado na versão `expected + 1` tem o mesmo message id | O log inteiro |
| Sem `x-expected-version` | Um índice persistente de message ids | `x-idempotency-window-ms` (padrão 1 hora) |

Com `x-expected-version` é o mais robusto: a própria checagem de versão distingue o reenvio de um conflito de verdade, para sempre. Um message id diferente com a mesma versão desatualizada continua sendo um conflito.

## A janela {#the-window}

O índice de message ids é limpo por tempo, então o tamanho dele acompanha vazão × janela, não o tamanho do log. Defina a janela por exchange:

```python
ch.exchange_declare("orders", "direct", durable=True,
                    arguments={"x-idempotency-window-ms": 24 * 3600 * 1000})
```

`0` a desliga. Na frente do índice há um cache em memória por exchange (`--idempotency-cache-capacity`, 100000 ids por padrão).

## Um id, um evento {#one-id-one-event}

Um message id identifica um evento. Reutilizá-lo no mesmo agregado para um evento *novo* (outro `x-expected-version`, ou sem versão depois da janela) é um bug do produtor, e o broker o recusa com um nack (`PRECONDITION_FAILED`, "x-message-id ... already used by version N of aggregate ..."). Só essa publicação falha; as outras do mesmo group commit são gravadas normalmente.

Por quanto tempo o broker consegue pegar uma reutilização depende do conector:

| Conector | Reutilização recusada |
|---|---|
| PostgreSQL | Sempre (uma constraint `UNIQUE (exchange, aggregate_id, message_id)`) |
| fs_log, embedded_kv, hybrid | Enquanto o id está no cache em memória ou, para publicações sem `x-expected-version`, na janela. Depois disso, é gravado como um evento novo |

Use um id novo (um UUID) para cada evento novo, e o mesmo id só para reenviá-lo.

Próximo: [tipos de exchange e roteamento](routing.html).
