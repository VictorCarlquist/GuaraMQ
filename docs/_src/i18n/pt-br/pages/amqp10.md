<!-- source: 9b030399545d -->
# AMQP 1.0 {#amqp-10}

Clientes AMQP 1.0 (Qpid Proton, SDKs do Azure, .NET AMQP Lite e companhia) se conectam na mesma porta 5672. Os dois protocolos compartilham as mesmas exchanges, filas, agregados e DLQ: publique com AMQP 1.0, consuma com Pika, tudo funciona.

```python
from proton import Message
from proton.utils import BlockingConnection

conn = BlockingConnection("amqp://guest:guest@localhost:5672", heartbeat=10)
sender = conn.create_sender("/exchanges/orders/order.paid")
# group_sequence is the expected version: 0 for the first event of the aggregate.
sender.send(Message(body=b'{"status": "created"}', group_id="order-42", group_sequence=0))

receiver = conn.create_receiver("/queues/billing")
msg = receiver.receive(timeout=5)
receiver.accept()
conn.close()
```

## Como os conceitos se correspondem {#how-the-concepts-map}

| GuaraMQ | AMQP 1.0 |
|---|---|
| Publicar numa exchange | Link sender para `/exchanges/{name}` ou `/exchanges/{name}/{routing-key}` (também `/queues/{name}`) |
| Routing key | `subject` |
| Agregado / versão esperada / message id | `group_id` / `group_sequence` / `message_id`, ou `application_properties` `x-aggregate-id` / `x-expected-version` / `x-message-id` (as propriedades nativas vencem quando as duas estão presentes) |
| Headers de negócio | `application_properties` (chaves `x-` são metadados de controle) |
| Consumir | Link receiver de `/queues/{name}` (criada quando o link é `dynamic`) |
| Prefetch | `link-credit` (crédito 0 pausa as entregas) |
| Ack / nova tentativa / dead letter | `Accepted` / `Released` ou `Modified` / `Rejected` |
| Resultado da publicação | `Accepted`, ou `Rejected` com um motivo (ex. `guaramq:version-conflict`) |
| Token de fencing | `application_properties["x-lock-epoch"]` |
| Topologia | O nó `$management` |

## Regras {#rules}

- SASL `PLAIN` (ou `ANONYMOUS` com as credenciais guest padrão no modo de desenvolvimento).
- O cliente precisa enviar um `idle-time-out` maior que zero (heartbeats).
- Links de consumidor pré-confirmados (pre-settled) são recusados: o GuaraMQ sempre quer acks.
- Uma propriedade de controle que não pode ser lida é recusada (`Rejected`, `amqp:precondition-failed`), nunca ignorada: `x-expected-version` precisa ser um inteiro ≥ 0 (uma string numérica como `"5"` é aceita), `x-aggregate-id` e `group_id` uma string não vazia. As mesmas regras do AMQP 0-9-1.

Transações e offsets de stream são só do AMQP 0-9-1, por enquanto.

Próximo: [middleware de consumidor em Python](consumer-middleware.html).
