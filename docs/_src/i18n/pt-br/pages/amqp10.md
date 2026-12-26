<!-- source: b511e65407ea -->
# AMQP 1.0 {#amqp-10}

Clientes AMQP 1.0 — como Qpid Proton, SDKs do Azure e .NET AMQP Lite — se conectam na mesma porta `5672` usada pelo AMQP 0-9-1. Os dois protocolos compartilham exatamente as mesmas exchanges, filas, agregados e DLQs, funcionando de forma totalmente interoperável: você pode publicar eventos via AMQP 1.0 e consumi-los com Pika, ou vice-versa.

```python
from proton import Message
from proton.utils import BlockingConnection

conn = BlockingConnection("amqp://guest:guest@localhost:5672", heartbeat=10)
sender = conn.create_sender("/exchanges/orders/order.paid")
# group_sequence define a versão esperada: 0 para o primeiro evento do agregado.
sender.send(Message(body=b'{"status": "created"}', group_id="order-42", group_sequence=0))

receiver = conn.create_receiver("/queues/billing")
msg = receiver.receive(timeout=5)
receiver.accept()
conn.close()
```

## Mapeamento de conceitos {#how-the-concepts-map}

Diferente do AMQP 0-9-1, o AMQP 1.0 organiza a comunicação em torno de links, endereços e propriedades da mensagem. A tabela abaixo mostra como cada conceito do GuaraMQ é representado no AMQP 1.0:

| Conceito no GuaraMQ | Equivalente no AMQP 1.0 |
|---|---|
| Publicar em uma exchange | Link sender para `/exchanges/{name}` ou `/exchanges/{name}/{routing-key}` (ou diretamente para `/queues/{name}`) |
| Routing key | Propriedade `subject` da mensagem |
| Agregado / versão esperada / message ID | Propriedades nativas `group_id` / `group_sequence` / `message_id`, ou `application_properties` `x-aggregate-id` / `x-expected-version` / `x-message-id` (as propriedades nativas têm prioridade quando ambas estão presentes) |
| Headers de negócio | `application_properties` (chaves com prefixo `x-` são reservadas para metadados de controle) |
| Consumir | Link receiver em `/queues/{name}` (a fila é criada automaticamente quando o link é `dynamic`) |
| Prefetch | `link-credit` (crédito `0` pausa as entregas) |
| Ack / nova tentativa / dead-letter | `Accepted` / `Released` ou `Modified` / `Rejected` |
| Resultado da publicação | `Accepted`, ou `Rejected` com um motivo de erro (por exemplo, `guaramq:version-conflict`) |
| Token de fencing | `application_properties["x-lock-epoch"]` |
| Topologia | Nó `$management` |

## Regras {#rules}

Leve em conta estes requisitos e regras de validação ao conectar clientes AMQP 1.0:

- **Autenticação**: SASL `PLAIN` (ou `ANONYMOUS` com as credenciais padrão `guest` no modo de desenvolvimento).
- **Heartbeats**: o cliente deve informar um `idle-time-out` maior que zero.
- **Confirmação explícita**: links de consumidor *pre-settled* (pré-confirmados) são recusados — o GuaraMQ exige acks explícitos.
- **Validação estrita de propriedades de controle**: propriedades de controle inválidas nunca são ignoradas; a publicação é recusada com `Rejected` (`amqp:precondition-failed`), seguindo as mesmas regras do AMQP 0-9-1. Especificamente, `x-expected-version` deve ser um inteiro ≥ 0 (strings numéricas como `"5"` são aceitas), e `x-aggregate-id` e `group_id` devem ser strings não vazias.

Transações e offsets de stream são suportados apenas via AMQP 0-9-1 por enquanto.

Próximo: [Middleware de consumidor em Python](consumer-middleware.html).
