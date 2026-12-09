<!-- source: 98e3ec5a770e -->
# Tipos de exchange e roteamento {#exchange-types-and-routing}

Os quatro tipos de exchange do AMQP funcionam como você conhece do RabbitMQ. A diferença é que todos eles gravam primeiro num log e só depois roteiam ponteiros.

| Tipo | Roteia para as filas cujo binding... |
|---|---|
| `direct` | tem a chave igual à routing key |
| `fanout` | existe (toda fila ligada) |
| `topic` | tem um padrão que combina com a routing key (`*` = uma palavra, `#` = zero ou mais) |
| `headers` | tem argumentos que combinam com os headers da mensagem (`x-match: all` ou `any`) |

```python
ch.exchange_declare("events", "topic", durable=True)
ch.queue_bind("eu-orders", "events", "order.*.eu")
ch.queue_bind("everything", "events", "#")
```

## A exchange padrão {#the-default-exchange}

Publicar em `""` com o nome da fila como routing key funciona, como no RabbitMQ. Ela também é um log.

## Mensagens não roteáveis {#unroutable-messages}

Se nenhuma fila combina, o evento ainda assim é gravado no log (para que uma fila ligada mais tarde com `x-replay-from` possa recebê-lo). Com `mandatory=True`, você também recebe o `basic.return` de sempre.

## Exchange headers {#headers-exchange}

```python
ch.exchange_declare("docs", "headers", durable=True)
ch.queue_bind("pdf-eu", "docs", arguments={"x-match": "all", "format": "pdf", "region": "eu"})
ch.queue_bind("any-pdf", "docs", arguments={"x-match": "any", "format": "pdf"})
```

O replay de um binding (`x-replay-from`) reavalia os headers de cada evento histórico, então o resultado é o mesmo que teria se a fila estivesse lá desde o começo.

## O que não é suportado {#what-is-not-supported}

- Bindings de exchange para exchange (`exchange.bind`).
- `basic.get` (puxar uma mensagem): use `basic.consume`, ou leia o log com um [consumidor de stream](streams.html).

Próximo: [partições](partitions.html).
