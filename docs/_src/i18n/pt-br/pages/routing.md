<!-- source: 79048039de9b -->
# Tipos de exchange e roteamento {#exchange-types-and-routing}

O GuaraMQ suporta os quatro tipos padrão de exchange do AMQP, funcionando exatamente como você já conhece do RabbitMQ. A diferença fundamental está no que acontece na publicação: toda exchange grava o evento primeiro no seu log durável e só depois roteia ponteiros leves para as filas correspondentes. Como o log da exchange é a fonte de verdade, as mensagens não são duplicadas entre filas e qualquer fila vinculada depois pode fazer replay do histórico diretamente desse log.

| Tipo | Roteia para filas cujo binding... |
|---|---|
| `direct` | tem a chave exatamente igual à routing key da mensagem |
| `fanout` | existe (entrega para toda fila vinculada, ignorando a routing key) |
| `topic` | tem um padrão compatível com a routing key (`*` casa com uma palavra; `#` casa com zero ou mais palavras) |
| `headers` | tem argumentos compatíveis com os headers da mensagem (`x-match: all` exige todos os headers; `x-match: any` exige pelo menos um) |

```python
ch.exchange_declare("events", "topic", durable=True)
ch.queue_bind("eu-orders", "events", "order.*.eu")
ch.queue_bind("everything", "events", "#")
```

## A exchange padrão {#the-default-exchange}

Assim como no RabbitMQ, você pode publicar diretamente na exchange padrão (`""`) usando o nome da fila de destino como routing key. No GuaraMQ, a exchange padrão também é respaldada por um log durável.

## Mensagens não roteáveis {#unroutable-messages}

Se nenhuma fila corresponder ao evento, ele ainda assim é gravado no log da exchange. Dessa forma, uma fila vinculada mais tarde com `x-replay-from` consegue recuperar esses eventos normalmente. Quando você publica com `mandatory=True`, o broker também envia o `basic.return` padrão do AMQP para avisar que nenhuma fila recebeu a mensagem naquele momento.

## Exchange headers {#headers-exchange}

Uma exchange do tipo `headers` faz o roteamento com base nos headers da mensagem em vez de usar a routing key:

```python
ch.exchange_declare("docs", "headers", durable=True)
ch.queue_bind("pdf-eu", "docs", arguments={"x-match": "all", "format": "pdf", "region": "eu"})
ch.queue_bind("any-pdf", "docs", arguments={"x-match": "any", "format": "pdf"})
```

Ao fazer replay de um binding com `x-replay-from`, o GuaraMQ reavalia os headers de cada evento histórico no log. O resultado é exatamente o mesmo que você teria se a fila estivesse vinculada desde o início.

## O que não é suportado {#what-is-not-supported}

- Bindings de exchange para exchange (`exchange.bind`).
- `basic.get` (consumo pontual sob demanda): use `basic.consume` ou leia o log diretamente com um [consumidor de stream](streams.html).

Próximo: [partições](partitions.html).
