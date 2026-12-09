<!-- source: 6d7c112b5f12 -->
# AMQP 0-9-1 (Pika) {#amqp-0-9-1-pika}

O GuaraMQ fala AMQP 0-9-1, então o Pika e outros clientes de RabbitMQ se conectam sem mudanças. O broker detecta o protocolo na porta 5672 (o AMQP 1.0 usa a mesma porta).

```python
import pika

params = pika.ConnectionParameters("localhost", 5672,
                                   credentials=pika.PlainCredentials("guest", "guest"),
                                   heartbeat=15)
conn = pika.Connection(params)
```

`pika.Connection` é a conexão thread-safe do Pika 1.5 em diante. `pika.BlockingConnection` também funciona, mas o Pika 1.5 a torna obsoleta e o Pika 2.0 a remove; com a conexão nova, `confirm_delivery()` recebe um callback e os consumidores rodam na própria thread (veja o [tutorial](tutorial.html)).

## O que é suportado {#what-is-supported}

| Área | Suportado |
|---|---|
| Exchanges | `direct`, `fanout`, `topic`, `headers`; declare, delete, declare passivo. Sempre duráveis: `durable=false` e `auto-delete` são ignorados ([por quê](exchanges.html#declaring)) |
| Filas | declare (durável, exclusiva, auto-delete, nome dado pelo servidor), bind, unbind, purge, delete |
| Publicação | `basic.publish`, `mandatory` + `basic.return`, publisher confirms (`confirm.select`) |
| Consumo | `basic.consume`, `basic.qos`, `basic.ack`, `basic.nack`, `basic.reject`, `basic.recover`, `basic.cancel` |
| Transações | `tx.select`, `tx.commit`, `tx.rollback` (veja [Transações](transactions.html)) |
| Segurança | SASL PLAIN, TLS (AMQPS) e TLS mútuo |
| Heartbeats | negociados; uma conexão com heartbeat 0 é recusada |

Não suportados: `basic.get` e bindings de exchange para exchange.

## Headers de controle {#control-headers}

Tudo o que é específico do GuaraMQ viaja em headers que você já sabe enviar:

| Header | Na publicação |
|---|---|
| `x-aggregate-id` | O agregado do evento (obrigatório, a menos que a exchange diga o contrário) |
| `x-expected-version` | Checagem otimista de versão |
| `x-message-id` | Chave de idempotência (a propriedade AMQP `message_id` também funciona) |

E na entrega você recebe `x-event-version`, `x-global-offset` e `x-lock-epoch`. A lista completa está em [Argumentos e headers](arguments.html).

## Erros que você pode ver {#errors-you-may-see}

| Situação | O que o cliente recebe |
|---|---|
| `x-expected-version` desatualizado | `basic.nack` (com confirms) |
| `x-aggregate-id` faltando | `basic.nack` (com confirms), ou o canal fecha sem eles |
| Publicar numa exchange que não existe | O canal fecha com 404 |
| Sem permissão | O canal fecha com 403 |
| Uma pré-condição (argumento inválido, tx + confirm no mesmo canal...) | O canal fecha com 406 |
| Disco quase cheio (circuit breaker) | As publicações são recusadas até haver espaço de novo |

!!! tip "Dica"
    Ligue os publisher confirms. Uma confirmação do GuaraMQ significa que o evento está em disco, ou confirmado pelo quórum do cluster.

Próximo: [AMQP 1.0](amqp10.html).
