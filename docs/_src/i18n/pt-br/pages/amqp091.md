<!-- source: 30de9bbf218f -->
# AMQP 0-9-1 (Pika) {#amqp-0-9-1-pika}

O GuaraMQ fala AMQP 0-9-1 padrão, então o Pika e outros clientes de RabbitMQ funcionam sem alterações. O broker detecta o protocolo automaticamente na porta `5672`, permitindo que clientes AMQP 0-9-1 e AMQP 1.0 se conectem na mesma porta.

```python
import pika

params = pika.ConnectionParameters(
    "localhost",
    5672,
    credentials=pika.PlainCredentials("guest", "guest"),
    heartbeat=15,
)
conn = pika.Connection(params)
```

`pika.Connection` é a conexão thread-safe introduzida no Pika 1.5. `pika.BlockingConnection` também funciona, mas está obsoleta no Pika 1.5 e foi removida no Pika 2.0. Com `pika.Connection`, `confirm_delivery()` recebe um callback e os consumidores executam na própria thread (veja o [tutorial](tutorial.html) para um exemplo completo).

## O que é suportado {#what-is-supported}

| Área | Recursos suportados |
|---|---|
| Exchanges | `direct`, `fanout`, `topic` e `headers`; declaração, remoção e declaração passiva. Exchanges são sempre duráveis: `durable=false` e `auto-delete` são ignorados ([entenda o porquê](exchanges.html#declaring)). |
| Filas | Declaração (durável, exclusiva, `auto-delete` e com nome gerado pelo servidor), `bind`, `unbind`, `purge` e `delete`. |
| Publicação | `basic.publish`, `mandatory` + `basic.return` e publisher confirms (`confirm.select`). |
| Consumo | `basic.consume`, `basic.qos`, `basic.ack`, `basic.nack`, `basic.reject`, `basic.recover` e `basic.cancel`. |
| Transações | `tx.select`, `tx.commit` e `tx.rollback` (veja [Transações](transactions.html)). |
| Segurança | SASL PLAIN, TLS (AMQPS) e TLS mútuo. |
| Heartbeats | Negociados na conexão; conexões com heartbeat `0` são recusadas. |

Não suportados: `basic.get` e bindings de exchange para exchange.

## Headers de controle {#control-headers}

O GuaraMQ adiciona ordenação por agregado, controle otimista de concorrência e idempotência por meio de headers AMQP padrão, dispensando um SDK próprio. Na publicação, use estes headers:

| Header | Função na publicação |
|---|---|
| `x-aggregate-id` | Identifica o agregado ao qual o evento pertence (obrigatório, a menos que a exchange desabilite essa exigência). |
| `x-expected-version` | Verificação otimista de concorrência contra a versão atual do agregado. |
| `x-message-id` | Chave de idempotência para evitar duplicidades (a propriedade AMQP `message_id` também funciona). |

Na entrega, o GuaraMQ inclui `x-event-version`, `x-global-offset` e `x-lock-epoch` nos headers da mensagem. Veja a referência completa em [Argumentos e headers](arguments.html).

## Erros comuns {#errors-you-may-see}

Erros de protocolo e rejeições de domínio são traduzidos diretamente para confirmações e exceções de canal padrão do AMQP 0-9-1:

| Situação | O que o cliente recebe |
|---|---|
| `x-expected-version` desatualizado | `basic.nack` (com publisher confirms habilitados) |
| `x-aggregate-id` ausente | `basic.nack` (com publisher confirms), ou fechamento do canal sem eles |
| Publicação em uma exchange inexistente | Canal fechado com `404` |
| Permissão insuficiente | Canal fechado com `403` |
| Falha de pré-condição (argumento inválido, `tx` + confirm no mesmo canal, etc.) | Canal fechado com `406` |
| Disco quase cheio (circuit breaker) | Publicações recusadas até haver espaço disponível novamente |

!!! tip "Dica"
    Habilite os publisher confirms. Uma confirmação do GuaraMQ garante que o evento já foi gravado em disco ou confirmado pelo quórum do cluster.

Próximo: [AMQP 1.0](amqp10.html).
