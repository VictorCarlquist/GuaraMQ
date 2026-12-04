# AMQP 0-9-1 (Pika)

GuaraMQ speaks AMQP 0-9-1, so Pika and other RabbitMQ clients connect without changes. The broker detects the protocol on port 5672 (AMQP 1.0 uses the same port).

```python
import pika

params = pika.ConnectionParameters("localhost", 5672,
                                   credentials=pika.PlainCredentials("guest", "guest"),
                                   heartbeat=15)
conn = pika.Connection(params)
```

`pika.Connection` is the thread-safe connection of Pika 1.5 and newer. `pika.BlockingConnection` works too, but Pika 1.5 deprecates it and Pika 2.0 removes it; with the new connection, `confirm_delivery()` takes a callback and consumers run on their own thread (see the [tutorial](tutorial.html)).

## What is supported

| Area | Supported |
|---|---|
| Exchanges | `direct`, `fanout`, `topic`, `headers`; declare, delete, passive declare. Always durable: `durable=false` and `auto-delete` are ignored ([why](exchanges.html#declaring)) |
| Queues | declare (durable, exclusive, auto-delete, server-named), bind, unbind, purge, delete |
| Publishing | `basic.publish`, `mandatory` + `basic.return`, publisher confirms (`confirm.select`) |
| Consuming | `basic.consume`, `basic.qos`, `basic.ack`, `basic.nack`, `basic.reject`, `basic.recover`, `basic.cancel` |
| Transactions | `tx.select`, `tx.commit`, `tx.rollback` (see [Transactions](transactions.html)) |
| Security | SASL PLAIN, TLS (AMQPS) and mutual TLS |
| Heartbeats | negotiated; a connection with heartbeat 0 is refused |

Not supported: `basic.get` and exchange-to-exchange bindings.

## Control headers

Everything GuaraMQ-specific travels in headers you already know how to send:

| Header | When publishing |
|---|---|
| `x-aggregate-id` | The aggregate of the event (required unless the exchange says otherwise) |
| `x-expected-version` | Optimistic version check |
| `x-message-id` | Idempotency key (the AMQP `message_id` property works too) |

And on delivery you get `x-event-version`, `x-global-offset` and `x-lock-epoch`. The full list is in [Arguments and headers](arguments.html).

## Errors you may see

| Situation | What the client gets |
|---|---|
| Stale `x-expected-version` | `basic.nack` (with confirms) |
| Missing `x-aggregate-id` | `basic.nack` (with confirms), or the channel closes without them |
| Publishing to an exchange that does not exist | Channel closes with 404 |
| No permission | Channel closes with 403 |
| A precondition (bad argument, tx + confirm on one channel...) | Channel closes with 406 |
| Disk almost full (circuit breaker) | Publishes are refused until there is space again |

!!! tip
    Turn on publisher confirms. A confirm from GuaraMQ means the event is on disk, or committed by the cluster quorum.

Next: [AMQP 1.0](amqp10.html).
