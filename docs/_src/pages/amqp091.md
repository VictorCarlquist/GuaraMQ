# AMQP 0-9-1 (Pika)

GuaraMQ speaks standard AMQP 0-9-1, so Pika and other RabbitMQ clients work without modification. The broker automatically detects the protocol on port `5672`, allowing AMQP 0-9-1 and AMQP 1.0 clients to connect on the same port.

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

`pika.Connection` is the thread-safe connection introduced in Pika 1.5. `pika.BlockingConnection` also works, though it is deprecated in Pika 1.5 and removed in Pika 2.0. With `pika.Connection`, `confirm_delivery()` accepts a callback and consumers run on their own thread (see the [tutorial](tutorial.html) for a complete walkthrough).

## What is supported

| Area | Supported features |
|---|---|
| Exchanges | `direct`, `fanout`, `topic`, `headers`; declare, delete, and passive declare. Exchanges are always durable: `durable=false` and `auto-delete` are ignored ([why](exchanges.html#declaring)). |
| Queues | Declare (durable, exclusive, auto-delete, server-named), bind, unbind, purge, and delete. |
| Publishing | `basic.publish`, `mandatory` + `basic.return`, and publisher confirms (`confirm.select`). |
| Consuming | `basic.consume`, `basic.qos`, `basic.ack`, `basic.nack`, `basic.reject`, `basic.recover`, and `basic.cancel`. |
| Transactions | `tx.select`, `tx.commit`, and `tx.rollback` (see [Transactions](transactions.html)). |
| Security | SASL PLAIN, TLS (AMQPS), and mutual TLS. |
| Heartbeats | Negotiated at connection time; connections requesting heartbeat `0` are refused. |

Not supported: `basic.get` and exchange-to-exchange bindings.

## Control headers

GuaraMQ layers aggregate ordering, optimistic concurrency, and idempotency on top of standard AMQP headers, so you do not need a custom client library. When publishing, use these headers:

| Header | Purpose when publishing |
|---|---|
| `x-aggregate-id` | Identifies the aggregate the event belongs to (required unless the exchange disables it). |
| `x-expected-version` | Optimistic concurrency check against the aggregate's current version. |
| `x-message-id` | Idempotency key for deduplicating publishes (the standard AMQP `message_id` property also works). |

On delivery, GuaraMQ attaches `x-event-version`, `x-global-offset`, and `x-lock-epoch` to each message. See [Arguments and headers](arguments.html) for the full reference.

## Errors you may see

Protocol errors and domain rejections map directly to standard AMQP 0-9-1 confirmations and channel exceptions:

| Condition | What the client receives |
|---|---|
| Stale `x-expected-version` | `basic.nack` (with publisher confirms enabled) |
| Missing `x-aggregate-id` | `basic.nack` (with publisher confirms), or channel close without them |
| Publishing to a nonexistent exchange | Channel closes with `404` |
| Insufficient permissions | Channel closes with `403` |
| Precondition failure (invalid argument, mixing `tx` and confirms on one channel, etc.) | Channel closes with `406` |
| Disk almost full (circuit breaker) | Publishes are refused until disk space recovers |

!!! tip
    Enable publisher confirms. A confirmation from GuaraMQ guarantees that the event is written to disk or committed by the cluster quorum.

Next: [AMQP 1.0](amqp10.html).
