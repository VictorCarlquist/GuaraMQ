# Exchange types and routing

GuaraMQ supports the four standard AMQP exchange types, and they work just as you would expect from RabbitMQ. The key architectural difference is what happens on publish: every exchange writes the event to its durable log first, and only then routes lightweight pointers to matching queues. Because the exchange log is the source of truth, messages are never duplicated across queues, and any queue bound later can replay past events from the same log.

| Type | Routes to queues whose binding... |
|---|---|
| `direct` | key exactly matches the message's routing key |
| `fanout` | exists (delivers to every bound queue, ignoring routing keys) |
| `topic` | pattern matches the routing key (`*` matches one word; `#` matches zero or more words) |
| `headers` | arguments match the message headers (`x-match: all` requires every header to match; `x-match: any` requires at least one) |

```python
ch.exchange_declare("events", "topic", durable=True)
ch.queue_bind("eu-orders", "events", "order.*.eu")
ch.queue_bind("everything", "events", "#")
```

## The default exchange

Just like in RabbitMQ, you can publish directly to the default exchange (`""`) using the target queue's name as the routing key. In GuaraMQ, the default exchange is backed by a durable log as well.

## Unroutable messages

When an event matches no bound queues, GuaraMQ still appends it to the exchange log. That way, a queue bound later with `x-replay-from` can still catch up on those events. If you publish with `mandatory=True`, the broker also sends back the standard AMQP `basic.return` notification so the publisher knows no queue matched at publish time.

## Headers exchange

A `headers` exchange routes based on message header attributes rather than a routing key:

```python
ch.exchange_declare("docs", "headers", durable=True)
ch.queue_bind("pdf-eu", "docs", arguments={"x-match": "all", "format": "pdf", "region": "eu"})
ch.queue_bind("any-pdf", "docs", arguments={"x-match": "any", "format": "pdf"})
```

When you replay a binding with `x-replay-from`, GuaraMQ re-evaluates the headers of every historical event in the log. The queue receives the exact same set of events it would have seen if it had been bound from the very beginning.

## What is not supported

- Exchange-to-exchange bindings (`exchange.bind`).
- `basic.get` (pulling a single message on demand): use `basic.consume`, or read the log directly with a [stream consumer](streams.html).

Next: [partitions](partitions.html).
