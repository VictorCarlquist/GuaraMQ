# Tutorial: your first app

In this quick walkthrough, you will publish a couple of events for an order and consume them strictly in sequence. Make sure you have a running GuaraMQ broker (see [Installation](install.html)) and install Pika 1.5 or newer:

```bash
pip install "pika>=1.5"
```

## Publishing

Save and run the script below to declare an exchange and a queue, bind them together, and publish two events for order `order-42`:

```python
import queue
import pika

credentials = pika.PlainCredentials("guest", "guest")
conn = pika.Connection(pika.ConnectionParameters("localhost", credentials=credentials))
ch = conn.channel()
ch.exchange_declare("orders", "direct", durable=True)
ch.queue_declare("billing", durable=True)
ch.queue_bind("billing", "orders", "order.paid")

# Publisher confirms arrive on Pika's I/O thread; forward them to this thread.
# GuaraMQ replies to every publish with an ack or nack.
confirms = queue.Queue()
ch.confirm_delivery(lambda frame: confirms.put(frame.method))

events = [b'{"status": "created"}', b'{"status": "paid"}']

# Every event belongs to an aggregate (in this case, an order). Events for the
# same aggregate are always delivered in order, one at a time.
for version, event in enumerate(events):
    ch.basic_publish(
        "orders", "order.paid", event,
        pika.BasicProperties(headers={
            "x-aggregate-id": "order-42",
            "x-expected-version": version,  # optional: optimistic concurrency check
        }),
    )

for _ in events:
    method = confirms.get(timeout=10)
    if not isinstance(method, pika.spec.Basic.Ack):
        raise SystemExit(f"Publish refused by broker (version conflict?): {method}")

conn.close()
```

!!! note "Login"
    `guest` / `guest` is the single default user in development mode, which is active whenever the broker runs without `--users-file` (it is also the default credential pair Pika sends if you omit `credentials`). If your broker is configured with a users file, pass a valid username and password here — otherwise the broker rejects the connection with `ACCESS_REFUSED`. See [Users, permissions and TLS](security.html).

Two headers drive GuaraMQ's Event Sourcing behavior in this example:

- **`x-aggregate-id`** identifies which aggregate the event belongs to. It is required by default (see [Queues and aggregates](queues.html) if you want to disable this requirement).
- **`x-expected-version`** is optional and provides optimistic concurrency control. Setting it to `N` tells the broker: *"accept this event only if the aggregate is currently at version `N`."* If another producer wrote first, GuaraMQ refuses the publish (returning a `basic.nack` when publisher confirms are enabled). For a brand-new aggregate, pass `0`.

Calling `confirm_delivery()` enables publisher confirms, meaning the broker only acknowledges a publish once the event is safely on disk (or committed by the cluster quorum). Because `basic_publish` returns immediately, the loop waits for one confirmation per event before closing the connection. A rejected publish — such as a version conflict — comes back as a `Basic.Nack`.

## Consuming

Now run a consumer to read from the `billing` queue:

```python
import threading
import pika

credentials = pika.PlainCredentials("guest", "guest")
conn = pika.Connection(pika.ConnectionParameters("localhost", credentials=credentials))
ch = conn.channel()
ch.basic_qos(prefetch_count=10)

def handle(ch, method, props, body):
    print(props.headers["x-aggregate-id"], props.headers["x-event-version"], body)
    ch.basic_ack(method.delivery_tag)

# Deliveries run on Pika's background thread; keep the main thread alive.
ch.basic_consume("billing", handle)
threading.Event().wait()
```

!!! note "Pika 1.5 and `BlockingConnection`"
    These examples use `pika.Connection`, the thread-safe connection introduced in Pika 1.5. `pika.BlockingConnection` still works with GuaraMQ, but Pika 1.5 deprecates it and Pika 2.0 removes it. If you are migrating older code, note that `confirm_delivery()` now takes a callback and `start_consuming()` is gone (consumers run on Pika's own thread).

You should see the following output:

```
order-42 1 b'{"status": "created"}'
order-42 2 b'{"status": "paid"}'
```

> Until event 1 is acknowledged, event 2 waits in line. Meanwhile, other orders continue flowing to available consumers without delay.

Notice that every delivered message includes extra headers added by the broker: `x-event-version` (the sequential version assigned to the aggregate), `x-global-offset` (the event's permanent position in the exchange log), and `x-lock-epoch` (a fencing token — see [Delivery and acknowledgements](delivery.html)).

## What just happened

1. The `orders` exchange appended both events to its log, flushed them to disk, and confirmed each publish.
2. The `billing` queue received two lightweight pointers (offsets) instead of copying the payloads.
3. Because both events belong to `order-42`, the queue held the second event back until the first one was acknowledged.

## Now try this

- **Run two consumers side by side.** Events for `order-42` are never handed to both consumers at once, while events for `order-43` can be processed concurrently.
- **Replay history into a new queue.** Bind a fresh queue with `arguments={"x-replay-from": 1}` and watch it receive the exchange's entire history, not just future events.
- **Explore the web console.** Open [http://localhost:8080/ui](console.html) and browse the `orders` exchange log directly.

Next: [how exchanges work](exchanges.html).
