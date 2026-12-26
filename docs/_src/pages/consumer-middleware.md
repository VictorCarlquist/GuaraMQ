# Python consumer middleware

Writing a reliable consumer that updates a SQL projection means handling duplicate deliveries, stale or out-of-order messages, atomic commits, and clean shutdowns. To keep that boilerplate out of your application code, the repository ships a small reference wrapper at `clients/python/guaramq_consumer.py` so your handler only needs to focus on business logic.

## What it guarantees

Inside the same SQL transaction as your projection update, the middleware enforces:

1. **Idempotency**: Records `(queue, aggregate_id, event_version)` in `processed_events`; duplicate deliveries are acknowledged and skipped automatically.
2. **Monotonic versions and fencing**: Rejects events older than the last processed version, or carrying an older `x-lock-epoch`, protecting your projection against stale zombie deliveries.
3. **Ack only after commit**: Sends the AMQP `ack` only after your SQL transaction commits, so a crash mid-transaction never loses an event.
4. **Graceful shutdown**: On `SIGTERM`, cancels the consumer, drains in-flight messages, and closes cleanly — ideal for Kubernetes rollouts.

## Using it

```python
import sqlite3
import pika
from guaramq_consumer import GuaraConsumer

db = sqlite3.connect("projection.db")
db.execute("CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, status TEXT)")
conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))

def handler(cursor, aggregate_id, version, props, body):
    # Runs inside the same transaction as the idempotency bookkeeping.
    cursor.execute(
        "INSERT OR REPLACE INTO orders(id, status) VALUES (?, ?)",
        (aggregate_id, body.decode()),
    )

GuaraConsumer(conn.channel(), "billing", db, handler, prefetch=10).run()
```

Your handler receives the open transaction's `cursor`, the `aggregate_id`, the `version`, the AMQP message `props`, and the raw `body`. For events without an aggregate (processed through the lock-free lane), `aggregate_id` and `version` are `None`. If the handler raises an exception, the wrapper rolls back the SQL transaction and nacks the event with requeue.

Because the wrapper drives the connection loop itself via `process_data_events`, it expects a channel from `pika.BlockingConnection`. Pika 1.5 deprecates `BlockingConnection`, though it continues to work until Pika 2.0; the wrapper will migrate to `pika.Connection` before then.

The wrapper works with any Python DB-API 2.0 connection. When using drivers such as `psycopg`, pass `paramstyle="%s"`. For fanout consumers that must see every version without gaps, pass `contiguous=True`. The source file is intentionally short and designed to be read and adapted to your own stack.

Next: [configuration](configuration.html).
