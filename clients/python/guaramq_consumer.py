"""Lightweight consumer middleware for GuaraMQ + Pika (section 7.5 contract).

It enforces, inside the projection's own SQL transaction:

1. Transactional idempotency: `(queue, aggregate_id, event_version)` is
   recorded in `processed_events`; duplicates are ACKed and skipped.
2. Monotonic version + fencing validation: `last_version < event_version`
   and `last_lock_epoch <= x-lock-epoch` (contiguous `last_version + 1` only
   when `contiguous=True`, i.e. unfiltered Fanout consumers).
3. ACK only after COMMIT.
4. Graceful shutdown: on SIGTERM it sends `Basic.Cancel`, drains in-flight
   messages and closes the connection cleanly.

Works with any DB-API 2.0 connection that supports `?` placeholders
(sqlite3 by default); pass `paramstyle="%s"` for psycopg.
"""

import logging
import signal

LOG = logging.getLogger("guaramq.consumer")

SCHEMA = [
    """CREATE TABLE IF NOT EXISTS processed_events (
        queue TEXT NOT NULL, aggregate_id TEXT NOT NULL, event_version BIGINT NOT NULL,
        PRIMARY KEY (queue, aggregate_id, event_version))""",
    """CREATE TABLE IF NOT EXISTS aggregate_cursor (
        queue TEXT NOT NULL, aggregate_id TEXT NOT NULL,
        last_version BIGINT NOT NULL, last_lock_epoch BIGINT NOT NULL,
        PRIMARY KEY (queue, aggregate_id))""",
]


class StaleDelivery(Exception):
    """Zombie write (older version or older fencing token): rejected."""


class GuaraConsumer:
    def __init__(self, channel, queue, db, handler, prefetch=10, contiguous=False, paramstyle="?"):
        self.channel = channel
        self.queue = queue
        self.db = db
        self.handler = handler
        self.contiguous = contiguous
        self.p = paramstyle
        self._stopping = False
        self._tag = None
        cur = db.cursor()
        for stmt in SCHEMA:
            cur.execute(stmt)
        db.commit()
        channel.basic_qos(prefetch_count=prefetch)

    def _q(self, sql):
        return sql.replace("?", self.p)

    def process(self, method, props, body):
        """Applies one delivery atomically; returns True if the handler ran."""
        h = props.headers or {}
        agg = h.get("x-aggregate-id")
        version = h.get("x-event-version")
        epoch = h.get("x-lock-epoch", 0)
        cur = self.db.cursor()
        try:
            if agg is None:
                # Lock-free lane message: no ordering contract.
                self.handler(cur, None, None, props, body)
                self.db.commit()
                return True
            cur.execute(self._q("SELECT 1 FROM processed_events WHERE queue=? AND aggregate_id=? AND event_version=?"),
                        (self.queue, agg, version))
            if cur.fetchone():
                self.db.rollback()
                return False  # duplicate redelivery: just ACK
            cur.execute(self._q("SELECT last_version, last_lock_epoch FROM aggregate_cursor WHERE queue=? AND aggregate_id=?"),
                        (self.queue, agg))
            row = cur.fetchone()
            if row:
                last_version, last_epoch = row
                ok_version = version == last_version + 1 if self.contiguous else version > last_version
                if not ok_version or epoch < last_epoch:
                    raise StaleDelivery(f"{agg}: v{version}/epoch {epoch} after v{last_version}/epoch {last_epoch}")
                cur.execute(self._q("UPDATE aggregate_cursor SET last_version=?, last_lock_epoch=? "
                                    "WHERE queue=? AND aggregate_id=? AND last_version < ? AND last_lock_epoch <= ?"),
                            (version, epoch, self.queue, agg, version, epoch))
                if cur.rowcount == 0:
                    raise StaleDelivery(f"{agg}: concurrent zombie write")
            else:
                cur.execute(self._q("INSERT INTO aggregate_cursor VALUES (?, ?, ?, ?)"), (self.queue, agg, version, epoch))
            cur.execute(self._q("INSERT INTO processed_events VALUES (?, ?, ?)"), (self.queue, agg, version))
            self.handler(cur, agg, version, props, body)
            self.db.commit()
            return True
        except Exception:
            self.db.rollback()
            raise

    def _on_message(self, ch, method, props, body):
        try:
            self.process(method, props, body)
            ch.basic_ack(method.delivery_tag)  # ACK only after COMMIT
        except StaleDelivery as e:
            LOG.warning("discarding zombie delivery: %s", e)
            ch.basic_ack(method.delivery_tag)
        except Exception:
            LOG.exception("handler failed; NACK with requeue")
            ch.basic_nack(method.delivery_tag, requeue=True)

    def stop(self, *_):
        """SIGTERM: only flags the loop. Pika is not thread-safe nor reentrant,
        so `Basic.Cancel` is sent from the consumer loop itself."""
        self._stopping = True

    def run(self, install_sigterm=True):
        if install_sigterm:
            signal.signal(signal.SIGTERM, self.stop)
        self._tag = self.channel.basic_consume(self.queue, self._on_message, auto_ack=False)
        conn = self.channel.connection
        while not self._stopping:
            conn.process_data_events(time_limit=0.2)
        # Stop receiving new aggregates, drain in-flight ACKs, then close.
        self.channel.basic_cancel(self._tag)
        conn.process_data_events(time_limit=0.5)
        self.channel.close()
        conn.close()
