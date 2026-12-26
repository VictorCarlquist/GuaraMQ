"""A small shop that looks for bugs in the broker.

Services exchange events the way an application would, while things go wrong:
the broker is killed, consumers disconnect and nack, S3 goes away. Everything
that was confirmed is written down, and at the end compared with what the
queues, the replays and the log itself returned.

    exchanges                           queues
    shop.orders    topic, durable       q.billing   orders                      (1)
    shop.payments  direct, durable      q.shipping  orders + payments           (2)
    shop.stock     fanout, NOT durable  q.audit     orders + payments + stock   (3)
    shop.notices   topic, NOT durable   q.panel     notices                     (1)
                                        q.fraud     payments, rejects them all  (1)
                                        q.screen    notices, queue not durable  (1)
                                        q.archive   orders + payments + notices, read only
                                                    after closing time, during an S3 outage

Three more exchanges delete their events after 3 seconds (`x-retention-ms`):

    shop.sessions  fanout, NOT durable  q.sessions  read all day: gets everything, then it is deleted
    shop.carts     fanout, durable      q.carts     read after closing time: nothing it needs is deleted
    shop.clicks    fanout, NOT durable  q.clicks    the same, but `x-retention-force` deletes anyway

And one keeps only its newest 48 KiB (`x-retention-bytes`):

    shop.visits    fanout, NOT durable  q.visits    read all day: gets everything, whatever was deleted

It starts its own broker, on free ports and in a temporary directory:

    python tests/app/shop.py                    # needs S3 (MinIO) for tiering
    python tests/app/shop.py --seed 7 --seconds 30 --calm

Exit code 1, with the list of what is wrong, if a check fails. `--seed`
repeats the same decisions, not the same timing.
"""

import argparse
import base64
import collections
import hashlib
import json
import os
import random
import re
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path

import pika
from pika.exceptions import AMQPError, NackError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "e2e"))
from conftest import BrokerProcess  # noqa: E402
from s3_faults import KEY, S3, SECRET, Proxy, keys, s3  # noqa: E402

ORDERS, PAYMENTS, STOCK, NOTICES, DEAD = "shop.orders", "shop.payments", "shop.stock", "shop.notices", "shop.dead"
SESSIONS, CARTS, CLICKS = EXPIRING = "shop.sessions", "shop.carts", "shop.clicks"
VISITS, VISITS_LIMIT = "shop.visits", 48 << 10
RETAINED = (*EXPIRING, VISITS)
SMALL = {"x-segment-max-bytes": 16384}
EXCHANGES = {
    ORDERS: ("topic", True, SMALL),
    PAYMENTS: ("direct", True, {**SMALL, "x-cold-compression-codec": "zstd"}),
    STOCK: ("fanout", False, {**SMALL, "x-partitions": 2}),
    NOTICES: ("topic", False, {**SMALL, "x-require-aggregate-id": False, "x-compression-codec": "lz4"}),
    SESSIONS: ("fanout", False, {**SMALL, "x-retention-ms": 3000}),
    CARTS: ("fanout", True, {**SMALL, "x-retention-ms": 3000}),
    CLICKS: ("fanout", False, {**SMALL, "x-retention-ms": 3000, "x-retention-force": True}),
    VISITS: ("fanout", False, {**SMALL, "x-retention-bytes": VISITS_LIMIT}),
    DEAD: ("fanout", False, {"x-require-aggregate-id": False}),
}
# Many retries: nacks and crashes here are not the message's fault.
PATIENT = {"x-max-retries": 1000}
QUEUES = {
    "q.billing": (True, PATIENT, [(ORDERS, "order.created")]),
    "q.shipping": (True, PATIENT, [(ORDERS, "order.updated"), (PAYMENTS, "payment.approved")]),
    "q.audit": (True, {**PATIENT, "x-dispatch-mode": "sticky"},
                [(ORDERS, "order.#"), (PAYMENTS, "payment.approved"), (PAYMENTS, "payment.declined"), (STOCK, "")]),
    "q.panel": (True, PATIENT, [(NOTICES, "notice.*")]),
    "q.fraud": (True, {"x-dead-letter-exchange": DEAD, "x-dlq-policy": "message-only"}, [(PAYMENTS, "payment.declined")]),
    # Default retries: nothing here nacks, so nothing may reach its DLQ.
    "q.archive": (True, {}, [(ORDERS, "#"), (PAYMENTS, "payment.approved"), (NOTICES, "notice.#")]),
    "q.screen": (False, {}, [(NOTICES, "notice.*")]),
}
QUEUES["q.sessions"] = (True, PATIENT, [(SESSIONS, "")])
QUEUES["q.carts"] = (True, {}, [(CARTS, "")])
QUEUES["q.clicks"] = (True, {}, [(CLICKS, "")])
QUEUES["q.visits"] = (True, PATIENT, [(VISITS, "")])
UNREAD = {"q.screen", "q.archive", "q.carts", "q.clicks"}  # during the day
PREFETCH = 20


def body_of(event_id):
    """The body follows from the id, so any reader can check it."""
    noise = hashlib.sha256(event_id.encode()).hexdigest()
    return json.dumps({"id": event_id, "noise": noise * 6}).encode()


def matches(binding, exchange, key):
    x, pattern = binding
    if x != exchange:
        return False
    if EXCHANGES[x][0] == "fanout":
        return True
    if pattern == "#":
        return True
    rx = "".join(r"(\..*)?" if p == ".#" else r"[^.]+" if p == "*" else re.escape(p)
                 for p in re.split(r"(\.#|\*)", pattern))
    return re.fullmatch(rx, key) is not None


Got = collections.namedtuple("Got", "exchange id offset version redelivered aggregate key")


class Shop:
    def __init__(self, opts):
        self.opts, self.rng = opts, random.Random(opts.seed)
        self.dir = tempfile.mkdtemp(prefix="guaramq-shop-")
        self.proxy = Proxy()
        self.bucket = f"gmq-shop-{os.getpid()}-{opts.seed}"
        self.broker = BrokerProcess(self.dir, [
            "--s3-endpoint", self.proxy.url, "--s3-bucket", self.bucket,
            "--s3-access-key", KEY, "--s3-secret-key", SECRET, "--tiering-keep-local-segments", "1",
            "--cold-compaction-interval-ms", "150", "--batch-cache-bytes", "0", "--tiering-cache-bytes", "1",
            "--retention-interval-ms", "300",
            *opts.broker_arg,
        ], binary=opts.binary)
        self.lock = threading.Lock()
        self.sent = {x: {} for x in EXCHANGES}           # exchange -> id -> (key, aggregate)
        self.tried = {}                                  # id -> when it was first sent
        self.starts = {x: [] for x in RETAINED}          # exchange -> [(when, first offset of the log)]
        self.got = collections.defaultdict(list)         # queue -> [Got]
        self.nacks = collections.Counter()
        self.disruptions = collections.Counter()         # queue or "broker" -> how many
        self.drop = set()                                # queues whose consumer must disconnect
        self.replays = {}                                # queue -> (bindings, {exchange: from})
        self.stop_publishing, self.stop = threading.Event(), threading.Event()
        self.bugs, self.threads = [], []

    # ------------------------------------------------------------ plumbing

    def bug(self, text):
        with self.lock:
            self.bugs.append(text)
        print(f"  BUG  {text}", flush=True)

    def say(self, text):
        print(f"[{time.time() - self.t0:5.1f}s] {text}", flush=True)

    def channel(self, prefetch=PREFETCH):
        ch = self.broker.connect(heartbeat=10).channel()
        ch.confirm_delivery()
        ch.basic_qos(prefetch_count=prefetch)
        return ch

    def declare(self, ch):
        for x, (kind, durable, arguments) in EXCHANGES.items():
            ch.exchange_declare(x, kind, durable=durable, arguments=arguments)
        for q in QUEUES:
            self.declare_queue(ch, q)

    def declare_queue(self, ch, q):
        durable, arguments, bindings = QUEUES[q]
        ch.queue_declare(q, durable=durable, arguments=arguments)
        for x, key in bindings:
            ch.queue_bind(q, x, key)

    def publish(self, ch, x, key, event_id, aggregate):
        """Returns once confirmed. A retry has the same message id, so the
        event must be in the log once, however many times it was sent."""
        headers = {"x-aggregate-id": aggregate} if aggregate else {}
        self.tried.setdefault(event_id, time.time())
        ch.basic_publish(x, key, body_of(event_id), pika.BasicProperties(message_id=event_id, headers=headers))
        with self.lock:
            self.sent[x][event_id] = (key, aggregate)

    def service(self, name, loop):
        """Runs `loop(channel)` in a thread, reconnecting when it breaks."""
        def run():
            while not self.stop.is_set():
                try:
                    ch = self.channel()
                    if loop(ch):
                        return
                    ch.connection.close()
                except (AMQPError, OSError) as e:
                    if isinstance(e, pika.exceptions.ChannelClosedByBroker):
                        self.bug(f"{name}: channel closed by the broker: {e}")
                    self.stop.wait(0.3)
                except Exception as e:  # the service itself is broken
                    self.bug(f"{name}: {type(e).__name__}: {e}")
                    return
        t = threading.Thread(target=run, name=name, daemon=True)
        t.start()
        self.threads.append(t)
        return t

    def http(self, path, method="GET", body=None):
        """After S3 did not answer, the broker leaves it alone for 10 s: a read
        that needs it fails until then, also when S3 is already back."""
        end = time.time() + 40
        while True:
            status, r = self.broker.http(path, method, body)
            paused = status == 500 and "storage unavailable" in str(r) and self.proxy.mode == "ok"
            if not paused or time.time() > end:
                return status, r
            time.sleep(1)

    # ------------------------------------------------------------ services

    def customers(self, n):
        """Orders, their updates, stock movements and notices."""
        rng = random.Random(self.opts.seed * 100 + n)
        todo, count = collections.deque(), [0]

        def loop(ch):
            while not self.stop_publishing.is_set():
                if not todo:
                    o = f"{n}-{count[0]}"
                    count[0] += 1
                    todo.append((ORDERS, "order.created", f"created-{o}", f"order-{o}"))
                    for u in range(rng.randrange(3)):
                        todo.append((ORDERS, "order.updated", f"updated-{o}-{u}", f"order-{o}"))
                    todo.append((STOCK, "", f"stock-{o}", f"sku-{rng.randrange(8)}"))
                    for x in RETAINED:
                        todo.append((x, "", f"{x[5:]}-{o}", f"user-{rng.randrange(5)}"))
                    todo.append((NOTICES, "notice.email", f"notice-{o}", rng.choice([None, f"user-{rng.randrange(5)}"])))
                self.publish(ch, *todo[0])
                todo.popleft()
            return True
        return loop

    def consumer(self, q, handle, nacks=True):
        rng = random.Random(f"{self.opts.seed}{q}")

        def loop(ch):
            for m, p, data in ch.consume(q, inactivity_timeout=0.2):
                if self.stop.is_set():
                    return True
                if q in self.drop:
                    self.drop.discard(q)
                    self.disruptions[q] += 1
                    ch.connection._impl._transport and ch.connection._impl._transport.abort()
                    raise pika.exceptions.ConnectionClosed(0, "dropped on purpose")
                if m is None:
                    continue
                self.receive(q, m, p, data)
                if nacks and not self.opts.calm and rng.random() < 0.02:
                    self.nacks[q] += 1
                    ch.basic_nack(m.delivery_tag, requeue=True)
                    continue
                handle(ch, m, p)
        return loop

    def receive(self, q, m, p, data):
        h = p.headers or {}
        event_id = p.message_id
        if data != body_of(event_id or ""):
            self.bug(f"{q}: body of {event_id} ({m.exchange} offset {h.get('x-global-offset')}) is not what was published")
        self.got[q].append(Got(m.exchange, event_id, h.get("x-global-offset"), h.get("x-event-version"),
                               m.redelivered, h.get("x-aggregate-id"), m.routing_key))

    def billing(self, ch, m, p):
        o = p.message_id.removeprefix("created-")
        verdict = "declined" if int(o.split("-")[1]) % 10 == 7 else "approved"
        self.publish(ch, PAYMENTS, f"payment.{verdict}", f"payment-{o}", f"order-{o}")
        ch.basic_ack(m.delivery_tag)

    def shipping(self, ch, m, p):
        if m.exchange == PAYMENTS:
            o = p.message_id.removeprefix("payment-")
            self.publish(ch, ORDERS, "order.shipped", f"shipped-{o}", f"order-{o}")
        ch.basic_ack(m.delivery_tag)

    def accept(self, ch, m, p):
        ch.basic_ack(m.delivery_tag)

    def refuse(self, ch, m, p):
        """Fraud team: rejects everything until `open_fraud` is set."""
        if self.redriving:
            ch.basic_ack(m.delivery_tag)
        else:
            ch.basic_reject(m.delivery_tag, requeue=False)

    # ------------------------------------------------------------ trouble

    def new_replay(self):
        """A queue on 1, 2 or 3 exchanges that asks for their history, from
        the start or from the middle, while they are being written."""
        n = len(self.replays)
        xs = self.rng.sample([ORDERS, PAYMENTS, NOTICES, STOCK], n % 3 + 1)
        q, start = f"q.replay.{n}", {}
        ch = self.channel()
        ch.queue_declare(q, durable=True, arguments=PATIENT)
        bindings = []
        for x in xs:
            head = self.head(x)
            start[x] = self.rng.choice([1, max(1, head // 2)]) if x != STOCK else 1
            for key in {ORDERS: ["order.#"], PAYMENTS: ["payment.approved", "payment.declined"],
                        NOTICES: ["notice.email"], STOCK: [""]}[x]:
                ch.queue_bind(q, x, key, arguments={"x-replay-from": start[x]})
                bindings.append((x, key))
        ch.connection.close()
        self.replays[q] = (bindings, start)
        self.service(q, self.consumer(q, self.accept))
        return f"replay {q}: " + ", ".join(f"{x} from {o}" for x, o in start.items())

    def head(self, x):
        return self.http(f"/admin/exchanges/{x}/events?limit=1")[1]["head"]

    def start_of(self, x):
        """First offset still in the log."""
        start = self.http(f"/admin/exchanges/{x}/events?from=1&limit=1")[1]["log_start"]
        self.starts[x].append((time.time(), start))
        return start

    def watch_expiring(self):
        """Notes, all day, how far each log was already deleted."""
        while not self.stop.wait(0.2):
            for x in RETAINED:
                try:
                    self.start_of(x)
                except (OSError, KeyError, TypeError, ValueError):
                    pass  # the broker is down

    def kill_broker(self):
        self.disruptions["broker"] += 1
        self.broker.kill()
        time.sleep(self.rng.random())
        self.broker.start()
        return "broker killed (SIGKILL) and started"

    def s3_trouble(self):
        mode = self.rng.choice(["refuse", "503", "cut", "hang", "slow"])
        self.proxy.mode = mode
        time.sleep(self.rng.uniform(1, 3))
        self.proxy.heal()
        return f"S3 in trouble for a while: {mode}"

    def replay_without_s3(self):
        mode = self.proxy.mode = self.rng.choice(["refuse", "503", "cut"])
        try:
            what = self.new_replay()
            time.sleep(2)
        finally:
            self.proxy.heal()
        return f"{what}; S3 down meanwhile ({mode})"

    def start_without_s3(self):
        self.disruptions["broker"] += 1
        self.broker.kill()
        mode = self.proxy.mode = self.rng.choice(["refuse", "503", "hang"])
        try:
            self.broker.start()
            time.sleep(1)
        except RuntimeError as e:
            reason = [l for l in str(e).splitlines() if "fatal" in l][-1:] or str(e)[-200:]
            self.bug(f"the broker does not start with S3 down ({mode}): {reason}")
            self.proxy.heal()
            self.broker.start()
        finally:
            self.proxy.heal()
        return f"broker killed, and started with S3 down ({mode})"

    def disconnect(self):
        q = self.rng.choice([q for q in QUEUES if q not in UNREAD])
        self.drop.add(q)
        return f"connection of {q} dropped"

    def redeclare(self):
        ch = self.channel()
        self.declare(ch)
        ch.connection.close()
        return "everything declared again"

    # ------------------------------------------------------------ checks

    def settle(self, timeout=60, idle=UNREAD):
        """Waits for the queues to be empty; what remains is stuck."""
        end, left = time.time() + timeout, None
        while time.time() < end:
            stats = {s["queue"]: s for s in self.http("/admin/queues")[1]}
            left = {q: (s["messages_ready"], s["in_flight"]) for q, s in stats.items()
                    if s["messages_ready"] + s["in_flight"] and q not in idle}
            if not left:
                return
            time.sleep(0.3)
        self.bug(f"queues never got empty in {timeout} s (ready, in flight): {left}")

    def dump(self, x):
        """The whole log, through the admin API."""
        out = []
        for part in range(EXCHANGES[x][2].get("x-partitions", 1)):
            at, last = 1, self.start_of(x) - 1 if x in RETAINED else 0
            while at:
                status, r = self.http(f"/admin/exchanges/{x}/events?partition={part}&from={at}&limit=500")
                if status != 200:
                    self.bug(f"{x}: reading the log at {at}: HTTP {status} {r}")
                    break
                for e in r["events"]:
                    if e["offset"] != last + 1:
                        self.bug(f"{x}[{part}]: offset {last} is followed by {e['offset']}")
                    last = e["offset"]
                    out.append(e)
                at = r["next"]
            if last != r.get("head"):
                self.bug(f"{x}[{part}]: the log ends at {last}, its head is {r.get('head')}")
        return out

    def check_log(self, x):
        log = self.logs[x] = self.dump(x)
        times = collections.Counter(e["message_id"] for e in log)
        lost = set(self.sent[x]) - set(times)
        if lost:
            self.bug(f"{x}: {len(lost)} confirmed events are not in the log, e.g. {sorted(lost)[:3]}")
        twice = [i for i, n in times.items() if n > 1]
        if twice:
            self.bug(f"{x}: {len(twice)} events are in the log more than once, e.g. {twice[:3]}")
        versions = collections.defaultdict(list)
        for e in log:
            if e["aggregate_id"]:
                versions[e["aggregate_id"]].append(e["version"])
        for a, v in versions.items():
            if v != list(range(1, len(v) + 1)):
                self.bug(f"{x}: versions of {a} are {v[:20]}")
                break

    def check_queue(self, q, bindings, start=None):
        got = self.got[q]
        # An event published but not confirmed is allowed, a missing one is not.
        want = {(x, e["message_id"]) for x in {b[0] for b in bindings} for e in self.logs[x]
                if any(matches(b, x, e["routing_key"]) for b in bindings) and e["offset"] >= (start or {}).get(x, 1)}
        have = collections.Counter((g.exchange, g.id) for g in got)
        lost, extra = want - set(have), set(have) - want
        if lost:
            self.bug(f"{q}: {len(lost)} of {len(want)} events never arrived, e.g. {sorted(lost)[:3]}")
        if extra:
            self.bug(f"{q}: {len(extra)} events that it should not get, e.g. {sorted(extra)[:3]}")
        again = sum(have.values()) - len(have)
        breaks = self.disruptions[q] + self.disruptions["broker"]
        allowed = self.nacks[q] + breaks * PREFETCH
        if again > allowed:
            self.bug(f"{q}: {again} repeated deliveries, but only {allowed} can be explained")
        seen, last = set(), {}
        for g in got:
            if (g.exchange, g.id) in seen:
                continue
            seen.add((g.exchange, g.id))
            if g.aggregate:
                k = (g.exchange, g.aggregate)
                if g.version <= last.get(k, 0):
                    self.bug(f"{q}: {g.exchange} {g.aggregate}: version {g.version} came after {last[k]}")
                last[k] = g.version
        n = len({b[0] for b in bindings})
        self.say(f"{q}: {len(want)} events from {n} exchange(s), {again} repeated (up to {allowed} expected)")

    def segments(self, x):
        d = Path(self.dir) / "exchanges" / x / "segments"
        return sorted({int(f.name.split(".")[0]) for f in d.iterdir() if f.name[0].isdigit()})

    def only_in_s3(self, x):
        """Offsets whose segment has no local copy."""
        d, bases = Path(self.dir) / "exchanges" / x / "segments", self.segments(x)
        return [o for b, end in zip(bases, bases[1:]) for o in range(b, end)
                if (d / f"{b:020}.s3").exists() and not (d / f"{b:020}.log").exists()]

    def fetch(self, how, x, e):
        """One event, in one of the ways an application has. Returns its id."""
        o = e["offset"]
        if how == "by offset":
            status, r = self.http(f"/admin/exchanges/{x}/events/{o}")
            if status == 200 and base64.b64decode(r["payload_b64"]) != body_of(e["message_id"]):
                return "another body"
            return r["message_id"] if status == 200 else f"HTTP {status}"
        if how == "by aggregate":
            status, r = self.http(f"/admin/exchanges/{x}/aggregates/{e['aggregate_id']}?from_version={e['version']}&limit=1")
            return r["events"][0]["message_id"] if status == 200 and r["events"] else f"HTTP {status} {r}"
        if how == "by text":
            status, r = self.http(f"/admin/exchanges/{x}/events?from={max(1, o - 5)}&limit=1&q=%22{e['message_id']}%22")
            return r["events"][0]["message_id"] if status == 200 and r["events"] else f"HTTP {status} {r}"
        ch = self.channel(1)
        try:
            if how == "by stream":
                source, arguments = x, {"x-stream-offset": o}
            else:  # by replay
                source, arguments = f"q.find.{o}.{time.time_ns()}", None
                ch.queue_declare(source, exclusive=True)
                ch.queue_bind(source, x, "#" if EXCHANGES[x][0] == "topic" else e["routing_key"],
                              arguments={"x-replay-from": o})
            for m, p, data in ch.consume(source, inactivity_timeout=15, arguments=arguments):
                return "nothing in 15 s" if m is None else p.message_id if data == body_of(p.message_id) else "another body"
        finally:
            ch.connection.close()

    def check_s3_reads(self):
        ways = ["by offset", "by aggregate", "by text", "by stream", "by replay"]
        for x in (ORDERS, PAYMENTS, NOTICES):
            log = {e["offset"]: e for e in self.logs[x]}
            remote = self.only_in_s3(x)
            if not remote:
                self.bug(f"{x}: no segment went to S3 alone")
                continue
            for how in ways:
                pool = [o for o in remote if how != "by aggregate" or log[o]["aggregate_id"]]
                slowest = 0
                for o in self.rng.sample(pool, 4) + [pool[0], pool[-1]]:
                    t = time.time()
                    r = self.fetch(how, x, log[o])
                    slowest = max(slowest, time.time() - t)
                    if r != log[o]["message_id"]:
                        self.bug(f"{x}: offset {o}, only in S3, {how}: got {r} instead of {log[o]['message_id']}")
                self.say(f"{x}: {len(remote)} events only in S3; found {how}, slowest {slowest * 1000:.0f} ms")
        # Without S3 the answer must be an error, never another event.
        x, o = ORDERS, self.only_in_s3(ORDERS)[0]
        e = next(e for e in self.logs[x] if e["offset"] == o)
        self.proxy.mode = "refuse"
        for how in ways[:2]:
            r = self.fetch(how, x, e)
            if not r.startswith("HTTP 5"):
                self.bug(f"{x}: offset {o} {how} with S3 down: {r}")
        self.proxy.heal()
        if (r := self.fetch("by offset", x, e)) != e["message_id"]:
            self.bug(f"{x}: offset {o} after S3 came back: {r}")

    def check_dead_letters(self):
        """The rejected payments are in the DLQ, were copied to the dead-letter
        exchange, and come back with a redrive."""
        want = {e["message_id"] for e in self.logs[PAYMENTS] if e["routing_key"] == "payment.declined"}
        stats = next(s for s in self.http("/admin/queues")[1] if s["queue"] == "q.fraud")
        if stats["dlq_pointers"] != len(want):
            self.bug(f"q.fraud: {stats['dlq_pointers']} dead letters, {len(want)} payments were rejected")
        copies = {e["message_id"] for e in self.dump(DEAD)}
        if copies != want:
            self.bug(f"{DEAD}: {len(want - copies)} copies missing, {len(copies - want)} unexpected")
        before = len(self.got["q.fraud"])
        self.redriving = True
        self.http("/admin/queues/q.fraud/redrive", "POST", {})
        self.settle()
        back = {g.id for g in self.got["q.fraud"][before:]}
        if back != want:
            self.bug(f"q.fraud: redrive returned {len(back)} of {len(want)}")
        self.say(f"q.fraud: {len(want)} dead letters, copied and redriven")

    def check_expiry(self):
        time.sleep(3.5)  # everything is now older than the limit
        # Not read yet, so still there, however old.
        if (start := self.start_of(CARTS)) != 1:
            self.bug(f"{CARTS}: deleted up to {start}, and q.carts still needed it")
        self.check_log(CARTS)
        self.service("q.carts", self.consumer("q.carts", self.accept, nacks=False))
        self.settle(idle=UNREAD - {"q.carts"})
        self.check_queue("q.carts", QUEUES["q.carts"][2])
        # Read by everyone: everything goes, S3 included.
        end, left = time.time() + 120, None
        while time.time() < end:
            objects = collections.Counter(k.split("/")[0] for k in keys(self.bucket))
            left = {x: (n, objects[x]) for x in EXPIRING
                    if (n := self.head(x) + 1 - self.start_of(x)) or objects[x]}
            if not left:
                break
            time.sleep(0.5)
        if left:
            self.bug(f"expired events not deleted (events, S3 objects): {left}")
        lost = set(self.sent[SESSIONS]) - {g.id for g in self.got["q.sessions"]}
        if lost:
            self.bug(f"q.sessions: {len(lost)} events deleted before they were delivered, e.g. {sorted(lost)[:3]}")
        # Forced: the queue forgets what was deleted and delivers the rest.
        ch = self.channel()
        for i in range(20):
            self.publish(ch, CLICKS, "", f"clicks-later-{i}", f"later-{i % 5}")
        ch.connection.close()
        self.logs[CLICKS] = rest = self.dump(CLICKS)
        if len(rest) != 20:
            self.bug(f"{CLICKS}: {len(rest)} events in the log, 20 expected")
        self.service("q.clicks", self.consumer("q.clicks", self.accept, nacks=False))
        self.settle(idle=UNREAD - {"q.carts", "q.clicks"})
        self.check_queue("q.clicks", QUEUES["q.clicks"][2])
        stats = {s["queue"]: s for s in self.http("/admin/queues")[1]}
        for q in ("q.sessions", "q.carts", "q.clicks"):
            if stats[q]["dlq_pointers"]:
                self.bug(f"{q}: {stats[q]['dlq_pointers']} expired events in the DLQ")
        # Never too early. Only these two queues saw the offsets of what is gone.
        for x, q in ((SESSIONS, "q.sessions"), (CARTS, "q.carts")):
            offsets = {g.offset: g.id for g in self.got[q]}
            for when, start in self.starts[x]:
                if start > 1 and (age := when - self.tried[offsets[start - 1]]) < 3:
                    self.bug(f"{x}: offset {start - 1} deleted {age:.2f} s after it was sent; the limit is 3 s")
                    break
        self.check_deleted()
        self.say("expired events: " + ", ".join(
            f"{x} deleted {self.start_of(x) - 1} of {self.head(x)}" for x in EXPIRING))

    def size_of(self, x):
        """[(first offset, bytes)] of its segments; one that is only in S3
        has its size in the marker ("crc len")."""
        d, out = Path(self.dir) / "exchanges" / x / "segments", []
        for base in self.segments(x):
            log, marker = d / f"{base:020}.log", d / f"{base:020}.s3"
            n = log.stat().st_size if log.exists() else int(marker.read_text().split()[1])
            if n:
                out.append((base, n))
        return out

    def check_size_limit(self):
        """The log fits in its limit, S3 included, and its queue still got
        every event."""
        x, end, why = VISITS, time.time() + 60, None
        while time.time() < end:
            try:
                sizes = self.size_of(x)
            except (OSError, IndexError, ValueError):  # deleted or uploaded meanwhile
                time.sleep(0.3)
                continue
            bases = {b for b, _ in sizes} | set(self.segments(x))
            orphans = [k for k in keys(self.bucket) if k.startswith(f"{x}/")
                       and int(k.rsplit("/", 1)[1].split(".")[0]) not in bases]
            why = (sizes, orphans)
            if sum(n for _, n in sizes) <= VISITS_LIMIT and not orphans:
                break
            time.sleep(0.5)
        else:
            self.bug(f"{x}: over its limit of {VISITS_LIMIT} bytes, or objects of deleted segments in S3: {why}")
        self.logs[x] = left = self.dump(x)
        start, head = self.start_of(x), self.head(x)
        if start == 1:
            self.bug(f"{x}: nothing deleted, {head} events: {why}")
        if not left:
            self.bug(f"{x}: a size limit emptied the log")
        got = {g.id: g for g in self.got["q.visits"]}
        if lost := set(self.sent[x]) - set(got):
            self.bug(f"q.visits: {len(lost)} events deleted before they were delivered, e.g. {sorted(lost)[:3]}")
        if wrong := [e["message_id"] for e in left if e["message_id"] not in got
                     or got[e["message_id"]].offset != e["offset"]]:
            self.bug(f"{x}: {len(wrong)} events left in the log are not those delivered, e.g. {wrong[:3]}")
        versions = collections.defaultdict(set)
        for g in got.values():
            versions[g.aggregate].add(g.version)
        for a, v in versions.items():
            if v != set(range(1, len(v) + 1)):
                self.bug(f"{x}: versions of {a} are {sorted(v)[:20]}")
        self.say(f"{x}: {start - 1} of {head} events deleted, {sum(n for _, n in why[0])} bytes left")

    def check_deleted(self):
        """What a deleted event leaves behind."""
        x, first = SESSIONS, min(self.got["q.sessions"], key=lambda g: g.offset)
        start, head = self.start_of(x), self.head(x)
        status, _ = self.http(f"/admin/exchanges/{x}/events/{first.offset}")
        if status != 404:
            self.bug(f"{x}: deleted offset {first.offset} answers HTTP {status}")
        ch = self.channel()
        self.publish(ch, x, "", first.id, first.aggregate)
        if self.head(x) != head:
            self.bug(f"{x}: a retry of the deleted {first.id} was written again")
        known = max(g.version for g in self.got["q.sessions"] if g.aggregate == first.aggregate)
        self.publish(ch, x, "", "sessions-later", first.aggregate)
        ch.connection.close()
        later = self.dump(x)[-1]
        for how in ("by stream", "by replay"):
            if (r := self.fetch(how, x, {"offset": 1, "routing_key": ""})) != later["message_id"]:
                self.bug(f"{x}: reading {how} from 1 gives {r}, the log starts with {later['message_id']} ({start})")
        if (later["message_id"], later["version"]) != ("sessions-later", known + 1):
            self.bug(f"{x}: {first.aggregate} was at version {known}, the next event is {later}")
        self.settle(idle=UNREAD - {"q.carts", "q.clicks"})

    def check_archive(self):
        """A queue nobody read during the day: most of its backlog is only in
        S3, and S3 is down when its consumer comes."""
        self.proxy.mode = mode = self.rng.choice(["refuse", "503"])
        self.service("q.archive", self.consumer("q.archive", self.accept, nacks=False))
        time.sleep(3)
        early = len(self.got["q.archive"])
        self.proxy.heal()
        self.settle(idle=UNREAD - {"q.archive"})
        self.say(f"q.archive: {early} events read with S3 down ({mode}), {len(self.got['q.archive']) - early} after")
        self.check_queue("q.archive", QUEUES["q.archive"][2])
        stats = next(s for s in self.http("/admin/queues")[1] if s["queue"] == "q.archive")
        if stats["dlq_pointers"]:
            self.bug(f"q.archive: {stats['dlq_pointers']} events in the DLQ, and nobody rejected them")

    def check_delete(self):
        """Exchanges deleted and declared again start empty, and leave nothing
        in S3."""
        ch = self.channel()
        for x in EXCHANGES:
            ch.exchange_delete(x)
        ch.connection.close()  # the wait may be longer than the heartbeat
        end = time.time() + 120
        while (left := keys(self.bucket)) and time.time() < end:
            time.sleep(0.3)
        if left:
            self.bug(f"{len(left)} objects left in S3 after deleting the exchanges, e.g. {left[0]}")
        self.sent = {x: {} for x in EXCHANGES}
        ch = self.channel()
        self.declare(ch)
        for i in range(200):
            self.publish(ch, ORDERS, "order.created", f"second-{i}", f"order-{i % 5}")
        ch.queue_declare("q.second", durable=True)
        ch.queue_bind("q.second", ORDERS, "#", arguments={"x-replay-from": 1})
        ch.connection.close()
        # Billing and shipping react to these orders with events of their own.
        self.settle(idle={"q.screen", "q.second"})
        self.check_log(ORDERS)
        self.service("q.second", self.consumer("q.second", self.accept, nacks=False))
        time.sleep(1)
        self.settle(idle=[q for q in QUEUES])
        self.check_queue("q.second", [(ORDERS, "#")])
        self.say("exchanges deleted and declared again")

    def check_restart(self):
        """After a clean restart: nothing is delivered again, the exchanges
        declared as not durable are intact and the queue that was not is gone."""
        before = {q: len(g) for q, g in self.got.items()}
        starts = {x: self.start_of(x) for x in RETAINED}
        self.broker.kill(15)
        self.broker.start()
        time.sleep(2)
        self.settle()
        for q, n in before.items():
            if len(self.got[q]) != n:
                self.bug(f"{q}: {len(self.got[q]) - n} events delivered again after a clean restart")
        names = {q["name"] for q in self.http("/admin/topology")[1]["queues"]}
        if "q.screen" in names:
            self.bug("q.screen is not durable and survived the restart")
        if missing := {q for q in QUEUES if q != "q.screen"} - names:
            self.bug(f"durable queues lost in the restart: {missing}")
        for x in (STOCK, NOTICES):
            if self.dump(x) != self.logs[x]:
                self.bug(f"{x} (declared as not durable): its log changed in the restart")
        for x, start in starts.items():
            if self.start_of(x) < start:
                self.bug(f"{x}: deleted up to {start}, back to {self.start_of(x)} after the restart")
        self.say("clean restart: nothing repeated, exchanges intact")

    # ------------------------------------------------------------ the day

    def run(self):
        self.t0, self.logs, self.redriving = time.time(), {}, False
        self.broker.start()
        ch = self.channel()
        self.declare(ch)
        ch.connection.close()
        for n in range(self.opts.customers):
            self.service(f"customer {n}", self.customers(n))
        for q, handle in {"q.billing": self.billing, "q.shipping": self.shipping, "q.audit": self.accept,
                          "q.panel": self.accept, "q.sessions": self.accept, "q.visits": self.accept, "q.fraud": self.refuse}.items():
            self.service(q, self.consumer(q, handle))
        watcher = threading.Thread(target=self.watch_expiring, daemon=True)
        watcher.start()
        self.threads.append(watcher)
        trouble = [self.new_replay] if self.opts.calm else [
            self.new_replay, self.kill_broker, self.new_replay, self.s3_trouble, self.replay_without_s3,
            self.start_without_s3, self.disconnect, self.redeclare]
        end = self.t0 + self.opts.seconds
        for step in range(10**6):
            time.sleep(self.rng.uniform(0.5, 2))
            if time.time() > end:
                break
            # In turns first, so that a short run has some of everything.
            act = trouble[step] if step < len(trouble) else self.rng.choice(trouble)
            for _ in range(3):
                try:
                    self.say(act())
                    break
                except (AMQPError, OSError) as e:
                    self.say(f"{act.__name__} failed, trying again: {type(e).__name__}")
                    time.sleep(1)
        self.stop_publishing.set()
        self.say(f"shop closed: {sum(map(len, self.sent.values()))} events confirmed; waiting for the queues")
        self.settle()
        for x in (ORDERS, PAYMENTS, STOCK, NOTICES):
            self.check_log(x)
        for q in ("q.billing", "q.shipping", "q.audit", "q.panel"):
            self.check_queue(q, QUEUES[q][2])
        for q, (bindings, start) in self.replays.items():
            self.check_queue(q, bindings, start)
        self.check_dead_letters()
        self.check_expiry()
        self.check_size_limit()
        self.check_archive()
        self.check_s3_reads()
        self.check_restart()
        self.check_delete()

    def close(self):
        self.stop.set()
        for t in self.threads:
            t.join(3)
        if self.broker.proc and self.broker.proc.poll() not in (None, -9, 0, -15):
            self.bug(f"the broker exited with code {self.broker.proc.returncode}")
        log = self.broker.log_path.read_text(errors="replace")
        for line in sorted({re.sub(r"\x1b\[[0-9;]*m", "", l)[28:] for l in log.splitlines() if "panicked" in l}):
            self.bug(f"panic in the broker: {line}")
        self.broker.kill()
        if not self.bugs and not self.opts.keep:
            for key in keys(self.bucket):
                s3("DELETE", self.bucket, key)
            s3("DELETE", self.bucket)
        if self.bugs or self.opts.keep:
            print(f"data and broker log: {self.dir}")
        else:
            shutil.rmtree(self.dir, ignore_errors=True)


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--seconds", type=float, default=20, help="how long the shop is open (default 20)")
    a.add_argument("--seed", type=int, default=random.randrange(10**6))
    a.add_argument("--customers", type=int, default=3)
    a.add_argument("--calm", action="store_true", help="no failures: only replays, next to live traffic")
    a.add_argument("--keep", action="store_true", help="keep the data directory")
    a.add_argument("--binary", help="broker to test (default: GUARAMQ_BIN or target/debug/guaramq)")
    a.add_argument("--broker-arg", action="append", default=[], help="extra broker argument, e.g. --broker-arg=--default-backend=embedded_kv")
    opts = a.parse_args()
    print(f"seed {opts.seed}, S3 at {S3}")
    shop = Shop(opts)
    try:
        shop.run()
    finally:
        shop.close()
    print(f"{len(shop.bugs)} problem(s) found" if shop.bugs else "no problem found")
    sys.exit(bool(shop.bugs))


if __name__ == "__main__":
    main()
