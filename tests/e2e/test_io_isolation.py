"""I/O isolation (#65): replay storms must not starve writes, and the read
lanes must keep their budget through crashes, abrupt disconnects and
failover.

Each test fills a history exchange split across many small segments, so a
replay from offset 1 reads the historical lane, then runs replay consumers
while a publisher with confirms writes to another exchange.
"""

import multiprocessing as mp
import signal
import threading
import time

import pika
import pytest

from test_raft import RaftCluster, connect_retry

HIST = "hist.log"
LIVE = "live.log"
SEGMENT = "4096"  # MIN_SEGMENT_BYTES: a few events per segment
HISTORICAL = 2
N = 1500
PAYLOAD = b"h" * 512
LANE_ARGS = ("--segment-max-bytes", SEGMENT, "--io-historical-reads", str(HISTORICAL), "--io-tail-reads", "64")


def lanes(node):
    """broker_storage_* samples from /metrics as {name{labels}: value}."""
    status, text = node.http("/metrics")
    assert status == 200
    out = {}
    for line in text.splitlines():
        if line.startswith("broker_storage_"):
            k, _, v = line.rpartition(" ")
            out[k] = float(v)
    return out


def hist(m, name):
    return m.get(f'{name}{{lane="historical"}}', 0)


class Sampler(threading.Thread):
    """Polls the lane gauges while a scenario runs."""

    def __init__(self, node):
        super().__init__(daemon=True)
        self.node, self.stop, self.samples = node, threading.Event(), []

    def run(self):
        while not self.stop.wait(0.02):
            try:
                self.samples.append(lanes(self.node))
            except Exception:
                pass  # broker restarting

    def peak(self, name):
        return max((hist(m, name) for m in self.samples), default=0)

    def finish(self):
        self.stop.set()
        self.join()


def fill(node, n=N):
    """`n` events in HIST (offsets 1..n), confirmed, plus the LIVE exchange."""
    conn = connect_retry(node)
    ch = conn.channel()
    free = {"x-require-aggregate-id": False}  # no per-aggregate ordering to wait on
    ch.exchange_declare(HIST, "direct", durable=True, arguments=free)
    ch.exchange_declare(LIVE, "direct", durable=True, arguments=free)
    ch.queue_declare("live.q", durable=True)
    ch.queue_bind("live.q", LIVE, "k")
    for i in range(n - 1):
        ch.basic_publish(HIST, "k", PAYLOAD)
    # Frames of a channel are handled in order: the last confirm covers all.
    ch.confirm_delivery()
    ch.basic_publish(HIST, "k", PAYLOAD)
    conn.close()


def replay_queue(ch, name, exclusive=False):
    ch.queue_declare(name, durable=not exclusive, exclusive=exclusive)
    ch.queue_bind(name, HIST, "k", arguments={"x-replay-from": 1})


def drain_offsets(node, queue, want, timeout=60, seen=None):
    """Consumes `queue` until `want` distinct x-global-offset values arrived
    (redeliveries after a crash are fine). Reconnects on errors."""
    seen = set() if seen is None else seen
    deadline = time.time() + timeout
    while len(seen) < want and time.time() < deadline:
        try:
            conn = node.connect()
            ch = conn.channel()
            ch.basic_qos(prefetch_count=200)
            last = time.time()
            for method, props, _ in ch.consume(queue, inactivity_timeout=0.5):
                if method is None:
                    if len(seen) >= want or time.time() - last > 10 or time.time() > deadline:
                        break
                    continue
                last = time.time()
                seen.add(props.headers["x-global-offset"])
                ch.basic_ack(method.delivery_tag)
                if len(seen) >= want:
                    break
            conn.close()
        except Exception:
            time.sleep(0.3)
    return seen


class Publisher(threading.Thread):
    """Publishes to LIVE with confirms, one message at a time, and records
    every confirmed message id and the publish latencies."""

    def __init__(self, node_fn):
        super().__init__(daemon=True)
        self.node_fn = node_fn
        self.stop = threading.Event()
        self.confirmed, self.lat, self.errors = [], [], 0

    def run(self):
        i = 0
        ch = None
        while not self.stop.is_set():
            try:
                if ch is None:
                    conn = self.node_fn().connect()
                    ch = conn.channel()
                    ch.confirm_delivery()
                mid = f"m{i}"
                t0 = time.perf_counter()
                ch.basic_publish(LIVE, "k", b"live", properties=pika.BasicProperties(message_id=mid))
                self.lat.append(time.perf_counter() - t0)
                self.confirmed.append(mid)
                i += 1
            except Exception:
                self.errors += 1
                ch = None
                i += 1  # an unconfirmed id is never reused
                time.sleep(0.2)


def live_ids(node, want, timeout=60):
    ids = set()
    deadline = time.time() + timeout
    conn = node.connect()
    ch = conn.channel()
    for method, props, _ in ch.consume("live.q", inactivity_timeout=1.0):
        if method is None:
            if len(ids) >= want or time.time() > deadline:
                break
            continue
        ids.add(props.message_id)
        ch.basic_ack(method.delivery_tag)
    conn.close()
    return ids


def wait_idle(node, timeout=30):
    """Historical lane back to zero reads in flight and none waiting."""
    deadline = time.time() + timeout
    while True:
        m = lanes(node)
        if hist(m, "broker_storage_reads_in_flight") == 0 and hist(m, "broker_storage_reads_waiting") == 0:
            return m
        assert time.time() < deadline, f"historical lane never drained: {m}"
        time.sleep(0.1)


def test_replay_storm_keeps_writes_flowing_within_the_read_budget(make_broker):
    b = make_broker(*LANE_ARGS)
    fill(b)
    sampler = Sampler(b)
    sampler.start()
    pub = Publisher(lambda: b)
    pub.start()
    replayers = 10
    c = b.connect()
    ch = c.channel()
    for i in range(replayers):
        replay_queue(ch, f"storm-{i}")
    c.close()
    results = {}

    def drain(i):
        results[i] = drain_offsets(b, f"storm-{i}", N)

    threads = [threading.Thread(target=drain, args=(i,)) for i in range(replayers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    pub.stop.set()
    pub.join()
    sampler.finish()

    # Every replay delivered the whole history.
    for i in range(replayers):
        assert results[i] == set(range(1, N + 1)), f"storm-{i}: {len(results[i])} of {N}"
    # The historical lane never exceeded its budget (that it was contended: below).
    assert sampler.peak("broker_storage_reads_in_flight") <= HISTORICAL
    # Writes kept flowing during the storm, with bounded latency.
    assert pub.errors == 0
    assert len(pub.confirmed) > 50, len(pub.confirmed)
    worst = max(pub.lat)
    assert worst < 2.0, f"a publish waited {worst:.2f}s behind the replays"
    m = wait_idle(b)
    # (A counter: the gauge is only above zero between two samples.)
    assert hist(m, "broker_storage_reads_waited_total") > 0, "the storm never queued on the lane"
    assert m["broker_storage_writes_total"] > 0
    assert m['broker_storage_read_wait_seconds_count{lane="historical"}'] > 0
    assert live_ids(b, len(pub.confirmed)) >= set(pub.confirmed)


def test_kill9_mid_storm_keeps_confirmed_writes_and_replays_complete(make_broker):
    b = make_broker(*LANE_ARGS)
    fill(b)
    replayers = 6
    c = b.connect()
    ch = c.channel()
    for i in range(replayers):
        replay_queue(ch, f"crash-{i}")
    c.close()
    pub = Publisher(lambda: b)
    pub.start()
    seen = [set() for _ in range(replayers)]
    # Consume part of every replay, then crash the broker mid-storm.
    threads = [threading.Thread(target=drain_offsets, args=(b, f"crash-{i}", N // 3), kwargs={"seen": seen[i]})
               for i in range(replayers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    b.kill(signal.SIGKILL)
    confirmed_before = list(pub.confirmed)
    b.start()
    # Confirmed publishes survived the crash.
    time.sleep(1)
    pub.stop.set()
    pub.join()
    # Replays finish after the restart: every offset at least once.
    threads = [threading.Thread(target=drain_offsets, args=(b, f"crash-{i}", N), kwargs={"seen": seen[i]})
               for i in range(replayers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    for i in range(replayers):
        missing = set(range(1, N + 1)) - seen[i]
        assert not missing, f"crash-{i} lost {len(missing)} offsets, e.g. {sorted(missing)[:5]}"
    ids = live_ids(b, len(pub.confirmed))
    assert ids >= set(confirmed_before), "a confirmed publish was lost in the crash"
    assert ids >= set(pub.confirmed)
    m = wait_idle(b)
    assert m['broker_storage_read_permits{lane="historical"}'] == HISTORICAL


def _abrupt_replayer(port, queue, ready):
    """Consumes a replay and waits to be SIGKILLed: no AMQP close, no FIN
    handshake from a clean shutdown."""
    conn = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", port, heartbeat=15))
    ch = conn.channel()
    replay_queue(ch, queue, exclusive=True)
    ch.basic_qos(prefetch_count=50)
    got = 0
    for method, _, _ in ch.consume(queue, inactivity_timeout=0.2):
        if method is not None:
            got += 1
            if got == 20:
                ready.set()
    time.sleep(3600)


def test_consumers_dying_mid_replay_give_every_permit_back(make_broker):
    b = make_broker(*LANE_ARGS)
    fill(b)
    ctx = mp.get_context("spawn")
    procs = []
    for i in range(12):
        ready = ctx.Event()
        p = ctx.Process(target=_abrupt_replayer, args=(b.amqp_port, f"gone-{i}", ready), daemon=True)
        p.start()
        procs.append((p, ready))
    for p, ready in procs:
        assert ready.wait(60), "replayer never got deliveries"
    busy = lanes(b)
    for p, _ in procs:
        p.kill()
        p.join()
    # Exclusive queues die with their connections and their replays stop:
    # the lane drains completely.
    wait_idle(b)
    assert busy['broker_storage_reads_total{lane="historical"}'] > 0
    # No permit leaked: a fresh replay still gets the whole history.
    c = b.connect()
    replay_queue(c.channel(), "after")
    c.close()
    assert drain_offsets(b, "after", N) == set(range(1, N + 1))
    m = wait_idle(b)
    assert m['broker_storage_read_permits{lane="historical"}'] == HISTORICAL


@pytest.fixture
def raft3_lanes():
    c = RaftCluster(3, extra=LANE_ARGS)
    yield c
    c.close()


def test_replay_storm_survives_leader_kill(raft3_lanes):
    c = raft3_lanes
    leader, term = c.leader()
    fill(leader)
    replayers = 4
    conn = connect_retry(leader)
    ch = conn.channel()
    for i in range(replayers):
        replay_queue(ch, f"raft-{i}")
    conn.close()
    current = {"node": leader}
    pub = Publisher(lambda: current["node"])
    pub.start()
    seen = [set() for _ in range(replayers)]
    threads = [threading.Thread(target=drain_offsets, args=(leader, f"raft-{i}", N // 4), kwargs={"seen": seen[i]})
               for i in range(replayers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    leader.kill(signal.SIGKILL)
    confirmed_before = list(pub.confirmed)
    new_leader, new_term = c.leader(exclude=(leader,))
    assert new_term > term
    current["node"] = new_leader
    # Writes resume on the new leader while the replays finish there.
    threads = [threading.Thread(target=drain_offsets, args=(new_leader, f"raft-{i}", N), kwargs={"seen": seen[i]})
               for i in range(replayers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    pub.stop.set()
    pub.join()
    for i in range(replayers):
        missing = set(range(1, N + 1)) - seen[i]
        assert not missing, f"raft-{i} lost {len(missing)} offsets after failover"
    assert len(pub.confirmed) > len(confirmed_before), "writes never resumed on the new leader"
    ids = live_ids(new_leader, len(pub.confirmed))
    assert ids >= set(pub.confirmed), "a confirmed publish was lost in the failover"
    for node in c.alive():
        m = wait_idle(node)
        assert m['broker_storage_read_permits{lane="historical"}'] == HISTORICAL
