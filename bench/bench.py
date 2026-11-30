"""GuaraMQ throughput benchmark: single node vs. Raft (1 group) vs. Multi-Raft.

Each scenario starts a fresh cluster from the release binary, runs P producer
processes (one pika connection each, publisher confirms, 1 KiB payloads,
one AggregateId per producer) for D seconds against exchanges spread over
hash tags, then drains every queue with consumers on every node.

Usage:
    cargo build --release
    GUARAMQ_BIN=target/release/guaramq .venv/bin/python bench/bench.py [seconds] [producers]
"""

import json
import multiprocessing as mp
import os
import statistics
import sys
import tempfile
import shutil
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests" / "e2e"))
os.environ.setdefault("GUARAMQ_BIN", str(ROOT / "target" / "release" / "guaramq"))
os.environ.setdefault("GUARAMQ_LOG", "warn")

import pika  # noqa: E402
from conftest import BrokerProcess  # noqa: E402
from test_raft import RaftCluster  # noqa: E402

# The broker reads every GUARAMQ_* variable as an option: GUARAMQ_BIN is only
# for the harness (already resolved above), so keep it out of the children.
os.environ.pop("GUARAMQ_BIN", None)

PAYLOAD = b"x" * 1024


def producer(port, exchange, agg, seconds, out):
    params = pika.ConnectionParameters("127.0.0.1", port, heartbeat=30, blocked_connection_timeout=30)
    conn = connect_port(port)
    ch = conn.channel()
    ch.confirm_delivery()
    lat = []
    n = errors = 0
    end = time.time() + seconds
    while time.time() < end:
        t0 = time.perf_counter()
        try:
            ch.basic_publish(exchange, "k", PAYLOAD, properties=pika.BasicProperties(
                headers={"x-aggregate-id": agg, "x-message-id": str(uuid.uuid4())}))
            lat.append(time.perf_counter() - t0)
            n += 1
        except Exception:
            errors += 1
            try:
                conn.close()
            except Exception:
                pass
            conn = pika.BlockingConnection(params)
            ch = conn.channel()
            ch.confirm_delivery()
    conn.close()
    out.put((n, errors, lat[:: max(1, len(lat) // 2000)], exchange))


def consumer(port, queue, expected, out):
    conn = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", port, heartbeat=30))
    ch = conn.channel()
    ch.basic_qos(prefetch_count=200)
    got = 0
    t0 = time.time()
    last = time.time()
    for method, _, _ in ch.consume(queue, inactivity_timeout=1.0):
        if method is None:
            if time.time() - last > 5:
                break
            continue
        ch.basic_ack(method.delivery_tag)
        got += 1
        last = time.time()
        if got >= expected:
            break
    elapsed = last - t0
    conn.close()
    out.put((got, elapsed))


def run_load(ports, exchanges, queues, seconds, producers):
    out = mp.Queue()
    procs = []
    for i in range(producers):
        p = mp.Process(target=producer, args=(ports[i % len(ports)], exchanges[i % len(exchanges)],
                                              f"agg-{i}", seconds, out))
        p.start()
        procs.append(p)
    results = [out.get(timeout=seconds + 120) for _ in procs]
    for p in procs:
        p.join()
    total = sum(r[0] for r in results)
    errors = sum(r[1] for r in results)
    lat = sorted(x for r in results for x in r[2])
    pub = {
        "published": total,
        "errors": errors,
        "msgs_per_s": round(total / seconds),
        "p50_ms": round(statistics.median(lat) * 1000, 2) if lat else None,
        "p99_ms": round(lat[int(len(lat) * 0.99) - 1] * 1000, 2) if lat else None,
    }
    # Drain: one consumer per queue, spread over the nodes.
    per_queue = {q: 0 for q in queues}
    for r in results:
        per_queue[queues[exchanges.index(r[3])]] += r[0]
    out = mp.Queue()
    procs = []
    t0 = time.time()
    for i, q in enumerate(q for q in queues if per_queue[q] > 0):
        p = mp.Process(target=consumer, args=(ports[i % len(ports)], q, per_queue[q], out))
        p.start()
        procs.append(p)
    res = [out.get(timeout=600) for _ in procs]
    for p in procs:
        p.join()
    consumed = sum(r[0] for r in res)
    span = max(r[1] for r in res) or 1e-9
    pub["consumed"] = consumed
    pub["consume_msgs_per_s"] = round(consumed / span)
    pub["drain_s"] = round(time.time() - t0, 1)
    return pub


LOADER = ROOT / "target" / "release" / "examples" / "amqp_load"


def queue_ready(admin_port, queue):
    import urllib.parse
    import urllib.request
    url = f"http://127.0.0.1:{admin_port}/keda/queues/{urllib.parse.quote(queue, safe='')}"
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.loads(r.read())["messages_ready"]


def run_rust_load(ports, admin_port, exchanges, queues, seconds, conns, window):
    """Pipelined publisher confirms from the Rust generator; then checks that
    every confirmed message is ready in its queue (nothing lost)."""
    import subprocess
    hosts = ",".join(f"127.0.0.1:{p}" for p in ports)
    r = subprocess.run([str(LOADER), hosts, ",".join(exchanges), str(conns), str(window), str(seconds)],
                       capture_output=True, text=True, timeout=seconds + 120)
    if r.returncode != 0 or not r.stdout.strip():
        raise RuntimeError(f"loader failed: {r.stderr[-2000:]}")
    out = json.loads(r.stdout.strip().splitlines()[-1])
    time.sleep(2)  # last pointers reach the queues
    ready = sum(queue_ready(admin_port, q) for q in queues)
    out["ready_in_queues"] = ready
    out["all_confirmed_ready"] = ready == out["confirmed"]
    del out["per_exchange"]
    return out


def connect_port(port, attempts=100):
    last = None
    for _ in range(attempts):
        try:
            return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", port, heartbeat=30))
        except Exception as e:  # cluster still electing
            last = e
            time.sleep(0.2)
    raise last


def setup(port, names):
    conn = connect_port(port)
    ch = conn.channel()
    for ex, q in names:
        ch.exchange_declare(ex, "direct", durable=True)
        ch.queue_declare(q, durable=True)
        ch.queue_bind(q, ex, "k")
    conn.close()


def tags_for(node, groups, per_group):
    import urllib.request
    found = {g: [] for g in range(groups)}
    i = 0
    while any(len(v) < per_group for v in found.values()):
        name = f"{{b{i}}}.x"
        with urllib.request.urlopen(f"http://127.0.0.1:{node.admin_port}/admin/placement/{name}") as r:
            g = json.loads(r.read())["group"]
        if len(found[g]) < per_group:
            found[g].append(f"b{i}")
        i += 1
    return [t for g in range(groups) for t in found[g]]


def scenario_single(seconds, producers, rust=None):
    d = tempfile.mkdtemp(prefix="gmq-bench-")
    b = BrokerProcess(d).start()
    try:
        names = [(f"bench{i}.log", f"bench{i}.q") for i in range(6)]
        setup(b.amqp_port, names)
        if rust:
            return run_rust_load([b.amqp_port], b.admin_port, [n[0] for n in names], [n[1] for n in names],
                                 seconds, *rust)
        return run_load([b.amqp_port], [n[0] for n in names], [n[1] for n in names], seconds, producers)
    finally:
        b.kill()
        shutil.rmtree(d, ignore_errors=True)


def scenario_raft(seconds, producers, groups, rust=None):
    extra = ("--raft-groups", str(groups)) if groups > 1 else ()
    c = RaftCluster(3, extra=extra)
    try:
        if groups > 1:
            time.sleep(8)  # elections + leader balancing
            tags = tags_for(c.nodes[0], groups, max(1, 6 // groups))
            names = [(f"{{{t}}}.log", f"{{{t}}}.q") for t in tags]
        else:
            c.leader()
            names = [(f"bench{i}.log", f"bench{i}.q") for i in range(6)]
        setup(c.nodes[0].amqp_port, names)
        ports = [n.amqp_port for n in c.nodes]
        if rust:
            return run_rust_load(ports, c.nodes[0].admin_port, [n[0] for n in names], [n[1] for n in names],
                                 seconds, *rust)
        return run_load(ports, [n[0] for n in names], [n[1] for n in names], seconds, producers)
    finally:
        c.close()


def main():
    """`bench.py [seconds] [producers]` — Python/Pika synchronous producers;
    `bench.py rust [seconds] [connections] [window]` — Rust generator with
    pipelined confirms (the broker, not the client, is the bottleneck)."""
    rust = None
    args = sys.argv[1:]
    if args and args[0] == "rust":
        args = args[1:]
        seconds = int(args[0]) if args else 15
        rust = (int(args[1]) if len(args) > 1 else 48, int(args[2]) if len(args) > 2 else 32)
        producers = rust[0]
    else:
        seconds = int(args[0]) if args else 15
        producers = int(args[1]) if len(args) > 1 else 24
    results = {}
    for name, fn in [
        ("single-node fs_log", lambda: scenario_single(seconds, producers, rust)),
        ("raft 3 nodes, 1 group", lambda: scenario_raft(seconds, producers, 1, rust)),
        ("multi-raft 3 nodes, 3 groups", lambda: scenario_raft(seconds, producers, 3, rust)),
        ("multi-raft 3 nodes, 6 groups", lambda: scenario_raft(seconds, producers, 6, rust)),
    ]:
        print(f"== {name} ...", flush=True)
        results[name] = fn()
        print(json.dumps(results[name]), flush=True)
    out = ROOT / "bench" / ("results-rust.json" if rust else "results.json")
    meta = {"seconds": seconds, "loader": "rust" if rust else "pika", "producers": producers}
    if rust:
        meta["window"] = rust[1]
    out.write_text(json.dumps({**meta, "results": results}, indent=2))
    print(f"written {out}")


if __name__ == "__main__":
    main()
