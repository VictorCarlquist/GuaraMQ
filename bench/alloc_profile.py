"""Allocations, allocated bytes and CPU per published and per delivered message.

Needs broker binaries built with the counting allocator:

    cargo build --release --features alloc-stats --examples

For each binary, on a fresh single node:
  1. publish:  QUEUES queues bound to one exchange, SECONDS of publishing with
     the Rust generator (pipelined confirms); every message is stored once and
     enqueued QUEUES times;
  2. deliver:  one consumer per queue drains the backlog for SECONDS, acking
     every message.

Each phase reports the broker's heap allocations, allocated bytes and CPU
time (user + system) divided by the messages of that phase.

Usage:
    .venv/bin/python bench/alloc_profile.py <binary>[,<binary>...] [rounds] [payload_bytes]

Environment: TMPDIR (the directory must exist), SECONDS_RUN (10), QUEUES (4).
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests" / "e2e"))
os.environ.setdefault("GUARAMQ_LOG", "warn")
os.environ.pop("GUARAMQ_BIN", None)

from conftest import BrokerProcess  # noqa: E402
from bench import connect_port  # noqa: E402

LOADER = ROOT / "target" / "release" / "examples" / "amqp_load"
CONSUMER = ROOT / "target" / "release" / "examples" / "amqp_replay"
SECONDS = int(os.environ.get("SECONDS_RUN", "10"))
QUEUES = int(os.environ.get("QUEUES", "4"))
TICK = os.sysconf("SC_CLK_TCK")


def sample(b):
    with urllib.request.urlopen(f"http://127.0.0.1:{b.admin_port}/metrics", timeout=10) as r:
        text = r.read().decode()
    m = {}
    for line in text.splitlines():
        if line.startswith("broker_alloc_"):
            k, _, v = line.rpartition(" ")
            m[k] = float(v)
    if "broker_alloc_calls_total" not in m:
        raise SystemExit("binary built without --features alloc-stats")
    fields = Path(f"/proc/{b.proc.pid}/stat").read_text().rsplit(")", 1)[1].split()
    m["cpu_s"] = (int(fields[11]) + int(fields[12])) / TICK  # utime + stime
    return m


def per_message(before, after, n):
    return {
        "allocs": round((after["broker_alloc_calls_total"] - before["broker_alloc_calls_total"]) / n, 1),
        "alloc_bytes": round((after["broker_alloc_bytes_total"] - before["broker_alloc_bytes_total"]) / n),
        "cpu_us": round((after["cpu_s"] - before["cpu_s"]) * 1e6 / n, 1),
    }


def run_once(binary, payload):
    d = tempfile.mkdtemp(prefix="gmq-alloc-")
    b = BrokerProcess(d, [], binary=binary).start()
    try:
        conn = connect_port(b.amqp_port)
        ch = conn.channel()
        ch.exchange_declare("alloc.log", "direct", durable=True)
        for i in range(QUEUES):
            ch.queue_declare(f"drain-{i}", durable=True)
            ch.queue_bind(f"drain-{i}", "alloc.log", "k")
        conn.close()

        s0 = sample(b)
        r = subprocess.run([str(LOADER), f"127.0.0.1:{b.amqp_port}", "alloc.log", "8", "64", str(SECONDS), str(payload)],
                           capture_output=True, text=True, timeout=SECONDS + 120)
        pub = json.loads(r.stdout.strip().splitlines()[-1])
        time.sleep(1)  # last pointers reach the queues
        s1 = sample(b)

        r = subprocess.run([str(CONSUMER), f"127.0.0.1:{b.amqp_port}", "alloc.log", str(QUEUES), "200", str(SECONDS),
                            "drain", "none"], capture_output=True, text=True, timeout=SECONDS + 120)
        dlv = json.loads(r.stdout.strip().splitlines()[-1])
        s2 = sample(b)
        return {
            "binary": Path(binary).name,
            "payload": payload,
            "published": pub["confirmed"],
            "publish_msgs_per_s": pub["msgs_per_s"],
            "publish_p99_ms": pub["p99_ms"],
            "per_published": per_message(s0, s1, pub["confirmed"]),
            "delivered": dlv["delivered"],
            "deliver_msgs_per_s": dlv["msgs_per_s"],
            "per_delivered": per_message(s1, s2, max(1, dlv["delivered"])),
        }
    finally:
        b.kill()
        shutil.rmtree(d, ignore_errors=True)


def main():
    tmp = os.environ.get("TMPDIR")
    if tmp:
        os.makedirs(tmp, exist_ok=True)  # tempfile silently falls back to /tmp otherwise
    binaries = sys.argv[1].split(",")
    rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    payload = int(sys.argv[3]) if len(sys.argv) > 3 else 1024
    for _ in range(rounds):
        for binary in binaries:  # interleaved, so drift hits every binary alike
            print(json.dumps(run_once(binary, payload)), flush=True)


if __name__ == "__main__":
    main()
