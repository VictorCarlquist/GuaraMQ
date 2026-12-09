"""Replay storm benchmark: publish latency while many consumers replay history.

For each broker binary, on a fresh single node:
  1. fill a history exchange with FILL_SECONDS of publishing;
  2. baseline: publish to separate exchanges for SECONDS (Rust generator,
     pipelined confirms) and record throughput and p50/p99;
  3. storm: start REPLAYERS consumers that bind to the history exchange with
     `x-replay-from: 1` and consume as fast as they can, then publish again
     for SECONDS while they replay.

The broker should keep (3) close to (2): replays are historical reads and
must not slow the write path down.

Usage:
    cargo build --release --examples
    .venv/bin/python bench/replay_storm.py <binary>[,<binary>...] [rounds] [replayers]

Environment: TMPDIR picks the data disk (the directory must exist), SECONDS_RUN,
FILL_SECONDS, EXTRA_ARGS (extra broker flags, split on spaces).
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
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
REPLAYER = ROOT / "target" / "release" / "examples" / "amqp_replay"
SECONDS = int(os.environ.get("SECONDS_RUN", "15"))
FILL_SECONDS = int(os.environ.get("FILL_SECONDS", "10"))
EXTRA = os.environ.get("EXTRA_ARGS", "").split()
PUB = [f"pub{i}.log" for i in range(4)]


def load(port, exchanges, seconds, conns=8, window=64):
    r = subprocess.run([str(LOADER), f"127.0.0.1:{port}", ",".join(exchanges), str(conns), str(window), str(seconds)],
                       capture_output=True, text=True, timeout=seconds + 120)
    if r.returncode != 0 or not r.stdout.strip():
        raise RuntimeError(f"loader failed: {r.stderr[-2000:]}")
    out = json.loads(r.stdout.strip().splitlines()[-1])
    out.pop("per_exchange", None)
    return out


def scrape(admin_port):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{admin_port}/metrics", timeout=5) as r:
            text = r.read().decode()
    except Exception:
        return {}
    vals = {}
    for line in text.splitlines():
        if line.startswith("broker_storage_"):
            k, _, v = line.rpartition(" ")
            vals[k] = float(v)
    return vals


def run_once(binary, replayers):
    d = tempfile.mkdtemp(prefix="gmq-storm-")
    b = BrokerProcess(d, ["--segment-max-bytes", str(8 << 20), *EXTRA], binary=binary).start()
    try:
        conn = connect_port(b.amqp_port)
        ch = conn.channel()
        ch.exchange_declare("history.log", "direct", durable=True)
        for ex in PUB:
            ch.exchange_declare(ex, "direct", durable=True)
            ch.queue_declare(ex + ".q", durable=True)
            ch.queue_bind(ex + ".q", ex, "k")
        conn.close()

        fill = load(b.amqp_port, ["history.log"], FILL_SECONDS)
        time.sleep(1)
        baseline = load(b.amqp_port, PUB, SECONDS)
        time.sleep(1)

        storm_len = SECONDS + 4
        rep = {}

        def replay():
            r = subprocess.run([str(REPLAYER), f"127.0.0.1:{b.amqp_port}", "history.log", str(replayers), "200",
                                str(storm_len)], capture_output=True, text=True, timeout=storm_len + 60)
            rep.update(json.loads(r.stdout.strip().splitlines()[-1]) if r.stdout.strip() else {"error": r.stderr[-500:]})

        t = threading.Thread(target=replay)
        t.start()
        time.sleep(2)  # replays reach full speed
        samples = []
        stop = threading.Event()

        def sample():
            while not stop.wait(0.5):
                samples.append(scrape(b.admin_port))

        s = threading.Thread(target=sample)
        s.start()
        storm = load(b.amqp_port, PUB, SECONDS)
        stop.set()
        s.join()
        t.join()
        peak = {}
        for m in samples:
            for k, v in m.items():
                if "in_flight" in k or "waiting" in k:
                    peak[k] = max(peak.get(k, 0), v)
        return {
            "binary": Path(binary).name,
            "replayers": replayers,
            "history_msgs": fill["confirmed"],
            "baseline": {k: baseline[k] for k in ("msgs_per_s", "p50_ms", "p99_ms")},
            "storm": {k: storm[k] for k in ("msgs_per_s", "p50_ms", "p99_ms")},
            "replayed_msgs_per_s": rep.get("msgs_per_s"),
            "replay_failed_connections": rep.get("failed_connections"),
            "lane_peaks": peak,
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
    replayers = int(sys.argv[3]) if len(sys.argv) > 3 else 32
    for _ in range(rounds):
        for binary in binaries:  # interleaved, so drift hits every binary alike
            print(json.dumps(run_once(binary, replayers)), flush=True)


if __name__ == "__main__":
    main()
