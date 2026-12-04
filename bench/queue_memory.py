"""Broker memory per pending (unconsumed) queue pointer.

usage: queue_memory.py <binary> <events> <fanout queues> [extra broker args...]

Publishes <events> events, one aggregate each, to a fanout exchange bound to
<fanout queues> queues with no consumers, then reports the growth of the
broker's resident memory divided by the number of pending pointers.
"""

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import uuid

import pika

binary, n, fanout = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
extra = sys.argv[4:]


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def mem(pid):
    """(VmRSS, RssAnon) in bytes."""
    fields = {}
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            key, _, value = line.partition(":")
            fields[key] = int(value.split()[0]) * 1024 if value.strip().endswith("kB") else 0
    return fields.get("VmRSS", 0), fields.get("RssAnon", 0)


amqp = free_port()
d = tempfile.mkdtemp(prefix="guaramq-mem-")
proc = subprocess.Popen(
    [binary, "--data-dir", d, "--amqp-addr", f"127.0.0.1:{amqp}",
     "--admin-addr", f"127.0.0.1:{free_port()}", "--grpc-addr", "", *extra],
    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
try:
    for _ in range(100):
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", amqp))
            break
        except Exception:
            time.sleep(0.1)
    ch = conn.channel()
    ch.exchange_declare("mem.x", "fanout", durable=True)
    for q in range(fanout):
        ch.queue_declare(f"mem.q{q}", durable=True)
        ch.queue_bind(f"mem.q{q}", "mem.x")
    time.sleep(0.5)
    rss0, anon0 = mem(proc.pid)
    prefix = uuid.uuid4().hex[:8]
    for i in range(n):
        # Realistic ids: "order-<uuid>"-like aggregates, one event each.
        ch.basic_publish("mem.x", "", b"{}", pika.BasicProperties(
            headers={"x-aggregate-id": f"order-{prefix}-{i:08d}"}))
    ch.confirm_delivery()
    ch.basic_publish("mem.x", "", b"{}", pika.BasicProperties(headers={"x-aggregate-id": "barrier"}))
    time.sleep(2)
    rss1, anon1 = mem(proc.pid)
    pending = n * fanout
    print(f"events={n} queues={fanout} pending={pending} "
          f"rss_delta={(rss1 - rss0) / 2**20:.1f} MiB per_pending={(rss1 - rss0) / max(pending, 1):.0f} B "
          f"anon_delta={(anon1 - anon0) / 2**20:.1f} MiB per_pending_anon={(anon1 - anon0) / max(pending, 1):.0f} B")
    conn.close()
finally:
    proc.kill()
    proc.wait()
    shutil.rmtree(d, ignore_errors=True)
