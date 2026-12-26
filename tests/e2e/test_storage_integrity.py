"""Segment summaries and lost log ranges, end to end (fs_log).

Files are removed while the broker is down (SIGKILL); on restart it must
boot, report the loss on /admin and /metrics, keep delivering everything
else, and only block writes when aggregate versions cannot be verified.
"""

import shutil
import signal
import uuid
from pathlib import Path

import pytest
from pika.exceptions import NackError

from test_pika import drain, publish

EX = "pedidos.log"


def declare(ch):
    ch.exchange_declare(EX, "direct", durable=True,
                        arguments={"x-segment-max-bytes": 4096})
    ch.queue_declare("q", durable=True)
    ch.queue_bind("q", EX, "k")


def fill(b, versions=30, aggregates=5):
    conn = b.connect()
    ch = conn.channel()
    declare(ch)
    ch.confirm_delivery()
    for v in range(versions):
        for a in range(aggregates):
            publish(ch, EX, "k", f"a{a}:{v + 1}".encode() + b"x" * 150,
                    agg=f"a{a}", expected=v)
    conn.close()


def exchange_dir(b):
    """Directory of EX. Every broker also has internal exchanges (the
    default one, amq.gmq.tx) with their own segments and aggregate index,
    so a bare rglob may pick the wrong exchange."""
    dirs = [p for p in Path(b.data_dir).rglob(EX) if p.is_dir()]
    assert len(dirs) == 1, dirs
    return dirs[0]


def segments_dir(b):
    sums = sorted(exchange_dir(b).rglob("*.sum"))
    assert len(sums) >= 3, "expected several closed segments"
    return sums[0].parent


def storage(b):
    status, body = b.http(f"/admin/exchanges/{EX}/storage")
    assert status == 200, body
    return body["partitions"][0]


def lose_middle_segment(b, with_summary):
    d = segments_dir(b)
    victim = sorted(d.glob("*.sum"))[1]
    stem = victim.name.split(".")[0]
    for ext in ("log", "idx") + (("sum",) if with_summary else ()):
        (d / f"{stem}.{ext}").unlink(missing_ok=True)
    return int(stem)


def test_lost_segment_with_summary_boots_degraded_and_keeps_serving(make_broker):
    b = make_broker()
    fill(b)
    b.kill(signal.SIGKILL)
    gone = lose_middle_segment(b, with_summary=False)
    b.start()

    h = storage(b)
    assert h["state"] == "degraded", h
    lost = h["lost"][0]
    assert lost["from"] == gone and lost["summary_known"] and not lost["blocks_writes"]
    _, metrics = b.http("/metrics")
    assert f'broker_exchange_lost_ranges{{exchange="{EX}"}} 1' in metrics

    conn = b.connect()
    ch = conn.channel()
    ch.confirm_delivery()
    # Versions survived through the summary: v31 is next, v30 conflicts.
    publish(ch, EX, "k", b"a0:31", agg="a0", expected=30)
    with pytest.raises(NackError):
        publish(ch, EX, "k", b"dup", agg="a1", expected=29)
    ch = conn.channel()
    got = drain(ch, "q", 500, timeout=4)
    assert len(got) == 150 - lost["events"] + 1
    assert got[-1][2] == b"a0:31"
    conn.close()

    status, body = b.http(f"/admin/exchanges/{EX}/storage/accept-loss", method="POST", body={})
    assert status == 200 and body["partitions"][0]["state"] == "loss_accepted", body
    b.restart()
    assert storage(b)["state"] == "loss_accepted"


def test_lost_segment_and_summary_without_index_blocks_writes_until_accepted(make_broker):
    b = make_broker()
    fill(b)
    b.kill(signal.SIGKILL)
    lose_middle_segment(b, with_summary=True)
    shutil.rmtree(exchange_dir(b) / "aggregate_idx")
    b.start()

    h = storage(b)
    assert h["state"] == "writes_blocked", h
    assert not h["lost"][0]["summary_known"] and h["lost"][0]["blocks_writes"]
    _, metrics = b.http("/metrics")
    assert f'broker_exchange_writes_blocked{{exchange="{EX}"}} 1' in metrics

    conn = b.connect()
    ch = conn.channel()
    ch.confirm_delivery()
    with pytest.raises(NackError):
        publish(ch, EX, "k", b"new", agg=f"n-{uuid.uuid4()}", expected=0)
    conn.close()

    b.restart()  # the block is persisted
    assert storage(b)["state"] == "writes_blocked"
    status, body = b.http(f"/admin/exchanges/{EX}/storage/accept-loss", method="POST", body={})
    assert status == 200, body
    conn = b.connect()
    ch = conn.channel()
    ch.confirm_delivery()
    publish(ch, EX, "k", b"new", agg=f"n-{uuid.uuid4()}", expected=0)
    conn.close()


def half_created(path):
    """What a kill during the creation of a redb file leaves: no signature."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(bytes(9) + b"\x01" * 300 + bytes(73728 - 309))


@pytest.mark.parametrize("backend", ["fs_log", "embedded_kv", "hybrid"])
def test_a_kill_while_creating_a_file_does_not_stop_the_broker(make_broker, backend):
    """#148: at the first start, and when an exchange is declared."""
    b = make_broker("--storage-backend", backend)
    files = [p.relative_to(b.data_dir) for p in Path(b.data_dir).rglob("*.redb")]
    assert files
    b.kill(signal.SIGKILL)
    shutil.rmtree(b.data_dir)
    for f in files:
        half_created(Path(b.data_dir) / f)
    b.start()
    conn = b.connect()
    ch = conn.channel()
    ch.confirm_delivery()
    ch.exchange_declare("kept", "direct", durable=True)
    publish(ch, "kept", "k", b"1", agg="a", expected=0)
    half_created(Path(b.data_dir) / "exchanges" / "new" / "aggregate_idx" / "index.redb")
    ch.exchange_declare("new", "direct", durable=True)
    publish(ch, "new", "k", b"1", agg="a", expected=0)
    conn.close()
    b.kill(signal.SIGKILL)
    b.start()
    for x in ("kept", "new"):
        assert b.http(f"/admin/exchanges/{x}/events")[1]["head"] == 1
