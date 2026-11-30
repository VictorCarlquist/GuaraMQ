"""Logical backup and restore: incremental backups over the admin API,
offline restore (whole and point-in-time), restore at the bootstrap of a
fresh Raft cluster (replicated to every node) and of a Multi-Raft cluster
(one directory per group)."""

import json
import os
import shutil
import subprocess
import tempfile
import time
import uuid

import pytest
from pika.exceptions import NackError

from conftest import BINARY, BrokerProcess
from test_multi_raft import MultiCluster
from test_pika import drain, publish
from test_raft import RaftCluster, connect_retry

X, Q = "bk.orders", "bk.q"
AGGS = 5


@pytest.fixture
def tmp():
    dirs = []

    def make(prefix="guaramq-bk-"):
        d = tempfile.mkdtemp(prefix=prefix)
        dirs.append(d)
        return d

    yield make
    for d in dirs:
        shutil.rmtree(d, ignore_errors=True)


def declare(ch, x=X, q=Q):
    ch.exchange_declare(x, "direct", durable=True)
    ch.queue_declare(q, durable=True)
    ch.queue_bind(q, x, "k")


def fill(ch, n, start=0, prefix="o", x=X):
    """Event i goes to aggregate `prefix{i % 5}` with the next version."""
    for i in range(start, start + n):
        publish(ch, x, "k", f"{prefix}-{i}".encode(), agg=f"{prefix}{i % AGGS}", expected=i // AGGS)


def bodies(ch, q, n, timeout=15):
    return sorted(b.decode() for _, _, b in drain(ch, q, n, timeout=timeout))


def offline(*args):
    r = subprocess.run([str(BINARY), *args], capture_output=True, text=True, timeout=120)
    return r.returncode, r.stdout, r.stderr


def start(data_dir, *extra):
    return BrokerProcess(data_dir, extra).start()


def test_incremental_backup_and_offline_restore(make_broker, tmp):
    root = tmp()
    b = make_broker("--backup-dir", root)
    c = b.connect()
    ch = c.channel()
    declare(ch)
    ch.confirm_delivery()
    fill(ch, 100)
    assert len(drain(ch, Q, 30, timeout=10)) == 30  # consumed before the backup

    status, r1 = b.http("/admin/backup", "POST", {"name": "nightly"})
    assert status == 200, r1
    assert (r1["generation"], r1["events_new"], r1["queues"]) == (1, 100, 1)
    fill(ch, 50, start=100)
    status, r2 = b.http("/admin/backup", "POST", {"name": "nightly"})
    assert status == 200, r2
    assert (r2["generation"], r2["events_new"], r2["events_total"]) == (2, 50, 150), r2
    assert r2["chunks_reused"] >= 1 and r2["full_exports"] == []
    status, lst = b.http("/admin/backups")
    assert status == 200 and [x["name"] for x in lst["backups"]] == ["nightly"], lst
    assert lst["backups"][0]["events"] == 150
    status, bad = b.http("/admin/backup", "POST", {"name": "../escape"})
    assert status == 400, bad
    c.close()
    b.kill()

    # Offline restore into an empty data directory.
    new = tmp()
    code, out, err = offline("restore", "--from", os.path.join(root, "nightly"), "--data-dir", new)
    assert code == 0, err
    rep = json.loads(out)
    assert rep["events_restored"] == 150 and dict(rep["heads"])[X] == 150, rep
    # A second restore over the restored data is refused.
    code, _, err = offline("restore", "--from", os.path.join(root, "nightly"), "--data-dir", new)
    assert code != 0 and "vazio" in err, err

    r = start(new)
    try:
        c = r.connect()
        ch = c.channel()
        # Exactly the 120 events not consumed before the backup.
        assert bodies(ch, Q, 120) == sorted(f"o-{i}" for i in range(30, 150))
        assert drain(ch, Q, 1, timeout=1) == []
        ch.confirm_delivery()
        # Versions continue: 30 events per aggregate were restored.
        publish(ch, X, "k", b"next", agg="o0", expected=30)
        with pytest.raises(NackError):
            publish(ch, X, "k", b"stale", agg="o1", expected=12, msg_id=str(uuid.uuid4()))
        c.close()
    finally:
        r.kill()


def test_offline_backup_and_point_in_time_restore(make_broker, tmp):
    b = make_broker()
    c = b.connect()
    ch = c.channel()
    declare(ch)
    ch.confirm_delivery()
    fill(ch, 40)
    time.sleep(0.3)
    cut = int(time.time() * 1000)
    time.sleep(0.3)
    fill(ch, 40, start=40)
    # Consumed after the cut: restoring before it must not lose them.
    assert len(drain(ch, Q, 60, timeout=10)) == 60
    c.close()
    b.kill()

    bk = tmp()
    code, out, err = offline("backup", "--to", bk, "--data-dir", b.data_dir)
    assert code == 0, err
    assert json.loads(out)["events_total"] == 80

    new = tmp()
    code, out, err = offline("restore", "--from", bk, "--until-ms", str(cut), "--data-dir", new)
    assert code == 0, err
    assert dict(json.loads(out)["heads"])[X] == 40
    r = start(new)
    try:
        c = r.connect()
        ch = c.channel()
        # Every restored event had been acked by the time of the backup.
        assert drain(ch, Q, 1, timeout=1.5) == []
        ch.confirm_delivery()
        # The log continues right after the cut, versions included.
        publish(ch, X, "k", b"after-cut", agg="o0", expected=8)
        assert bodies(ch, Q, 1) == ["after-cut"]
        c.close()
    finally:
        r.kill()


def test_restore_bootstraps_a_raft_cluster(make_broker, tmp):
    b = make_broker()
    c = b.connect()
    ch = c.channel()
    declare(ch)
    ch.confirm_delivery()
    fill(ch, 120)
    c.close()
    b.kill()
    bk = tmp()
    code, _, err = offline("backup", "--to", bk, "--data-dir", b.data_dir)
    assert code == 0, err

    cluster = RaftCluster(3, extra=("--restore-from", bk))
    try:
        leader, _ = cluster.leader()
        conn = connect_retry(leader)
        ch = conn.channel()
        first = bodies(ch, Q, 60)
        assert len(first) == 60
        conn.close()
        # The restore went through Raft: the next leader has every event.
        leader.kill()
        new_leader, _ = cluster.leader(timeout=20, exclude=(leader,))
        conn = connect_retry(new_leader)
        ch = conn.channel()
        rest = bodies(ch, Q, 120, timeout=20)
        assert sorted(first + rest) == sorted(f"o-{i}" for i in range(120)), (len(first), len(rest))
        ch.confirm_delivery()
        publish(ch, X, "k", b"v25", agg="o3", expected=24)
        conn.close()
    finally:
        cluster.close()


def test_multi_raft_backup_and_restore_per_group(tmp):
    root = tmp()
    cluster = MultiCluster(3, extra=("--backup-dir", root))
    try:
        node = cluster.nodes[0]
        cluster.leaders()
        tags = [cluster.tag_for(node, g) for g in range(cluster.groups)]
        conn = connect_retry(node)
        ch = conn.channel()
        ch.confirm_delivery()
        for t in tags:
            declare(ch, f"{{{t}}}.log", f"{{{t}}}.q")
            fill(ch, 30, prefix=t, x=f"{{{t}}}.log")
        conn.close()
        status, rep = node.http("/admin/backup", "POST", {"name": "full"})
        assert status == 200, rep
        assert sorted(g["group"] for g in rep["groups"]) == list(range(cluster.groups))
        assert all(g["report"]["events_total"] == 30 for g in rep["groups"]), rep
        status, lst = node.http("/admin/backups")
        assert status == 200 and len(lst["backups"][0]["groups"]) == cluster.groups, lst
    finally:
        cluster.close()

    fresh = MultiCluster(3, extra=("--restore-from", os.path.join(root, "full")))
    try:
        fresh.leaders()
        node = fresh.nodes[1]
        conn = connect_retry(node)
        ch = conn.channel()
        for t in tags:
            got = bodies(ch, f"{{{t}}}.q", 30, timeout=20)
            assert got == sorted(f"{t}-{i}" for i in range(30)), (t, len(got))
        conn.close()
    finally:
        fresh.close()


def test_snapshot_install_after_retention_keeps_version_floors(tmp):
    """A replica that missed events deleted by retention restarts its log at
    the leader's log start; the snapshot carries the aggregates' versions so
    it keeps applying the next ones (checked on its own replica, offline)."""
    from test_retention import log_view

    c = RaftCluster(3, extra=("--raft-snapshot-every", "20", "--retention-interval-ms", "300"))
    try:
        leader, _ = c.leader()
        lag = c.followers(leader)[0]
        lag.kill()
        conn = connect_retry(leader)
        ch = conn.channel()
        ch.exchange_declare(X, "direct", durable=True, arguments={"x-segment-max-bytes": 4096, "x-retention-ms": 500})
        ch.queue_declare(Q, durable=True)
        ch.queue_bind(Q, X, "k")
        ch.confirm_delivery()
        for i in range(100):
            publish(ch, X, "k", f"o-{i}".encode() + b"." * 100, agg=f"o{i % AGGS}", expected=i // AGGS)
        assert len(drain(ch, Q, 100, timeout=20)) == 100
        deadline = time.time() + 20
        while log_view(leader, X)["log_start"] <= 1 and time.time() < deadline:
            time.sleep(0.3)
        start = log_view(leader, X)["log_start"]
        assert start > 1
        # Entries after the truncation so the next snapshot carries it.
        for i in range(30):
            publish(ch, X, "k", b"z", agg="z", expected=i)
        lag.start()
        deadline = time.time() + 20
        while "raft snapshot installed" not in lag.log() and time.time() < deadline:
            time.sleep(0.2)
        assert "raft snapshot installed" in lag.log()
        # Next versions of aggregates whose early events the replica never saw.
        for a in range(AGGS):
            publish(ch, X, "k", b"next", agg=f"o{a}", expected=20)
        head = log_view(leader, X)["head"]
        conn.close()
        time.sleep(1.5)
    finally:
        for n in c.nodes:
            n.kill()

    try:
        bk = tmp()
        # The node's own options select its local replica.
        code, out, err = offline("backup", "--to", bk, "--data-dir", lag.data_dir, *lag.extra_args)
        assert code == 0, err
        m = json.load(open(os.path.join(bk, "manifest.json")))
        ex = next(e for e in m["exchanges"] if e["name"] == X)
        assert ex["head"] == head, (ex["head"], head, lag.log()[-3000:])
        assert dict(ex["retired"]).get("o0", 0) >= 1, ex["retired"]
    finally:
        c.close()
