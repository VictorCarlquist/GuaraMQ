"""Dynamic Raft membership: add and remove nodes at runtime, automatic
resync of a replica with a data hole, and Multi-Raft partial replicas."""

import glob
import json
import os
import shutil
import signal
import subprocess
import tempfile
import time

import pytest

from conftest import BINARY, BrokerProcess, free_port
from test_multi_raft import MultiCluster
from test_pika import drain, publish
from test_raft import RaftCluster, connect_retry

X, Q = "mb.orders", "mb.q"


def declare(ch, x=X, q=Q, args=None):
    ch.exchange_declare(x, "direct", durable=True, arguments=args or {})
    ch.queue_declare(q, durable=True)
    ch.queue_bind(q, x, "k")


def info_of(node):
    return {
        "node_id": node.raft_id,
        "raft": f"127.0.0.1:{node.raft_port}",
        "amqp": f"127.0.0.1:{node.amqp_port}",
        "admin": f"127.0.0.1:{node.admin_port}",
        "grpc": f"127.0.0.1:{node.grpc_port}",
    }


def peer_entry(n):
    return f"{n.raft_id}=127.0.0.1:{n.raft_port}@127.0.0.1:{n.amqp_port}@127.0.0.1:{n.admin_port}@127.0.0.1:{n.grpc_port}"


def extra_node(cluster, raft_id, more=()):
    """A node that is not part of the cluster's initial membership."""
    d = tempfile.mkdtemp(prefix=f"guaramq-raft{raft_id}-")
    node = BrokerProcess(d)
    node.raft_id = raft_id
    node.raft_port = free_port()
    peers = ",".join(peer_entry(n) for n in [*cluster.nodes, node])
    node.extra_args = [
        "--storage-backend", "raft",
        "--raft-node-id", str(raft_id),
        "--raft-addr", f"127.0.0.1:{node.raft_port}",
        "--raft-peers", peers,
        "--raft-heartbeat-ms", "50",
        "--raft-election-timeout-min-ms", "300",
        "--raft-election-timeout-max-ms", "600",
        *more,
    ]
    cluster.nodes.append(node)
    return node.start()


def members(node, path="/admin/cluster/members", timeout=10):
    deadline = time.time() + timeout
    while True:
        try:
            status, body = node.http(path)
            if status == 200:
                return body
        except Exception:
            pass
        if time.time() > deadline:
            raise AssertionError(f"{path}: {status} {body}")
        time.sleep(0.2)


def wait_voters(node, expected, path="/admin/cluster/members", timeout=40):
    deadline = time.time() + timeout
    body = None
    while time.time() < deadline:
        try:
            body = members(node, path, timeout=2)
            if sorted(body["members"]["voters"]) == sorted(expected):
                return body
        except AssertionError:
            pass
        time.sleep(0.3)
    raise AssertionError(f"voters never became {expected}: {body}")


def wait_exit(node, timeout=40):
    deadline = time.time() + timeout
    while node.proc.poll() is None and time.time() < deadline:
        time.sleep(0.2)
    return node.proc.poll()


def test_add_and_remove_a_node_at_runtime():
    c = RaftCluster(3)
    try:
        leader, _ = c.leader()
        conn = connect_retry(leader)
        ch = conn.channel()
        declare(ch)
        ch.confirm_delivery()
        for i in range(60):
            publish(ch, X, "k", f"m{i}".encode(), agg=f"a{i % 3}", expected=i // 3)
        conn.close()

        n4 = extra_node(c, 4)
        status, body = leader.http("/admin/cluster/members", "POST", info_of(n4))
        assert status == 202, body
        body = wait_voters(leader, [1, 2, 3, 4])
        assert body["members"]["nodes"]["4"]["raft"] == f"127.0.0.1:{n4.raft_port}"

        # Removing a voter leaves 3; then one more failure is tolerated.
        leader, _ = c.leader()
        gone = next(n for n in c.followers(leader) if n is not n4)
        status, body = leader.http(f"/admin/cluster/members/{gone.raft_id}", "DELETE")
        assert status == 200, body
        left = sorted(n.raft_id for n in c.nodes if n is not gone)
        wait_voters(leader, left)
        gone.kill()
        victim = next(n for n in c.nodes if n not in (gone, leader, n4))
        victim.kill()
        # Node 4 (added at runtime) and the leader still form a majority and
        # every event is there.
        leader, _ = c.leader(timeout=20, exclude=(gone, victim))
        conn = connect_retry(leader)
        ch = conn.channel()
        got = sorted(b.decode() for _, _, b in drain(ch, Q, 60, timeout=20))
        assert got == sorted(f"m{i}" for i in range(60))
        ch.confirm_delivery()
        publish(ch, X, "k", b"after", agg="a0", expected=20)
        conn.close()

        # Removing the other live voter would leave the leader alone with the
        # dead one: no live majority, refused. (Removing the dead voter would
        # be allowed: the two live ones still form a majority.)
        live_peer = next(n for n in c.nodes if n not in (gone, victim, leader))
        status, body = leader.http(f"/admin/cluster/members/{live_peer.raft_id}", "DELETE")
        assert status == 409 and "maioria" in body["error"], body
        status, body = leader.http(f"/admin/cluster/members/{victim.raft_id}", "DELETE")
        assert status == 200, body
    finally:
        c.close()


def test_replica_with_a_data_hole_resyncs_automatically():
    c = RaftCluster(3, extra=("--raft-resync-check-ms", "500", "--raft-snapshot-every", "50"))
    try:
        leader, _ = c.leader()
        lag = c.followers(leader)[0]
        conn = connect_retry(leader)
        ch = conn.channel()
        declare(ch, args={"x-segment-max-bytes": 4096})
        ch.confirm_delivery()
        for i in range(300):
            publish(ch, X, "k", f"m{i}".encode() + b"." * 100, agg=f"a{i % 5}", expected=i // 5)
        conn.close()
        time.sleep(1)

        # Lose a closed segment of the follower's replica.
        lag.kill()
        segs = sorted(glob.glob(os.path.join(lag.data_dir, "exchanges", "**", "*.log"), recursive=True))
        segs = [s for s in segs if os.path.getsize(s) > 0]
        assert len(segs) >= 4, segs
        victim = segs[1]
        for ext in (".log", ".idx", ".sum"):
            p = victim[: -len(".log")] + ext
            if os.path.exists(p):
                os.remove(p)
        lag.start()
        # The integrity check finds the hole, the leader removes the node and
        # it stops for the restart (exit 75 = supervisor restart).
        assert wait_exit(lag) == 75, lag.log()[-3000:]
        assert os.path.exists(os.path.join(lag.data_dir, "RESYNC"))
        leader, _ = c.leader()
        assert lag.raft_id not in members(leader)["members"]["voters"]
        # Restart: wiped, rejoined as learner, caught up, promoted.
        lag.start()
        wait_voters(leader, [1, 2, 3], timeout=60)
        assert not os.path.exists(os.path.join(lag.data_dir, "RESYNC"))
        head = None
        conn = connect_retry(leader)
        ch = conn.channel()
        ch.confirm_delivery()
        for a in range(5):
            publish(ch, X, "k", b"next", agg=f"a{a}", expected=60)
        conn.close()
        status, view = leader.http(f"/admin/exchanges/{X}/events?from=1&limit=1")
        head = view["head"]
        time.sleep(1.5)
    finally:
        for n in c.nodes:
            n.kill()
    try:
        # The resynced replica holds the whole log again, without holes.
        bk = tempfile.mkdtemp(prefix="guaramq-bk-")
        r = subprocess.run([str(BINARY), "backup", "--to", bk, "--data-dir", lag.data_dir, *lag.extra_args],
                           capture_output=True, text=True, timeout=120)
        assert r.returncode == 0, r.stderr
        m = json.load(open(os.path.join(bk, "manifest.json")))
        ex = next(e for e in m["exchanges"] if e["name"] == X)
        assert (ex["start"], ex["head"]) == (1, head), ex
        shutil.rmtree(bk, ignore_errors=True)
    finally:
        c.close()


def test_operator_resync_of_a_healthy_replica():
    c = RaftCluster(3)
    try:
        leader, _ = c.leader()
        conn = connect_retry(leader)
        ch = conn.channel()
        declare(ch)
        ch.confirm_delivery()
        for i in range(40):
            publish(ch, X, "k", f"m{i}".encode(), agg="a", expected=i)
        conn.close()
        target = c.followers(leader)[0]
        status, body = leader.http(f"/admin/cluster/members/{target.raft_id}/resync", "POST")
        assert status == 200, body
        assert wait_exit(target) == 75
        target.start()
        wait_voters(leader, [1, 2, 3], timeout=60)
    finally:
        c.close()


def test_multi_raft_partial_replicas_and_per_group_membership():
    c = MultiCluster(3, groups=3, extra=("--raft-replicas", "2"))
    try:
        c.leaders()
        node = c.nodes[0]
        for g in range(3):
            body = members(node, f"/admin/groups/{g}/members")
            assert len(body["members"]["voters"]) == 2, body
        # Every node serves every group, replicated locally or not.
        tags = [c.tag_for(node, g) for g in range(3)]
        for entry in c.nodes:
            conn = connect_retry(entry)
            ch = conn.channel()
            ch.confirm_delivery()
            for t in tags:
                declare(ch, f"{{{t}}}.log", f"{{{t}}}.q")
                publish(ch, f"{{{t}}}.log", "k", f"{t}-{entry.raft_id}".encode(), agg=f"{t}-{entry.raft_id}")
            conn.close()
        for t in tags:
            conn = connect_retry(c.nodes[2])
            ch = conn.channel()
            got = sorted(b.decode() for _, _, b in drain(ch, f"{{{t}}}.q", 3, timeout=15))
            assert got == sorted(f"{t}-{n.raft_id}" for n in c.nodes), (t, got)
            conn.close()

        # Grow group 0 to the third node, then shrink it back.
        voters = members(node, "/admin/groups/0/members")["members"]["voters"]
        outsider = next(n for n in c.nodes if n.raft_id not in voters)
        status, body = node.http("/admin/groups/0/members", "POST", info_of(outsider))
        assert status == 202, body
        wait_voters(node, sorted(voters + [outsider.raft_id]), path="/admin/groups/0/members")
        status, body = node.http(f"/admin/groups/0/members/{outsider.raft_id}", "DELETE")
        assert status == 200, body
        wait_voters(node, voters, path="/admin/groups/0/members")
    finally:
        c.close()


def test_restarted_follower_keeps_applying_appends():
    """A restarted replica reopens its exchanges from the local topology:
    appends committed after the restart are applied (not silently failed),
    so its log matches the leader's."""
    c = RaftCluster(3)
    try:
        leader, _ = c.leader()
        conn = connect_retry(leader)
        ch = conn.channel()
        declare(ch)
        ch.confirm_delivery()
        for i in range(20):
            publish(ch, X, "k", b"before", agg="a", expected=i)
        conn.close()
        f = c.followers(leader)[0]
        f.restart()
        time.sleep(1)
        leader, _ = c.leader()
        conn = connect_retry(leader)
        ch = conn.channel()
        ch.confirm_delivery()
        for i in range(20, 50):
            publish(ch, X, "k", b"after", agg="a", expected=i)
        conn.close()
        status, view = leader.http(f"/admin/exchanges/{X}/events?from=1&limit=1")
        head = view["head"]
        time.sleep(1.5)
    finally:
        for n in c.nodes:
            n.kill()
    try:
        bk = tempfile.mkdtemp(prefix="guaramq-bk-")
        r = subprocess.run([str(BINARY), "backup", "--to", bk, "--data-dir", f.data_dir, *f.extra_args],
                           capture_output=True, text=True, timeout=120)
        assert r.returncode == 0, r.stderr
        m = json.load(open(os.path.join(bk, "manifest.json")))
        assert next(e for e in m["exchanges"] if e["name"] == X)["head"] == head
        shutil.rmtree(bk, ignore_errors=True)
    finally:
        c.close()
