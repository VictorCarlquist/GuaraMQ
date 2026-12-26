"""Rolling upgrade of a Raft and of a Multi-Raft cluster from a previous
release, one node at a time, writing at every mixed step.

Opt-in: set GUARAMQ_OLD_BIN to the previous release's binary (for example a
build of the last tag). Covers both directions of a mixed cluster (an old
leader replicating to a new follower, a new leader falling back for an old
follower: to JSON for a release before the binary format, to one append per
round trip for a release before pipelined appends), and a full restart that
reads the Raft logs the old release left."""

import os
import time
from pathlib import Path

import pytest

from conftest import BINARY as NEW
from test_multi_raft import GROUPS, MultiCluster, declare_group
from test_pika import drain, publish
from test_raft import RaftCluster, connect_retry, setup

OLD = os.environ.get("GUARAMQ_OLD_BIN")
pytestmark = pytest.mark.skipif(not OLD, reason="set GUARAMQ_OLD_BIN to a previous release's binary")

EXCHANGE, QUEUE, KEY = "pedidos.log", "q.raft", "pedido.pago"


class Writer:
    """Appends batches to one aggregate with expected versions, so a lost
    or duplicated write fails the next batch."""

    def __init__(self):
        self.version = 0

    def batch(self, node, n=10):
        conn, ch = setup(node, queue=QUEUE)
        try:
            for _ in range(n):
                publish(ch, EXCHANGE, KEY, f"v{self.version + 1}".encode(), agg="a", expected=self.version)
                self.version += 1
        finally:
            conn.close()


def upgrade(node):
    """Restart `node` on the binary under test (same data directory)."""
    node.kill()
    node.binary = Path(NEW)
    node.start()


def test_rolling_upgrade_from_the_previous_release():
    c = RaftCluster(3, binary=OLD)
    w = Writer()
    try:
        leader, _ = c.leader()
        w.batch(leader)
        f1, f2 = c.followers(leader)

        # 1. First follower on the new binary; then quorum needs it: the old
        #    leader replicates to a new follower (JSON in, JSON out).
        upgrade(f1)
        w.batch(leader)
        f2.kill()
        w.batch(leader)
        f2.start()

        # 2. Second follower.
        upgrade(f2)
        w.batch(leader)

        # 3. The old leader goes away: a new node leads. The old node comes
        #    back on the old binary (an upgrade still in progress) and the
        #    new leader must reach it in what it speaks: stop the other new
        #    node so every commit needs the old one.
        old = leader
        old.kill()
        leader, _ = c.leader(exclude=(old,))
        assert leader.binary == Path(NEW)
        old.start()
        other = next(n for n in (f1, f2) if n is not leader)
        other.kill()
        w.batch(leader)
        # A release with pipelined appends (0.3.0 on) carries this message
        # itself and needs no fallback.
        if b"does not pipeline appends" not in Path(OLD).read_bytes():
            log = leader.log()
            assert "does not read binary frames" in log or "does not pipeline appends" in log, log
        other.start()

        # 4. Last node upgraded.
        upgrade(old)
        w.batch(leader)

        # 5. Full restart: every Raft log mixes JSON and binary entries.
        for n in c.nodes:
            n.kill()
        for n in c.nodes:
            n.start()
        leader, _ = c.leader(timeout=30)
        w.batch(leader)

        conn = connect_retry(leader)
        got = [b for _, _, b in drain(conn.channel(), QUEUE, w.version, timeout=20)]
        conn.close()
        assert got == [f"v{i}".encode() for i in range(1, w.version + 1)], (len(got), w.version)
    finally:
        c.close()


def spread_leaders(c, timeout=40):
    """Waits until every node leads a group again (leadership is balanced
    after a restart), so each step has leaders of both versions.

    A node can be back before the others notice that it was gone: they
    still name it as the leader of a group it no longer serves, and a
    publish sent there is refused. So the leader has to be serving the
    group, and every node has to name it."""
    deadline = time.time() + timeout
    seen = None
    while time.time() < deadline:
        try:
            seen = {n.raft_id: {g["group"]: (g["leader"], g["serving_here"]) for g in c.info(n)["groups"]}
                    for n in c.nodes}
        except OSError:  # a node that is still starting
            time.sleep(0.2)
            continue
        serving = {g: i for i, groups in seen.items() for g, (_, here) in groups.items() if here}
        agreed = all(leader is not None and int(leader) == serving.get(g)
                     for groups in seen.values() for g, (leader, _) in groups.items())
        if agreed and len(serving) == c.groups and len(set(serving.values())) == len(c.nodes):
            return
        time.sleep(0.2)
    raise AssertionError(seen)


def test_multi_raft_rolling_upgrade_from_the_previous_release():
    """Every node takes clients for every group, so publishes, deliveries and
    acks cross the inter-node bus between the two versions, both ways."""
    c = MultiCluster(3, binary=OLD)
    try:
        spread_leaders(c)
        tags = [c.tag_for(c.nodes[0], g) for g in range(GROUPS)]
        conn = connect_retry(c.nodes[0])
        for t in tags:
            declare_group(conn.channel(), t)
        conn.close()

        version = 0

        def exchange_between_all_nodes(n=30):
            nonlocal version
            for i, publisher in enumerate(c.nodes):
                consumer = c.nodes[(i + 1) % len(c.nodes)]
                first, version = version + 1, version + n
                conn = connect_retry(publisher)
                ch = conn.channel()
                ch.confirm_delivery()
                for v in range(first, version + 1):
                    for t in tags:
                        publish(ch, f"{{{t}}}.log", "k", f"{t}:{v}".encode(), agg=f"agg-{t}", expected=v - 1)
                conn.close()
                conn = connect_retry(consumer)
                ch = conn.channel()
                for t in tags:
                    got = [b for _, _, b in drain(ch, f"{{{t}}}.q", n, timeout=20)]
                    assert got == [f"{t}:{v}".encode() for v in range(first, version + 1)], (t, len(got))
                conn.close()

        exchange_between_all_nodes()
        for node in c.nodes:
            upgrade(node)
            spread_leaders(c)
            exchange_between_all_nodes()
    finally:
        c.close()
