"""Rolling upgrade of a Raft cluster from a previous release, one node at a
time, writing at every mixed step.

Opt-in: set GUARAMQ_OLD_BIN to the previous release's binary (for example a
build of the last tag). Covers both directions of a mixed cluster (an old
leader replicating to a new follower, a new leader falling back to JSON for
an old follower), and a full restart that reads Raft logs holding JSON and
binary entries side by side."""

import os
from pathlib import Path

import pytest

from conftest import BINARY as NEW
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
        #    new leader must reach it in JSON: stop the other new node so
        #    every commit needs the old one.
        old = leader
        old.kill()
        leader, _ = c.leader(exclude=(old,))
        assert leader.binary == Path(NEW)
        old.start()
        other = next(n for n in (f1, f2) if n is not leader)
        other.kill()
        w.batch(leader)
        assert "does not read binary frames" in leader.log(), leader.log()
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
