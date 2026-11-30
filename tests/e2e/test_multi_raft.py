"""Multi-Raft chaos suite: 3 nodes x 3 Raft groups.

Entities are placed by `{hash tag}`; every node accepts any client and
routes each command to the leader of the owning group. Covers leader
spread, cross-node publish/consume, cross-group rejections, failover
isolation between groups, transparent consumer resubscription, per-group
partitions, remote exclusive-queue cleanup and the remote-delivery cache.
"""

import os
import signal
import threading
import time
import uuid

import pika
import pytest
from pika.exceptions import ChannelClosedByBroker, NackError

from test_pika import drain, publish
from test_raft import RaftCluster, chaos, connect_retry

GROUPS = 3


class MultiCluster(RaftCluster):
    def __init__(self, n=3, groups=GROUPS, extra=()):
        super().__init__(n, extra=("--raft-groups", str(groups), *extra))
        self.groups = groups

    def info(self, node):
        status, body = node.http("/admin/cluster")
        assert status == 200, body
        return body

    def leaders(self, timeout=20, exclude=()):
        """{group: leader node} once every group has a live leader."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            for node in self.alive(exclude):
                try:
                    groups = self.info(node)["groups"]
                except Exception:
                    continue
                out = {}
                for g in groups:
                    if g["leader"] is None:
                        break
                    leader = self.by_id(int(g["leader"]))
                    if leader in exclude or leader.proc.poll() is not None:
                        break
                    out[g["group"]] = leader
                if len(out) == self.groups:
                    return out
            time.sleep(0.2)
        raise AssertionError("not every raft group has a leader")

    def tag_for(self, node, group):
        """A hash tag whose names land in `group`."""
        for i in range(500):
            name = f"{{t{i}}}.x"
            status, body = node.http(f"/admin/placement/{name}")
            if body["group"] == group:
                return f"t{i}"
        raise AssertionError(f"no tag found for group {group}")


@pytest.fixture
def multi3():
    c = MultiCluster(3)
    yield c
    c.close()


def declare_group(ch, tag):
    ch.exchange_declare(f"{{{tag}}}.log", "direct", durable=True)
    ch.queue_declare(f"{{{tag}}}.q", durable=True)
    ch.queue_bind(f"{{{tag}}}.q", f"{{{tag}}}.log", "k")


def test_leaders_spread_and_any_node_serves_every_group(multi3):
    leaders = multi3.leaders()
    # Balancing spreads the groups over the nodes.
    deadline = time.time() + 20
    while len({n.raft_id for n in leaders.values()}) < 3 and time.time() < deadline:
        time.sleep(0.5)
        leaders = multi3.leaders()
    assert len({n.raft_id for n in leaders.values()}) == 3, {g: n.raft_id for g, n in leaders.items()}

    a, b = multi3.nodes[0], multi3.nodes[1]
    tags = [multi3.tag_for(a, g) for g in range(GROUPS)]
    conn = connect_retry(a)
    ch = conn.channel()
    ch.confirm_delivery()
    for t in tags:
        declare_group(ch, t)
    for v in range(20):
        for t in tags:
            publish(ch, f"{{{t}}}.log", "k", f"{t}:{v + 1}".encode(), agg=f"agg-{t}", expected=v)
    conn.close()

    conn = connect_retry(b)
    ch = conn.channel()
    for t in tags:
        got = drain(ch, f"{{{t}}}.q", 20, timeout=5)
        assert [m[2] for m in got] == [f"{t}:{v + 1}".encode() for v in range(20)]
        assert all(m[1].headers["x-aggregate-id"] == f"agg-{t}" for m in got)
    conn.close()
    stats = multi3.info(a)["router"]
    assert stats["forwarded"] > 0 and stats["local"] > 0, stats


def test_cross_group_operations_are_rejected_and_untagged_names_work(multi3):
    multi3.leaders()
    node = multi3.nodes[2]
    t0, t1 = multi3.tag_for(node, 0), multi3.tag_for(node, 1)
    conn = connect_retry(node)
    ch = conn.channel()
    ch.exchange_declare(f"{{{t0}}}.log", "direct", durable=True)
    ch.queue_declare(f"{{{t1}}}.q", durable=True)
    with pytest.raises(ChannelClosedByBroker) as e:
        ch.queue_bind(f"{{{t1}}}.q", f"{{{t0}}}.log", "k")
    assert e.value.reply_code == 406 and "hash tag" in e.value.reply_text
    conn.close()
    conn = connect_retry(node)
    ch = conn.channel()
    with pytest.raises(ChannelClosedByBroker) as e:
        ch.queue_declare(f"{{{t1}}}.dlq-user", durable=True,
                         arguments={"x-dead-letter-exchange": f"{{{t0}}}.dlx"})
    assert e.value.reply_code == 406
    conn.close()
    # Untagged names all live in the default group: classic apps work as-is.
    conn = connect_retry(node)
    ch = conn.channel()
    ch.confirm_delivery()
    ch.exchange_declare("pedidos.log", "direct", durable=True)
    ch.queue_declare("fila.faturamento", durable=True)
    ch.queue_bind("fila.faturamento", "pedidos.log", "pedido.pago")
    publish(ch, "pedidos.log", "pedido.pago", b"v1", agg="p1", expected=0)
    publish(ch, "", "fila.faturamento", b"direct", agg="p2", expected=0)
    got = drain(ch, "fila.faturamento", 2, timeout=5)
    assert sorted(m[2] for m in got) == [b"direct", b"v1"]
    conn.close()


def test_losing_a_node_only_affects_the_groups_it_led(multi3):
    leaders = multi3.leaders()
    entry = multi3.nodes[0]
    victim = next(n for n in leaders.values() if n is not entry)
    victim_groups = {g for g, n in leaders.items() if n is victim}
    tags = {g: multi3.tag_for(entry, g) for g in range(GROUPS)}
    conn = connect_retry(entry)
    ch = conn.channel()
    for t in tags.values():
        declare_group(ch, t)
    conn.close()

    confirmed = {g: 0 for g in tags}
    failures = {g: 0 for g in tags}
    stop = threading.Event()

    def producer(g, t):
        c = connect_retry(entry)
        ch = c.channel()
        ch.confirm_delivery()
        v = 0
        while not stop.is_set():
            mid = str(uuid.uuid4())
            for _ in range(40):  # retry until confirmed (idempotent by x-message-id)
                try:
                    publish(ch, f"{{{t}}}.log", "k", f"{v + 1}".encode(), agg=f"a{g}", expected=v, msg_id=mid)
                    confirmed[g] += 1
                    v += 1
                    break
                except Exception:
                    failures[g] += 1
                    time.sleep(0.25)
                    try:
                        c.close()
                    except Exception:
                        pass
                    c = connect_retry(entry)
                    ch = c.channel()
                    ch.confirm_delivery()
            time.sleep(0.01)
        c.close()

    threads = [threading.Thread(target=producer, args=(g, t)) for g, t in tags.items()]
    for th in threads:
        th.start()
    time.sleep(1.5)
    victim.kill(signal.SIGKILL)
    after = multi3.leaders(exclude=(victim,))
    assert all(n is not victim for n in after.values())
    time.sleep(2.0)
    stop.set()
    for th in threads:
        th.join(timeout=30)
    untouched = set(tags) - victim_groups
    assert untouched, "the victim led every group"
    for g in untouched:
        assert failures[g] == 0, f"group {g} (not led by the victim) saw failures: {failures}"
    for g in tags:
        assert confirmed[g] > 0

    conn = connect_retry(entry)
    ch = conn.channel()
    for g, t in tags.items():
        got = drain(ch, f"{{{t}}}.q", confirmed[g] + 50, timeout=6)
        versions = [int(m[1].headers["x-event-version"]) for m in got]
        assert versions == list(range(1, confirmed[g] + 1)), f"group {g}: no loss, no duplicate, in order"
    conn.close()


def test_consumer_follows_the_group_leader_transparently(multi3):
    leaders = multi3.leaders()
    g = 0
    leader = leaders[g]
    entry = next(n for n in multi3.nodes if n is not leader)
    other = next(n for n in multi3.nodes if n not in (leader, entry))
    t = multi3.tag_for(entry, g)
    conn = connect_retry(entry)
    ch = conn.channel()
    ch.confirm_delivery()
    declare_group(ch, t)
    received = []
    cancelled = []
    ch.add_on_cancel_callback(lambda *_: cancelled.append(1))

    def on_msg(c, method, props, body):
        received.append(body)
        c.basic_ack(method.delivery_tag)

    ch.basic_consume(f"{{{t}}}.q", on_msg)
    pub = connect_retry(entry).channel()
    pub.confirm_delivery()
    publish(pub, f"{{{t}}}.log", "k", b"before", agg="a", expected=0)
    deadline = time.time() + 5
    while not received and time.time() < deadline:
        conn.process_data_events(time_limit=0.1)
    assert received == [b"before"]

    status, body = leader.http(f"/admin/groups/{g}/transfer-leader/{other.raft_id}", method="POST", body={})
    assert status == 200, body
    deadline = time.time() + 15
    while multi3.leaders()[g] is not other and time.time() < deadline:
        conn.process_data_events(time_limit=0.2)
    assert multi3.leaders()[g] is other
    for attempt in range(40):
        try:
            publish(pub, f"{{{t}}}.log", "k", b"after", agg="a", expected=1, msg_id="after-1")
            break
        except Exception:
            time.sleep(0.25)
    deadline = time.time() + 10
    while b"after" not in received and time.time() < deadline:
        conn.process_data_events(time_limit=0.1)
    assert received[-1] == b"after", received
    assert not cancelled, "the client never saw the leadership move"
    assert multi3.info(entry)["router"]["resubscribed"] >= 1
    conn.close()


def test_partition_of_one_group_is_isolated(multi3):
    leaders = multi3.leaders()
    g_part = 1
    leader = leaders[g_part]
    others = [n for n in multi3.nodes if n is not leader]
    # Cut only group 1's raft traffic between its leader and the others.
    chaos_group(leader, [n.raft_id for n in others], [g_part])
    for n in others:
        chaos_group(n, [leader.raft_id], [g_part])
    try:
        deadline = time.time() + 20
        moved = None
        while time.time() < deadline:
            info = multi3.info(others[0])["groups"][g_part]
            if info["leader"] is not None and int(info["leader"]) != leader.raft_id:
                moved = int(info["leader"])
                break
            time.sleep(0.2)
        assert moved is not None, "partitioned group elected a new leader on the majority side"
        # Groups whose leader was not cut keep the same leader and term.
        for g in range(GROUPS):
            if g != g_part and leaders[g] is not leader:
                assert int(multi3.info(others[0])["groups"][g]["leader"]) == leaders[g].raft_id
    finally:
        for n in multi3.nodes:
            chaos_group(n, [], None)


def chaos_group(node, block, groups):
    import json
    import socket
    payload = json.dumps({"Chaos": {"block": block, "groups": groups}}).encode()
    with socket.create_connection(("127.0.0.1", node.raft_port), timeout=3) as s:
        s.sendall(len(payload).to_bytes(4, "big") + payload)
        n = int.from_bytes(s.recv(4), "big")
        s.recv(n)


def test_remote_exclusive_queue_is_dropped_when_the_client_leaves(multi3):
    leaders = multi3.leaders()
    g = 2
    entry = next(n for n in multi3.nodes if n is not leaders[g])
    t = multi3.tag_for(entry, g)
    conn = connect_retry(entry)
    ch = conn.channel()
    ch.queue_declare(f"{{{t}}}.excl", exclusive=True)
    conn.close()
    time.sleep(1.0)
    conn = connect_retry(multi3.nodes[0])
    ch = conn.channel()
    with pytest.raises(ChannelClosedByBroker) as e:
        ch.queue_declare(f"{{{t}}}.excl", passive=True)
    assert e.value.reply_code == 404
    conn.close()


def test_lagging_node_catches_up_by_reference_and_serves_everything():
    """Snapshots carry only a manifest; a node returning far behind pulls the
    missing events in bounded chunks, then can lead the group and serve the
    full history."""
    c = MultiCluster(3, extra=("--raft-snapshot-every", "20"))
    try:
        leaders = c.leaders()
        g = 0
        leader = leaders[g]
        victim = next(n for n in c.nodes if n is not leader)
        t = c.tag_for(leader, g)
        conn = connect_retry(leader)
        ch = conn.channel()
        ch.confirm_delivery()
        declare_group(ch, t)
        conn.close()
        victim.kill(signal.SIGKILL)
        leaders = c.leaders(exclude=(victim,))
        entry = leaders[g]
        conn = connect_retry(entry)
        ch = conn.channel()
        ch.confirm_delivery()
        for v in range(300):
            publish(ch, f"{{{t}}}.log", "k", f"e{v + 1}".encode() + b"x" * 512, agg="a", expected=v)
        conn.close()
        victim.start()
        deadline = time.time() + 30
        while "snapshot manifest applied" not in victim.log() and time.time() < deadline:
            time.sleep(0.3)
        assert "snapshot manifest applied" in victim.log(), victim.log()[-3000:]
        # Hand the group to the returning node and read everything from it.
        cur = c.leaders()[g]
        if cur is not victim:
            deadline = time.time() + 20
            while c.leaders()[g] is not victim and time.time() < deadline:
                cur = c.leaders()[g]
                cur.http(f"/admin/groups/{g}/transfer-leader/{victim.raft_id}", method="POST", body={})
                time.sleep(1.0)
        assert c.leaders()[g] is victim
        conn = connect_retry(victim)
        ch = conn.channel()
        got = drain(ch, f"{{{t}}}.q", 300, timeout=40)
        assert [m[2][:5].rstrip(b"x") for m in got[:3]] == [b"e1", b"e2", b"e3"]
        assert [int(m[1].headers["x-event-version"]) for m in got] == list(range(1, 301))
        conn.close()
    finally:
        c.close()
