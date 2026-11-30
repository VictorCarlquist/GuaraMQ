"""Stream consumers and consumer groups: an exchange log read directly with
server-side offsets (x-stream-offset / x-consumer-group), partition
assignment and rebalancing, commits that survive restarts, admin seek."""

import time
import urllib.parse

import pytest

from test_pika import publish

X = "st.orders"


def setup(ch, partitions=None):
    args = {"x-partitions": partitions} if partitions else {}
    ch.exchange_declare(X, "direct", durable=True, arguments=args)
    ch.confirm_delivery()


def fill(ch, start, n, prefix="e"):
    for i in range(start, start + n):
        publish(ch, X, "k", f"{prefix}{i}".encode(), agg=f"a{i}")


def take(ch, n, args, timeout=5, ack=True, prefetch=50):
    """Consume up to `n` events from the exchange log."""
    ch.basic_qos(prefetch_count=prefetch)
    out = []
    deadline = time.time() + timeout
    for method, props, body in ch.consume(X, inactivity_timeout=0.3, arguments=args):
        if method is not None:
            out.append((method, props, body.decode()))
            if ack:
                ch.basic_ack(method.delivery_tag)
        if len(out) >= n or time.time() > deadline:
            break
    ch.cancel()
    return out


def bodies(msgs):
    return [b for _, _, b in msgs]


def test_stream_offsets_first_next_offset_and_timestamp(broker):
    c = broker.connect()
    ch = c.channel()
    setup(ch)
    fill(ch, 0, 10)
    time.sleep(0.05)
    ts = int(time.time())  # AMQP timestamps have second precision
    time.sleep(1.1)
    fill(ch, 10, 5)
    got = take(c.channel(), 15, {"x-stream-offset": "first"})
    assert bodies(got) == [f"e{i}" for i in range(15)]
    assert [p.headers["x-global-offset"] for _, p, _ in got] == list(range(1, 16))
    assert bodies(take(c.channel(), 5, {"x-stream-offset": 12})) == ["e11", "e12", "e13", "e14"]
    import datetime
    when = datetime.datetime.fromtimestamp(ts + 1, tz=datetime.timezone.utc)
    assert bodies(take(c.channel(), 10, {"x-stream-offset": when})) == [f"e{i}" for i in range(10, 15)]
    # "next": only what is published after subscribing.
    sub = c.channel()
    sub.basic_qos(prefetch_count=10)
    gen = sub.consume(X, inactivity_timeout=0.5, arguments={"x-stream-offset": "next"})
    assert next(gen) == (None, None, None)
    fill(ch, 15, 2)
    seen = []
    for m, _, b in gen:
        if m is None:
            break
        seen.append(b.decode())
        sub.basic_ack(m.delivery_tag)
    assert seen == ["e15", "e16"]
    c.close()


def test_group_resumes_from_the_committed_position(broker):
    c = broker.connect()
    ch = c.channel()
    setup(ch)
    fill(ch, 0, 20)
    g = {"x-consumer-group": "billing", "x-stream-offset": "first"}
    first = take(c.channel(), 8, g)
    assert bodies(first) == [f"e{i}" for i in range(8)]
    time.sleep(0.4)  # commit flush
    # Same group: continues after the acked ones; x-stream-offset is ignored.
    nxt = take(c.channel(), 50, g, timeout=2)
    assert bodies(nxt) == [f"e{i}" for i in range(8, 20)]
    time.sleep(0.4)
    status, body = broker.http("/admin/consumer-groups")
    grp = next(x for x in body["groups"] if x["group"] == "billing")
    assert grp["partitions"][0]["position"] == 21 and grp["partitions"][0]["lag"] == 0, grp
    # A different group starts on its own.
    assert len(take(c.channel(), 50, {"x-consumer-group": "audit", "x-stream-offset": "first"}, timeout=2)) == 20
    c.close()


def test_unacked_events_are_redelivered_to_the_next_member(broker):
    c = broker.connect()
    ch = c.channel()
    setup(ch)
    fill(ch, 0, 10)
    g = {"x-consumer-group": "g1", "x-stream-offset": "first"}
    w = c.channel()
    w.basic_qos(prefetch_count=6)
    gen = w.consume(X, inactivity_timeout=2, arguments=g)
    got = [next(gen) for _ in range(6)]
    assert [b.decode() for _, _, b in got] == [f"e{i}" for i in range(6)]
    for m, _, _ in got[:3]:
        w.basic_ack(m.delivery_tag)  # e0..e2 acked, e3..e5 not
    w.close()  # (pika's cancel() would nack every unacked message)
    time.sleep(0.4)
    assert bodies(take(c.channel(), 50, g, timeout=2)) == [f"e{i}" for i in range(3, 10)]
    c.close()


def test_partitions_are_split_among_members_and_rebalanced(broker):
    c = broker.connect()
    ch = c.channel()
    setup(ch, partitions=4)
    fill(ch, 0, 80)
    g = {"x-consumer-group": "workers", "x-stream-offset": "first"}
    a, b = c.channel(), c.channel()
    a.basic_qos(prefetch_count=5)
    b.basic_qos(prefetch_count=5)
    got = {"a": [], "b": []}
    gen_a = a.consume(X, inactivity_timeout=0.2, arguments=g)
    gen_b = b.consume(X, inactivity_timeout=0.2, arguments=g)
    # pika subscribes on the first next(): register both members first.
    for name, ch_, gen in (("a", a, gen_a), ("b", b, gen_b)):
        m, _, body = next(gen)
        if m is not None:
            got[name].append(body.decode())
            ch_.basic_ack(m.delivery_tag)

    def pull(name, ch_, gen):
        """Everything buffered for this consumer until it goes quiet."""
        while True:
            m, p, body = next(gen)
            if m is None:
                return
            got[name].append(body.decode())
            ch_.basic_ack(m.delivery_tag)

    deadline = time.time() + 10
    while time.time() < deadline and len(set(got["a"]) | set(got["b"])) < 80:
        pull("a", a, gen_a)
        pull("b", b, gen_b)
    pull("b", b, gen_b)  # partitions moved to b after a had read them
    # Every event delivered; duplicates only for partitions that moved
    # while the first member already had them in flight (at-least-once).
    assert sorted(set(got["a"]) | set(got["b"])) == sorted(f"e{i}" for i in range(80))
    assert got["b"], "the second member owns partitions"
    status, body = broker.http("/admin/consumer-groups")
    grp = next(x for x in body["groups"] if x["group"] == "workers")
    owners = {p["owner"] for p in grp["partitions"]}
    assert len(owners) == 2 and len(grp["members"]) == 2, grp
    # One member leaves: the other one takes all partitions.
    b.cancel()
    b.close()
    time.sleep(0.3)
    fill(ch, 80, 20)
    got["a"] = []
    deadline = time.time() + 6
    while time.time() < deadline and not {f"e{i}" for i in range(80, 100)} <= set(got["a"]):
        pull("a", a, gen_a)
    assert {f"e{i}" for i in range(80, 100)} <= set(got["a"])
    c.close()


def test_positions_survive_a_restart_and_admin_seek(broker):
    c = broker.connect()
    ch = c.channel()
    setup(ch)
    fill(ch, 0, 10)
    g = {"x-consumer-group": "durable", "x-stream-offset": "first"}
    assert len(take(c.channel(), 6, g)) == 6
    time.sleep(0.4)
    c.close()
    broker.restart()
    c = broker.connect()
    assert bodies(take(c.channel(), 50, g, timeout=2)) == [f"e{i}" for i in range(6, 10)]
    time.sleep(0.4)
    status, body = broker.http("/admin/consumer-groups/durable/offsets", "PUT", {"exchange": X, "offset": "first"})
    assert status == 200, body
    assert bodies(take(c.channel(), 50, g, timeout=2)) == [f"e{i}" for i in range(10)]
    status, body = broker.http("/admin/consumer-groups/durable/offsets", "PUT", {"exchange": X, "offset": 9})
    assert status == 200
    assert bodies(take(c.channel(), 50, g, timeout=2)) == ["e8", "e9"]
    time.sleep(0.4)
    status, body = broker.http(f"/admin/consumer-groups/durable?exchange={urllib.parse.quote(X)}", "DELETE")
    assert status == 200, body
    status, body = broker.http("/admin/consumer-groups")
    assert all(x["group"] != "durable" for x in body["groups"])
    c.close()


def test_nack_requeue_redelivers_and_reject_skips(broker):
    c = broker.connect()
    ch = c.channel()
    setup(ch)
    fill(ch, 0, 3)
    w = c.channel()
    w.basic_qos(prefetch_count=10)
    seen = []
    for m, _, body in w.consume(X, inactivity_timeout=0.5, arguments={"x-consumer-group": "n", "x-stream-offset": "first"}):
        if m is None:
            break
        b = body.decode()
        seen.append((b, m.redelivered))
        if b == "e1" and not m.redelivered:
            w.basic_nack(m.delivery_tag, requeue=True)
        elif b == "e2":
            w.basic_reject(m.delivery_tag, requeue=False)
        else:
            w.basic_ack(m.delivery_tag)
    w.cancel()
    assert ("e1", True) in seen and seen.count(("e2", False)) == 1, seen
    time.sleep(0.4)
    status, body = broker.http("/admin/consumer-groups")
    grp = next(x for x in body["groups"] if x["group"] == "n")
    assert grp["partitions"][0]["position"] == 4, grp
    c.close()


def test_multi_raft_stream_group_through_a_remote_leader():
    from test_multi_raft import MultiCluster
    from test_raft import connect_retry
    c = MultiCluster(3)
    try:
        leaders = c.leaders()
        node = c.nodes[0]
        g = next(g for g, l in leaders.items() if l is not node)
        tag = c.tag_for(node, g)
        x = f"{{{tag}}}.log"
        conn = connect_retry(node)
        ch = conn.channel()
        ch.exchange_declare(x, "direct", durable=True)
        ch.confirm_delivery()
        for i in range(10):
            publish(ch, x, "k", f"m{i}".encode(), agg=f"a{i}")
        w = conn.channel()
        w.basic_qos(prefetch_count=20)
        args = {"x-consumer-group": "remote", "x-stream-offset": "first"}
        seen = []
        for m, _, body in w.consume(x, inactivity_timeout=1.5, arguments=args):
            if m is None:
                break
            seen.append(body.decode())
            if len(seen) <= 6:
                w.basic_ack(m.delivery_tag)
        assert seen == [f"m{i}" for i in range(10)]
        w.close()
        time.sleep(0.5)
        # Acks crossed the bus: the group resumes after the 6 acked events.
        w = conn.channel()
        again = []
        for m, _, body in w.consume(x, inactivity_timeout=1.5, arguments=args):
            if m is None:
                break
            again.append(body.decode())
            w.basic_ack(m.delivery_tag)
        assert again == [f"m{i}" for i in range(6, 10)], again
        w.close()
        time.sleep(0.5)
        # Admin through a node that does not lead the group.
        status, body = node.http("/admin/consumer-groups")
        assert status == 200, body
        grp = next(x for x in body["groups"] if x["group"] == "remote")
        assert grp["exchange"] == x and grp["partitions"][0]["position"] == 11, grp
        status, body = node.http("/admin/consumer-groups/remote/offsets", "PUT", {"exchange": x, "offset": "first"})
        assert status == 200, body
        w = conn.channel()
        replay = []
        for m, _, body in w.consume(x, inactivity_timeout=1.5, arguments=args):
            if m is None:
                break
            replay.append(body.decode())
            w.basic_ack(m.delivery_tag)
        assert replay == [f"m{i}" for i in range(10)], replay
        conn.close()
    finally:
        c.close()
