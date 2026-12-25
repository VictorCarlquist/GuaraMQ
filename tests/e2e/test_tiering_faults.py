"""S3 tiering when things go wrong: S3 down, slow or without an object, a
bucket shared by several brokers or by Raft nodes, interrupted uploads."""

import os
import shutil
import time
import uuid

import pytest
from test_pika import drain, publish
from test_raft import RaftCluster, connect_retry
from test_tiering import s3_available
from s3_faults import KEY, S3, SECRET, Proxy, keys, s3

pytestmark = pytest.mark.skipif(not s3_available(), reason="MinIO not available")

X = "faults.log"


def args(endpoint=S3, bucket=None, every=200):
    return [
        "--s3-endpoint", endpoint, "--s3-bucket", bucket or new_bucket(),
        "--s3-access-key", KEY, "--s3-secret-key", SECRET,
        "--tiering-keep-local-segments", "1", "--cold-compaction-interval-ms", str(every),
        # Events in the batch cache would hide the outages.
        "--batch-cache-bytes", "0", "--tiering-cache-bytes", "1",
    ]


def new_bucket():
    return f"gmq-{uuid.uuid4().hex[:8]}"


def body(i):
    return b"%06d:" % i + bytes(300)


def number(message):
    return int(message[2][:6])


def segs(b, ext, x=X):
    d = os.path.join(b.data_dir, "exchanges", x, "segments")
    return sorted(os.path.join(d, f) for f in os.listdir(d) if f.endswith("." + ext)) if os.path.isdir(d) else []


def only_in_s3(b, x=X):
    return [m for m in segs(b, "s3", x) if not os.path.exists(m[:-3] + ".log")]


def until(cond, timeout=20):
    end = time.time() + timeout
    while not (v := cond()) and time.time() < end:
        time.sleep(0.1)
    return v


def channel(b, prefetch=50):
    ch = b.connect().channel()
    ch.confirm_delivery()
    ch.basic_qos(prefetch_count=prefetch)
    return ch


def declare(ch, x=X, **extra):
    ch.exchange_declare(x, "fanout", durable=True, arguments={
        "x-segment-max-bytes": 8192, "x-require-aggregate-id": False, **extra})


def fill(ch, ids, x=X, agg="a"):
    for i in ids:
        publish(ch, x, "", body(i), agg=agg)


def tiered_backlog(b, n=150, agg="a", queue="q.live"):
    """`n` events waiting in a queue, most of them only in S3."""
    ch = channel(b)
    declare(ch)
    if queue:
        ch.queue_declare(queue, durable=True)
        ch.queue_bind(queue, X, "")
    fill(ch, range(n), agg=agg)
    ch.connection.close()
    assert until(lambda: len(only_in_s3(b)) >= 4)


def replay(b, n, timeout=20, x=X):
    ch = channel(b, 200)
    q = f"q.{uuid.uuid4().hex[:6]}"
    ch.queue_declare(q, durable=True)
    ch.queue_bind(q, x, "", arguments={"x-replay-from": 0})
    got = [number(m) for m in drain(ch, q, n, timeout=timeout)]
    ch.connection.close()
    return got


def set_interval(b, ms):
    b.extra_args[b.extra_args.index("--cold-compaction-interval-ms") + 1] = str(ms)


# ---------------------------------------------------------------- outages


@pytest.mark.parametrize("agg", ["a", None])
@pytest.mark.parametrize("mode", ["refuse", "503", "cut", "hang"])
def test_an_outage_only_delays_deliveries(make_broker, mode, agg):
    """#112, #116: nothing goes to the DLQ, and the consumer stays connected."""
    p = Proxy()
    b = make_broker(*args(p.url))
    tiered_backlog(b, agg=agg)
    p.mode = mode
    ch = channel(b)
    during = drain(ch, "q.live", 150, timeout=7)
    p.heal()
    after = drain(ch, "q.live", 150 - len(during), timeout=20)
    got = [number(m) for m in during + after]
    assert sorted(got) == list(range(150))
    if agg:
        assert got == sorted(got), "order of the aggregate"
    assert not any(m[1].headers.get("x-delivery-count") for m in after), "an outage is not an attempt"
    ch.connection.close()


def test_slow_reads_are_delivered_and_hold_back_nothing(make_broker):
    """A batch that takes long to read is delivered when it is ready, and the
    connection answers meanwhile."""
    p = Proxy()
    # One historical read at a time, as on a machine with few CPUs.
    b = make_broker(*args(p.url), "--io-historical-reads", "1")
    tiered_backlog(b, agg=None)
    p.mode = "slow"
    ch = channel(b, 100)
    other = ch.connection.channel()
    got, slowest, end = [], 0, time.time() + 180
    ch.basic_consume("q.live", lambda c, m, props, data: (got.append(int(data[:6])), c.basic_ack(m.delivery_tag)))
    while len(got) < 150 and time.time() < end:
        t = time.time()
        other.queue_declare("q.other")
        slowest = max(slowest, time.time() - t)
        ch.connection.process_data_events(0.1)
    ch.connection.close()
    assert sorted(got) == list(range(150))
    assert slowest < 1, slowest


def test_a_replay_goes_on_after_an_outage(make_broker):
    """#113"""
    p = Proxy()
    b = make_broker(*args(p.url))
    tiered_backlog(b, queue=None)
    p.mode = "refuse"
    ch = channel(b)
    ch.queue_declare("q.replay", durable=True)
    ch.queue_bind("q.replay", X, "", arguments={"x-replay-from": 0})
    time.sleep(2)
    p.heal()
    assert [number(m) for m in drain(ch, "q.replay", 150, timeout=20)] == list(range(150))
    ch.connection.close()


def test_a_stream_consumer_goes_on_after_an_outage(make_broker):
    p = Proxy()
    b = make_broker(*args(p.url))
    tiered_backlog(b, queue=None)
    p.mode = "refuse"
    ch = channel(b)
    got, end = [], time.time() + 25
    for m, _, data in ch.consume(X, inactivity_timeout=0.5, arguments={"x-stream-offset": "first"}):
        if m:
            got.append(int(data[:6]))
            ch.basic_ack(m.delivery_tag)
        elif p.mode != "ok":
            p.heal()
        if len(got) >= 150 or time.time() > end:
            break
    ch.cancel()
    ch.connection.close()
    assert got == list(range(150))


@pytest.mark.parametrize("mode", ["refuse", "503", "hang"])
def test_the_broker_starts_without_s3(make_broker, mode):
    """#111, #116: with a backlog in S3, which is delivered once S3 is back."""
    p = Proxy()
    b = make_broker(*args(p.url))
    tiered_backlog(b)
    b.kill()
    p.mode = mode
    b.start()
    ch = channel(b)
    fill(ch, [150])
    p.heal()
    assert [number(m) for m in drain(ch, "q.live", 151, timeout=30)] == list(range(151))
    ch.connection.close()


def test_a_missing_object_loses_only_its_own_events(make_broker):
    """#111"""
    bucket = new_bucket()
    b = make_broker(*args(bucket=bucket))
    tiered_backlog(b, agg=None)
    b.kill()
    lost, following = sorted(k for k in keys(bucket) if k.endswith(".log"))[1:3]
    first, end = (int(os.path.basename(k).split(".")[0]) for k in (lost, following))
    assert s3("DELETE", bucket, lost)[0] == 204
    want = [i for i in range(150) if not first <= i + 1 < end]
    for _ in range(2):  # the second time, the loss is already recorded
        b.start()
        ch = channel(b, 200)
        assert sorted(number(m) for m in drain(ch, "q.live", len(want), timeout=15, ack=False)) == want
        ch.connection.close()
        _, health = b.http(f"/admin/exchanges/{X}/storage")
        (lost_range,) = health["partitions"][0]["lost"]
        assert (lost_range["from"], lost_range["to"], lost_range["blocks_writes"]) == (first, end - 1, False)
        b.kill()
    b.start()
    ch = channel(b)
    fill(ch, [150])  # writes are not blocked: the versions are known
    ch.connection.close()


# ---------------------------------------------------------------- uploads


@pytest.mark.parametrize("shared", [True, False])
def test_an_unreadable_marker_never_costs_data(make_broker, shared):
    """#108: what a full disk left behind in earlier versions. `shared`: the
    local segment is still there; otherwise it was already deleted."""
    b = make_broker(*args(every=0))
    ch = channel(b)
    declare(ch)
    fill(ch, range(150))
    ch.connection.close()
    b.kill()
    before = b.data_dir + ".before"
    shutil.copytree(b.data_dir, before)
    set_interval(b, 200)
    b.start()
    assert until(lambda: len(only_in_s3(b)) >= 4)
    b.kill()
    marker = only_in_s3(b)[0]
    if shared:
        shutil.copy(marker.replace(b.data_dir, before)[:-3] + ".log", marker[:-3] + ".log")
    shutil.rmtree(before)
    open(marker, "w").close()
    b.start()
    assert until(lambda: marker in only_in_s3(b))
    assert replay(b, 150) == list(range(150))
    assert os.path.getsize(marker) > 0, "repaired"


def test_a_key_without_list_permission_can_upload(make_broker):
    """#118"""
    p, bucket = Proxy("no_list"), new_bucket()
    assert s3("PUT", bucket)[0] == 200
    b = make_broker(*args(p.url, bucket))
    tiered_backlog(b, queue=None)
    assert replay(b, 150) == list(range(150))


def test_the_bucket_is_created_when_s3_comes_back(make_broker):
    """#114"""
    p = Proxy("refuse")
    b = make_broker(*args(p.url))
    ch = channel(b)
    declare(ch)
    fill(ch, range(100))
    ch.connection.close()
    assert not segs(b, "s3")
    p.heal()
    assert until(lambda: len(only_in_s3(b)) >= 2)


def test_a_damaged_segment_does_not_stop_the_others(make_broker):
    """#115"""
    b = make_broker(*args(every=0))
    names = [f"x{i}.log" for i in range(5)]
    ch = channel(b)
    for x in names:
        declare(ch, x, **{"x-cold-compression-codec": "zstd"})
        fill(ch, range(100), x)
    ch.connection.close()
    b.kill()
    with open(segs(b, "log", names[0])[0], "r+b") as f:
        f.seek(200)
        byte = f.read(1)[0]
        f.seek(200)
        f.write(bytes([byte ^ 1]))
    set_interval(b, 200)
    b.start()
    assert until(lambda: all(len(only_in_s3(b, x)) >= 2 for x in names[1:])), b.log()[-800:]
    assert until(lambda: only_in_s3(b, names[0])), "nor the other segments of its exchange"
    assert replay(b, 100, x=names[1]) == list(range(100))


# ---------------------------------------------------------------- keys


def test_brokers_can_share_a_bucket(make_broker):
    """#110, #117: neither overwrites nor deletes what the other uploaded."""
    bucket = new_bucket()
    brokers = [make_broker(*args(bucket=bucket)) for _ in range(2)]
    for n, b in enumerate(brokers):
        ch = channel(b)
        declare(ch)
        fill(ch, range(n * 1000, n * 1000 + 120))
        ch.connection.close()
        assert until(lambda: len(only_in_s3(b)) >= 3)
    assert replay(brokers[0], 120) == list(range(120))
    ch = channel(brokers[1])
    ch.exchange_delete(X)
    ch.connection.close()
    markers = len(segs(brokers[0], "s3"))
    assert until(lambda: sum(k.endswith(".log") for k in keys(bucket)) == markers), "the other's objects are deleted"
    assert replay(brokers[0], 120) == list(range(120))


def test_raft_nodes_can_share_a_bucket():
    """#109: a follower that catches up by snapshot has other segments."""
    cl = RaftCluster(3, extra=args() + ["--raft-snapshot-every", "20"])
    try:
        leader, _ = cl.leader()
        ch = connect_retry(leader).channel()
        ch.confirm_delivery()
        declare(ch)
        fill(ch, range(10))
        late = cl.followers(leader)[0]
        late.kill()
        fill(ch, range(10, 200))
        time.sleep(1)
        late.start()
        assert until(lambda: "raft snapshot installed" in late.log_path.read_text(errors="replace"))
        fill(ch, range(200, 300))
        ch.connection.close()
        assert until(lambda: all(len(only_in_s3(n)) >= 3 for n in cl.nodes))
        for node in cl.nodes:  # each from its own replica
            got = []
            while len(got) < 300:
                _, r = node.http(f"/admin/exchanges/{X}/aggregates/a?from_version={len(got) + 1}&limit=100")
                assert r.get("events"), (node.raft_id, len(got), r)
                got += [e["version"] for e in r["events"]]
            assert got == list(range(1, 301))
    finally:
        cl.close()


@pytest.mark.parametrize("why", ["exchange deleted", "retention"])
def test_objects_are_deleted_even_if_s3_was_down(make_broker, why):
    """#117: the pending deletes also survive a restart."""
    p, bucket = Proxy(), new_bucket()
    b = make_broker(*args(p.url, bucket), "--retention-interval-ms", "300")
    tiered_backlog(b, queue=None)
    time.sleep(1)
    p.mode = "refuse"
    if why == "retention":
        status, r = b.http(f"/admin/exchanges/{X}/config", "PATCH", {"x-retention-bytes": 9000})
        assert status == 200, r
        assert until(lambda: len(segs(b, "sum")) < 4)
    else:
        ch = channel(b)
        ch.exchange_delete(X)
        ch.connection.close()
    assert keys(bucket)
    b.restart()
    p.heal()

    def orphans():
        kept = {os.path.basename(f).split(".")[0] for f in segs(b, "sum")}
        return [k for k in keys(bucket) if os.path.basename(k).split(".")[0] not in kept]

    assert until(lambda: not orphans()), orphans()


class OnlyLogs(Proxy):
    """S3 fails after the `.log` of a segment, before its `.idx`."""

    def _pump(self, a, b, mode):
        class Cut:
            def __getattr__(self, name):
                return getattr(a, name)

            def recv(self, n):
                data = a.recv(n)
                if b".idx" in data.split(b"\r\n", 1)[0]:
                    raise OSError("cut")
                return data

        super()._pump(Cut() if mode == "only_logs" else a, b, mode)


@pytest.mark.parametrize("restart", [False, True])
def test_retention_deletes_what_an_interrupted_upload_left(make_broker, restart):
    """#122"""
    p, bucket = OnlyLogs("only_logs"), new_bucket()
    b = make_broker(*args(p.url, bucket), "--retention-interval-ms", "300")
    ch = channel(b)
    declare(ch)
    fill(ch, range(150))
    ch.connection.close()
    assert until(lambda: keys(bucket))
    time.sleep(1)
    assert all(k.endswith(".log") for k in keys(bucket)) and not segs(b, "s3")
    if restart:
        b.restart()
    status, r = b.http(f"/admin/exchanges/{X}/config", "PATCH", {"x-retention-ms": 1})
    assert status == 200, r
    assert until(lambda: len(segs(b, "log")) == 1)
    p.heal()
    assert until(lambda: not keys(bucket)), keys(bucket)


def test_an_exchange_declared_again_starts_clean(make_broker):
    """#110"""
    b = make_broker(*args())
    tiered_backlog(b, queue=None)
    ch = channel(b)
    ch.exchange_delete(X)
    declare(ch)
    fill(ch, range(1000, 1150))
    ch.connection.close()
    assert until(lambda: len(only_in_s3(b)) >= 4)
    time.sleep(1)
    assert replay(b, 150) == list(range(1000, 1150))


@pytest.mark.skipif(not os.environ.get("GUARAMQ_OLD_BIN"), reason="needs GUARAMQ_OLD_BIN (0.3.1 or earlier)")
def test_segments_tiered_by_an_earlier_version(make_broker):
    bucket = new_bucket()
    b = make_broker(*args(bucket=bucket))
    b.kill()
    current, b.binary = b.binary, os.environ["GUARAMQ_OLD_BIN"]
    shutil.rmtree(b.data_dir)
    os.mkdir(b.data_dir)
    b.start()
    tiered_backlog(b)
    # Only the active segment and the newest closed one stay local: a kill
    # during an upload would leave objects that no marker names.
    assert until(lambda: len(segs(b, "log")) == 2)
    b.kill()
    old = [k for k in keys(bucket) if k.count("/") == 1]
    if not old:
        pytest.skip("GUARAMQ_OLD_BIN already uses the current names")
    open(only_in_s3(b)[0], "w").close()  # and one that a full disk left empty
    b.binary = current
    b.start()
    ch = channel(b)
    fill(ch, range(150, 300))
    assert [number(m) for m in drain(ch, "q.live", 300, timeout=20)] == list(range(300))
    assert until(lambda: any(k.count("/") == 2 for k in keys(bucket)))
    assert replay(b, 300) == list(range(300))
    ch.exchange_delete(X)
    ch.connection.close()
    assert until(lambda: not keys(bucket)), keys(bucket)


def test_an_outage_only_delays_amqp10_deliveries(make_broker):
    """#112"""
    from test_amqp10 import amqp10

    p = Proxy()
    b = make_broker(*args(p.url))
    tiered_backlog(b)
    p.mode = "refuse"
    c = amqp10(b)
    r = c.create_receiver("/queues/q.live", credit=50)
    time.sleep(4)
    p.heal()
    got = []
    while len(got) < 150:
        m = r.receive(timeout=20)
        got.append(int(bytes(m.body)[:6]))
        assert not m.delivery_count, "an outage is not an attempt"
        r.accept()
    assert got == list(range(150))
    c.close()


def test_an_outage_only_delays_deliveries_through_another_node():
    """#112: Multi-Raft, with the consumer on a node that is not the leader."""
    from test_multi_raft import MultiCluster

    p = Proxy()
    cl = MultiCluster(3, extra=args(p.url))
    try:
        leaders = cl.leaders()
        ch = connect_retry(cl.nodes[0]).channel()
        ch.confirm_delivery()
        x, q = "{t}.log", "{t}.q"
        declare(ch, x)
        ch.queue_declare(q, durable=True)
        ch.queue_bind(q, x, "")
        fill(ch, range(150), x)
        ch.connection.close()
        leader = leaders[cl.nodes[0].http("/admin/placement/{t}.log")[1]["group"]]

        def markers():
            return [f for _, _, files in os.walk(leader.data_dir) for f in files if f.endswith(".s3")]

        assert until(lambda: len(markers()) >= 4)
        p.mode = "refuse"
        other = next(n for n in cl.nodes if n is not leader)
        ch = connect_retry(other).channel()
        ch.basic_qos(prefetch_count=50)
        during = drain(ch, q, 150, timeout=5)
        assert len(during) < 150, "the outage reached the reads"
        p.heal()
        got = during + drain(ch, q, 150 - len(during), timeout=20)
        assert [number(m) for m in got] == list(range(150))
        ch.connection.close()
    finally:
        cl.close()
