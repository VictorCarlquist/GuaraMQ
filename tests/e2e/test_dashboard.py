"""Admin dashboard: log browser and queue inspector APIs (read-only), on a
single node and on a Multi-Raft cluster (inspection forwarded to the
group leader over the bus)."""

import time
import urllib.parse

import pika

from test_multi_raft import MultiCluster
from test_pika import drain, publish
from test_raft import connect_retry


def q(s):
    return urllib.parse.quote(s, safe="")


def get(b, path):
    status, body = b.http(path)
    assert status == 200, (path, status, body)
    return body


def fill(b, exchange="pedidos.log", queue="q", n_aggs=3, versions=10, extra_args=None):
    conn = b.connect()
    ch = conn.channel()
    ch.exchange_declare(exchange, "direct", durable=True, arguments=extra_args or {})
    ch.exchange_declare("dlx", "direct", durable=True)
    ch.queue_declare("dlq", durable=True)
    ch.queue_bind("dlq", "dlx", "x")
    ch.queue_declare(queue, durable=True, arguments={
        "x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "x", "x-max-retries": 1})
    ch.queue_bind(queue, exchange, "k")
    ch.confirm_delivery()
    t0 = int(time.time() * 1000)
    for v in range(versions):
        for a in range(n_aggs):
            body = f'{{"agg": "a{a}", "v": {v + 1}, "note": "{"needle" if (a, v) == (1, 7) else "hay"}"}}'
            publish(ch, exchange, "k", body.encode(), agg=f"a{a}", expected=v, headers={"regiao": "sul"})
        time.sleep(0.01)
    conn.close()
    return t0


def test_log_browser_any_position_both_directions(broker):
    t0 = fill(broker)
    newest = get(broker, "/admin/exchanges/pedidos.log/events?limit=5")
    assert newest["head"] == 30 and newest["mode"] == "backward"
    assert [e["offset"] for e in newest["events"]] == [30, 29, 28, 27, 26]
    older = get(broker, f"/admin/exchanges/pedidos.log/events?limit=5&before={newest['next']}")
    assert [e["offset"] for e in older["events"]] == [25, 24, 23, 22, 21]
    middle = get(broker, "/admin/exchanges/pedidos.log/events?from=12&limit=3")
    assert [e["offset"] for e in middle["events"]] == [12, 13, 14] and middle["next"] == 15
    e = middle["events"][0]
    assert e["headers"]["regiao"] == "sul" and e["aggregate_id"] and e["preview"].startswith("{")
    # By time: the first event written at or after a point inside the run.
    mid_ts = get(broker, "/admin/exchanges/pedidos.log/events/15")["timestamp_ms"]
    at = get(broker, f"/admin/exchanges/pedidos.log/events?at_ms={mid_ts}&limit=1")
    assert at["events"][0]["timestamp_ms"] >= mid_ts and at["events"][0]["offset"] <= 15
    assert get(broker, f"/admin/exchanges/pedidos.log/events?at_ms={t0 - 10_000}&limit=1")["events"][0]["offset"] == 1
    # By aggregate, in version order, paged by version.
    agg = get(broker, "/admin/exchanges/pedidos.log/events?aggregate=a2&limit=4")
    assert [x["version"] for x in agg["events"]] == [1, 2, 3, 4] and agg["next_from_version"] == 5
    # Text search inside payloads, bounded window.
    hit = get(broker, "/admin/exchanges/pedidos.log/events?q=needle&limit=10")
    assert [(x["aggregate_id"], x["version"]) for x in hit["events"]] == [("a1", 8)]
    assert hit["scanned"] >= 30
    # Full event.
    full = get(broker, f"/admin/exchanges/pedidos.log/events/{hit['events'][0]['offset']}")
    assert full["payload_json"]["note"] == "needle" and full["payload_b64"]
    status, _ = broker.http("/admin/exchanges/nope/events")
    assert status == 404


def test_queue_inspection_never_touches_the_queue(broker):
    fill(broker)
    ins = get(broker, "/admin/queues/q/inspect")
    assert ins["pending"] == 30 and ins["aggregates_with_work"] == 3
    assert all(a["depth"] == 10 and a["state"] == "active" for a in ins["aggregates"])
    backlog = {b["exchange"]: b for b in ins["backlog"]}
    assert backlog["pedidos.log"]["pending"] == 30 and backlog["pedidos.log"]["oldest_pending_offset"] == 1
    page = get(broker, "/admin/queues/q/pending?aggregate=a1&skip=2&limit=3")
    assert page["total"] == 10
    assert [(e["version"], e["position"]) for e in page["entries"]] == [(3, 2), (4, 3), (5, 4)]
    assert page["entries"][0]["event"]["aggregate_id"] == "a1"
    # Browsing did not deliver nor requeue anything: the first delivery is
    # still version 1 and not flagged as redelivered.
    conn = broker.connect()
    ch = conn.channel()
    ch.basic_qos(prefetch_count=1)
    method, props, body = next(ch.consume("q", inactivity_timeout=3))
    assert not method.redelivered and props.headers["x-event-version"] == 1
    ins = get(broker, "/admin/queues/q/inspect")
    flight = ins["in_flight"]
    assert len(flight) == 1 and flight[0]["leader_epoch"] >= 1
    assert flight[0]["consumer_tag"] == method.consumer_tag and flight[0]["expires_in_ms"] > 0
    assert flight[0]["token"] == props.headers["x-lock-epoch"]
    assert any(c["consumer_tag"] == method.consumer_tag for c in ins["consumers"])
    # Poison the aggregate: max-retries 1 => DLQ + quarantine, visible here.
    ch.basic_nack(method.delivery_tag, requeue=True)
    for m, p, _ in ch.consume("q", inactivity_timeout=2):
        if m is None:
            break
        if p.headers.get("x-aggregate-id") == props.headers["x-aggregate-id"]:
            ch.basic_nack(m.delivery_tag, requeue=True)
            break
        ch.basic_ack(m.delivery_tag)
    ch.cancel()
    conn.close()
    deadline = time.time() + 5
    while time.time() < deadline:
        ins = get(broker, "/admin/queues/q/inspect")
        if ins["dlq_count"]:
            break
        time.sleep(0.2)
    assert ins["dlq_count"] >= 1 and ins["quarantined_count"] >= 1
    assert ins["dlq"][0]["reason"]
    # Purge: pointers go, the log stays.
    conn = broker.connect()
    ch = conn.channel()
    ch.confirm_delivery()
    for v in range(3):
        publish(ch, "pedidos.log", "k", b"late", agg="late", expected=v)
    conn.close()
    status, body = broker.http("/admin/queues/q/purge", method="POST", body={})
    assert status == 200 and body["purged"] >= 3
    assert get(broker, "/admin/queues/q/inspect")["pending"] == 0
    assert get(broker, "/admin/exchanges/pedidos.log/events?limit=1")["head"] == 33


def test_overview_includes_default_exchange(broker):
    """The default exchange ("") is a real log: its integrity state must stay in
    the admin API. The console home card and table both count it."""
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("one.x", "direct", durable=True)
    conn.close()
    ov = get(broker, "/admin/overview")
    default = [e for e in ov["exchanges"] if e["name"] == ""]
    assert len(default) == 1, "default exchange must stay in /admin/overview"
    assert default[0]["storage"] == "healthy"
    assert "one.x" in [e["name"] for e in ov["exchanges"]]
    # The transaction intent log is broker-internal: kept out of the user
    # exchange list (and its counters), but its storage state stays visible.
    assert "amq.gmq.tx" not in [e["name"] for e in ov["exchanges"]]
    internal = [e for e in ov["internal_exchanges"] if e["name"] == "amq.gmq.tx"]
    assert len(internal) == 1 and internal[0]["storage"] == "healthy"
    latest = get(broker, "/admin/stats/latest")
    assert "amq.gmq.tx" not in latest["exchanges"]


def test_partitioned_exchange_and_overview(broker):
    fill(broker, exchange="part.log", queue="pq", extra_args={"x-partitions": 4})
    ov = get(broker, "/admin/overview")
    x = next(e for e in ov["exchanges"] if e["name"] == "part.log")
    assert x["partitions"] == 4 and x["head"] == 30 and x["storage"] == "healthy"
    assert not any("~" in e["name"] for e in ov["exchanges"]), "partitions are internal"
    qq = next(e for e in ov["queues"] if e["name"] == "pq")
    assert qq["metrics"]["messages_ready"] == 30
    assert [(b["exchange"], b["key"]) for b in qq["bindings"] if b["exchange"] == "part.log"] == [("part.log", "k")]
    total = sum(get(broker, f"/admin/exchanges/part.log/events?partition={p}&limit=100")["head"] for p in range(4))
    assert total == 30
    agg = get(broker, "/admin/exchanges/part.log/events?aggregate=a0&limit=100")
    assert [e["version"] for e in agg["events"]] == list(range(1, 11))


def test_dashboard_page_is_served(broker):
    status, body = broker.http("/ui")
    assert status == 200 and "GuaraMQ Console" in body and "<script>" in body


def test_single_node_cluster_status(make_broker):
    broker = make_broker("--node-id", "orders")
    info = get(broker, "/admin/cluster")
    assert info["mode"] == "single-node"
    assert info["node_id"] == info["leader_node_id"] == "orders"
    assert info["leader_epoch"] == broker.boot_epoch()


def test_dashboard_on_multi_raft_forwards_inspection_to_the_group_leader():
    c = MultiCluster(3)
    try:
        leaders = c.leaders()
        g = 1
        entry = next(n for n in c.nodes if n is not leaders[g])
        info = c.info(entry)
        assert info["mode"] == "multi-raft" and info["node_id"] == entry.raft_id
        assert len(info["groups"]) == 3
        tag = c.tag_for(entry, g)
        conn = connect_retry(entry)
        ch = conn.channel()
        ch.confirm_delivery()
        ch.exchange_declare(f"{{{tag}}}.log", "direct", durable=True)
        ch.queue_declare(f"{{{tag}}}.q", durable=True)
        ch.queue_bind(f"{{{tag}}}.q", f"{{{tag}}}.log", "k")
        for v in range(12):
            publish(ch, f"{{{tag}}}.log", "k", f"e{v}".encode(), agg="a", expected=v)
        conn.close()
        time.sleep(0.5)
        ov = get(entry, "/admin/overview")
        assert ov["mode"] == "multi-raft" and len(ov["groups"]) == 3
        x = next(e for e in ov["exchanges"] if e["name"] == f"{{{tag}}}.log")
        assert x["group"] == g and x["head"] == 12
        # Logs from this node's replica; queue state from the remote leader.
        ev = get(entry, f"/admin/exchanges/{q('{' + tag + '}.log')}/events?limit=3")
        assert [e["offset"] for e in ev["events"]] == [12, 11, 10]
        ins = get(entry, f"/admin/queues/{q('{' + tag + '}.q')}/inspect")
        assert ins["pending"] == 12 and ins["aggregates"][0]["depth"] == 12
        page = get(entry, f"/admin/queues/{q('{' + tag + '}.q')}/pending?limit=2")
        assert page["total"] == 12 and page["entries"][1]["event"]["preview"] == "e1"
        status, body = entry.http(f"/admin/queues/{q('{' + tag + '}.q')}/redrive", method="POST", body={})
        assert status == 200, body
        assert "GuaraMQ Console" in entry.http("/ui")[1]
    finally:
        c.close()


def test_chart_series_are_sampled_server_side(broker):
    fill(broker)
    deadline = time.time() + 20
    series = []
    while time.time() < deadline:
        series = get(broker, "/admin/stats/queues/q")["series"]
        if series:
            break
        time.sleep(1)
    assert series, "two samples (5 s apart) produce the first point"
    p = series[-1]
    assert p["ready"] == 30 and p["total"] == 30 and "publish" in p and "ack" in p
    ov = get(broker, "/admin/stats/overview")
    assert ov["interval_ms"] == 5000 and ov["series"][-1]["ready"] >= 30
    assert get(broker, "/admin/stats/exchanges/pedidos.log")["series"][-1]["head"] == 30
    latest = get(broker, "/admin/stats/latest")
    assert "q" in latest["queues"] and "pedidos.log" in latest["exchanges"]


def test_default_exchange_detail_apis(broker):
    """The console's detail page of the default exchange (#35): its empty name
    leaves an empty path segment, so the chart series has its own route."""
    conn = broker.connect()
    ch = conn.channel()
    ch.queue_declare("dq", durable=True)
    ch.confirm_delivery()
    for v in range(3):
        publish(ch, "", "dq", b'{"n": 1}', agg="d1", expected=v)
    conn.close()
    assert len(get(broker, "/admin/exchanges//events?limit=10")["events"]) == 3
    get(broker, "/admin/exchanges//storage")
    deadline = time.time() + 20
    series = []
    while time.time() < deadline:
        series = get(broker, "/admin/stats/exchanges/")["series"]
        if series:
            break
        time.sleep(1)
    assert series, "two samples (5 s apart) produce the first point"
    assert series[-1]["head"] == 3


def test_headers_exchange_bindings_and_routing_are_visible(broker):
    conn = broker.connect()
    ch = conn.channel()
    ch.exchange_declare("notif", "headers", durable=True)
    ch.queue_declare("sms", durable=True)
    ch.queue_bind("sms", "notif", "", arguments={"x-match": "any", "canal": "sms", "prioridade": "alta"})
    ch.queue_declare("email.sul", durable=True)
    ch.queue_bind("email.sul", "notif", "", arguments={"x-match": "all", "canal": "email", "regiao": "sul"})
    ch.confirm_delivery()
    cases = [("sms", "norte", "baixa"), ("email", "sul", "baixa"), ("email", "norte", "alta"), ("push", "sul", "baixa")]
    for i, (canal, regiao, prio) in enumerate(cases):
        publish(ch, "notif", "", f"m{i}".encode(), agg=f"c{i}", expected=0,
                headers={"canal": canal, "regiao": regiao, "prioridade": prio})
    conn.close()
    ov = get(broker, "/admin/overview")
    x = next(e for e in ov["exchanges"] if e["name"] == "notif")
    assert x["kind"] == "headers" and x["head"] == 4
    sms = next(q for q in ov["queues"] if q["name"] == "sms")
    b = next(b for b in sms["bindings"] if b["exchange"] == "notif")
    assert b["arguments"] == "canal=sms, prioridade=alta, x-match=any"
    ev = get(broker, "/admin/exchanges/notif/events?limit=10")
    assert {e["headers"]["canal"] for e in ev["events"]} == {"sms", "email", "push"}
    assert ev["events"][0]["headers"] == {"canal": "push", "regiao": "sul", "prioridade": "baixa"}
    # any: canal=sms OR prioridade=alta -> m0, m2; all: canal=email AND regiao=sul -> m1.
    sms_page = get(broker, "/admin/queues/sms/pending?limit=10")
    assert sorted(e["event"]["preview"] for e in sms_page["entries"]) == ["m0", "m2"]
    sul = get(broker, "/admin/queues/email.sul/pending?limit=10")
    assert [e["event"]["preview"] for e in sul["entries"]] == ["m1"]
    found = get(broker, "/admin/exchanges/notif/events?q=prioridade&limit=10")
    assert len(found["events"]) == 4, "text search covers headers"

