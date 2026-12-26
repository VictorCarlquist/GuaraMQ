"use strict";
// Interactive architecture diagram: click a component to read about it,
// play the life of a publish step by step, toggle the Raft cluster view.
(function () {
  const root = document.getElementById("arch");
  if (!root) return;
  const NS = "http://www.w3.org/2000/svg";

  const NODES = {
    publisher: { x: 10, y: 225, w: 140, h: 80, label: "Publisher", sub: ["your app"], kind: "client",
      title: "Publisher", link: "tutorial.html",
      body: "Any AMQP client. It publishes events with an <code>x-aggregate-id</code>, optional <code>x-expected-version</code> and <code>x-message-id</code> headers, and waits for publisher confirmation." },
    edge: { x: 175, y: 225, w: 150, h: 80, label: "AMQP edge", sub: ["0-9-1 · 1.0"],
      title: "AMQP edge", link: "amqp091.html",
      body: "One port (5672) serves both protocols: a protocol sniffer inspects the first bytes and selects AMQP 0-9-1 or 1.0. It handles authentication, permissions, heartbeats, and flow control before turning frames into internal commands. When memory exceeds <code>--memory-high-watermark</code>, it rejects publishes with <code>MEMORY_HIGH</code> while continuing to serve consumers." },
    exchange: { x: 345, y: 190, w: 205, h: 150, label: "Exchange actor", sub: ["version guard", "idempotency", "group commit"],
      title: "Exchange actor", link: "exchanges.html",
      body: "The single writer for the exchange log. It checks <code>x-expected-version</code>, detects retries by message ID (refusing an ID reused for a different event), and appends batches of up to 512 publishes per <code>fsync</code>. Only then does the publisher receive confirmation. In a Raft cluster, that <code>fsync</code> happens in the Raft log instead." },
    router: { x: 580, y: 235, w: 125, h: 70, label: "Router", sub: ["by key"],
      title: "Router", link: "routing.html",
      body: "Direct, fanout, topic, or headers rules determine which queues match. Matching queues receive a lightweight <em>pointer</em> (the event's offset), never a copy of the payload." },
    billing: { x: 735, y: 100, w: 195, h: 120, label: "Queue: billing", sub: ["order-42 ▸ v3 v4", "order-43 ▸ v1", "order-44 ▸ v8 v9"], kind: "queue",
      title: "Queue actor", link: "queues.html",
      body: "A collection of pointers organized into one sub-queue per aggregate. Only the head of each sub-queue can be in flight at a time: <code>order-42</code> waits for its ack while other orders keep flowing to available consumers. Up to <code>--queue-resident-limit</code> pointers (100,000) stay in RAM; beyond that, the rest of the backlog stays in the log and is paged back in as consumers catch up." },
    audit: { x: 735, y: 310, w: 195, h: 120, label: "Queue: audit", sub: ["order-42 ▸ v3", "order-51 ▸ v2 v3"], kind: "queue",
      title: "Another queue, same event", link: "queues.html",
      body: "The same event can be routed to many queues. Because each queue stores only the offset, 10 queues still cost just one copy on disk. A new queue bound with <code>x-replay-from</code> can even replay past history." },
    consumerA: { x: 960, y: 125, w: 170, h: 75, label: "Consumer", sub: ["billing worker"], kind: "client",
      title: "Consumer", link: "delivery.html",
      body: "Receives deliveries with <code>x-event-version</code>, <code>x-global-offset</code>, and a fencing token (<code>x-lock-epoch</code>). An ack advances the aggregate; a timeout or nack triggers redelivery." },
    consumerB: { x: 960, y: 335, w: 170, h: 75, label: "Consumer", sub: ["audit worker"], kind: "client",
      title: "Consumer", link: "delivery.html",
      body: "Consumers on different queues work independently. Consumers on the same queue share the load, processing one aggregate at a time per slot (<code>basic.qos</code> limits how many aggregates a consumer holds at once)." },
    log: { x: 345, y: 405, w: 205, h: 90, label: "Exchange log", sub: ["segments · CRC", "index · summaries"], kind: "store",
      title: "Exchange log", link: "storage.html",
      body: "Append-only segment files with checksums, an offset index, and a summary per closed segment. Offsets never change, so any reader (queues, streams, or the web console) can locate any event." },
    s3: { x: 345, y: 535, w: 205, h: 60, label: "S3 tier", sub: ["closed segments"], kind: "store",
      title: "S3 tiering", link: "storage.html",
      body: "Closed segments can be offloaded to S3 so only the newest stay on local disk. Older events remain readable: small reads fetch only the needed bytes via range requests, while larger reads download the segment into a bounded cache (<code>--tiering-cache-bytes</code>) rather than back into the data directory. Startup never downloads from S3 because local summaries are enough." },
    qstate: { x: 735, y: 480, w: 195, h: 65, label: "Queue state", sub: ["acks · retries · DLQ"], kind: "store",
      title: "Queue state", link: "dead-letters.html",
      body: "Every ack, retry, quarantine, and DLQ entry is persisted before taking effect. On restart, GuaraMQ rebuilds each queue from this state plus a log scan starting from the last checkpoint." },
    console: { x: 575, y: 535, w: 155, h: 60, label: "Admin · Console", sub: [":8080"],
      title: "Admin API and web console", link: "console.html",
      body: "Reads logs and inspects queue snapshots without consuming any messages. Prometheus metrics, KEDA scalers, DLQ redrive, backups, and cluster membership management also live here." },
    node2: { x: 10, y: 410, w: 185, h: 75, label: "Node 2 (follower)", sub: ["log + queue state"], cluster: true, kind: "replica",
      title: "Raft followers", link: "raft.html",
      body: "In Raft mode, every write is a replicated proposal fsynced once into each node's Raft log. The leader confirms only after a quorum (2 of 3) has persisted it, so losing a node never loses a confirmed event." },
    node3: { x: 10, y: 510, w: 185, h: 75, label: "Node 3 (follower)", sub: ["log + queue state"], cluster: true, kind: "replica",
      title: "Raft followers", link: "raft.html",
      body: "Followers apply the same commands to their local exchange logs and queue state without an extra fsync, persisting a checkpoint every second; after a crash, they replay the Raft log from that checkpoint. If the leader fails, an up-to-date follower takes over and consumers resubscribe to it." },
  };

  const EDGES = [
    ["publisher", "edge", ""],
    ["edge", "exchange", ""],
    ["exchange", "log", "append"],
    ["exchange", "router", ""],
    ["router", "billing", ""],
    ["router", "audit", ""],
    ["billing", "consumerA", ""],
    ["audit", "consumerB", ""],
    ["log", "consumerA", "", "dash"],
    ["log", "consumerB", "read by offset", "dash"],
    ["billing", "qstate", "", "dash"],
    ["log", "s3", "tiering", "dash"],
    ["console", "log", "", "dash"],
    ["log", "node2", "replicate", "", true],
    ["log", "node3", "", "", true],
  ];

  // Steps: [caption, moves (lists of node ids walked by a dot), lit nodes, mode ("single" or "cluster"; none = both)]
  const STEPS = [
    ["The publisher sends <code>basic.publish</code> for <code>order-42</code>, version 3.", [["publisher", "edge"]], ["publisher", "edge"]],
    ["The exchange actor checks the expected version and the idempotency index.", [["edge", "exchange"]], ["exchange"]],
    ["The event is appended to the log and fsynced (group commit), receiving offset 1207.", [["exchange", "log"]], ["exchange", "log"], "single"],
    ["The entry is fsynced in the Raft log and replicated; a quorum must persist it before anyone is confirmed.", [["exchange", "log", "node2"], ["exchange", "log", "node3"]], ["exchange", "log", "node2", "node3"], "cluster"],
    ["Each node applies the entry to its own exchange log (offset 1207) without a second fsync; a periodic checkpoint every second makes it durable.", [], ["log", "node2", "node3"], "cluster"],
    ["Now the publisher receives confirmation.", [["exchange", "edge", "publisher"]], ["publisher"]],
    ["The router sends each matching queue a pointer to offset 1207 — no payload copies.", [["exchange", "router", "billing"], ["exchange", "router", "audit"]], ["router", "billing", "audit"]],
    ["Each queue delivers the head of <code>order-42</code>'s sub-queue. Its next event waits while other orders keep flowing.", [["billing", "consumerA"], ["audit", "consumerB"]], ["billing", "audit", "consumerA", "consumerB"]],
    ["The payload is read directly from the log by offset.", [["log", "consumerA"], ["log", "consumerB"]], ["log", "consumerA", "consumerB"]],
    ["Acks come back. Each queue persists its progress and unlocks the next event for <code>order-42</code>.", [["consumerA", "billing", "qstate"], ["consumerB", "audit"]], ["billing", "audit", "qstate"]],
  ];

  // Translated pages load assets/i18n/<lang>.js first (texts keyed by English).
  const t = (s) => (window.GMQ_T && window.GMQ_T[s]) || s;
  for (const n of Object.values(NODES)) {
    n.label = t(n.label); n.title = t(n.title); n.body = t(n.body); n.sub = n.sub.map(t);
  }
  EDGES.forEach((e) => { e[2] = t(e[2]); });
  STEPS.forEach((s) => { s[0] = t(s[0]); });

  let cluster = false, playing = false, busy = false, selected = null;
  const center = (n) => ({ x: n.x + n.w / 2, y: n.y + n.h / 2 });

  // Point where the segment from n's center towards p leaves n's box.
  function anchor(n, p) {
    const c = center(n), dx = p.x - c.x, dy = p.y - c.y;
    if (!dx && !dy) return c;
    const sx = dx ? (n.w / 2) / Math.abs(dx) : Infinity, sy = dy ? (n.h / 2) / Math.abs(dy) : Infinity;
    const s = Math.min(sx, sy);
    return { x: c.x + dx * s, y: c.y + dy * s };
  }
  function ends(a, b) {
    const A = NODES[a], B = NODES[b];
    return [anchor(A, center(B)), anchor(B, center(A))];
  }
  const el = (tag, attrs, parent, text) => {
    const e = document.createElementNS(NS, tag);
    for (const k in attrs) e.setAttribute(k, attrs[k]);
    if (text != null) e.textContent = text;
    if (parent) parent.appendChild(e);
    return e;
  };

  // ---- build ----
  root.innerHTML = `
    <div class="arch-bar" role="toolbar" aria-label="${t("Diagram controls")}">
      <button class="primary" id="archPlay" type="button">▶ ${t("Play a publish")}</button>
      <button id="archStep" type="button">${t("Next step")}</button>
      <button id="archReset" type="button">${t("Reset")}</button>
      <span class="grow"></span>
      <div class="seg" role="group" aria-label="${t("Deployment")}">
        <button id="archSingle" type="button" aria-pressed="true">${t("Single node")}</button>
        <button id="archCluster" type="button" aria-pressed="false">${t("Raft cluster")}</button>
      </div>
    </div>
    <div class="arch-main">
      <div class="arch-canvas"></div>
      <aside class="arch-info" id="archInfo" aria-live="polite"></aside>
    </div>
    <div class="arch-caption" id="archCaption" aria-live="polite">${t("Click any box to read about it, or press <strong>Play</strong>.")}</div>`;
  const svg = el("svg", { viewBox: "0 88 1140 512", role: "img", "aria-label": t("GuaraMQ architecture diagram") }, root.querySelector(".arch-canvas"));
  const defs = el("defs", {}, svg);
  const mk = el("marker", { id: "arch-arrow", viewBox: "0 0 10 10", refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: "auto-start-reverse" }, defs);
  el("path", { d: "M0,0 L10,5 L0,10 z", class: "arch-arrowhead" }, mk);

  const edgeLayer = el("g", { class: "arch-edges" }, svg);
  const nodeLayer = el("g", { class: "arch-nodes" }, svg);
  const dotLayer = el("g", { class: "arch-dots" }, svg);
  const clusterLabel = el("text", { x: 10, y: 398, class: "arch-cluster-label" }, svg, t("Raft: confirmed only after a quorum"));

  const edgeEls = EDGES.map(([a, b, label, style, clusterOnly]) => {
    const [p, q] = ends(a, b);
    const g = el("g", { class: "arch-edge" + (style === "dash" ? " dash" : "") + (clusterOnly ? " cluster-only" : "") }, edgeLayer);
    el("line", { x1: p.x, y1: p.y, x2: q.x, y2: q.y, "marker-end": "url(#arch-arrow)" }, g);
    if (label) {
      // Dashed (long) edges get their label near the start, clear of boxes.
      const r = style === "dash" && Math.hypot(q.x - p.x, q.y - p.y) > 200 ? 0.3 : 0.5;
      const t = el("text", { x: p.x + (q.x - p.x) * r, y: p.y + (q.y - p.y) * r - 6, "text-anchor": "middle" }, g, label);
      t.setAttribute("class", "arch-edge-label");
    }
    return { a, b, g };
  });

  const nodeEls = {};
  for (const [id, n] of Object.entries(NODES)) {
    const g = el("g", { class: `arch-node ${n.kind || "proc"}${n.cluster ? " cluster-only" : ""}`, tabindex: 0, role: "button", "aria-label": n.title }, nodeLayer);
    el("rect", { x: n.x, y: n.y, width: n.w, height: n.h, rx: n.kind === "store" ? 14 : 10 }, g);
    el("text", { x: n.x + n.w / 2, y: n.y + 27, "text-anchor": "middle", class: "arch-title" }, g, n.label);
    n.sub.forEach((s, i) => el("text", { x: n.x + n.w / 2, y: n.y + 50 + i * 19, "text-anchor": "middle", class: "arch-sub" }, g, s));
    g.addEventListener("click", () => select(id));
    g.addEventListener("keydown", (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); select(id); } });
    nodeEls[id] = g;
  }

  const info = root.querySelector("#archInfo"), caption = root.querySelector("#archCaption");
  function select(id) {
    selected = id;
    const n = NODES[id];
    Object.entries(nodeEls).forEach(([k, g]) => g.classList.toggle("selected", k === id));
    info.innerHTML = `<h3>${n.title}</h3><p>${n.body}</p><a href="${n.link}">${t("Read more →")}</a>`;
  }
  function idleInfo() {
    info.innerHTML = `<h3>${t("How to read it")}</h3><p>${t("Solid arrows are the write and delivery path. Dashed arrows are reads and background work.")}</p><p>${t("Every box is clickable.")}</p>`;
  }

  function setCluster(on) {
    cluster = on;
    root.classList.toggle("is-cluster", on);
    root.querySelector("#archSingle").setAttribute("aria-pressed", String(!on));
    root.querySelector("#archCluster").setAttribute("aria-pressed", String(on));
    clusterLabel.style.display = on ? "" : "none";
    if (!on && selected && NODES[selected].cluster) { selected = null; idleInfo(); }
  }

  // ---- animation ----
  const reduce = matchMedia("(prefers-reduced-motion: reduce)").matches;
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  function lit(ids) {
    Object.entries(nodeEls).forEach(([k, g]) => g.classList.toggle("lit", ids.includes(k)));
    edgeEls.forEach((e) => e.g.classList.remove("lit"));
  }
  function walk(path, ms) {
    return new Promise((resolve) => {
      const dot = el("circle", { r: 7, class: "arch-dot" }, dotLayer);
      const legs = [];
      for (let i = 0; i + 1 < path.length; i++) {
        legs.push(ends(path[i], path[i + 1]));
        edgeEls.filter((e) => (e.a === path[i] && e.b === path[i + 1]) || (e.b === path[i] && e.a === path[i + 1])).forEach((e) => e.g.classList.add("lit"));
      }
      if (reduce) { const [, q] = legs[legs.length - 1]; dot.setAttribute("cx", q.x); dot.setAttribute("cy", q.y); setTimeout(() => { dot.remove(); resolve(); }, 300); return; }
      const t0 = performance.now(), per = ms / legs.length;
      let done = false;
      const finish = () => { if (!done) { done = true; dot.remove(); resolve(); } };
      setTimeout(finish, ms + 250); // rAF pauses in hidden tabs
      (function frame(now) {
        if (done) return;
        const t = Math.min(1, (now - t0) / ms), i = Math.min(legs.length - 1, Math.floor((t * ms) / per));
        const f = Math.min(1, ((t * ms) - i * per) / per), [p, q] = legs[i];
        dot.setAttribute("cx", p.x + (q.x - p.x) * f);
        dot.setAttribute("cy", p.y + (q.y - p.y) * f);
        if (t < 1) requestAnimationFrame(frame); else finish();
      })(t0);
    });
  }
  const steps = () => STEPS.filter((s) => !s[3] || s[3] === (cluster ? "cluster" : "single"));
  let cursor = 0;
  async function runStep(i) {
    const [text, moves, ids] = steps()[i];
    caption.innerHTML = `<span class="n">${i + 1}/${steps().length}</span> ${text}`;
    lit(ids);
    await Promise.all(moves.map((m) => walk(m, 650 * (m.length - 1))));
  }
  async function play() {
    if (playing || busy) return;
    playing = true; cursor = 0;
    root.querySelector("#archPlay").disabled = true;
    for (; cursor < steps().length && playing; cursor++) {
      await runStep(cursor);
      await sleep(900);
    }
    playing = false;
    root.querySelector("#archPlay").disabled = false;
    if (cursor >= steps().length) { caption.innerHTML = t("Done. One event, written once, delivered to two queues, in order. Press <strong>Play</strong> again or click a box."); cursor = 0; }
  }
  async function step() {
    if (playing || busy) return;
    if (cursor >= steps().length) cursor = 0;
    busy = true;
    try { await runStep(cursor++); } finally { busy = false; }
  }
  function reset() {
    playing = false; cursor = 0;
    root.querySelector("#archPlay").disabled = false;
    dotLayer.replaceChildren();
    lit([]);
    caption.innerHTML = t("Click any box to read about it, or press <strong>Play</strong>.");
  }

  root.querySelector("#archPlay").addEventListener("click", play);
  root.querySelector("#archStep").addEventListener("click", step);
  root.querySelector("#archReset").addEventListener("click", reset);
  root.querySelector("#archSingle").addEventListener("click", () => { reset(); setCluster(false); });
  root.querySelector("#archCluster").addEventListener("click", () => { reset(); setCluster(true); });
  setCluster(false);
  idleInfo();
})();
