"use strict";
// "The 30-second version": a looping animation, watched like a video (no
// controls). One exchange (a log), two queues (pointers, one sub-queue per
// aggregate) and consumers scaled up and down by active aggregates, with a
// camera that zooms in and out. Every frame is drawn from the clock alone,
// so the loop is seamless and nothing drifts.
(function () {
  const root = document.getElementById("flow30");
  if (!root) return;
  const NS = "http://www.w3.org/2000/svg";
  const W = 1300, H = 540;
  const LOOP = 54;          // seconds
  const HOP = 0.5;          // pointer flight from the queue to a consumer
  const WORK = 1.6;         // processing time of one event

  // ---------------------------------------------------------------- script
  const AGGS = ["A", "B", "C", "D"];
  const ORDER = ["A", "B", "C", "A", "D", "B", "A", "C", "B", "D", "A", "C", "B", "A"];
  const seen = {};
  // tp: published, ta: appended to the log (fsync), tq: pointers in the queues.
  const events = ORDER.map((agg, i) => {
    seen[agg] = (seen[agg] || 0) + 1;
    const tp = 5 + i * 1.05;
    return { i, agg, v: seen[agg], off: i + 1, tp, ta: tp + 0.8, tq: tp + 1.7, td: Infinity, tk: Infinity, c: null };
  });

  // Consumers: one starts from zero, three more when four aggregates are
  // active. They leave when they are idle and there are more of them than
  // active aggregates (all of them, a moment after the queue empties).
  const consumers = [28, 36, 36.25, 36.5].map((tIn, slot) => ({ n: slot + 1, slot, tIn, tOut: Infinity, free: tIn + 0.6, jobs: [] }));
  (function simulate() {
    const live = (c, t) => t >= c.tIn && t < c.tOut;
    const pending = (e, t) => e.tq <= t && e.tk > t;
    for (let k = 0; k <= 700; k++) {
      const t = 20 + k * 0.05;
      for (const c of consumers) {
        if (!live(c, t) || c.tOut !== Infinity || t < c.free) continue;
        const head = events.filter((e) => e.tq <= t && e.td === Infinity &&
          !events.some((o) => o.agg === e.agg && o.v < e.v && o.tk > t));
        if (!head.length) continue;
        const e = head[0];  // lowest offset first
        e.td = t; e.tk = t + HOP + WORK; e.c = c;
        c.free = e.tk; c.jobs.push(e);
      }
      if (t < 37) continue;
      const active = new Set(events.filter((e) => pending(e, t)).map((e) => e.agg)).size;
      const staying = consumers.filter((c) => live(c, t) && c.tOut === Infinity);
      let extra = staying.length - active;
      for (const c of staying.reverse()) {
        if (extra <= 0) break;
        if (t >= c.free) { c.tOut = t + (active ? 0.3 : 1.0); extra--; }
      }
    }
  })();
  const activeAt = (t) => new Set(events.filter((e) => e.tq <= t && e.tk > t).map((e) => e.agg)).size;
  const runningAt = (t) => consumers.filter((c) => t >= c.tIn && t < c.tOut).length;

  // Camera: [time, view]; between two different views it zooms.
  const VIEWS = {  // all W:H
    wide: [0, -15, 1300, 540],
    ex: [10, 140, 780, 324],
    exq: [150, 40, 1050, 436],
    q: [618, 50, 635, 264],
    qc: [660, -4, 794, 330],
  };
  const CAMERA = [[0, "wide"], [4, "wide"], [5.6, "ex"], [13, "ex"], [14.6, "exq"], [21, "exq"], [22.6, "q"],
    [27, "q"], [28.4, "qc"], [46, "qc"], [47.8, "wide"], [LOOP, "wide"]];

  const CAPTIONS = [
    [0, "Publishers send events, tagging each with its aggregate in <code>x-aggregate-id</code> — here, four orders (A through D)."],
    [4.6, "<b>Zoom in on the exchange.</b> It works like a log: each event is written once at the next offset and synced to disk before the publisher is confirmed."],
    [13.6, "<b>Zoom out.</b> Queues don't copy the payload — they store only its offset, a lightweight pointer into the log. Two queues, one copy on disk."],
    [21.6, "<b>Inside the billing queue,</b> pointers are grouped by aggregate: one sub-queue per order. Only the head of each sub-queue can be in flight at a time."],
    [27.4, "No consumers yet — scaled to zero. One starts up, receives the head of a sub-queue, reads the event from the log by offset, and holds the next event of that order until the ack arrives."],
    [35.6, "Four aggregates are active, so the autoscaler (KEDA) scales up to four consumers. Different orders run in parallel while each individual order stays strictly in sequence."],
    [40.6, "As orders finish, active aggregates drop and consumers scale back down — extra consumers would only sit idle. Once the queue empties, it scales back to zero."],
    [46.4, "<b>Zoom out.</b> Billing is empty, audit still points to all 14 events, and the exchange log keeps every one of them — any new queue can replay from offset 1."],
  ];
  // Translated pages load assets/i18n/<lang>.js first (texts keyed by English).
  const tr = (s) => (window.GMQ_T && window.GMQ_T[s]) || s;
  CAPTIONS.forEach((c) => { c[1] = tr(c[1]); });

  // ---------------------------------------------------------------- layout
  const PUB = { x: 30, y: 270, w: 130, h: 80 };
  const EX = { x: 200, y: 200, w: 560, h: 220 };
  const BILL = { x: 800, y: 60, w: 270, h: 244 };
  const AUD = { x: 800, y: 340, w: 270, h: 124 };
  const cellX = (off) => 246 + (off - 1) * 36;
  const CELL_Y = 306;
  const rowY = (agg) => 128 + AGGS.indexOf(agg) * 44;
  const slotX = (s) => 915 + s * 32;
  const auditXY = (i) => [830 + (i % 7) * 34, 404 + Math.floor(i / 7) * 32];
  const consY = (slot) => 96 + slot * 64;
  const CONS_X = 1110;

  // ---------------------------------------------------------------- helpers
  const el = (tag, attrs, parent, text) => {
    const e = document.createElementNS(NS, tag);
    for (const k in attrs) e.setAttribute(k, attrs[k]);
    if (text != null) e.textContent = text;
    if (parent) parent.appendChild(e);
    return e;
  };
  const clamp = (x, a = 0, b = 1) => Math.max(a, Math.min(b, x));
  const lerp = (a, b, s) => a + (b - a) * s;
  const ease = (s) => (s < 0.5 ? 4 * s * s * s : 1 - Math.pow(-2 * s + 2, 3) / 2);
  // Point on an arc from p to q, `lift` px above the straight line.
  const arc = (p, q, s, lift) => [lerp(p[0], q[0], s), lerp(p[1], q[1], s) - Math.sin(Math.PI * s) * lift];
  const fadeIn = (t, t0, d = 0.3) => clamp((t - t0) / d);
  const place = (g, x, y, s = 1, o = 1) => {
    g.setAttribute("transform", `translate(${x.toFixed(1)} ${y.toFixed(1)}) scale(${s.toFixed(3)})`);
    g.setAttribute("opacity", o.toFixed(3));
  };

  // ---------------------------------------------------------------- scene
  const reduce = matchMedia("(prefers-reduced-motion: reduce)").matches;
  root.classList.add("f30");
  root.innerHTML = `
    <div class="arch-canvas"></div>
    <div class="f30-controls">
      <button type="button" class="f30-play" aria-label="${tr("Pause")}"></button>
      <div class="f30-seek-wrap">
        <input type="range" class="f30-seek" min="0" max="${LOOP * 10}" step="1" value="0" aria-label="${tr("Animation time")}">
        <div class="f30-ticks" aria-hidden="true">${CAPTIONS.map(([t0]) => `<span style="left:${(100 * t0 / LOOP).toFixed(2)}%"></span>`).join("")}</div>
      </div>
      <span class="f30-time" aria-hidden="true"></span>
    </div>
    <div class="arch-caption f30-caption" aria-hidden="true"></div>`;
  const svg = el("svg", { viewBox: VIEWS.wide.join(" "), role: "img",
    "aria-label": tr("Animation: publishers write events to an exchange log; queues keep pointers grouped by aggregate; consumers scale up and down with active aggregates.") }, root.querySelector(".arch-canvas"));
  const caption = root.querySelector(".f30-caption");
  const seek = root.querySelector(".f30-seek");
  const playBtn = root.querySelector(".f30-play");
  const timeLabel = root.querySelector(".f30-time");
  const mmss = (t) => `${Math.floor(t / 60)}:${String(Math.floor(t % 60)).padStart(2, "0")}`;
  // The same story as text, for screen readers.
  const story = document.createElement("ol");
  story.className = "f30-sr";
  story.innerHTML = CAPTIONS.map(([, c]) => `<li>${c}</li>`).join("");
  root.appendChild(story);

  const defs = el("defs", {}, svg);
  const mk = el("marker", { id: "f30-arrow", viewBox: "0 0 10 10", refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: "auto-start-reverse" }, defs);
  el("path", { d: "M0,0 L10,5 L0,10 z", class: "f30-arrowhead" }, mk);

  const stage = el("g", {}, svg);
  const box = (b, cls, title, sub) => {
    el("rect", { x: b.x, y: b.y, width: b.w, height: b.h, rx: 14, class: `f30-box ${cls}` }, stage);
    el("text", { x: b.x + 16, y: b.y + 28, class: "f30-title" }, stage, title);
    if (sub) el("text", { x: b.x + 16, y: b.y + 46, class: "f30-sub" }, stage, sub);
  };
  const edge = (x1, y1, x2, y2, label, lx, ly, dash) => {
    el("line", { x1, y1, x2, y2, class: "f30-edge" + (dash ? " dash" : ""), "marker-end": "url(#f30-arrow)" }, stage);
    if (label) el("text", { x: lx, y: ly, class: "f30-edge-label", "text-anchor": "middle" }, stage, label);
  };

  // Publisher
  el("rect", { x: PUB.x, y: PUB.y, width: PUB.w, height: PUB.h, rx: 14, class: "f30-box client" }, stage);
  el("text", { x: PUB.x + PUB.w / 2, y: PUB.y + 36, class: "f30-title", "text-anchor": "middle" }, stage, tr("Publisher"));
  el("text", { x: PUB.x + PUB.w / 2, y: PUB.y + 56, class: "f30-sub", "text-anchor": "middle" }, stage, tr("AMQP client"));
  // Exchange and its log
  box(EX, "store", tr("Exchange orders.log"), tr("an append-only log on disk"));
  for (let off = 1; off <= events.length; off++) {
    el("rect", { x: cellX(off) - 17, y: CELL_Y - 24, width: 34, height: 48, rx: 6, class: "f30-cell" }, stage);
    el("text", { x: cellX(off), y: CELL_Y - 31, class: "f30-off", "text-anchor": "middle" }, stage, off);
  }
  el("text", { x: EX.x + 16, y: CELL_Y + 50, class: "f30-mono" }, stage, tr("segment") + " 00000000000000000001.log");
  const fsync = el("g", { opacity: 0 }, stage);
  el("rect", { x: 640, y: 214, width: 104, height: 28, rx: 14, class: "f30-pill ok" }, fsync);
  el("text", { x: 692, y: 233, class: "f30-pill-text", "text-anchor": "middle" }, fsync, "fsync ✓");
  // Queues
  box(BILL, "queue", tr("Queue billing"), tr("pointers, one sub-queue per order"));
  for (const a of AGGS) {
    el("rect", { x: BILL.x + 16, y: rowY(a) - 6, width: 12, height: 12, rx: 3, class: `f30-swatch agg-${a}` }, stage);
    el("text", { x: BILL.x + 34, y: rowY(a) + 5, class: "f30-row" }, stage, `order-${a}`);
    el("line", { x1: 896, y1: rowY(a) + 18, x2: 1056, y2: rowY(a) + 18, class: "f30-rowline" }, stage);
  }
  box(AUD, "queue", tr("Queue audit"), tr("no consumer: pointers just wait"));
  // Edges
  edge(PUB.x + PUB.w, 310, EX.x - 2, 310, tr("publishes"), 180, 296);
  edge(EX.x + EX.w, 270, BILL.x - 2, 200, tr("offsets"), 780, 222);
  edge(EX.x + EX.w, 350, AUD.x - 2, 400, tr("offsets"), 780, 364);
  edge(BILL.x + BILL.w, 190, CONS_X - 4, 190, tr("delivers"), 1090, 176, true);
  // KEDA badge
  const keda = el("g", { opacity: 0 }, stage);
  el("rect", { x: 1100, y: 6, width: 190, height: 54, rx: 12, class: "f30-pill keda" }, keda);
  el("text", { x: 1114, y: 27, class: "f30-keda-k" }, keda, tr("KEDA · active aggregates"));
  const kedaA = el("text", { x: 1276, y: 27, class: "f30-keda-n", "text-anchor": "end" }, keda, "0");
  el("text", { x: 1114, y: 49, class: "f30-keda-k" }, keda, tr("consumers"));
  const kedaC = el("text", { x: 1276, y: 49, class: "f30-keda-n", "text-anchor": "end" }, keda, "0");

  // Consumers (each one fixed in its slot)
  const consG = consumers.map((c) => {
    const g = el("g", { opacity: 0 }, stage);
    el("rect", { x: -70, y: -28, width: 140, height: 56, rx: 12, class: "f30-box client" }, g);
    el("text", { x: -58, y: -9, class: "f30-cons" }, g, `${tr("consumer")} ${c.n}`);
    const status = el("text", { x: -22, y: 14, class: "f30-status" }, g, tr("idle"));
    el("rect", { x: -22, y: 19, width: 82, height: 4, rx: 2, class: "f30-track" }, g);
    const prog = el("rect", { x: -22, y: 19, width: 0, height: 4, rx: 2, class: "f30-prog" }, g);
    return { g, status, prog };
  });

  // Chips: events (publisher -> log), billing pointers, audit pointers.
  const chip = (agg, w, h, label, cls) => {
    const g = el("g", { class: `f30-chip ${cls} agg-${agg}`, opacity: 0 }, stage);
    el("rect", { x: -w / 2, y: -h / 2, width: w, height: h, rx: 5 }, g);
    const t = el("text", { x: 0, y: 4.5, "text-anchor": "middle" }, g, label);
    return { g, t };
  };
  const evG = events.map((e) => chip(e.agg, 28, 40, `${e.agg}${e.v}`, "event"));
  const billG = events.map((e) => chip(e.agg, 28, 26, `#${e.off}`, "ptr"));
  const audG = events.map((e) => chip(e.agg, 28, 26, `#${e.off}`, "ptr"));
  const confirmG = el("g", { opacity: 0 }, stage);
  el("text", { x: 0, y: 5, class: "f30-confirm", "text-anchor": "middle" }, confirmG, "✓");
  const veil = el("rect", { x: -2000, y: -2000, width: 6000, height: 6000, class: "f30-veil", opacity: 0 }, svg);

  // ---------------------------------------------------------------- frame
  function camera(t) {
    for (let i = 0; i < CAMERA.length - 1; i++) {
      const [t0, a] = CAMERA[i], [t1, b] = CAMERA[i + 1];
      if (t < t0 || t > t1) continue;
      const A = VIEWS[a], B = VIEWS[b];
      if (a === b) return A;
      const s = ease((t - t0) / (t1 - t0));
      const w = A[2] * Math.pow(B[2] / A[2], s), h = w * H / W;
      const cx = lerp(A[0] + A[2] / 2, B[0] + B[2] / 2, s), cy = lerp(A[1] + A[3] / 2, B[1] + B[3] / 2, s);
      return [cx - w / 2, cy - h / 2, w, h];
    }
    return VIEWS.wide;
  }

  // Slot of a pointer in its sub-queue: the earlier pointers of the same
  // order still waiting, sliding left when the head leaves.
  function slotOf(e, t) {
    let s = 0;
    for (const o of events) {
      if (o.agg !== e.agg || o.v >= e.v || o.tq > t) continue;
      if (o.td > t) s += 1;
      else if (t - o.td < 0.4) s += 1 - ease((t - o.td) / 0.4);
    }
    return s;
  }

  let lastCaption = -1;
  // `fade`: the fade to the panel color at the loop's seam (playing only).
  function render(t, fade = true) {
    svg.setAttribute("viewBox", camera(t).map((v) => v.toFixed(1)).join(" "));
    veil.setAttribute("opacity", fade ? Math.max(clamp((t - (LOOP - 1)) / 1), 1 - clamp(t / 0.6)).toFixed(3) : 0);

    let flash = 0;
    let confirm = null;
    events.forEach((e, i) => {
      const cell = [cellX(e.off), CELL_Y];
      // Event: publisher -> its log cell, then stays.
      const ev = evG[i];
      if (t < e.tp) place(ev.g, 0, 0, 1, 0);
      else if (t < e.ta) {
        const [x, y] = arc([PUB.x + PUB.w - 10, 310], cell, ease((t - e.tp) / (e.ta - e.tp)), 50);
        place(ev.g, x, y, 1, fadeIn(t, e.tp, 0.15));
      } else place(ev.g, cell[0], cell[1], 1, 1);
      if (t >= e.ta && t < e.ta + 0.7) {
        flash = Math.max(flash, 1 - (t - e.ta) / 0.7);
        const s = clamp((t - e.ta) / 0.7);
        confirm = [arc(cell, [PUB.x + PUB.w - 14, 290], ease(s), 40), 1 - s * s];
      }

      // Billing pointer: log -> sub-queue -> consumer -> ack.
      const bp = billG[i];
      bp.t.textContent = `#${e.off}`;
      bp.g.classList.remove("read");
      if (t < e.ta) place(bp.g, 0, 0, 1, 0);
      else if (t < e.tq) {
        const s = ease((t - e.ta) / (e.tq - e.ta));
        const [x, y] = arc([cell[0], CELL_Y - 26], [slotX(slotOf(e, e.tq)), rowY(e.agg)], s, 70);
        place(bp.g, x, y, lerp(0.6, 1, s), fadeIn(t, e.ta, 0.2));
      } else if (t < e.td) place(bp.g, slotX(slotOf(e, t)), rowY(e.agg), 1, 1);
      else if (t < e.tk + 0.6) {
        const target = [CONS_X + 24, consY(e.c.slot) + 12];
        if (t < e.td + HOP) {
          const [x, y] = arc([slotX(0), rowY(e.agg)], target, ease((t - e.td) / HOP), 30);
          place(bp.g, x, y, 1, 1);
        } else {
          // At the consumer: the event was read from the log by its offset.
          bp.t.textContent = `${e.agg}${e.v}`;
          bp.g.classList.add("read");
          place(bp.g, target[0], target[1], 1, t < e.tk ? 1 : 1 - (t - e.tk) / 0.6);
        }
      } else place(bp.g, 0, 0, 1, 0);

      // Audit pointer: log -> its place, then waits.
      const ap = audG[i];
      const [ax, ay] = auditXY(i);
      if (t < e.ta) place(ap.g, 0, 0, 1, 0);
      else if (t < e.tq) {
        const s = ease((t - e.ta) / (e.tq - e.ta));
        const [x, y] = arc([cell[0], CELL_Y + 26], [ax, ay], s, -40);
        place(ap.g, x, y, lerp(0.6, 1, s), fadeIn(t, e.ta, 0.2));
      } else place(ap.g, ax, ay, 1, 1);
    });
    fsync.setAttribute("opacity", flash.toFixed(3));
    if (confirm) place(confirmG, confirm[0][0], confirm[0][1], 1, confirm[1]);
    else confirmG.setAttribute("opacity", 0);

    // Consumers
    consumers.forEach((c, i) => {
      const { g, status, prog } = consG[i];
      const y = consY(c.slot);
      if (t < c.tIn || t > c.tOut + 0.5) { g.setAttribute("opacity", 0); return; }
      const pop = ease(clamp((t - c.tIn) / 0.5));
      const gone = t > c.tOut ? ease(clamp((t - c.tOut) / 0.5)) : 0;
      place(g, CONS_X + 70, y, lerp(0.6, 1, pop) * lerp(1, 0.8, gone), pop * (1 - gone));
      const job = c.jobs.find((e) => t >= e.td && t < e.tk);
      const done = c.jobs.find((e) => t >= e.tk && t < e.tk + 0.6);
      let text = "idle", cls = "f30-status", p = 0;
      if (t < c.tIn + 0.6) text = "starting…";
      else if (t >= c.tOut) text = "stopping";
      else if (job) { text = t < job.td + HOP ? "delivered" : "processing"; p = clamp((t - job.td) / (job.tk - job.td)); }
      else if (done) { text = "✓ ack"; cls += " ok"; }
      status.textContent = tr(text);
      status.setAttribute("class", cls);
      prog.setAttribute("width", (82 * p).toFixed(1));
    });

    // KEDA badge
    keda.setAttribute("opacity", (fadeIn(t, 26.8, 0.5) * (1 - fadeIn(t, 46.5, 0.5))).toFixed(3));
    kedaA.textContent = activeAt(t);
    kedaC.textContent = runningAt(t);

    // Caption and progress
    let ci = 0;
    CAPTIONS.forEach(([t0], j) => { if (t >= t0) ci = j; });
    if (ci !== lastCaption) {
      lastCaption = ci;
      caption.innerHTML = `<span class="n">${ci + 1}/${CAPTIONS.length}</span>${CAPTIONS[ci][1]}`;
    }
    seek.value = Math.round(t * 10);
    seek.style.setProperty("--p", `${(100 * t / LOOP).toFixed(2)}%`);
    seek.setAttribute("aria-valuetext", tr("{t} of {total}, step {n} of {steps}").replace("{t}", mmss(t))
      .replace("{total}", mmss(LOOP)).replace("{n}", ci + 1).replace("{steps}", CAPTIONS.length));
    timeLabel.textContent = `${mmss(t)} / ${mmss(LOOP)}`;
  }

  // Plays only while visible, from the beginning the first time. The bar
  // seeks (click, drag, arrow keys); dragging pauses until it is released.
  // With reduced motion it starts paused on a frame with consumers at work.
  let clock = reduce ? 38.2 : 0, last = null, visible = false, playing = !reduce, resume = false;
  const setPlaying = (on) => {
    playing = on;
    playBtn.classList.toggle("paused", !on);
    playBtn.setAttribute("aria-label", tr(on ? "Pause" : "Play"));
  };
  const seekTo = () => { clock = Math.min(seek.value / 10, LOOP - 0.01); render(clock, false); };
  playBtn.addEventListener("click", () => setPlaying(!playing));
  seek.addEventListener("pointerdown", () => { resume = playing; setPlaying(false); });
  const release = () => { if (resume) setPlaying(true); resume = false; };
  seek.addEventListener("pointerup", release);
  seek.addEventListener("change", release);
  seek.addEventListener("input", seekTo);
  seek.addEventListener("keydown", (e) => {  // arrows step 2 s (the native step is 0.1 s)
    const d = { ArrowLeft: -20, ArrowDown: -20, ArrowRight: 20, ArrowUp: 20 }[e.key];
    if (!d) return;
    e.preventDefault();
    seek.value = Math.max(0, Math.min(LOOP * 10, +seek.value + d));
    seekTo();
  });
  if (reduce) story.className = "f30-story";
  new IntersectionObserver((es) => { visible = es.some((e) => e.isIntersecting); }, { threshold: 0.2 }).observe(root);
  setPlaying(playing);
  render(clock, !reduce);
  requestAnimationFrame(function frame(now) {
    if (playing && visible && !document.hidden) {
      if (last != null) clock = (clock + Math.min(0.1, (now - last) / 1000)) % LOOP;
      last = now;
      render(clock);
    } else last = null;
    requestAnimationFrame(frame);
  });
})();
