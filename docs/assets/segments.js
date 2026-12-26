"use strict";
// Interactive C4 diagram of fs_log segments: a component view (click a box
// to read about it) and its dynamic view (play the life of a segment), with
// switches for the cold codec and S3 tiering.
(function () {
  const root = document.getElementById("segments");
  if (!root) return;
  const NS = "http://www.w3.org/2000/svg";

  // kind: person | component | db | external (C4 element types).
  const NODES = {
    publisher: { x: 70, y: 22, w: 240, h: 92, kind: "person", label: "Publisher", tech: "Person",
      desc: ["AMQP client"], link: "#compression",
      body: "Any AMQP client. Publishing patterns determine batch size: a client that blocks on every confirm produces single-event batches (often too small for the hot codec), whereas concurrent publishers — or one handling confirms asynchronously — fill larger batches." },
    reader: { x: 450, y: 22, w: 240, h: 92, kind: "person", label: "Reader", tech: "Person",
      desc: ["Queue delivery, replay,", "aggregate read, console"], link: "#s3-tiering",
      body: "Anything that reads events by offset: queue delivery, <code>x-replay-from</code>, aggregate reads, and the web console. Offsets inside a tiered segment are fetched from S3 — only the needed batches for small reads, or the full segment for larger scans." },
    exchange: { x: 70, y: 190, w: 240, h: 112, kind: "component", label: "Exchange", tech: "Component: group commit",
      desc: ["Up to 512 publishes per fsync", "hot codec"], link: "exchanges.html",
      body: "The single writer for the exchange log. It groups up to 512 publishes per <code>fsync</code> (group commit). When <code>x-compression-codec</code> is set, batches of at least 4096 bytes (<code>x-compression-min-batch-bytes</code>) are compressed before writing." },
    seg: { x: 450, y: 190, w: 240, h: 112, kind: "component", label: "Segment manager", tech: "Component: fs_log",
      desc: ["Active segment, closed at", "x-segment-max-bytes"], link: "#compression",
      body: "Appends batches to the active segment and seals it once the next batch would exceed <code>x-segment-max-bytes</code> (64 MiB, measured after the hot codec). Reads use the offset index; for tiered segments, they use S3 range requests or a cached download inside the cold cache (<code>--tiering-cache-bytes</code>)." },
    bg: { x: 830, y: 190, w: 240, h: 112, kind: "component", label: "Background round", tech: "Component: every 30 s",
      desc: ["Cold codec, then upload", "at most 4 segments a round"], link: "#s3-tiering",
      body: "Runs every <code>--cold-compaction-interval-ms</code> (30 s) to perform cold recompression and upload eligible segments to S3, up to 4 segments per round per broker. Setting it to <code>0</code> disables the entire round, including S3 uploads." },
    disk: { x: 450, y: 425, w: 240, h: 120, kind: "db", label: "Local disk", tech: "Container: data-dir",
      desc: ["", ""], link: "#s3-tiering",
      body: "<code>data-dir/exchanges/&lt;x&gt;/segments</code> stores <code>.log</code> (batches), <code>.idx</code> (offset index), <code>.sum</code> (summary), and the markers <code>.cold</code> (recompressed) and <code>.s3</code> (uploaded). The newest <code>--tiering-keep-local-segments</code> (4) closed segments always remain local. Segments downloaded for reads live as unlinked temporary files held by the cold cache, capped at <code>--tiering-cache-bytes</code> (512 MiB)." },
    s3: { x: 830, y: 425, w: 240, h: 120, kind: "external", label: "S3 bucket", tech: "External system",
      desc: ["", ""], link: "#s3-tiering",
      body: "Stores the <code>.log</code>, <code>.idx</code>, and <code>.sum</code> files of closed segments exactly as they exist on disk (uncompressed unless the exchange uses a codec). With a cold codec enabled, segments are uploaded only after recompression. Retention deletes S3 objects along with the segment." },
  };

  const BOUNDARIES = [
    { x: 40, y: 150, w: 1060, h: 180, label: "GuaraMQ broker", kind: "[Container]" },
    { x: 420, y: 390, w: 680, h: 185, label: "Storage", kind: "" },
  ];

  // [from, to, label, {dash, s3, curve, t (label position, 0..1), lx, ly}]
  const EDGES = [
    ["publisher", "exchange", "publishes", { lx: 44 }],
    ["reader", "seg", "reads by offset", { dash: true, lx: 58 }],
    ["exchange", "seg", "appends batches", { ly: -10 }],
    ["seg", "disk", "writes, fsync", { lx: -48 }],
    ["bg", "disk", "recompresses, deletes", { lx: -70, ly: -2 }],
    ["bg", "s3", "uploads, verifies", { s3: true, lx: 62 }],
    ["s3", "disk", "downloads on reads", { s3: true, dash: true, ly: -10 }],
  ];

  // [caption, walks (node paths), lit nodes, needs: "cold" | "s3"]
  const STEPS = [
    ["Publishers send events. The exchange groups up to 512 of them into a single batch per <code>fsync</code>. With a hot codec enabled, batches of 4096 bytes or more are compressed.", [["publisher", "exchange", "seg"]], ["publisher", "exchange", "seg"]],
    ["The batch is appended to the active segment and synced to disk. Only then do publishers receive confirmation.", [["seg", "disk"]], ["seg", "disk"]],
    ["Once the next batch would exceed <code>x-segment-max-bytes</code> (64 MiB, measured after the hot codec), the segment is closed and a new active segment begins.", [], ["disk"]],
    ["The background round recompresses every batch in the closed segment using the cold codec and writes a <code>.cold</code> marker — same events, smaller file.", [["bg", "disk"]], ["bg", "disk"], "cold"],
    ["It uploads <code>.log</code>, <code>.idx</code>, and <code>.sum</code> to S3, then verifies each object's size and CRC32 checksum.", [["bg", "s3"]], ["bg", "s3"], "s3"],
    ["It writes the <code>.s3</code> marker and only then deletes the local <code>.log</code> and <code>.idx</code> files. The <code>.sum</code> file stays behind so the broker can start without contacting S3.", [["bg", "disk"]], ["bg", "disk"], "s3"],
    ["Later, a reader requests an offset from that segment. For 16 events or fewer, the segment manager fetches just their batches with an S3 range request. For larger reads, it downloads the full segment into an unlinked temporary file and reads through its open handle.", [["reader", "seg"], ["s3", "disk"]], ["reader", "seg", "s3", "disk"], "s3"],
    ["The cold cache keeps that download available for subsequent readers — up to <code>--tiering-cache-bytes</code> (512 MiB) across all exchanges, evicting least-recently-used entries first. Nothing is written back as a permanent segment file, keeping local disk usage bounded.", [], ["seg", "disk"], "s3"],
  ];

  // Translated pages load assets/i18n/<lang>.js first (texts keyed by English).
  const t = (s) => (window.GMQ_T && window.GMQ_T[s]) || s;
  for (const n of Object.values(NODES)) {
    n.label = t(n.label); n.tech = t(n.tech); n.body = t(n.body); n.desc = n.desc.map(t);
  }
  BOUNDARIES.forEach((b) => { b.label = t(b.label); });
  EDGES.forEach((e) => { e[2] = t(e[2]); });
  STEPS.forEach((st) => { st[0] = t(st[0]); });

  const state = { cold: false, s3: true };
  let playing = false, busy = false, selected = null, cursor = 0;

  const el = (tag, attrs, parent, text) => {
    const e = document.createElementNS(NS, tag);
    for (const k in attrs) e.setAttribute(k, attrs[k]);
    if (text != null) e.textContent = text;
    if (parent) parent.appendChild(e);
    return e;
  };
  const center = (n) => ({ x: n.x + n.w / 2, y: n.y + n.h / 2 });
  // Point where the segment from n's center towards p leaves n's box.
  function anchor(n, p) {
    const c = center(n), dx = p.x - c.x, dy = p.y - c.y;
    if (!dx && !dy) return c;
    const s = Math.min(dx ? n.w / 2 / Math.abs(dx) : Infinity, dy ? n.h / 2 / Math.abs(dy) : Infinity);
    return { x: c.x + dx * s, y: c.y + dy * s };
  }

  // ---- build ----
  root.classList.add("c4");
  root.innerHTML = `
    <div class="arch-bar" role="toolbar" aria-label="${t("Diagram controls")}">
      <button class="primary" id="segPlay" type="button">▶ ${t("Play the life of a segment")}</button>
      <button id="segStep" type="button">${t("Next step")}</button>
      <button id="segReset" type="button">${t("Reset")}</button>
      <span class="grow"></span>
      <div class="seg" role="group" aria-label="${t("Cold codec")}">
        <button id="segColdOff" type="button">${t("Cold codec: none")}</button>
        <button id="segColdOn" type="button">zstd</button>
      </div>
      <div class="seg" role="group" aria-label="${t("S3 tiering")}">
        <button id="segS3Off" type="button">${t("S3 tiering: off")}</button>
        <button id="segS3On" type="button">${t("on")}</button>
      </div>
    </div>
    <div class="arch-main">
      <div class="arch-canvas"></div>
      <aside class="arch-info" id="segInfo" aria-live="polite"></aside>
    </div>
    <div class="c4-legend" aria-hidden="true">
      <span><i class="person"></i>${t("Person")}</span><span><i class="component"></i>${t("Component")}</span>
      <span><i class="db"></i>${t("Container (data)")}</span><span><i class="external"></i>${t("External system")}</span>
      <span><i class="boundary"></i>${t("Boundary")}</span><span><i class="read"></i>${t("Read")}</span>
    </div>
    <div class="arch-caption" id="segCaption" aria-live="polite"></div>`;
  const svg = el("svg", { viewBox: "20 0 1100 590", role: "img", "aria-label": t("C4 component diagram of fs_log segments: exchange, segment manager, background round, local disk and S3") }, root.querySelector(".arch-canvas"));
  const defs = el("defs", {}, svg);
  const mk = el("marker", { id: "seg-arrow", viewBox: "0 0 10 10", refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: "auto-start-reverse" }, defs);
  el("path", { d: "M0,0 L10,5 L0,10 z", class: "arch-arrowhead" }, mk);

  const boundaryLayer = el("g", {}, svg);
  for (const b of BOUNDARIES) {
    const g = el("g", { class: "c4-boundary" }, boundaryLayer);
    el("rect", { x: b.x, y: b.y, width: b.w, height: b.h, rx: 12 }, g);
    const t = el("text", { x: b.x + 14, y: b.y + b.h - 12 }, g, b.label);
    if (b.kind) el("tspan", { class: "kind", dx: 8 }, t, b.kind);
  }

  const edgeLayer = el("g", { class: "arch-edges" }, svg);
  const nodeLayer = el("g", { class: "arch-nodes" }, svg);
  const dotLayer = el("g", { class: "arch-dots" }, svg);

  const edgeEls = EDGES.map(([a, b, label, o = {}]) => {
    const A = NODES[a], B = NODES[b], ca = center(A), cb = center(B);
    // Curved edges bend around a control point off the straight line.
    const mx = (ca.x + cb.x) / 2, my = (ca.y + cb.y) / 2, len = Math.hypot(cb.x - ca.x, cb.y - ca.y);
    const ctrl = { x: mx - ((cb.y - ca.y) / len) * (o.curve || 0), y: my + ((cb.x - ca.x) / len) * (o.curve || 0) };
    const p = anchor(A, o.curve ? ctrl : cb), q = anchor(B, o.curve ? ctrl : ca);
    const g = el("g", { class: "arch-edge" + (o.dash ? " dash" : "") + (o.s3 ? " s3-only" : "") }, edgeLayer);
    const d = o.curve ? `M${p.x},${p.y} Q${ctrl.x},${ctrl.y} ${q.x},${q.y}` : `M${p.x},${p.y} L${q.x},${q.y}`;
    const path = el("path", { d, "marker-end": "url(#seg-arrow)" }, g);
    const mid = path.getPointAtLength(path.getTotalLength() * (o.t ?? 0.5));
    el("text", { x: mid.x + (o.lx || 0), y: mid.y + (o.ly || 0) + 4, "text-anchor": "middle", class: "arch-edge-label" }, g, label);
    return { a, b, g, path };
  });

  function cylinder(n, g) {
    const e = 12, r = n.w / 2;
    el("path", { class: "shape", d: `M${n.x},${n.y + e} a${r},${e} 0 0,1 ${n.w},0 v${n.h - 2 * e} a${r},${e} 0 0,1 ${-n.w},0 z` }, g);
    el("path", { class: "rim", d: `M${n.x},${n.y + e} a${r},${e} 0 0,0 ${n.w},0` }, g);
  }
  const nodeEls = {}, descEls = {};
  for (const [id, n] of Object.entries(NODES)) {
    const g = el("g", { class: `arch-node ${n.kind}`, tabindex: 0, role: "button", "aria-label": `${n.label}, ${n.tech}` }, nodeLayer);
    if (n.kind === "db") cylinder(n, g);
    else el("rect", { class: "shape", x: n.x, y: n.y, width: n.w, height: n.h, rx: n.kind === "person" ? 22 : 10 }, g);
    const top = n.kind === "db" ? n.y + 14 : n.y;
    if (n.kind === "person") el("circle", { class: "head", cx: n.x + n.w / 2, cy: n.y - 2, r: 13 }, g);
    el("text", { x: n.x + n.w / 2, y: top + 30, "text-anchor": "middle", class: "arch-title" }, g, n.label);
    el("text", { x: n.x + n.w / 2, y: top + 49, "text-anchor": "middle", class: "c4-tech" }, g, `[${n.tech}]`);
    descEls[id] = n.desc.map((s, i) => el("text", { x: n.x + n.w / 2, y: top + 72 + i * 18, "text-anchor": "middle", class: "c4-desc" }, g, s));
    g.addEventListener("click", () => select(id));
    g.addEventListener("keydown", (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); select(id); } });
    nodeEls[id] = g;
  }

  const info = root.querySelector("#segInfo"), caption = root.querySelector("#segCaption");
  function select(id) {
    selected = id;
    const n = NODES[id];
    Object.entries(nodeEls).forEach(([k, g]) => g.classList.toggle("selected", k === id));
    info.innerHTML = `<h3>${n.label} <span class="c4-kind">[${n.tech}]</span></h3><p>${n.body}</p><a href="${n.link}">${t("Read more →")}</a>`;
  }
  function idleInfo() {
    info.innerHTML = `<h3>${t("How to read it")}</h3><p>${t("A C4 component view of one exchange on <code>fs_log</code>: solid arrows write, dashed arrows read. Click any box.")}</p><p>${t("The switches show the defaults (no codec) and what each option changes. <strong>Play</strong> walks through the dynamic view: the life of one segment.")}</p>`;
  }
  function idleCaption() {
    const what = !state.s3 ? t("Without S3, segments never leave the local disk.")
      : state.cold ? t("With a cold codec, segments are recompressed before they go to S3.")
      : t("Default codecs: segments go to S3 exactly as they were written, uncompressed.");
    caption.innerHTML = `${what} ${t("Press <strong>Play</strong> to follow one segment.")}`;
  }

  function applyState() {
    const set = (on, off, v) => { root.querySelector(on).setAttribute("aria-pressed", String(v)); root.querySelector(off).setAttribute("aria-pressed", String(!v)); };
    set("#segColdOn", "#segColdOff", state.cold);
    set("#segS3On", "#segS3Off", state.s3);
    root.classList.toggle("no-s3", !state.s3);
    const lines = {
      disk: [state.cold ? "closed segments recompressed" : "closed segments as written", state.s3 ? "newest 4 kept, older on S3" : "all segments, all the time"],
      s3: state.s3 ? [state.cold ? "recompressed segments" : "segments as written,", state.cold ? "only after the cold codec" : "uncompressed by default"] : ["not configured", ""],
    };
    for (const [id, l] of Object.entries(lines)) descEls[id].forEach((e, i) => (e.textContent = t(l[i])));
    if (selected === "s3" && !state.s3) { selected = null; idleInfo(); nodeEls.s3.classList.remove("selected"); }
  }

  // ---- dynamic view ----
  const reduce = matchMedia("(prefers-reduced-motion: reduce)").matches;
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const steps = () => STEPS.filter((s) => !s[3] || state[s[3]]);
  function lit(ids) {
    Object.entries(nodeEls).forEach(([k, g]) => g.classList.toggle("lit", ids.includes(k)));
    edgeEls.forEach((e) => e.g.classList.remove("lit"));
  }
  function legOf(a, b) {
    const e = edgeEls.find((x) => (x.a === a && x.b === b) || (x.a === b && x.b === a));
    e.g.classList.add("lit");
    return { path: e.path, reverse: e.a !== a };
  }
  function walk(nodes, ms) {
    return new Promise((resolve) => {
      const legs = [];
      for (let i = 0; i + 1 < nodes.length; i++) legs.push(legOf(nodes[i], nodes[i + 1]));
      const dot = el("circle", { r: 7, class: "arch-dot" }, dotLayer);
      const at = (leg, f) => {
        const L = leg.path.getTotalLength(), pt = leg.path.getPointAtLength(leg.reverse ? L * (1 - f) : L * f);
        dot.setAttribute("cx", pt.x); dot.setAttribute("cy", pt.y);
      };
      let done = false;
      const finish = () => { if (!done) { done = true; dot.remove(); resolve(); } };
      if (reduce) { at(legs[legs.length - 1], 1); setTimeout(finish, 300); return; }
      const t0 = performance.now(), per = ms / legs.length;
      setTimeout(finish, ms + 250); // rAF pauses in hidden tabs
      (function frame(now) {
        if (done) return;
        // The first frame's timestamp can precede t0.
        const t = Math.max(0, Math.min(ms, now - t0)), i = Math.min(legs.length - 1, Math.floor(t / per));
        at(legs[i], Math.min(1, (t - i * per) / per));
        if (t < ms) requestAnimationFrame(frame); else finish();
      })(t0);
    });
  }
  async function runStep(i) {
    const [text, walks, ids] = steps()[i];
    caption.innerHTML = `<span class="n">${i + 1}/${steps().length}</span> ${text}`;
    lit(ids);
    // Walks of one step run one after the other (a read, then its download).
    for (const w of walks) await walk(w, 700 * (w.length - 1));
    if (!walks.length) await sleep(600);
  }
  async function play() {
    if (playing || busy) return;
    playing = true; cursor = 0;
    root.querySelector("#segPlay").disabled = true;
    for (; cursor < steps().length && playing; cursor++) {
      await runStep(cursor);
      await sleep(1100);
    }
    root.querySelector("#segPlay").disabled = false;
    if (playing) { lit([]); idleCaption(); cursor = 0; }
    playing = false;
  }
  async function step() {
    if (playing || busy) return;
    if (cursor >= steps().length) cursor = 0;
    busy = true;
    try { await runStep(cursor++); } finally { busy = false; }
  }
  function reset() {
    playing = false; cursor = 0;
    root.querySelector("#segPlay").disabled = false;
    dotLayer.replaceChildren();
    lit([]);
    idleCaption();
  }
  const toggle = (key, v) => () => { state[key] = v; reset(); applyState(); idleCaption(); };

  root.querySelector("#segPlay").addEventListener("click", play);
  root.querySelector("#segStep").addEventListener("click", step);
  root.querySelector("#segReset").addEventListener("click", reset);
  root.querySelector("#segColdOff").addEventListener("click", toggle("cold", false));
  root.querySelector("#segColdOn").addEventListener("click", toggle("cold", true));
  root.querySelector("#segS3Off").addEventListener("click", toggle("s3", false));
  root.querySelector("#segS3On").addEventListener("click", toggle("s3", true));
  applyState();
  idleInfo();
  idleCaption();
})();
