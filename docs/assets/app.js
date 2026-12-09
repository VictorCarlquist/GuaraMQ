"use strict";
// GuaraMQ docs: theme toggle, language menu, mobile menu, search, copy
// buttons, TOC tracking.
(function () {
  const $ = (s, r = document) => r.querySelector(s);
  const root = document.documentElement;
  // Translated pages load assets/i18n/<lang>.js first (texts keyed by English).
  const t = (s) => (window.GMQ_T && window.GMQ_T[s]) || s;

  // Theme
  $("#theme").addEventListener("click", () => {
    const next = root.getAttribute("data-theme") === "dark" ? "light" : "dark";
    root.setAttribute("data-theme", next);
    try { localStorage.setItem("gmq-theme", next); } catch (e) {}
    document.dispatchEvent(new CustomEvent("gmq-theme", { detail: next }));
  });

  // Language menu: closes on an outside click or Escape. The section
  // (#anchor) is kept, since translations keep the English heading ids.
  const lang = $(".lang");
  if (lang) {
    document.addEventListener("click", (e) => { if (!lang.contains(e.target)) lang.open = false; });
    lang.addEventListener("keydown", (e) => { if (e.key === "Escape") { lang.open = false; lang.querySelector("summary").focus(); } });
    lang.querySelectorAll("a[data-lang]").forEach((a) => a.addEventListener("click", () => {
      try { localStorage.setItem("gmq-lang", a.dataset.lang); } catch (e) {}
      if (location.hash) a.href = a.href.split("#")[0] + location.hash;
    }));
  }

  // Mobile sidebar
  const menu = $(".menu"), side = $("#sidebar");
  menu.addEventListener("click", () => {
    const open = side.classList.toggle("open");
    menu.setAttribute("aria-expanded", String(open));
  });
  document.addEventListener("click", (e) => {
    if (side.classList.contains("open") && !side.contains(e.target) && e.target !== menu) {
      side.classList.remove("open");
      menu.setAttribute("aria-expanded", "false");
    }
  });
  // Keep the current page visible in a long sidebar.
  // (scrolls only the sidebar, never the page)
  const on = $(".sidebar a.on");
  if (on && on.offsetTop > side.clientHeight - 80) side.scrollTop = on.offsetTop - side.clientHeight / 2;

  // Copy buttons on code blocks
  document.querySelectorAll(".hl").forEach((block) => {
    const b = document.createElement("button");
    b.className = "copy"; b.type = "button"; b.textContent = t("Copy");
    b.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(block.querySelector("pre").innerText);
        b.textContent = t("Copied");
      } catch (e) { b.textContent = t("Select and copy"); }
      setTimeout(() => (b.textContent = t("Copy")), 1500);
    });
    block.appendChild(b);
  });

  // TOC: highlight the section being read
  const links = [...document.querySelectorAll(".toc a")];
  if (links.length && "IntersectionObserver" in window) {
    const byId = new Map(links.map((a) => [decodeURIComponent(a.hash.slice(1)), a]));
    const seen = new Map();
    const obs = new IntersectionObserver((entries) => {
      entries.forEach((e) => seen.set(e.target.id, e.isIntersecting));
      const first = [...byId.keys()].find((id) => seen.get(id));
      if (first) links.forEach((a) => a.classList.toggle("on", a === byId.get(first)));
    }, { rootMargin: "-70px 0px -65% 0px" });
    byId.forEach((_, id) => { const h = document.getElementById(id); if (h) obs.observe(h); });
  }

  // Search over search.json (built with the site)
  const q = $("#q"), box = $("#results");
  let index = null, sel = -1;
  const esc = (s) => s.replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  async function load() {
    if (index) return index;
    try { index = await (await fetch("search.json")).json(); } catch (e) { index = []; }
    return index;
  }
  function snippet(text, terms) {
    const low = text.toLowerCase();
    let at = -1;
    for (const t of terms) { at = low.indexOf(t); if (at >= 0) break; }
    const start = Math.max(0, at - 50);
    let s = esc((start ? "…" : "") + text.slice(start, start + 150) + "…");
    for (const t of terms) s = s.replace(new RegExp(t.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"), "gi"), (m) => `<mark>${m}</mark>`);
    return s;
  }
  async function run() {
    const terms = q.value.toLowerCase().split(/\s+/).filter((t) => t.length > 1);
    if (!terms.length) { box.hidden = true; return; }
    const idx = await load();
    const hits = idx.map((p) => {
      const title = p.title.toLowerCase(), text = p.text.toLowerCase();
      let score = 0;
      for (const t of terms) {
        if (!title.includes(t) && !text.includes(t)) return null;
        score += (title.includes(t) ? 10 : 0) + Math.min(5, text.split(t).length - 1);
      }
      return { p, score };
    }).filter(Boolean).sort((a, b) => b.score - a.score).slice(0, 8);
    sel = -1;
    box.innerHTML = hits.length
      ? hits.map(({ p }) => `<a href="${p.url}"><div class="s">${esc(p.section)}</div><div class="t">${esc(p.title)}</div><div class="x">${snippet(p.text, terms)}</div></a>`).join("")
      : `<div class="none">${esc(t("Nothing found. Try another word ;)"))}</div>`;
    box.hidden = false;
  }
  q.addEventListener("input", run);
  q.addEventListener("focus", () => { if (q.value) run(); });
  q.addEventListener("keydown", (e) => {
    const items = [...box.querySelectorAll("a")];
    if (e.key === "ArrowDown" || e.key === "ArrowUp") {
      e.preventDefault();
      if (!items.length) return;
      sel = (sel + (e.key === "ArrowDown" ? 1 : -1) + items.length) % items.length;
      items.forEach((a, i) => a.classList.toggle("sel", i === sel));
    } else if (e.key === "Enter" && items.length) {
      location.href = items[Math.max(sel, 0)].href;
    } else if (e.key === "Escape") {
      box.hidden = true; q.blur();
    }
  });
  document.addEventListener("click", (e) => { if (!e.target.closest(".search")) box.hidden = true; });
  document.addEventListener("keydown", (e) => {
    if (e.key === "/" && document.activeElement !== q && !/INPUT|TEXTAREA/.test(document.activeElement.tagName)) {
      e.preventDefault(); q.focus();
    }
  });
})();
