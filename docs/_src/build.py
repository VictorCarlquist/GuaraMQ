#!/usr/bin/env python3
"""Builds the GuaraMQ documentation site (GitHub Pages, served from /docs).

Sources: docs/_src/pages/*.md (English, one file per page) and the
navigation below. Translations live in docs/_src/i18n/<lang>/:
strings.json (interface, navigation, and the texts of the
scripts and diagrams) and pages/*.md.
Output:  docs/*.html and docs/search.json for English, docs/<lang>/ for
each translation, docs/assets/i18n/<lang>.js and docs/assets/pygments.css.

    python3 docs/_src/build.py                     build every language
    python3 docs/_src/build.py status              missing and outdated translations
    python3 docs/_src/build.py stamp <lang> <slug>...
                                                   mark translations as up to date

English is the source. Each translated page starts with
`<!-- source: <hash> -->`, the hash of the English page it was translated
from; when the English page changes, the translation shows a notice and a
link to the original until it is updated and stamped again. A page without
a translation is built from the English source, with a notice. Headings
keep the English ids (`## Título {#title}`), so links with anchors and the
language switch land on the same section.

Needs only `markdown` and `pygments` (pip install markdown pygments).
"""

import hashlib
import html
import json
import re
import shutil
import sys
from pathlib import Path

import markdown
from pygments.formatters import HtmlFormatter

SRC = Path(__file__).resolve().parent
OUT = SRC.parent
I18N = SRC / "i18n"
REPO = "https://github.com/VictorCarlquist/GuaraMQ"
SITE = "https://victorcarlquist.github.io/GuaraMQ"

# (section, [(slug, title), ...]) — the order is the reading order.
NAV = [
    ("Getting started", [
        ("index", "Overview"),
        ("install", "Installation"),
        ("tutorial", "Tutorial: your first app"),
    ]),
    ("Concepts", [
        ("architecture", "Architecture (interactive)"),
        ("exchanges", "Exchanges are logs"),
        ("queues", "Queues and aggregates"),
        ("delivery", "Delivery and acknowledgements"),
        ("dead-letters", "Dead letters and redrive"),
        ("idempotency", "Idempotent publishing"),
    ]),
    ("Features", [
        ("routing", "Exchange types and routing"),
        ("partitions", "Partitions"),
        ("retention", "Retention"),
        ("streams", "Streams and consumer groups"),
        ("transactions", "Transactions"),
    ]),
    ("Clients and protocols", [
        ("amqp091", "AMQP 0-9-1 (Pika)"),
        ("amqp10", "AMQP 1.0"),
        ("consumer-middleware", "Python consumer middleware"),
    ]),
    ("Operations", [
        ("configuration", "Configuration"),
        ("storage", "Storage backends"),
        ("data", "Data directory and volumes"),
        ("security", "Users, permissions and TLS"),
        ("console", "Web console"),
        ("monitoring", "Monitoring and autoscaling"),
        ("backup", "Backup and restore"),
        ("integrity", "Log integrity"),
        ("kubernetes", "Kubernetes"),
        ("releases", "Releases and upgrades"),
    ]),
    ("Clustering", [
        ("clustering", "Clustering overview"),
        ("raft", "Raft"),
        ("multi-raft", "Multi-Raft"),
        ("membership", "Membership and resync"),
    ]),
    ("Reference", [
        ("arguments", "Arguments and headers"),
        ("admin-api", "Admin HTTP API"),
    ]),
]

# Flags for the language menu (inline SVG, 3:2).
FLAG_US = (
    '<svg class="flag" viewBox="0 0 30 20" width="21" height="14" aria-hidden="true">'
    '<rect width="30" height="20" fill="#fff"/>'
    '<path d="M0 0h30v1.54H0zm0 3.08h30v1.54H0zm0 3.08h30v1.54H0zm0 3.08h30v1.54H0zm0 3.08h30v1.54H0z'
    'm0 3.08h30v1.54H0zm0 3.08h30v1.54H0z" fill="#b22234"/>'
    '<rect width="13" height="10.77" fill="#3c3b6e"/>'
    '<g fill="#fff"><circle cx="2.2" cy="2" r=".6"/><circle cx="5.4" cy="2" r=".6"/><circle cx="8.6" cy="2" r=".6"/>'
    '<circle cx="11" cy="2" r=".6"/><circle cx="3.8" cy="4.4" r=".6"/><circle cx="7" cy="4.4" r=".6"/>'
    '<circle cx="10.2" cy="4.4" r=".6"/><circle cx="2.2" cy="6.8" r=".6"/><circle cx="5.4" cy="6.8" r=".6"/>'
    '<circle cx="8.6" cy="6.8" r=".6"/><circle cx="11" cy="6.8" r=".6"/><circle cx="3.8" cy="9" r=".6"/>'
    '<circle cx="7" cy="9" r=".6"/><circle cx="10.2" cy="9" r=".6"/></g></svg>'
)
FLAG_BR = (
    '<svg class="flag" viewBox="0 0 30 20" width="21" height="14" aria-hidden="true">'
    '<rect width="30" height="20" fill="#009c3b"/>'
    '<path d="M15 2.2 27.6 10 15 17.8 2.4 10z" fill="#ffdf00"/>'
    '<circle cx="15" cy="10" r="4.9" fill="#002776"/>'
    '<path d="M10.3 8.9c3.1-.6 6.6.1 9.3 1.9l-.3.8c-2.6-1.7-5.9-2.4-8.9-1.8z" fill="#fff"/></svg>'
)
FLAGS = {"us": FLAG_US, "br": FLAG_BR}

ENGLISH = {"code": "en", "name": "English", "html_lang": "en", "flag": "us"}


def languages():
    """English first, then every docs/_src/i18n/<lang>/strings.json."""
    langs = [dict(ENGLISH, ui={}, nav={}, scripts={})]
    for f in sorted(I18N.glob("*/strings.json")):
        data = json.loads(f.read_text())
        langs.append(dict(data, code=f.parent.name))
    return langs


def source_hash(text):
    return hashlib.sha256(text.encode()).hexdigest()[:12]


STAMP = re.compile(r"\A<!-- source: ([0-9a-f]+) -->\n")


def render(md_text):
    md = markdown.Markdown(
        extensions=["fenced_code", "tables", "toc", "attr_list", "admonition", "codehilite", "sane_lists"],
        extension_configs={
            "toc": {"permalink": "#", "permalink_class": "anchor", "toc_depth": "2-3"},
            "codehilite": {"guess_lang": False, "css_class": "hl"},
        },
    )
    body = md.convert(md_text)
    return body, md.toc_tokens


def heading_ids(tokens):
    ids = set()

    def walk(ts):
        for t in ts:
            ids.add(t["id"])
            walk(t.get("children", []))

    walk(tokens)
    return ids


def mermaid_blocks(md_text):
    """```mermaid fences become <pre class="mermaid"> (rendered in the browser)."""
    return re.sub(
        r"```mermaid\n(.*?)```",
        lambda m: '<pre class="mermaid">' + html.escape(m.group(1)) + "</pre>",
        md_text,
        flags=re.S,
    )


def toc_html(tokens, t):
    """h2/h3 of the page (toc_depth already leaves the h1 title out)."""
    items = []

    def walk(ts):
        for tok in ts:
            if tok["level"] == 2:
                items.append(f'<li><a href="#{tok["id"]}">{tok["name"]}</a></li>')
            elif tok["level"] == 3:
                items.append(f'<li class="sub"><a href="#{tok["id"]}">{tok["name"]}</a></li>')
            walk(tok.get("children", []))

    walk(tokens)
    if not items:
        return ""
    return f'<div class="toc-title">{t("On this page")}</div><ul>' + "".join(items) + "</ul>"


def nav_html(current, n):
    out = []
    for section, pages in NAV:
        open_ = any(slug == current for slug, _ in pages)
        on = ' class="on" aria-current="page"'
        links = "".join(
            f'<li><a href="{slug}.html"{on if slug == current else ""}>{html.escape(n(title))}</a></li>'
            for slug, title in pages
        )
        out.append(
            f'<details{" open" if open_ else ""}><summary>{html.escape(n(section))}</summary><ul>{links}</ul></details>'
        )
    return "".join(out)


def lang_menu(langs, lang, slug, t):
    """Flag button with the other languages; links point at the same page."""
    def href(other):
        if other["code"] == lang["code"]:
            return f"{slug}.html"
        up = "" if lang["code"] == "en" else "../"
        down = "" if other["code"] == "en" else f'{other["code"]}/'
        return f"{up}{down}{slug}.html"

    current = ' aria-current="true"'
    items = "".join(
        f'<a href="{href(o)}" hreflang="{o["html_lang"]}" lang="{o["html_lang"]}" data-lang="{o["code"]}"'
        f'{current if o["code"] == lang["code"] else ""}>{FLAGS[o["flag"]]}{html.escape(o["name"])}</a>'
        for o in langs
    )
    label = html.escape(t("Language"))
    return (
        f'<details class="lang"><summary aria-label="{label}: {html.escape(lang["name"])}" title="{label}">'
        f'{FLAGS[lang["flag"]]}<span class="code">{html.escape(lang["code"].upper())}</span></summary>'
        f'<div class="lang-list" role="menu">{items}</div></details>'
    )


def alternates(langs, slug):
    page = "" if slug == "index" else f"{slug}.html"
    links = [
        f'<link rel="alternate" hreflang="{o["html_lang"]}" href="{SITE}/{"" if o["code"] == "en" else o["code"] + "/"}{page}">'
        for o in langs
    ]
    links.append(f'<link rel="alternate" hreflang="x-default" href="{SITE}/{page}">')
    return "\n".join(links)


def plain_text(body_html):
    text = re.sub(r'<a class="anchor"[^>]*>.*?</a>', " ", body_html, flags=re.S)
    text = re.sub(r"<pre.*?</pre>", " ", text, flags=re.S)
    text = re.sub(r"<[^>]+>", " ", text)
    return re.sub(r"\s+", " ", html.unescape(text)).strip()


def page_source(lang, slug):
    """(markdown, state, edit path); state is ok, missing or outdated."""
    english = (SRC / "pages" / f"{slug}.md").read_text()
    if lang["code"] == "en":
        return english, "ok", f"docs/_src/pages/{slug}.md"
    path = I18N / lang["code"] / "pages" / f"{slug}.md"
    if not path.exists():
        return english, "missing", f"docs/_src/pages/{slug}.md"
    text = path.read_text()
    m = STAMP.match(text)
    state = "ok" if m and m.group(1) == source_hash(english) else "outdated"
    return STAMP.sub("", text), state, f"docs/_src/i18n/{lang['code']}/pages/{slug}.md"


def build_lang(langs, lang, template, warnings):
    code = lang["code"]
    out = OUT if code == "en" else OUT / code
    out.mkdir(exist_ok=True)
    base = "" if code == "en" else "../"
    ui, nav = lang.get("ui", {}), lang.get("nav", {})

    def t(s):
        return ui.get(s, s)

    def n(s):
        return nav.get(s, s)

    flat = [(slug, title, section) for section, pages in NAV for slug, title in pages]
    index = []
    for i, (slug, title, section) in enumerate(flat):
        md_text, state, edit_path = page_source(lang, slug)
        has_mermaid = "```mermaid" in md_text
        body, tokens = render(mermaid_blocks(md_text))
        if code != "en" and state != "missing":
            english_ids = heading_ids(render((SRC / "pages" / f"{slug}.md").read_text())[1])
            lost = english_ids - heading_ids(tokens)
            if lost:
                warnings.append(f"{code}/{slug}: headings without the English id: {', '.join(sorted(lost))}")
        if state != "ok":
            warnings.append(f"{code}/{slug}: {state}")
            if state == "missing":
                notice = t("This page is not translated yet. You are reading the English version.")
            else:
                notice = (t("The English version of this page changed after this translation.")
                          + f' <a href="../{slug}.html" hreflang="en">{t("Read the original")}</a>')
            body = f'<div class="admonition note i18n-notice"><p>{notice}</p></div>' + body
        if base:
            # Pages may embed assets (diagram scripts, screenshots) by relative path.
            body = re.sub(r'(src|href)="assets/', rf'\1="{base}assets/', body)
        prev_ = flat[i - 1] if i > 0 else None
        next_ = flat[i + 1] if i + 1 < len(flat) else None
        pager = '<nav class="pager">'
        pager += (
            f'<a class="prev" href="{prev_[0]}.html"><span>{t("Previous")}</span>{html.escape(n(prev_[1]))}</a>'
            if prev_ else "<span></span>"
        )
        pager += (
            f'<a class="next" href="{next_[0]}.html"><span>{t("Next")}</span>{html.escape(n(next_[1]))}</a>'
            if next_ else "<span></span>"
        )
        pager += "</nav>"
        scripts = ""
        if lang.get("scripts"):
            scripts = f'<script src="{base}assets/i18n/{code}.js"></script>'
        page = (
            re.sub(r"\{\{t:(.*?)\}\}", lambda m: html.escape(t(m.group(1))), template)
            .replace("{{title}}", html.escape(n(title) if slug != "index" else t("GuaraMQ Documentation")))
            .replace("{{lang}}", lang["html_lang"])
            .replace("{{translations}}", json.dumps([o["code"] for o in langs if o["code"] != "en"]))
            .replace("{{base}}", base)
            .replace("{{i18n}}", scripts)
            .replace("{{alternates}}", alternates(langs, slug))
            .replace("{{langs}}", lang_menu(langs, lang, slug, t))
            .replace("{{section}}", html.escape(n(section)))
            .replace("{{nav}}", nav_html(slug, n))
            .replace("{{toc}}", toc_html(tokens, t))
            .replace("{{content}}", body)
            .replace("{{pager}}", pager)
            .replace("{{edit}}", f"{REPO}/edit/main/{edit_path}")
            .replace("{{repo}}", REPO)
            .replace(
                "{{mermaid}}",
                f'<script type="module" src="{base}assets/mermaid-init.js"></script>' if has_mermaid else "",
            )
        )
        (out / f"{slug}.html").write_text(page)
        index.append({"url": f"{slug}.html", "title": n(title), "section": n(section), "text": plain_text(body)[:4000]})

    (out / "search.json").write_text(json.dumps(index, ensure_ascii=False))
    if lang.get("scripts"):
        # Texts of app.js and the diagrams, keyed by the English text: a
        # string without a translation stays in English.
        js = OUT / "assets" / "i18n" / f"{code}.js"
        js.parent.mkdir(exist_ok=True)
        js.write_text(
            f"// Generated by docs/_src/build.py from docs/_src/i18n/{code}/strings.json.\n"
            f"window.GMQ_T = {json.dumps(lang['scripts'], ensure_ascii=False, indent=0)};\n"
        )
    return len(flat)


def status():
    langs = languages()[1:]
    for lang in langs:
        for _, pages in NAV:
            for slug, _ in pages:
                _, state, _ = page_source(lang, slug)
                if state != "ok":
                    print(f"{lang['code']}/{slug}: {state}")


def stamp(code, slugs):
    for slug in slugs:
        english = (SRC / "pages" / f"{slug}.md").read_text()
        path = I18N / code / "pages" / f"{slug}.md"
        text = STAMP.sub("", path.read_text())
        path.write_text(f"<!-- source: {source_hash(english)} -->\n" + text)
        print(f"stamped {code}/{slug}")


def main():
    args = sys.argv[1:]
    if args[:1] == ["status"]:
        return status()
    if args[:1] == ["stamp"] and len(args) >= 3:
        return stamp(args[1], args[2:])
    if args:
        sys.exit(__doc__)

    template = (SRC / "template.html").read_text()
    langs = languages()
    warnings = []
    for lang in langs:
        count = build_lang(langs, lang, template, warnings)
    light = HtmlFormatter(style="friendly").get_style_defs(".hl")
    dark = HtmlFormatter(style="monokai").get_style_defs(":root[data-theme=dark] .hl")
    (OUT / "assets" / "pygments.css").write_text(light + "\n" + dark + "\n")
    (OUT / ".nojekyll").write_text("")
    shutil.copy(SRC / "404.html", OUT / "404.html")
    for w in warnings:
        print("warning:", w)
    print(f"built {count} pages in {len(langs)} languages ({', '.join(l['code'] for l in langs)}) into {OUT}")


if __name__ == "__main__":
    main()
