"""Records the overview animation (docs/assets/flow.js) as the README GIFs,
docs/assets/overview-light.gif and overview-dark.gif.

    python3 docs/_src/record_gif.py

Needs google-chrome (or chromium) and ffmpeg; Python stdlib only. It serves
docs/ on a local port, drives headless Chrome over the DevTools protocol,
steps the animation's clock frame by frame (10 fps), screenshots each frame
and encodes the GIF with ffmpeg. Run it again whenever flow.js changes."""
import base64, functools, http.server, json, os, shutil, socket, struct, subprocess, sys, tempfile, threading, time, urllib.request
from pathlib import Path

DOCS = Path(__file__).resolve().parents[1]
FPS, SECONDS, WIDTH = 10, 54, 860
HARNESS = """<!doctype html>
<html data-theme="light">
<head><meta charset="utf-8"><link rel="stylesheet" href="/assets/style.css">
<style>
  html, body { margin: 0; padding: 0; background: var(--panel); }
  #flow30 { width: 860px; margin: 0; border: 0; border-radius: 0; }
  .f30-caption { font-size: 15px; min-height: 66px; }
  /* A GIF cannot be controlled: keep the bar as a plain progress bar. */
  .f30-play, .f30-time { display: none; }
  .f30-controls { padding: 0 8px; gap: 0; }
  .f30-seek::-webkit-slider-thumb { opacity: 0; }
</style></head>
<body>
<div class="arch" id="flow30"></div>
<script>
  // Theme from the query string; the animation's clock driven from outside.
  document.documentElement.setAttribute("data-theme", new URLSearchParams(location.search).get("theme") || "light");
  fetch("/assets/flow.js").then(r => r.text()).then(src => {
    // Expose render() and stop the clock: the recorder sets the time.
    const hooked = src.replace("render(clock, !reduce);", "window.__f30 = render; render(clock, !reduce);")
                      .replace("requestAnimationFrame(function frame", "if (0) requestAnimationFrame(function frame");
    eval(hooked);
    window.__ready = typeof window.__f30 === "function" ? true : "flow.js changed: update the hooks in record_gif.py";
  });
</script>
</body></html>
"""

buf = b""
sock = None


def recv_exact(n):
    global buf
    while len(buf) < n:
        chunk = sock.recv(1 << 20)
        if not chunk:
            raise EOFError
        buf += chunk
    out, buf = buf[:n], buf[n:]
    return out

def send(obj):
    data = json.dumps(obj).encode()
    hdr = bytearray([0x81])
    n = len(data)
    if n < 126: hdr.append(0x80 | n)
    elif n < 65536: hdr += bytes([0x80 | 126]) + struct.pack(">H", n)
    else: hdr += bytes([0x80 | 127]) + struct.pack(">Q", n)
    mask = os.urandom(4)
    sock.sendall(bytes(hdr) + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

def recv_msg():
    parts = []
    while True:
        b0, b1 = recv_exact(2)
        n = b1 & 0x7F
        if n == 126: n = struct.unpack(">H", recv_exact(2))[0]
        elif n == 127: n = struct.unpack(">Q", recv_exact(8))[0]
        parts.append(recv_exact(n))
        if b0 & 0x80:
            return b"".join(parts)

next_id = 0
def call(method, **params):
    global next_id
    next_id += 1
    send({"id": next_id, "method": method, "params": params})
    while True:
        msg = json.loads(recv_msg())
        if msg.get("id") == next_id:
            if "error" in msg:
                raise RuntimeError(msg["error"])
            return msg.get("result", {})

def js(expr):
    r = call("Runtime.evaluate", expression=expr, returnByValue=True, awaitPromise=True)
    if "exceptionDetails" in r:
        raise RuntimeError(r["exceptionDetails"].get("exception", {}).get("description") or r["exceptionDetails"])
    return r["result"].get("value")



def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def connect(port):
    global sock, buf
    for _ in range(100):
        try:
            req = urllib.request.Request(f"http://127.0.0.1:{port}/json/new?about:blank", method="PUT")
            ws_url = json.load(urllib.request.urlopen(req))["webSocketDebuggerUrl"]
            break
        except OSError:
            time.sleep(0.1)
    host, path = ws_url[len("ws://"):].split("/", 1)
    h, p = host.split(":")
    sock = socket.create_connection((h, int(p)))
    key = base64.b64encode(os.urandom(16)).decode()
    sock.sendall((f"GET /{path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                  f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n").encode())
    while b"\r\n\r\n" not in buf:
        buf += sock.recv(4096)
    buf = buf.split(b"\r\n\r\n", 1)[1]


def record(url, outdir):
    call("Emulation.setDeviceMetricsOverride", width=WIDTH, height=700, deviceScaleFactor=1, mobile=False)
    call("Page.enable")
    call("Page.navigate", url=url)
    ready = None
    for _ in range(100):
        time.sleep(0.1)
        ready = js("window.__ready")
        if ready is not None:
            break
    if ready is not True:
        sys.exit(f"harness not ready: {ready}")
    js("document.fonts.ready.then(() => 1)")
    r = js("(() => { const r = document.getElementById('flow30').getBoundingClientRect(); return [r.x, r.y, r.width, r.height]; })()")
    clip = {"x": r[0], "y": r[1], "width": r[2], "height": r[3], "scale": 1}
    for i in range(FPS * SECONDS):
        js(f"window.__f30({i / FPS})")
        shot = call("Page.captureScreenshot", format="png", clip=clip)
        (outdir / f"f{i:05d}.png").write_bytes(base64.b64decode(shot["data"]))


def main():
    chrome = shutil.which("google-chrome") or shutil.which("chromium")
    if not chrome or not shutil.which("ffmpeg"):
        sys.exit("needs google-chrome (or chromium) and ffmpeg")
    work = Path(tempfile.mkdtemp(prefix="gmq-gif-", dir=DOCS.parent / "target"))
    (work / "harness.html").write_text(HARNESS)
    (work / "assets").symlink_to(DOCS / "assets")
    class Quiet(http.server.SimpleHTTPRequestHandler):
        def log_message(self, *args):
            pass

    handler = functools.partial(Quiet, directory=str(work))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = free_port()
    proc = subprocess.Popen([chrome, "--headless=new", f"--remote-debugging-port={port}", f"--user-data-dir={work / 'profile'}",
                             "--hide-scrollbars", "--no-first-run", "--disable-gpu", "about:blank"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        connect(port)
        for theme in ("light", "dark"):
            frames = work / theme
            frames.mkdir()
            record(f"http://127.0.0.1:{server.server_port}/harness.html?theme={theme}", frames)
            out = DOCS / "assets" / f"overview-{theme}.gif"
            subprocess.run(["ffmpeg", "-v", "error", "-y", "-framerate", str(FPS), "-i", str(frames / "f%05d.png"),
                            "-vf", "split[a][b];[a]palettegen=max_colors=128:stats_mode=diff[p];"
                                   "[b][p]paletteuse=dither=bayer:bayer_scale=5:diff_mode=rectangle",
                            "-loop", "0", str(out)], check=True)
            print(f"{out.relative_to(DOCS.parent)}: {out.stat().st_size // 1024} KiB")
    finally:
        proc.terminate()
        server.shutdown()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
