"""A minimal S3 client (SigV4) and a TCP proxy that makes S3 misbehave."""

import datetime
import hashlib
import hmac
import http.client
import os
import re
import socket
import threading
import time
from urllib.parse import quote

S3 = os.environ.get("GUARAMQ_TEST_S3", "http://127.0.0.1:59000")
HOST = S3.removeprefix("http://")
KEY, SECRET = "guaramq", "guaramq123"


def s3(method, bucket, key="", query=""):
    now = datetime.datetime.now(datetime.timezone.utc)
    stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    path = f"/{bucket}" + (f"/{quote(key)}" if key else "")
    body_hash = hashlib.sha256(b"").hexdigest()
    headers = {"host": HOST, "x-amz-content-sha256": body_hash, "x-amz-date": stamp}
    names = ";".join(headers)
    canonical = "\n".join(
        [method, path, query, *(f"{k}:{v}" for k, v in headers.items()), "", names, body_hash])
    scope = f"{day}/us-east-1/s3/aws4_request"
    to_sign = f"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
    k = ("AWS4" + SECRET).encode()
    for part in (day, "us-east-1", "s3", "aws4_request"):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(k, to_sign.encode(), hashlib.sha256).hexdigest()
    headers["authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={KEY}/{scope}, SignedHeaders={names}, Signature={signature}")
    c = http.client.HTTPConnection(HOST, timeout=10)
    c.request(method, path + (f"?{query}" if query else ""), headers=headers)
    r = c.getresponse()
    return r.status, r.read()


def keys(bucket):
    status, body = s3("GET", bucket, query="list-type=2")
    return re.findall(r"<Key>(.*?)</Key>", body.decode()) if status == 200 else []


class Proxy:
    """`mode`: `ok`, `refuse` (closes connections), `503`, `hang` (accepts and
    never answers), `slow` (each request takes 1.6 s more), `cut` (breaks the connection after 2 KiB) or `no_list`
    (403 for a missing object, as AWS does without `s3:ListBucket`)."""

    def __init__(self, mode="ok"):
        self.mode = mode
        self.held = []
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self.listener.getsockname()[1]}"
        threading.Thread(target=self._accept, daemon=True).start()

    def heal(self):
        self.mode = "ok"
        while self.held:
            self.held.pop().close()

    def _accept(self):
        while True:
            c, _ = self.listener.accept()
            if self.mode == "refuse":
                c.close()
            elif self.mode == "hang":
                self.held.append(c)
            elif self.mode == "503":
                threading.Thread(target=self._unavailable, args=(c,), daemon=True).start()
            else:
                host, port = HOST.split(":")
                up = socket.create_connection((host, int(port)))
                for a, b in ((c, up), (up, c)):
                    threading.Thread(target=self._pump, args=(a, b, self.mode), daemon=True).start()

    def _unavailable(self, c):
        try:
            c.settimeout(0.2)
            while c.recv(65536):
                pass
        except OSError:
            pass
        try:
            c.sendall(b"HTTP/1.1 503 Slow Down\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
        except OSError:
            pass
        c.close()

    def _pump(self, a, b, mode):
        seen = 0
        if mode == "slow":
            time.sleep(0.8)  # once in each direction
        try:
            while data := a.recv(65536):
                seen += len(data)
                if mode == "cut" and seen > 2048:
                    break
                if mode == "no_list" and data.startswith(b"HTTP/1.1 404"):
                    data = data.replace(b"HTTP/1.1 404 Not Found", b"HTTP/1.1 403 Forbidden", 1)
                b.sendall(data)
            else:
                b.shutdown(socket.SHUT_WR)
                return
        except OSError:
            pass
        for s in (a, b):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
