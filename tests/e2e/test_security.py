"""Security: named users with RabbitMQ-style permissions, AMQPS (TLS and
mutual TLS), admin authentication/roles with an audit trail, AMQP 1.0 SASL
and hot reload of the users file."""

import base64
import hashlib
import json
import os
import ssl
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

import pika
import pytest
from pika.exceptions import ChannelClosedByBroker, ProbableAccessDeniedError, ProbableAuthenticationError

from conftest import BINARY, BrokerProcess, free_port
from test_pika import publish


def pbkdf2(password, iterations=1000):
    """Same format as `guaramq hash-password` (fewer iterations: tests only)."""
    salt = os.urandom(16)
    h = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations, 32)
    b64 = lambda b: base64.b64encode(b).decode()
    return f"pbkdf2-sha256${iterations}${b64(salt)}${b64(h)}"


USERS = {
    "admin": ("adm-pass", ["administrator"], {"configure": ".*", "write": ".*", "read": ".*"}),
    "monitor": ("mon-pass", ["monitoring"], {}),
    "billing": ("bill-pass", [], {
        "configure": "^billing\\.",
        "write": "^(orders\\.log|billing\\..*)$",
        "read": "^(orders\\.log|billing\\..*)$",
    }),
}


def write_users(path, users=USERS):
    doc = {"users": [
        {"name": n, "password_hash": pbkdf2(p), "tags": t, "permissions": perms}
        for n, (p, t, perms) in users.items()
    ]}
    with open(path, "w") as f:
        json.dump(doc, f)


def openssl(*args, cwd):
    subprocess.run(["openssl", *args], cwd=cwd, check=True, capture_output=True)


@pytest.fixture(scope="module")
def pki():
    d = tempfile.mkdtemp(prefix="gmq-pki-")
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-keyout", "ca.key", "-out", "ca.pem",
            "-subj", "/CN=GuaraMQ Test CA", "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-addext", "subjectKeyIdentifier=hash", cwd=d)
    common = "authorityKeyIdentifier=keyid,issuer\nsubjectKeyIdentifier=hash\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
    for name, ext in (
        ("server", common + "extendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1"),
        ("client", common + "extendedKeyUsage=clientAuth"),
    ):
        openssl("req", "-newkey", "rsa:2048", "-nodes", "-keyout", f"{name}.key", "-out", f"{name}.csr",
                "-subj", f"/CN={name}", cwd=d)
        with open(os.path.join(d, f"{name}.ext"), "w") as f:
            f.write(ext + "\n")
        openssl("x509", "-req", "-in", f"{name}.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
                "-days", "2", "-out", f"{name}.pem", "-extfile", f"{name}.ext", cwd=d)
    return d


@pytest.fixture
def secure(make_broker, pki):
    d = tempfile.mkdtemp(prefix="gmq-users-")
    users = os.path.join(d, "users.json")
    write_users(users)
    amqps = free_port()
    b = make_broker("--users-file", users, "--tls-cert", f"{pki}/server.pem", "--tls-key", f"{pki}/server.key",
                    "--amqps-addr", f"127.0.0.1:{amqps}")
    b.amqps_port, b.users_path, b.pki = amqps, users, pki
    return b


def conn(b, user, password, **kw):
    return pika.BlockingConnection(b.params(credentials=pika.PlainCredentials(user, password), **kw))


def tls_params(b, ca, cert=None, key=None, user="admin", password="adm-pass"):
    ctx = ssl.create_default_context(cafile=ca)
    if cert:
        ctx.load_cert_chain(cert, key)
    return pika.ConnectionParameters("127.0.0.1", b.amqps_port, credentials=pika.PlainCredentials(user, password),
                                     ssl_options=pika.SSLOptions(ctx, "localhost"), heartbeat=15)


def https(b, path, user=None, password=None, method="GET", body=None):
    ctx = ssl.create_default_context(cafile=f"{b.pki}/ca.pem")
    req = urllib.request.Request(f"https://localhost:{b.admin_port}{path}", method=method,
                                 data=json.dumps(body).encode() if body is not None else None,
                                 headers={"content-type": "application/json"})
    if user:
        tok = base64.b64encode(f"{user}:{password}".encode()).decode()
        req.add_header("Authorization", f"Basic {tok}")
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=10) as r:
            return r.status, r.headers, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.headers, e.read()


def test_login_requires_a_known_user_and_the_right_password(secure):
    for user, pw in (("admin", "wrong"), ("nobody", "x"), ("guest", "guest")):
        with pytest.raises((ProbableAuthenticationError, ProbableAccessDeniedError)):
            conn(secure, user, pw)
    c = conn(secure, "admin", "adm-pass")
    assert c.is_open
    c.close()
    assert "AMQP 0-9-1 login refused" in secure.log()


def test_permissions_follow_the_rabbitmq_model(secure):
    c = conn(secure, "admin", "adm-pass")
    ch = c.channel()
    ch.exchange_declare("orders.log", "direct", durable=True)
    ch.exchange_declare("payments.log", "direct", durable=True)
    ch.queue_declare("payments.q", durable=True)
    c.close()

    c = conn(secure, "billing", "bill-pass")
    ch = c.channel()
    ch.queue_declare("billing.q", durable=True)                 # configure ^billing\.
    ch.queue_bind("billing.q", "orders.log", "k")               # write queue + read exchange
    ch.confirm_delivery()
    publish(ch, "orders.log", "k", b"v1", agg="o1", expected=0)  # write orders.log
    m, _, body = next(ch.consume("billing.q", inactivity_timeout=5))
    assert body == b"v1"
    ch.basic_ack(m.delivery_tag)
    ch.cancel()
    denied = [
        lambda ch: ch.queue_declare("payments.mine", durable=True),       # configure
        lambda ch: ch.exchange_declare("billing.x", "fanout").method and ch.exchange_delete("orders.log"),
        lambda ch: ch.queue_bind("billing.q", "payments.log", "k"),       # read exchange
        lambda ch: next(ch.consume("payments.q", inactivity_timeout=1)),  # read queue
    ]
    c.close()
    for op in denied:
        c = conn(secure, "billing", "bill-pass")
        with pytest.raises(ChannelClosedByBroker) as e:
            op(c.channel())
        assert e.value.reply_code == 403, e.value
        try:
            c.close()
        except Exception:
            pass
    c = conn(secure, "billing", "bill-pass")
    with pytest.raises(ChannelClosedByBroker) as e:          # write payments.log (no confirms)
        publish(c.channel(), "payments.log", "k", b"x", agg="p", expected=0)
        c.process_data_events(time_limit=1)
    assert e.value.reply_code == 403
    assert "AMQP operation refused" in secure.log()


def test_amqps_and_tls_only_mode(secure, make_broker, pki):
    c = pika.BlockingConnection(tls_params(secure, f"{pki}/ca.pem"))
    ch = c.channel()
    ch.queue_declare("tls.q")
    ch.confirm_delivery()
    publish(ch, "", "tls.q", b"over-tls", agg="t", expected=0)
    m, _, body = next(ch.consume("tls.q", inactivity_timeout=5))
    assert body == b"over-tls"
    c.close()
    # An untrusted CA fails the handshake.
    other = tempfile.mkdtemp()
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-keyout", "o.key", "-out", "o.pem",
            "-subj", "/CN=Other", cwd=other)
    with pytest.raises(Exception):
        pika.BlockingConnection(tls_params(secure, f"{other}/o.pem"))
    # TLS-only: the plain port is closed.
    d = tempfile.mkdtemp()
    write_users(os.path.join(d, "u.json"))
    amqps = free_port()
    b = make_broker("--users-file", os.path.join(d, "u.json"), "--tls-cert", f"{pki}/server.pem",
                    "--tls-key", f"{pki}/server.key", "--amqps-addr", f"127.0.0.1:{amqps}", "--amqp-plain", "false")
    b.amqps_port = amqps
    with pytest.raises(Exception):
        conn(b, "admin", "adm-pass", connection_attempts=1)
    pika.BlockingConnection(tls_params(b, f"{pki}/ca.pem")).close()


def test_mutual_tls_requires_a_client_certificate(make_broker, pki):
    d = tempfile.mkdtemp()
    write_users(os.path.join(d, "u.json"))
    amqps = free_port()
    b = make_broker("--users-file", os.path.join(d, "u.json"), "--tls-cert", f"{pki}/server.pem",
                    "--tls-key", f"{pki}/server.key", "--tls-client-ca", f"{pki}/ca.pem",
                    "--amqps-addr", f"127.0.0.1:{amqps}")
    b.amqps_port = amqps
    with pytest.raises(Exception):
        pika.BlockingConnection(tls_params(b, f"{pki}/ca.pem"))
    c = pika.BlockingConnection(tls_params(b, f"{pki}/ca.pem", f"{pki}/client.pem", f"{pki}/client.key"))
    assert c.is_open
    c.close()


def test_admin_requires_login_roles_and_writes_an_audit_trail(secure):
    status, headers, _ = https(secure, "/health")
    assert status == 200
    status, headers, _ = https(secure, "/admin/overview")
    assert status == 401 and "Basic" in headers.get("WWW-Authenticate", "")
    assert https(secure, "/ui")[0] == 401
    assert https(secure, "/admin/overview", "admin", "wrong")[0] == 401
    status, _, body = https(secure, "/admin/overview", "monitor", "mon-pass")
    assert status == 200 and json.loads(body)["mode"] == "single-group"
    assert https(secure, "/admin/queues/x/purge", "monitor", "mon-pass", "POST", {})[0] == 403
    assert https(secure, "/admin/overview", "billing", "bill-pass")[0] == 403
    c = conn(secure, "admin", "adm-pass")
    c.channel().queue_declare("audit.q", durable=True)
    c.close()
    status, _, body = https(secure, "/admin/queues/audit.q/purge", "admin", "adm-pass", "POST", {})
    assert status == 200, body
    time.sleep(0.2)
    log = secure.log()
    assert "admin action" in log and "user=admin" in log and "/admin/queues/audit.q/purge" in log
    assert "admin request refused" in log and "user=monitor" in log


def test_amqp10_sasl_uses_the_same_users(secure):
    from proton import Message
    from proton.utils import BlockingConnection as ProtonConnection
    url = f"amqp://127.0.0.1:{secure.amqp_port}"
    with pytest.raises(Exception):
        ProtonConnection(url, user="billing", password="wrong", allowed_mechs="PLAIN", timeout=5, heartbeat=10)
    with pytest.raises(Exception):
        ProtonConnection(url, allowed_mechs="ANONYMOUS", timeout=5, heartbeat=10)
    pc = ProtonConnection(url, user="billing", password="bill-pass", allowed_mechs="PLAIN", timeout=5, heartbeat=10)
    c = conn(secure, "admin", "adm-pass")
    ch = c.channel()
    ch.exchange_declare("orders.log", "direct", durable=True)
    ch.queue_declare("billing.amqp10", durable=True)
    ch.queue_bind("billing.amqp10", "orders.log", "k")
    c.close()
    snd = pc.create_sender("/exchanges/orders.log")
    snd.send(Message(body="from-amqp10", group_id="g1", subject="k"))
    with pytest.raises(Exception):
        pc.create_sender("/exchanges/payments.log").send(Message(body="no", group_id="g", subject="k"))
    pc.close()


def test_users_file_is_reloaded_without_restart(secure):
    conn(secure, "billing", "bill-pass").close()
    changed = dict(USERS)
    changed["billing"] = ("rotated", [], USERS["billing"][2])
    write_users(secure.users_path, changed)
    deadline = time.time() + 10
    while time.time() < deadline:
        try:
            conn(secure, "billing", "rotated").close()
            break
        except Exception:
            time.sleep(0.5)
    else:
        raise AssertionError("new password not accepted after reload")
    with pytest.raises((ProbableAuthenticationError, ProbableAccessDeniedError)):
        conn(secure, "billing", "bill-pass")


def test_hash_password_command():
    out = subprocess.run([str(BINARY), "hash-password", "segredo"], capture_output=True, text=True, check=True).stdout.strip()
    algo, iters, salt, digest = out.split("$")
    assert algo == "pbkdf2-sha256" and int(iters) >= 100_000
    expected = hashlib.pbkdf2_hmac("sha256", b"segredo", base64.b64decode(salt), int(iters), 32)
    assert base64.b64decode(digest) == expected
