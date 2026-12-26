//! Minimal synchronous S3 client (AWS Signature V4, path-style addressing)
//! for segment tiering. It speaks HTTP/1.1 directly so it can run inside the
//! blocking segment manager, over plain TCP (`http://`, e.g. MinIO in the
//! same network) or TLS (`https://`, AWS S3 and others; servers verified
//! against `--s3-ca-file` or the system CA bundle). Google Cloud Storage
//! works through its XML API with an HMAC key (`https://storage.googleapis.com`,
//! region `auto`).

use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Limit for connecting, over every address of the endpoint.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Longest silence accepted while waiting for a response.
const READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Same for an upload: the server stores the object before it answers.
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(60);
/// After a timeout, requests fail at once for this long: each caller waiting
/// for its own timeout would hold a read permit (or the boot) for nothing.
const PAUSE_AFTER_TIMEOUT: Duration = Duration::from_secs(10);

/// Milliseconds since the first use (a monotonic clock that fits an atomic).
fn mono_ms() -> u64 {
    static START: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);
    START.elapsed().as_millis() as u64
}

fn is_timeout(e: &std::io::Error) -> bool {
    matches!(e.kind(), std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock)
}

fn connect(endpoint: &str) -> std::io::Result<TcpStream> {
    let deadline = Instant::now() + CONNECT_TIMEOUT;
    let mut last = std::io::Error::new(std::io::ErrorKind::NotFound, format!("{endpoint}: no address"));
    for addr in endpoint.to_socket_addrs()? {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        match TcpStream::connect_timeout(&addr, left.min(CONNECT_TIMEOUT / 2)) {
            Ok(s) => return Ok(s),
            Err(e) => last = e,
        }
    }
    Err(last)
}

#[derive(Clone, Debug)]
pub struct S3Config {
    /// `host:port` of the S3-compatible endpoint.
    pub endpoint: String,
    /// TLS client configuration for `https://` endpoints.
    pub tls: Option<Arc<tokio_rustls::rustls::ClientConfig>>,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    /// No request before this instant ([`mono_ms`]); shared by every clone,
    /// so by all the exchanges of the broker.
    paused_until: Arc<AtomicU64>,
}

impl S3Config {
    /// Parses `http://host[:port]`; `https://` endpoints need
    /// [`S3Config::new_tls`].
    pub fn new(
        endpoint: &str,
        bucket: &str,
        region: &str,
        access_key: &str,
        secret_key: &str,
    ) -> Result<Self, String> {
        Self::new_tls(endpoint, bucket, region, access_key, secret_key, None)
    }

    /// Parses `http://host[:port]` or `https://host[:port]` (port 443 by
    /// default); `ca_file` overrides the system CA bundle for https.
    pub fn new_tls(
        endpoint: &str,
        bucket: &str,
        region: &str,
        access_key: &str,
        secret_key: &str,
        ca_file: Option<&std::path::Path>,
    ) -> Result<Self, String> {
        let (host, tls) = if let Some(h) = endpoint.strip_prefix("https://") {
            let h = h.trim_end_matches('/');
            let h = if h.contains(':') { h.to_string() } else { format!("{h}:443") };
            (h, Some(crate::tls::client_config(ca_file)?))
        } else if let Some(h) = endpoint.strip_prefix("http://") {
            let h = h.trim_end_matches('/');
            let h = if h.contains(':') { h.to_string() } else { format!("{h}:80") };
            (h, None)
        } else {
            return Err("S3 endpoint must start with http:// or https://".into());
        };
        Ok(Self {
            endpoint: host,
            tls,
            bucket: bucket.to_string(),
            region: region.to_string(),
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
            paused_until: Arc::default(),
        })
    }
}

pub struct Response {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn sha256_hex(b: &[u8]) -> String {
    hex(&Sha256::digest(b))
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut m = Hmac::<Sha256>::new_from_slice(key).expect("hmac key");
    m.update(data);
    m.finalize().into_bytes().to_vec()
}

/// UTC `(YYYYMMDD, YYYYMMDDTHHMMSSZ)` without external date crates.
fn amz_dates(now: SystemTime) -> (String, String) {
    let secs = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    // Civil-from-days (Howard Hinnant).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    let date = format!("{y:04}{m:02}{d:02}");
    let stamp = format!(
        "{date}T{:02}{:02}{:02}Z",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    );
    (date, stamp)
}

fn uri_encode(s: &str, keep_slash: bool) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            b'/' if keep_slash => out.push('/'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn bad_response(what: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, format!("bad S3 response: {what}"))
}

/// Parses an HTTP/1.1 response from a connection the server closes after it.
/// The body follows `Content-Length`, `Transfer-Encoding: chunked` or, with
/// neither, the end of the connection; `HEAD` responses have none.
fn read_response(mut r: impl BufRead, head: bool) -> std::io::Result<Response> {
    let mut line = String::new();
    r.read_line(&mut line)?;
    let status: u16 = line
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .ok_or_else(|| bad_response(line.trim_end()))?;
    let mut headers = BTreeMap::new();
    loop {
        line.clear();
        if r.read_line(&mut line)? == 0 {
            return Err(bad_response("headers cut short"));
        }
        let l = line.trim_end();
        if l.is_empty() {
            break;
        }
        if let Some((k, v)) = l.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    // Google Cloud Storage returns user metadata as `x-goog-meta-*`, also
    // for objects uploaded with `x-amz-meta-*`: expose both spellings, so
    // callers only look for the S3 one.
    let goog: Vec<(String, String)> = headers
        .iter()
        .filter_map(|(k, v)| Some((format!("x-amz-meta-{}", k.strip_prefix("x-goog-meta-")?), v.clone())))
        .collect();
    for (k, v) in goog {
        headers.entry(k).or_insert(v);
    }
    let mut body = Vec::new();
    let chunked = headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().split(',').any(|e| e.trim() == "chunked"));
    let has_body = !(head || status == 204 || status == 304);
    if !has_body {
        // No body, whatever the headers say.
    } else if chunked {
        read_chunked(&mut r, &mut body)?;
    } else if let Some(n) = headers.get("content-length") {
        let n: usize = n.parse().map_err(|_| bad_response("content-length"))?;
        body.resize(n, 0);
        r.read_exact(&mut body)?;
    } else {
        r.read_to_end(&mut body)?;
    }
    Ok(Response { status, headers, body })
}

/// Decodes a `Transfer-Encoding: chunked` body into `body` (RFC 9112 §7.1):
/// hex sizes with optional `;extensions`, a zero-size last chunk and
/// trailer fields, which are skipped.
fn read_chunked(r: &mut impl BufRead, body: &mut Vec<u8>) -> std::io::Result<()> {
    let mut line = String::new();
    loop {
        line.clear();
        if r.read_line(&mut line)? == 0 {
            return Err(bad_response("chunked body cut short"));
        }
        let size = line.trim_end().split(';').next().unwrap_or("").trim();
        let n = usize::from_str_radix(size, 16).map_err(|_| bad_response("chunk size"))?;
        if n == 0 {
            break;
        }
        let at = body.len();
        body.resize(at + n, 0);
        r.read_exact(&mut body[at..])?;
        let mut crlf = [0u8; 2];
        r.read_exact(&mut crlf)?;
        if &crlf != b"\r\n" {
            return Err(bad_response("chunk not followed by CRLF"));
        }
    }
    // Trailer fields, up to the empty line that ends the message.
    loop {
        line.clear();
        if r.read_line(&mut line)? == 0 || line.trim_end().is_empty() {
            return Ok(());
        }
    }
}

/// A 404 whose error code is about the object.
fn no_such_key(r: &Response) -> bool {
    String::from_utf8_lossy(&r.body).contains("NoSuchKey")
}

trait ReadWrite: Read + Write + Send {}
impl<T: Read + Write + Send> ReadWrite for T {}

pub struct S3Client {
    cfg: S3Config,
}

impl S3Client {
    pub fn new(cfg: S3Config) -> Self {
        Self { cfg }
    }

    fn request(
        &self,
        method: &str,
        key: &str,
        body: &[u8],
        extra: &[(&str, String)],
    ) -> std::io::Result<Response> {
        if mono_ms() < self.cfg.paused_until.load(Ordering::Relaxed) {
            return Err(std::io::Error::other("S3 did not answer in time; waiting before trying again"));
        }
        let r = self.send(method, key, body, extra);
        if r.as_ref().is_err_and(is_timeout) {
            let until = mono_ms() + PAUSE_AFTER_TIMEOUT.as_millis() as u64;
            self.cfg.paused_until.store(until, Ordering::Relaxed);
        }
        r
    }

    fn send(
        &self,
        method: &str,
        key: &str,
        body: &[u8],
        extra: &[(&str, String)],
    ) -> std::io::Result<Response> {
        let path = if key.is_empty() {
            format!("/{}", uri_encode(&self.cfg.bucket, false))
        } else {
            format!(
                "/{}/{}",
                uri_encode(&self.cfg.bucket, false),
                uri_encode(key, true)
            )
        };
        let (date, stamp) = amz_dates(SystemTime::now());
        let payload_hash = sha256_hex(body);
        let mut headers: BTreeMap<String, String> = BTreeMap::new();
        // The Host header omits the scheme's default port (as clients do).
        let default_port = if self.cfg.tls.is_some() { ":443" } else { ":80" };
        let host_header = self.cfg.endpoint.strip_suffix(default_port).unwrap_or(&self.cfg.endpoint);
        headers.insert("host".into(), host_header.to_string());
        headers.insert("x-amz-content-sha256".into(), payload_hash.clone());
        headers.insert("x-amz-date".into(), stamp.clone());
        for (k, v) in extra {
            headers.insert(k.to_ascii_lowercase(), v.trim().to_string());
        }
        let signed: Vec<&str> = headers.keys().map(|k| k.as_str()).collect();
        let signed_headers = signed.join(";");
        let canonical_headers: String = headers.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
        let canonical =
            format!("{method}\n{path}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
        let scope = format!("{date}/{}/s3/aws4_request", self.cfg.region);
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{}",
            sha256_hex(canonical.as_bytes())
        );
        let k = hmac(
            format!("AWS4{}", self.cfg.secret_key).as_bytes(),
            date.as_bytes(),
        );
        let k = hmac(&k, self.cfg.region.as_bytes());
        let k = hmac(&k, b"s3");
        let k = hmac(&k, b"aws4_request");
        let signature = hex(&hmac(&k, to_sign.as_bytes()));
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.cfg.access_key
        );

        let tcp = connect(&self.cfg.endpoint)?;
        let silence = if method == "PUT" && !key.is_empty() { UPLOAD_TIMEOUT } else { READ_TIMEOUT };
        tcp.set_read_timeout(Some(silence))?;
        tcp.set_write_timeout(Some(silence))?;
        let mut s: Box<dyn ReadWrite> = match &self.cfg.tls {
            None => Box::new(tcp),
            Some(cfg) => {
                let host = self.cfg.endpoint.rsplit_once(':').map(|(h, _)| h).unwrap_or(&self.cfg.endpoint);
                let name = tokio_rustls::rustls::pki_types::ServerName::try_from(host.to_string())
                    .map_err(|e| std::io::Error::other(format!("S3 host name: {e}")))?;
                let conn = tokio_rustls::rustls::ClientConnection::new(cfg.clone(), name)
                    .map_err(std::io::Error::other)?;
                Box::new(tokio_rustls::rustls::StreamOwned::new(conn, tcp))
            }
        };
        let mut req = format!("{method} {path} HTTP/1.1\r\n");
        for (k, v) in &headers {
            req.push_str(&format!("{k}: {v}\r\n"));
        }
        req.push_str(&format!(
            "authorization: {auth}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        ));
        s.write_all(req.as_bytes())?;
        s.write_all(body)?;
        read_response(BufReader::new(s), method == "HEAD")
    }

    /// Makes sure the bucket exists. It is looked up first (`HEAD`) and only
    /// created when missing: creating needs bucket-level rights that a
    /// tiering key often lacks (on Google Cloud Storage an HMAC key with
    /// object roles only cannot create buckets, nor create one without a
    /// project), and a bucket that exists needs no such rights.
    pub fn ensure_bucket(&self) -> std::io::Result<()> {
        let r = self.request("HEAD", "", b"", &[])?;
        match r.status {
            200 => return Ok(()),
            404 => {}
            s => {
                return Err(std::io::Error::other(format!(
                    "bucket {}: HTTP {s} (check the credentials and their bucket permissions)",
                    self.cfg.bucket
                )))
            }
        }
        let r = self.request("PUT", "", self.create_bucket_body().as_bytes(), &[])?;
        match r.status {
            // 409: created by someone else in the meantime.
            200 | 409 => Ok(()),
            s => Err(std::io::Error::other(format!(
                "create bucket {}: HTTP {s} {}",
                self.cfg.bucket,
                String::from_utf8_lossy(&r.body)
            ))),
        }
    }

    /// AWS creates a bucket outside `us-east-1` only if the request names its
    /// Region. `auto` is not a Region (Google Cloud Storage, R2).
    fn create_bucket_body(&self) -> String {
        match self.cfg.region.as_str() {
            "" | "us-east-1" | "auto" => String::new(),
            region => format!(
                "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                 <LocationConstraint>{region}</LocationConstraint></CreateBucketConfiguration>"
            ),
        }
    }

    /// Uploads an object. If the bucket turns out to be missing (S3 was down
    /// at startup), it is created first.
    pub fn put(&self, key: &str, body: &[u8], meta: &[(&str, String)]) -> std::io::Result<()> {
        let extra: Vec<(&str, String)> = meta.to_vec();
        let mut r = self.request("PUT", key, body, &extra)?;
        if r.status == 404 {
            self.ensure_bucket()?;
            r = self.request("PUT", key, body, &extra)?;
        }
        if r.status == 200 {
            Ok(())
        } else {
            Err(std::io::Error::other(format!(
                "PUT {key}: HTTP {} {}",
                r.status,
                String::from_utf8_lossy(&r.body)
            )))
        }
    }

    /// `(content-length, headers)` if the object exists.
    pub fn head(&self, key: &str) -> std::io::Result<Option<(u64, BTreeMap<String, String>)>> {
        let r = self.request("HEAD", key, b"", &[])?;
        match r.status {
            200 => Ok(Some((
                r.headers
                    .get("content-length")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0),
                r.headers,
            ))),
            404 => Ok(None),
            s => Err(std::io::Error::other(format!("HEAD {key}: HTTP {s}"))),
        }
    }

    /// Whether `key` holds `len` bytes uploaded with this CRC32. On AWS a key
    /// without `s3:ListBucket` gets 403, not 404, for a missing object: that
    /// is `false` too, and an upload that is really refused says so itself.
    pub fn holds(&self, key: &str, len: u64, crc: u32) -> std::io::Result<bool> {
        let r = self.request("HEAD", key, b"", &[])?;
        match r.status {
            200 => Ok(r.headers.get("content-length").and_then(|v| v.parse().ok()) == Some(len)
                && r.headers.get("x-amz-meta-crc32") == Some(&crc.to_string())),
            403 | 404 => Ok(false),
            s => Err(std::io::Error::other(format!("HEAD {key}: HTTP {s}"))),
        }
    }

    /// Deletes an object (a missing object is not an error).
    pub fn delete(&self, key: &str) -> std::io::Result<()> {
        let r = self.request("DELETE", key, b"", &[])?;
        match r.status {
            200 | 204 | 404 => Ok(()),
            s => Err(std::io::Error::other(format!("DELETE {key}: HTTP {s}"))),
        }
    }

    /// Bytes `[start, end)` of an object (HTTP `Range`). A server that
    /// ignores the header answers 200 with the whole object, which is sliced.
    /// `None` only if S3 says that this object does not exist: a 404 for the
    /// bucket is an error, the objects may be fine.
    pub fn get_range(&self, key: &str, start: u64, end: u64) -> std::io::Result<Option<Vec<u8>>> {
        if end <= start {
            return Ok(Some(Vec::new()));
        }
        let r = self.request("GET", key, b"", &[("range", format!("bytes={start}-{}", end - 1))])?;
        let want = (end - start) as usize;
        match r.status {
            206 if r.body.len() == want => Ok(Some(r.body)),
            200 if r.body.len() as u64 >= end => Ok(Some(r.body[start as usize..end as usize].to_vec())),
            404 if no_such_key(&r) => Ok(None),
            s => Err(std::io::Error::other(format!(
                "GET {key} bytes {start}-{}: HTTP {s}, {} bytes",
                end - 1,
                r.body.len()
            ))),
        }
    }

    pub fn get(&self, key: &str) -> std::io::Result<Option<Vec<u8>>> {
        let r = self.request("GET", key, b"", &[])?;
        match r.status {
            200 => Ok(Some(r.body)),
            404 if no_such_key(&r) => Ok(None),
            s => Err(std::io::Error::other(format!("GET {key}: HTTP {s}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_are_utc_civil() {
        // 2026-11-27T04:05:06Z
        let t = UNIX_EPOCH + Duration::from_secs(1_795_752_306);
        assert_eq!(
            amz_dates(t),
            ("20261127".to_string(), "20261127T040506Z".to_string())
        );
        assert_eq!(amz_dates(UNIX_EPOCH).1, "19700101T000000Z");
    }

    #[test]
    fn sigv4_reference_signing_key() {
        // AWS documentation example (GET with empty payload) signing-key chain.
        let k = hmac(b"AWS4wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", b"20150830");
        let k = hmac(&k, b"us-east-1");
        let k = hmac(&k, b"iam");
        let k = hmac(&k, b"aws4_request");
        assert_eq!(
            hex(&k),
            "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"
        );
    }

    fn openssl(dir: &std::path::Path, args: &[&str]) -> bool {
        std::process::Command::new("openssl")
            .args(args)
            .current_dir(dir)
            .output()
            .is_ok_and(|o| o.status.success())
    }

    /// Test PKI: a CA and a `localhost` server certificate signed by it.
    fn pki(dir: &std::path::Path, ca_name: &str) -> bool {
        let ext = "basicConstraints=critical,CA:FALSE\nsubjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n";
        std::fs::write(dir.join("srv.ext"), ext).unwrap();
        openssl(dir, &["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-keyout", "ca.key", "-out", ca_name,
            "-subj", "/CN=Test CA", "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign"])
            && openssl(dir, &["req", "-newkey", "rsa:2048", "-nodes", "-keyout", "srv.key", "-out", "srv.csr", "-subj", "/CN=localhost"])
            && openssl(dir, &["x509", "-req", "-in", "srv.csr", "-CA", ca_name, "-CAkey", "ca.key", "-CAcreateserial",
                "-days", "1", "-out", "srv.pem", "-extfile", "srv.ext"])
    }

    /// Minimal TLS "S3": PUT -> 200, HEAD -> 200 (len 5), GET -> "hello".
    fn fake_s3(dir: &std::path::Path) -> u16 {
        let cfg = crate::tls::server_config(&dir.join("srv.pem"), &dir.join("srv.key"), None, &[]).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for tcp in listener.incoming().flatten() {
                let Ok(conn) = tokio_rustls::rustls::ServerConnection::new(cfg.clone()) else { continue };
                let mut tls = tokio_rustls::rustls::StreamOwned::new(conn, tcp);
                let mut r = BufReader::new(&mut tls);
                let mut line = String::new();
                if r.read_line(&mut line).is_err() {
                    continue;
                }
                let method = line.split_whitespace().next().unwrap_or("").to_string();
                let mut len = 0usize;
                loop {
                    let mut h = String::new();
                    if r.read_line(&mut h).is_err() || h.trim().is_empty() {
                        break;
                    }
                    if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                        len = v.trim().parse().unwrap_or(0);
                    }
                }
                let mut body = vec![0u8; len];
                let _ = r.read_exact(&mut body);
                let resp: &[u8] = match method.as_str() {
                    "GET" => b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nhello",
                    "HEAD" => b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nx-amz-meta-crc32: 7\r\nconnection: close\r\n\r\n",
                    _ => b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                };
                let _ = tls.write_all(resp);
                let _ = tls.flush();
                tls.conn.send_close_notify();
                let _ = tls.flush();
            }
        });
        port
    }

    #[test]
    fn https_endpoint_verified_against_the_given_ca() {
        let d = tempfile::tempdir().unwrap();
        if !pki(d.path(), "ca.pem") {
            return; // openssl unavailable
        }
        let port = fake_s3(d.path());
        let url = format!("https://localhost:{port}");
        let c = S3Client::new(
            S3Config::new_tls(&url, "b", "us-east-1", "k", "s", Some(&d.path().join("ca.pem"))).unwrap(),
        );
        c.put("x/seg.log", b"hello", &[]).unwrap();
        assert_eq!(c.get("x/seg.log").unwrap().unwrap(), b"hello");
        let (len, h) = c.head("x/seg.log").unwrap().unwrap();
        assert_eq!((len, h.get("x-amz-meta-crc32").map(String::as_str)), (5, Some("7")));
        // A server whose certificate does not chain to the configured CA is refused.
        let other = tempfile::tempdir().unwrap();
        assert!(pki(other.path(), "other.pem"));
        let bad = S3Client::new(
            S3Config::new_tls(&url, "b", "us-east-1", "k", "s", Some(&other.path().join("other.pem"))).unwrap(),
        );
        assert!(bad.get("x/seg.log").is_err());
        assert!(S3Config::new("ftp://x", "b", "r", "a", "s").is_err());
    }

    /// Plain-HTTP fake server: answers request `i` with `responses[i]` and
    /// records each one as `"METHOD /path"`.
    fn scripted_s3(responses: Vec<&'static str>) -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = seen.clone();
        std::thread::spawn(move || {
            for (tcp, resp) in listener.incoming().flatten().zip(responses) {
                let mut r = BufReader::new(&tcp);
                let mut line = String::new();
                let _ = r.read_line(&mut line);
                let mut parts = line.split_whitespace();
                log.lock().unwrap().push(format!("{} {}", parts.next().unwrap_or(""), parts.next().unwrap_or("")));
                let mut len = 0usize;
                loop {
                    let mut h = String::new();
                    if r.read_line(&mut h).is_err() || h.trim().is_empty() {
                        break;
                    }
                    if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                        len = v.trim().parse().unwrap_or(0);
                    }
                }
                let mut body = vec![0u8; len];
                let _ = r.read_exact(&mut body);
                let _ = (&tcp).write_all(resp.as_bytes());
            }
        });
        (url, seen)
    }

    fn client(url: &str) -> S3Client {
        S3Client::new(S3Config::new(url, "b", "auto", "k", "s").unwrap())
    }

    const OK_EMPTY: &str = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";

    #[test]
    fn ensure_bucket_does_not_create_an_existing_bucket() {
        let (url, seen) = scripted_s3(vec![OK_EMPTY]);
        client(&url).ensure_bucket().unwrap();
        assert_eq!(*seen.lock().unwrap(), ["HEAD /b"]);
    }

    #[test]
    fn ensure_bucket_creates_a_missing_bucket() {
        let (url, seen) = scripted_s3(vec![
            "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            OK_EMPTY,
        ]);
        client(&url).ensure_bucket().unwrap();
        assert_eq!(*seen.lock().unwrap(), ["HEAD /b", "PUT /b"]);
        // Created concurrently by someone else: still fine.
        let (url, _) = scripted_s3(vec![
            "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            "HTTP/1.1 409 Conflict\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        ]);
        client(&url).ensure_bucket().unwrap();
    }

    const NOT_FOUND: &str = "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";

    #[test]
    fn create_bucket_names_the_region_only_where_it_is_needed() {
        let body = |region: &str| {
            S3Client::new(S3Config::new("http://h", "b", region, "k", "s").unwrap()).create_bucket_body()
        };
        for r in ["", "us-east-1", "auto"] {
            assert_eq!(body(r), "");
        }
        assert!(body("us-east-2").contains("<LocationConstraint>us-east-2</LocationConstraint>"));
    }

    #[test]
    fn an_upload_creates_the_missing_bucket() {
        let (url, seen) = scripted_s3(vec![NOT_FOUND, NOT_FOUND, OK_EMPTY, OK_EMPTY]);
        client(&url).put("x/seg.log", b"hello", &[]).unwrap();
        assert_eq!(*seen.lock().unwrap(), ["PUT /b/x/seg.log", "HEAD /b", "PUT /b", "PUT /b/x/seg.log"]);
    }

    #[test]
    fn only_a_missing_key_counts_as_a_missing_object() {
        let (url, _) = scripted_s3(vec![
            "HTTP/1.1 404 Not Found\r\nconnection: close\r\n\r\n<Error><Code>NoSuchKey</Code></Error>",
            "HTTP/1.1 404 Not Found\r\nconnection: close\r\n\r\n<Error><Code>NoSuchBucket</Code></Error>",
            "HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        ]);
        let c = client(&url);
        assert!(c.get_range("k", 0, 1).unwrap().is_none());
        assert!(c.get_range("k", 0, 1).is_err(), "the bucket is gone, not the object");
        assert!(!c.holds("k", 1, 1).unwrap(), "403: missing, for a key that cannot list");
    }

    #[test]
    fn a_silent_server_times_out_once_and_then_pauses() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let c = client(&format!("http://127.0.0.1:{}", l.local_addr().unwrap().port()));
        let t = Instant::now();
        assert!(c.head("k").is_err());
        assert!(t.elapsed() < READ_TIMEOUT + Duration::from_secs(3), "{:?}", t.elapsed());
        let t = Instant::now();
        assert!(c.head("k").is_err());
        assert!(t.elapsed() < Duration::from_secs(1), "{:?}", t.elapsed());
    }

    #[test]
    fn ensure_bucket_without_bucket_rights_does_not_try_to_create() {
        let (url, seen) = scripted_s3(vec!["HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"]);
        let e = client(&url).ensure_bucket().unwrap_err();
        assert!(e.to_string().contains("HTTP 403"), "{e}");
        assert_eq!(*seen.lock().unwrap(), ["HEAD /b"]);
    }

    #[test]
    fn chunked_bodies_are_decoded() {
        let (url, _) = scripted_s3(vec![
            "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n3\r\nhel\r\n2;ext=1\r\nlo\r\n0\r\nx-trailer: t\r\n\r\n",
            "HTTP/1.1 206 Partial Content\r\nTransfer-Encoding: chunked\r\nconnection: close\r\n\r\n3\r\nell\r\n0\r\n\r\n",
        ]);
        let c = client(&url);
        assert_eq!(c.get("x/seg.log").unwrap().unwrap(), b"hello");
        assert_eq!(c.get_range("x/seg.log", 1, 4).unwrap().unwrap(), b"ell");
    }

    #[test]
    fn google_metadata_headers_are_also_exposed_as_s3_ones() {
        let (url, _) = scripted_s3(vec![
            "HTTP/1.1 200 OK\r\ncontent-length: 5\r\nx-goog-meta-crc32: 9\r\nconnection: close\r\n\r\n",
        ]);
        let (len, h) = client(&url).head("x/seg.log").unwrap().unwrap();
        assert_eq!((len, h.get("x-amz-meta-crc32").map(String::as_str)), (5, Some("9")));
        assert_eq!(h.get("x-goog-meta-crc32").map(String::as_str), Some("9"));
    }

    #[test]
    fn response_parsing_edge_cases() {
        let parse = |raw: &[u8], head| read_response(std::io::Cursor::new(raw.to_vec()), head);
        // An S3 header wins over the Google one when both come back.
        let r = parse(b"HTTP/1.1 200 OK\r\nx-amz-meta-crc32: 1\r\nx-goog-meta-crc32: 2\r\ncontent-length: 0\r\n\r\n", true).unwrap();
        assert_eq!(r.headers["x-amz-meta-crc32"], "1");
        // HEAD and 204 have no body, whatever the headers say.
        assert!(parse(b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\n", true).unwrap().body.is_empty());
        assert!(parse(b"HTTP/1.1 204 No Content\r\ntransfer-encoding: chunked\r\n\r\n", false).unwrap().body.is_empty());
        // Without a length, the body runs to the end of the connection.
        assert_eq!(parse(b"HTTP/1.1 500 Internal\r\n\r\noops", false).unwrap().body, b"oops");
        // Truncated or malformed messages are errors, never silently short bodies.
        assert!(parse(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhel", false).is_err());
        assert!(parse(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello", false).is_err());
        assert!(parse(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\nzz\r\n", false).is_err());
        assert!(parse(b"HTTP/1.1 200 OK\r\ncontent-length: 9\r\n\r\nhello", false).is_err());
        assert!(parse(b"HTTP/1.1 200 OK\r\ncontent-", false).is_err());
        assert!(parse(b"garbage\r\n\r\n", false).is_err());
    }

    #[test]
    fn s3_roundtrip_against_minio() {
        let Ok(ep) = std::env::var("GUARAMQ_TEST_S3") else {
            return;
        };
        let c = S3Client::new(
            S3Config::new(&ep, "guaramq-unit", "us-east-1", "guaramq", "guaramq123").unwrap(),
        );
        c.ensure_bucket().unwrap();
        c.put("a/b c.log", b"hello", &[("x-amz-meta-crc32", "123".into())])
            .unwrap();
        let (len, h) = c.head("a/b c.log").unwrap().unwrap();
        assert_eq!(len, 5);
        assert_eq!(h.get("x-amz-meta-crc32").map(|s| s.as_str()), Some("123"));
        assert_eq!(c.get("a/b c.log").unwrap().unwrap(), b"hello");
        assert_eq!(c.get_range("a/b c.log", 1, 4).unwrap().unwrap(), b"ell");
        assert_eq!(c.get_range("a/b c.log", 4, 5).unwrap().unwrap(), b"o");
        assert!(c.get_range("missing", 0, 1).unwrap().is_none());
        assert!(c.head("missing").unwrap().is_none());
    }
}
