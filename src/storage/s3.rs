//! Minimal synchronous S3 client (AWS Signature V4, path-style addressing)
//! for segment tiering. It speaks HTTP/1.1 directly so it can run inside the
//! blocking segment manager, over plain TCP (`http://`, e.g. MinIO in the
//! same network) or TLS (`https://`, AWS S3 and others; servers verified
//! against `--s3-ca-file` or the system CA bundle).

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Clone, Debug)]
pub struct S3Config {
    /// `host:port` of the S3-compatible endpoint.
    pub endpoint: String,
    /// TLS client configuration for `https://` endpoints.
    pub tls: Option<std::sync::Arc<tokio_rustls::rustls::ClientConfig>>,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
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

        let tcp = TcpStream::connect(&self.cfg.endpoint)?;
        tcp.set_read_timeout(Some(Duration::from_secs(60)))?;
        tcp.set_write_timeout(Some(Duration::from_secs(60)))?;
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
        let mut r = BufReader::new(s);
        let mut line = String::new();
        r.read_line(&mut line)?;
        let status: u16 = line
            .split_whitespace()
            .nth(1)
            .and_then(|c| c.parse().ok())
            .ok_or_else(|| std::io::Error::other(format!("bad S3 response: {line}")))?;
        let mut resp_headers = BTreeMap::new();
        loop {
            line.clear();
            r.read_line(&mut line)?;
            let l = line.trim_end();
            if l.is_empty() {
                break;
            }
            if let Some((k, v)) = l.split_once(':') {
                resp_headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
            }
        }
        let mut body = Vec::new();
        if method != "HEAD" {
            match resp_headers
                .get("content-length")
                .and_then(|v| v.parse::<usize>().ok())
            {
                Some(n) => {
                    body.resize(n, 0);
                    r.read_exact(&mut body)?;
                }
                None => {
                    r.read_to_end(&mut body)?;
                }
            }
        }
        Ok(Response {
            status,
            headers: resp_headers,
            body,
        })
    }

    pub fn ensure_bucket(&self) -> std::io::Result<()> {
        let r = self.request("PUT", "", b"", &[])?;
        match r.status {
            200 | 409 => Ok(()),
            s => Err(std::io::Error::other(format!(
                "create bucket: HTTP {s} {}",
                String::from_utf8_lossy(&r.body)
            ))),
        }
    }

    pub fn put(&self, key: &str, body: &[u8], meta: &[(&str, String)]) -> std::io::Result<()> {
        let extra: Vec<(&str, String)> = meta.to_vec();
        let r = self.request("PUT", key, body, &extra)?;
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
    pub fn get_range(&self, key: &str, start: u64, end: u64) -> std::io::Result<Option<Vec<u8>>> {
        if end <= start {
            return Ok(Some(Vec::new()));
        }
        let r = self.request("GET", key, b"", &[("range", format!("bytes={start}-{}", end - 1))])?;
        let want = (end - start) as usize;
        match r.status {
            206 if r.body.len() == want => Ok(Some(r.body)),
            200 if r.body.len() as u64 >= end => Ok(Some(r.body[start as usize..end as usize].to_vec())),
            404 => Ok(None),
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
            404 => Ok(None),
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
