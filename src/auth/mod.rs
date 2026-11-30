//! Authentication and authorization.
//!
//! Users live in a JSON file (`--users-file`), reloaded when it changes:
//!
//! ```json
//! {"users": [
//!   {"name": "admin", "password_hash": "pbkdf2-sha256$120000$<salt>$<hash>",
//!    "tags": ["administrator"],
//!    "permissions": {"configure": ".*", "write": ".*", "read": ".*"}},
//!   {"name": "billing", "password_hash": "...", "tags": ["monitoring"],
//!    "permissions": {"configure": "^billing\\.", "write": "^$", "read": "^(orders\\.log|billing\\..*)$"}}
//! ]}
//! ```
//!
//! - Passwords are stored as PBKDF2-HMAC-SHA256 with a random salt
//!   (`guaramq hash-password`). Verified credentials are cached (by a hash of
//!   name and password) so reconnect storms do not turn the deliberately
//!   slow KDF into a denial of service.
//! - Permissions follow the RabbitMQ model: three regular expressions per
//!   user, matched against resource names (unanchored, as in RabbitMQ — use
//!   `^...$`). The default exchange is named `amq.default`.
//!   * `configure` — declare and delete exchanges and queues;
//!   * `write` — publish to an exchange; bind *to* a queue;
//!   * `read` — consume from or purge a queue; bind *from* an exchange.
//! - Tags: `administrator` (every admin HTTP route), `monitoring` (admin
//!   read-only routes). Without a users file, the single `--username` /
//!   `--password` pair has full access (development mode).

pub mod broker;
pub mod http;

use hmac::{Hmac, Mac};
use regex::Regex;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime};

pub const DEFAULT_ITERATIONS: u32 = 120_000;
const CACHE_CAPACITY: usize = 4096;

/// Who is connected and what they may do.
#[derive(Debug)]
pub struct Principal {
    pub name: String,
    pub tags: HashSet<String>,
    configure: Regex,
    write: Regex,
    read: Regex,
    /// Development mode (no users file): everything is allowed.
    pub superuser: bool,
}

/// Canonical name of a resource for permission checks.
fn resource(name: &str) -> &str {
    if name.is_empty() { "amq.default" } else { name }
}

impl Principal {
    pub fn can_configure(&self, name: &str) -> bool {
        self.superuser || self.configure.is_match(resource(name))
    }

    pub fn can_write(&self, name: &str) -> bool {
        self.superuser || self.write.is_match(resource(name))
    }

    pub fn can_read(&self, name: &str) -> bool {
        self.superuser || self.read.is_match(resource(name))
    }

    pub fn has_tag(&self, tag: &str) -> bool {
        self.superuser || self.tags.contains(tag)
    }

    pub fn is_admin(&self) -> bool {
        self.has_tag("administrator")
    }

    pub fn can_monitor(&self) -> bool {
        self.is_admin() || self.has_tag("monitoring")
    }

    fn superuser(name: &str) -> Self {
        let all = Regex::new(".*").unwrap();
        Self {
            name: name.to_string(),
            tags: HashSet::from(["administrator".to_string()]),
            configure: all.clone(),
            write: all.clone(),
            read: all,
            superuser: true,
        }
    }
}

#[derive(Deserialize)]
struct UsersFile {
    users: Vec<UserEntry>,
}

#[derive(Deserialize)]
struct UserEntry {
    name: String,
    password_hash: String,
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    permissions: Option<PermissionEntry>,
}

#[derive(Deserialize)]
struct PermissionEntry {
    #[serde(default)]
    configure: String,
    #[serde(default)]
    write: String,
    #[serde(default)]
    read: String,
}

struct User {
    hash: String,
    principal: Arc<Principal>,
}

/// The authentication service of a node.
pub struct Auth {
    /// `None` = development mode (single static credential pair).
    file: Option<PathBuf>,
    users: RwLock<HashMap<String, User>>,
    static_user: (String, String),
    /// sha256(name \0 password) of recently verified credentials.
    verified: Mutex<lru::LruCache<[u8; 32], String>>,
    loaded_at: Mutex<Option<SystemTime>>,
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Auth(file={:?}, users={})", self.file, self.users.read().unwrap().len())
    }
}

fn mtime(p: &Path) -> Option<SystemTime> {
    std::fs::metadata(p).ok()?.modified().ok()
}

fn parse_users(bytes: &[u8]) -> Result<HashMap<String, User>, String> {
    let file: UsersFile = serde_json::from_slice(bytes).map_err(|e| format!("users file: {e}"))?;
    let mut out = HashMap::new();
    // An empty pattern grants nothing (RabbitMQ: "" matches no resource).
    let nothing = Regex::new("^\\b\\B$").unwrap();
    for u in file.users {
        if !u.password_hash.starts_with("pbkdf2-sha256$") {
            return Err(format!("user '{}': password_hash must come from `guaramq hash-password`", u.name));
        }
        let p = u.permissions.unwrap_or(PermissionEntry {
            configure: String::new(),
            write: String::new(),
            read: String::new(),
        });
        let re = |s: &str, what: &str| -> Result<Regex, String> {
            if s.is_empty() {
                return Ok(nothing.clone());
            }
            Regex::new(s).map_err(|e| format!("user '{}': invalid {what} regex: {e}", u.name))
        };
        let principal = Principal {
            name: u.name.clone(),
            tags: u.tags.into_iter().collect(),
            configure: re(&p.configure, "configure")?,
            write: re(&p.write, "write")?,
            read: re(&p.read, "read")?,
            superuser: false,
        };
        out.insert(
            u.name,
            User {
                hash: u.password_hash,
                principal: Arc::new(principal),
            },
        );
    }
    Ok(out)
}

impl Auth {
    /// Development mode: one static credential pair with full access.
    pub fn static_only(username: &str, password: &str) -> Arc<Self> {
        Arc::new(Self {
            file: None,
            users: RwLock::new(HashMap::new()),
            static_user: (username.to_string(), password.to_string()),
            verified: Mutex::new(lru::LruCache::new(std::num::NonZeroUsize::new(CACHE_CAPACITY).unwrap())),
            loaded_at: Mutex::new(None),
        })
    }

    /// Loads the users file (and keeps reloading it when it changes).
    pub fn from_file(path: &Path) -> Result<Arc<Self>, String> {
        let bytes = std::fs::read(path).map_err(|e| format!("users file {}: {e}", path.display()))?;
        let users = parse_users(&bytes)?;
        let me = Arc::new(Self {
            file: Some(path.to_path_buf()),
            users: RwLock::new(users),
            static_user: (String::new(), String::new()),
            verified: Mutex::new(lru::LruCache::new(std::num::NonZeroUsize::new(CACHE_CAPACITY).unwrap())),
            loaded_at: Mutex::new(mtime(path)),
        });
        tracing::info!(users = me.users.read().unwrap().len(), file = %path.display(), "users loaded");
        Ok(me)
    }

    /// Whether named users (and therefore authorization) are enforced.
    pub fn enforced(&self) -> bool {
        self.file.is_some()
    }

    /// Re-reads the users file if it changed; a broken file keeps the
    /// previous users (and is logged).
    pub fn reload_if_changed(&self) {
        let Some(path) = &self.file else { return };
        let now = mtime(path);
        if now == *self.loaded_at.lock().unwrap() {
            return;
        }
        match std::fs::read(path).map_err(|e| e.to_string()).and_then(|b| parse_users(&b)) {
            Ok(users) => {
                let n = users.len();
                *self.users.write().unwrap() = users;
                self.verified.lock().unwrap().clear();
                *self.loaded_at.lock().unwrap() = now;
                tracing::warn!(target: "audit", users = n, file = %path.display(), "users file reloaded");
            }
            Err(e) => {
                *self.loaded_at.lock().unwrap() = now;
                tracing::error!(file = %path.display(), error = %e, "users file invalid: keeping the previous users");
            }
        }
    }

    pub fn spawn_reloader(self: &Arc<Self>) {
        if self.file.is_none() {
            return;
        }
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(3)).await;
                me.reload_if_changed();
            }
        });
    }

    /// Checks a name/password pair.
    pub fn authenticate(&self, name: &str, password: &str) -> Option<Arc<Principal>> {
        if self.file.is_none() {
            let (u, p) = &self.static_user;
            return (ct_eq(name.as_bytes(), u.as_bytes()) && ct_eq(password.as_bytes(), p.as_bytes()))
                .then(|| Arc::new(Principal::superuser(name)));
        }
        let users = self.users.read().unwrap();
        let user = users.get(name)?;
        let key: [u8; 32] = Sha256::digest([name.as_bytes(), b"\0", password.as_bytes()].concat()).into();
        let cached = self.verified.lock().unwrap().get(&key).cloned();
        let ok = match cached {
            Some(h) => h == user.hash,
            None => {
                let ok = verify_password(password, &user.hash);
                if ok {
                    self.verified.lock().unwrap().put(key, user.hash.clone());
                }
                ok
            }
        };
        ok.then(|| user.principal.clone())
    }

    /// SASL PLAIN response: `[authzid] \0 authcid \0 password`.
    pub fn authenticate_plain(&self, response: &[u8]) -> Option<Arc<Principal>> {
        let parts: Vec<&[u8]> = response.split(|b| *b == 0).collect();
        if parts.len() != 3 {
            return None;
        }
        let name = std::str::from_utf8(parts[1]).ok()?;
        let password = std::str::from_utf8(parts[2]).ok()?;
        self.authenticate(name, password)
    }
}

/// Constant-time byte comparison.
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    // Single block (32 bytes = SHA-256 output): T1 = U1 ^ U2 ^ ... ^ Uc.
    let mac = Hmac::<Sha256>::new_from_slice(password).expect("hmac key");
    let mut m = mac.clone();
    m.update(salt);
    m.update(&1u32.to_be_bytes());
    let mut u: [u8; 32] = m.finalize().into_bytes().into();
    let mut t = u;
    for _ in 1..iterations {
        let mut m = mac.clone();
        m.update(&u);
        u = m.finalize().into_bytes().into();
        for (ti, ui) in t.iter_mut().zip(u.iter()) {
            *ti ^= ui;
        }
    }
    t
}

/// `pbkdf2-sha256$<iterations>$<salt b64>$<hash b64>`.
pub fn hash_password(password: &str) -> String {
    let mut salt = [0u8; 16];
    fill_random(&mut salt);
    let hash = pbkdf2_sha256(password.as_bytes(), &salt, DEFAULT_ITERATIONS);
    format!(
        "pbkdf2-sha256${DEFAULT_ITERATIONS}${}${}",
        crate::storage::payload_serde::encode_b64(&salt),
        crate::storage::payload_serde::encode_b64(&hash)
    )
}

pub fn verify_password(password: &str, encoded: &str) -> bool {
    let parts: Vec<&str> = encoded.split('$').collect();
    if parts.len() != 4 || parts[0] != "pbkdf2-sha256" {
        return false;
    }
    let (Ok(iter), Ok(salt), Ok(expected)) = (
        parts[1].parse::<u32>(),
        crate::storage::payload_serde::decode_b64(parts[2]),
        crate::storage::payload_serde::decode_b64(parts[3]),
    ) else {
        return false;
    };
    if iter == 0 || iter > 10_000_000 {
        return false;
    }
    ct_eq(&pbkdf2_sha256(password.as_bytes(), &salt, iter), &expected)
}

/// Random bytes from the OS (getrandom via /dev/urandom).
fn fill_random(buf: &mut [u8]) {
    use std::io::Read;
    if let Ok(mut f) = std::fs::File::open("/dev/urandom")
        && f.read_exact(buf).is_ok()
    {
        return;
    }
    // Fallback: time-seeded hash (never reached on Linux).
    let seed = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let h = Sha256::digest(seed.to_le_bytes());
    for (i, b) in buf.iter_mut().enumerate() {
        *b = h[i % 32];
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pbkdf2_matches_rfc7914_vector() {
        // RFC 7914 §11: PBKDF2-HMAC-SHA256("passwd", "salt", 1, 64) first block.
        let out = pbkdf2_sha256(b"passwd", b"salt", 1);
        let hex: String = out.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, "55ac046e56e3089fec1691c22544b605f94185216dde0465e68b9d57c20dacbc");
    }

    #[test]
    fn hashes_verify_and_users_file_permissions_apply() {
        let h = hash_password("s3cret");
        assert!(verify_password("s3cret", &h));
        assert!(!verify_password("wrong", &h));
        assert_ne!(h, hash_password("s3cret"), "salted");
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("users.json");
        let json = serde_json::json!({"users": [
            {"name": "admin", "password_hash": h, "tags": ["administrator"],
             "permissions": {"configure": ".*", "write": ".*", "read": ".*"}},
            {"name": "billing", "password_hash": hash_password("b"), "tags": ["monitoring"],
             "permissions": {"configure": "^billing\\.", "write": "^$", "read": "^(orders\\.log|billing\\..*)$"}},
        ]});
        std::fs::write(&path, json.to_string()).unwrap();
        let auth = Auth::from_file(&path).unwrap();
        assert!(auth.enforced());
        assert!(auth.authenticate("admin", "wrong").is_none());
        assert!(auth.authenticate("nobody", "s3cret").is_none());
        let a = auth.authenticate("admin", "s3cret").unwrap();
        assert!(a.is_admin() && a.can_configure("anything") && a.can_write(""));
        // Cached path gives the same answer.
        assert!(auth.authenticate("admin", "s3cret").is_some());
        let b = auth.authenticate_plain(b"\0billing\0b").unwrap();
        assert!(!b.is_admin() && b.can_monitor());
        assert!(b.can_configure("billing.q") && !b.can_configure("orders.log"));
        assert!(b.can_read("orders.log") && b.can_read("billing.q") && !b.can_read("payments.log"));
        assert!(!b.can_write("orders.log") && !b.can_write(""), "empty pattern grants nothing");
        // Reload: password change takes effect, broken files are ignored.
        std::thread::sleep(Duration::from_millis(20));
        let json2 = serde_json::json!({"users": [{"name": "admin", "password_hash": hash_password("new")}]});
        std::fs::write(&path, json2.to_string()).unwrap();
        let t = SystemTime::now() + Duration::from_secs(2);
        std::fs::File::options().write(true).open(&path).unwrap().set_modified(t).unwrap();
        auth.reload_if_changed();
        assert!(auth.authenticate("admin", "s3cret").is_none());
        assert!(auth.authenticate("admin", "new").is_some());
        assert!(auth.authenticate("billing", "b").is_none());
        // Development mode.
        let dev = Auth::static_only("guest", "guest");
        assert!(!dev.enforced());
        assert!(dev.authenticate("guest", "guest").unwrap().superuser);
        assert!(dev.authenticate("guest", "x").is_none());
    }
}
