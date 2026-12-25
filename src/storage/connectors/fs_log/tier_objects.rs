//! Names, markers and deletion of the S3 objects of tiered segments.
//!
//! **Names.** The objects of a log live under `{exchange}/{log id}/`. The id
//! is random and kept in `tier_id` in the exchange's directory, so no other
//! log ever writes to those keys: not another broker sharing the bucket, not
//! another Raft replica (its segments may be cut at other offsets), not the
//! same exchange deleted and declared again. Up to 0.3.1 objects were
//! `{exchange}/{base}.*`; segments tiered by those versions stay there.
//!
//! **Markers.** `{base}.s3` says that the local `.log` may be deleted. It
//! holds `<crc32> <length> <key prefix>` (the prefix is missing in markers
//! of older versions) and is written atomically: a full disk or a crash
//! never leaves a marker that cannot be read.
//!
//! **Deletion.** Keys to delete are first written to a file in `.s3-deletes/`,
//! next to the exchanges, and removed from there once S3 has deleted them.

use super::segment_manager::Tiering;
use crate::storage::s3::S3Client;
use crate::storage::traits::StorageError;
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, TryLockError};

/// Directory of the pending deletes. `fs_name` never yields a leading dot,
/// so it cannot be an exchange.
const DELETES_DIR: &str = ".s3-deletes";
/// Segments per file: what is repeated if S3 fails half way.
const DELETES_PER_FILE: usize = 16;

pub fn unavailable(e: std::io::Error) -> StorageError {
    StorageError::Unavailable(e.to_string())
}

pub fn key(prefix: &str, base: u64, ext: &str) -> String {
    format!("{prefix}/{base:020}.{ext}")
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Marker {
    pub crc: u32,
    pub len: Option<u64>,
    /// `None`: tiered by 0.3.1 or earlier, directly under the exchange.
    pub prefix: Option<String>,
}

impl Marker {
    fn parse(s: &str) -> Option<Self> {
        let mut it = s.split_whitespace();
        Some(Self {
            crc: it.next()?.parse().ok()?,
            len: match it.next() {
                Some(v) => Some(v.parse().ok()?),
                None => None,
            },
            prefix: it.next().map(str::to_string),
        })
    }

    pub fn prefix<'a>(&'a self, t: &'a Tiering) -> &'a str {
        self.prefix.as_deref().unwrap_or(&t.prefix)
    }
}

pub fn marker_path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.s3"))
}

/// The marker of a segment; `None` if there is none or it is not valid.
pub fn read_marker(dir: &Path, base: u64) -> Option<Marker> {
    Marker::parse(&fs::read_to_string(marker_path(dir, base)).ok()?)
}

/// Writes a small file so that it is either complete or absent.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("file");
    let tmp = path.with_file_name(format!("{name}.tmp{}", NEXT.fetch_add(1, Ordering::Relaxed)));
    let write = || {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        drop(f);
        fs::rename(&tmp, path)
    };
    write().inspect_err(|_| {
        let _ = fs::remove_file(&tmp);
    })?;
    match path.parent() {
        Some(d) => File::open(d)?.sync_all(),
        None => Ok(()),
    }
}

pub fn write_marker(dir: &Path, base: u64, m: &Marker) -> std::io::Result<()> {
    let mut s = m.crc.to_string();
    if let Some(len) = m.len {
        s.push_str(&format!(" {len}"));
        if let Some(p) = &m.prefix {
            s.push_str(&format!(" {p}"));
        }
    }
    write_atomic(&marker_path(dir, base), s.as_bytes())
}

fn random_id() -> std::io::Result<String> {
    use std::io::Read;
    let mut b = [0u8; 16];
    File::open("/dev/urandom")?.read_exact(&mut b)?;
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}

/// Key prefix of a log's own objects, if it ever started an upload.
/// `exchange` is its on-disk name.
fn used_prefix(root: &Path, exchange: &str) -> Option<String> {
    let id = fs::read_to_string(root.join("tier_id")).ok()?;
    (id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())).then(|| format!("{exchange}/{id}"))
}

/// Key prefix of a log's own objects. The id is created on first use.
pub fn own_prefix(root: &Path, t: &Tiering) -> std::io::Result<String> {
    if let Some(p) = used_prefix(root, &t.prefix) {
        return Ok(p);
    }
    let id = random_id()?;
    write_atomic(&root.join("tier_id"), id.as_bytes())?;
    Ok(format!("{}/{id}", t.prefix))
}

/// Whether `prefix` is still the one in use.
pub fn is_own_prefix(root: &Path, prefix: &str) -> bool {
    fs::read_to_string(root.join("tier_id")).is_ok_and(|id| prefix.ends_with(&format!("/{id}")))
}

/// Next uploads get new keys: the old ones may be waiting to be deleted.
pub fn renew_prefix(root: &Path) {
    let _ = fs::remove_file(root.join("tier_id"));
}

/// Rebuilds the marker of a segment from the metadata of its object: the
/// marker was lost, or left empty by a full disk (up to 0.3.1). `None` if S3
/// has no such object. An object under the old shared names is taken only if
/// it is this log's: its summary has to be the local one, `summary`.
pub fn recover_marker(
    dir: &Path,
    root: &Path,
    base: u64,
    t: &Tiering,
    summary: Option<&[u8]>,
) -> Result<Option<Marker>, StorageError> {
    let own = own_prefix(root, t)?;
    for prefix in [Some(own), None] {
        let p = prefix.as_deref().unwrap_or(&t.prefix);
        let Some((len, headers)) = t.client.head(&key(p, base, "log")).map_err(unavailable)? else {
            continue;
        };
        let Some(crc) = headers.get("x-amz-meta-crc32").and_then(|v| v.parse().ok()) else {
            continue;
        };
        if prefix.is_none() {
            let theirs = t.client.get(&key(p, base, "sum")).map_err(unavailable)?;
            if summary.is_none() || theirs.as_deref() != summary {
                continue;
            }
        }
        let m = Marker { crc, len: Some(len), prefix };
        write_marker(dir, base, &m)?;
        return Ok(Some(m));
    }
    // A HEAD does not tell a missing object from a missing bucket; a GET does.
    let log = key(&own_prefix(root, t)?, base, "log");
    t.client.get_range(&log, 0, 1).map_err(unavailable)?;
    Ok(None)
}

/// Objects of one segment to delete.
pub struct Doomed {
    pub prefix: String,
    pub base: u64,
    /// Under the old names another broker may have replaced the object: it
    /// is deleted only if it is still the one with this CRC32 and length.
    pub only_if: Option<(u32, u64)>,
}

impl Doomed {
    pub fn of(m: &Marker, base: u64, t: &Tiering) -> Self {
        Self {
            prefix: m.prefix(t).to_string(),
            base,
            only_if: m.prefix.is_none().then(|| (m.crc, m.len.unwrap_or(0))),
        }
    }

    /// What segment `base` may have in S3. Without a marker its upload may
    /// have been interrupted: whatever arrived is under the log's own prefix.
    pub fn of_segment(root: &Path, dir: &Path, base: u64, t: &Tiering) -> Option<Self> {
        match read_marker(dir, base) {
            Some(m) => Some(Self::of(&m, base, t)),
            None => Some(Self { prefix: used_prefix(root, &t.prefix)?, base, only_if: None }),
        }
    }

    fn line(&self) -> String {
        match self.only_if {
            Some((crc, len)) => format!("{} {} {crc} {len}\n", self.prefix, self.base),
            None => format!("{} {}\n", self.prefix, self.base),
        }
    }

    fn parse(l: &str) -> Option<Self> {
        let mut it = l.split_whitespace();
        let prefix = it.next()?.to_string();
        let base = it.next()?.parse().ok()?;
        let only_if = match (it.next(), it.next()) {
            (Some(c), Some(n)) => Some((c.parse().ok()?, n.parse().ok()?)),
            _ => None,
        };
        Some(Self { prefix, base, only_if })
    }

    /// The `.log` goes last: while it is there, `only_if` can be checked.
    fn delete(&self, c: &S3Client) -> std::io::Result<()> {
        if let Some((crc, len)) = self.only_if
            && !c.holds(&key(&self.prefix, self.base, "log"), len, crc)?
        {
            return Ok(());
        }
        for ext in ["idx", "sum", "log"] {
            c.delete(&key(&self.prefix, self.base, ext))?;
        }
        Ok(())
    }
}

/// Records objects to delete; [`run_deletes`] deletes them.
/// `store` is the directory that holds the exchanges.
pub fn schedule_deletes(store: &Path, doomed: &[Doomed]) -> std::io::Result<()> {
    if doomed.is_empty() {
        return Ok(());
    }
    let dir = store.join(DELETES_DIR);
    fs::create_dir_all(&dir)?;
    for chunk in doomed.chunks(DELETES_PER_FILE) {
        let lines: String = chunk.iter().map(Doomed::line).collect();
        write_atomic(&dir.join(random_id()?), lines.as_bytes())?;
    }
    Ok(())
}

/// Deletes every exchange of a replica that starts over (Raft resync), after
/// recording the objects that only this replica used.
pub fn wipe_store(store: &Path) -> std::io::Result<()> {
    let exchanges: Vec<PathBuf> = fs::read_dir(store)?
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_dir() && !p.ends_with(DELETES_DIR))
        .collect();
    for x in exchanges {
        let dir = x.join("segments");
        let own = x.file_name().and_then(|n| n.to_str()).and_then(|name| used_prefix(&x, name));
        let bases: BTreeSet<u64> = fs::read_dir(&dir)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| e.path().extension().is_some_and(|x| x == "s3" || x == "log"))
            .filter_map(|e| e.path().file_stem()?.to_str()?.parse().ok())
            .collect();
        let objects: Vec<Doomed> = bases
            .into_iter()
            .filter_map(|base| {
                let prefix = match read_marker(&dir, base) {
                    Some(m) => m.prefix?,
                    None => own.clone()?, // perhaps an interrupted upload
                };
                Some(Doomed { prefix, base, only_if: None })
            })
            .collect();
        schedule_deletes(store, &objects)?;
        fs::remove_dir_all(&x)?;
    }
    Ok(())
}

/// Deletes what was recorded, oldest state included: files left by a crash
/// or an outage are simply found again. Stops at the first S3 error.
pub fn run_deletes(store: &Path, client: &S3Client) -> std::io::Result<()> {
    static RUNNING: Mutex<()> = Mutex::new(());
    let _one = match RUNNING.try_lock() {
        Ok(g) => g,
        Err(TryLockError::Poisoned(p)) => p.into_inner(),
        Err(TryLockError::WouldBlock) => return Ok(()),
    };
    let Ok(rd) = fs::read_dir(store.join(DELETES_DIR)) else {
        return Ok(());
    };
    for e in rd.flatten() {
        let path = e.path();
        if path.extension().is_some() {
            let _ = fs::remove_file(&path); // unfinished write
            continue;
        }
        let Ok(lines) = fs::read_to_string(&path) else { continue };
        for d in lines.lines().filter_map(Doomed::parse) {
            d.delete(client)?;
        }
        fs::remove_file(&path)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markers_of_every_version_are_read_and_broken_ones_are_not() {
        let m = |s: &str| Marker::parse(s);
        assert_eq!(m("7"), Some(Marker { crc: 7, len: None, prefix: None }));
        assert_eq!(m("7 9"), Some(Marker { crc: 7, len: Some(9), prefix: None }));
        assert_eq!(m("7 9 x/ab"), Some(Marker { crc: 7, len: Some(9), prefix: Some("x/ab".into()) }));
        for bad in ["", " \n", "x", "7 x"] {
            assert_eq!(m(bad), None, "{bad:?}");
        }
        let d = tempfile::tempdir().unwrap();
        let v = m("7 9 x/ab").unwrap();
        write_marker(d.path(), 3, &v).unwrap();
        assert_eq!(read_marker(d.path(), 3), Some(v));
        assert_eq!(fs::read_dir(d.path()).unwrap().count(), 1, "no temporary file left");
    }

    #[test]
    fn a_wiped_replica_deletes_only_its_own_objects() {
        let d = tempfile::tempdir().unwrap();
        let segs = d.path().join("x").join("segments");
        fs::create_dir_all(&segs).unwrap();
        write_marker(&segs, 1, &Marker { crc: 7, len: Some(9), prefix: None }).unwrap();
        write_marker(&segs, 20, &Marker { crc: 7, len: Some(9), prefix: Some("x/ab".into()) }).unwrap();
        fs::write(segs.join(format!("{:020}.log", 40)), b"").unwrap(); // upload interrupted
        fs::write(d.path().join("x").join("tier_id"), "c".repeat(32)).unwrap();
        for _ in 0..2 {
            wipe_store(d.path()).unwrap(); // the second time keeps the record
        }
        assert!(!d.path().join("x").exists());
        let files: Vec<_> = fs::read_dir(d.path().join(DELETES_DIR)).unwrap().flatten().collect();
        assert_eq!(files.len(), 1);
        assert_eq!(fs::read_to_string(files[0].path()).unwrap(), format!("x/ab 20\nx/{} 40\n", "c".repeat(32)));
    }

    #[test]
    fn pending_deletes_survive_until_s3_answers() {
        let d = tempfile::tempdir().unwrap();
        let doomed = [
            Doomed { prefix: "x/ab".into(), base: 1, only_if: None },
            Doomed { prefix: "x".into(), base: 20, only_if: Some((7, 9)) },
        ];
        for x in &doomed {
            let y = Doomed::parse(&x.line()).unwrap();
            assert_eq!((&y.prefix, y.base, y.only_if), (&x.prefix, x.base, x.only_if));
        }
        schedule_deletes(d.path(), &doomed).unwrap();
        let down = S3Client::new(crate::storage::s3::S3Config::new("http://127.0.0.1:1", "b", "r", "k", "s").unwrap());
        assert!(run_deletes(d.path(), &down).is_err());
        assert_eq!(fs::read_dir(d.path().join(DELETES_DIR)).unwrap().count(), 1);
    }
}
