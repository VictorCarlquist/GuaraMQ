//! Creation of redb files that survives a crash at any point.
//!
//! redb writes its signature last, once the rest of the header is on disk: a
//! file without it was never finished, and holds nothing. But redb refuses
//! such a file instead of starting over, and whatever needs it could not be
//! opened again (#148).

use redb::{Database, DatabaseError};
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::path::Path;

/// Bytes of the signature at the start of the file.
const SIGNATURE: usize = 9;
/// The header is in the first page; data comes after it.
const FIRST_PAGE: usize = 4096;

/// Opens the database at `path`, creating it if it does not exist or if a
/// crash interrupted its creation.
pub fn open_or_create(path: &Path, cache_bytes: usize) -> Result<Database, DatabaseError> {
    let create = || Database::builder().set_cache_size(cache_bytes).create(path);
    match create() {
        // (If another process has the file, redb says so before looking at it.)
        Err(DatabaseError::Storage(e)) if never_finished(path).unwrap_or(false) => {
            tracing::warn!(path = %path.display(), error = %e, "the creation of this file was interrupted: creating it again (nothing was stored in it)");
            OpenOptions::new().write(true).open(path)?.set_len(0)?;
            create()
        }
        r => r,
    }
}

/// No signature, and nothing after the first page. A database that was in
/// use and lost its signature has data there, and is left as it is.
fn never_finished(path: &Path) -> std::io::Result<bool> {
    let mut file = File::open(path)?;
    let mut buf = vec![0u8; 1 << 16];
    let mut pos = 0;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            return Ok(true);
        }
        if buf[..n].iter().enumerate().any(|(i, b)| *b != 0 && !(SIGNATURE..FIRST_PAGE).contains(&(pos + i))) {
            return Ok(false);
        }
        pos += n;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use redb::{ReadableDatabase, ReadableTable, TableDefinition};

    const T: TableDefinition<u64, u64> = TableDefinition::new("t");

    fn put(db: &Database, k: u64) {
        let tx = db.begin_write().unwrap();
        tx.open_table(T).unwrap().insert(k, k).unwrap();
        tx.commit().unwrap();
    }

    #[test]
    fn an_interrupted_creation_starts_over() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("a.redb");
        drop(Database::create(&path).unwrap());
        let mut header = std::fs::read(&path).unwrap()[..FIRST_PAGE].to_vec();
        header[..SIGNATURE].fill(0);
        // Killed before the header, and between it and the signature.
        for first_page in [vec![], vec![0; FIRST_PAGE], header] {
            let mut file = first_page.clone();
            if !file.is_empty() {
                file.resize(73728, 0);
                std::fs::write(&path, &file).unwrap();
                assert!(Database::create(&path).is_err(), "redb handles it by now");
            }
            std::fs::write(&path, &file).unwrap();
            put(&open_or_create(&path, 1 << 20).unwrap(), 1);
            let db = open_or_create(&path, 1 << 20).unwrap();
            assert!(db.begin_read().unwrap().open_table(T).unwrap().get(1).unwrap().is_some());
        }
    }

    #[test]
    fn a_damaged_database_is_not_replaced() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("a.redb");
        put(&open_or_create(&path, 1 << 20).unwrap(), 1);
        let mut file = std::fs::read(&path).unwrap();
        file[..SIGNATURE].fill(0);
        std::fs::write(&path, &file).unwrap();
        assert!(open_or_create(&path, 1 << 20).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), file);
        std::fs::write(&path, b"something else").unwrap();
        assert!(open_or_create(&path, 1 << 20).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"something else");
    }

    #[test]
    fn a_database_in_use_is_not_touched() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("a.redb");
        let db = open_or_create(&path, 1 << 20).unwrap();
        assert!(matches!(open_or_create(&path, 1 << 20), Err(DatabaseError::DatabaseAlreadyOpen)));
        put(&db, 1);
    }
}
