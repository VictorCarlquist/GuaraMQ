//! `queue_state.wal`: local implementation of `QueueStateStore`.
//!
//! Each `apply` call writes **one** record containing the batch of
//! transitions (*group commit* atomicity), followed by `fsync`:
//!
//! ```text
//! | len u32 | crc32 u32 | payload (postcard of Vec<QueueStateChange>) |
//! ```
//!
//! The state is periodically compacted into `snapshots/snapshot.bin`
//! (tmp + fsync + rename) and the WAL is truncated. Since every transition is
//! idempotent, replaying the WAL over a newer snapshot is safe.

use crate::storage::fs_name;
use crate::storage::traits::{
    QueueRecoveredState, QueueStateChange, QueueStateStore, StorageError,
};
use async_trait::async_trait;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const WAL_FILE: &str = "queue_state.wal";
const SNAPSHOT_FILE: &str = "snapshot.bin";
const MAX_RECORD: usize = 256 * 1024 * 1024;

struct QueueWal {
    dir: PathBuf,
    file: File,
    mirror: QueueRecoveredState,
    changes_since_snapshot: usize,
}

fn codec_err(e: impl std::fmt::Display) -> StorageError {
    StorageError::Codec(e.to_string())
}

impl QueueWal {
    fn open(dir: &Path) -> Result<Self, StorageError> {
        let wal_dir = dir.join("wal");
        let snap_dir = dir.join("snapshots");
        fs::create_dir_all(&wal_dir)?;
        fs::create_dir_all(&snap_dir)?;
        let mut state = match fs::read(snap_dir.join(SNAPSHOT_FILE)) {
            Ok(bytes) => postcard::from_bytes(&bytes).map_err(codec_err)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => QueueRecoveredState::default(),
            Err(e) => return Err(e.into()),
        };
        let wal_path = wal_dir.join(WAL_FILE);
        let mut buf = Vec::new();
        if let Ok(mut f) = File::open(&wal_path) {
            f.read_to_end(&mut buf)?;
        }
        let mut pos = 0usize;
        let mut applied = 0usize;
        while pos + 8 <= buf.len() {
            let len = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
            let crc = u32::from_le_bytes(buf[pos + 4..pos + 8].try_into().unwrap());
            if len > MAX_RECORD || pos + 8 + len > buf.len() {
                break;
            }
            let payload = &buf[pos + 8..pos + 8 + len];
            if crc32fast::hash(payload) != crc {
                break;
            }
            let Ok(changes) = postcard::from_bytes::<Vec<QueueStateChange>>(payload) else {
                break;
            };
            for c in &changes {
                state.apply(c);
            }
            applied += changes.len();
            pos += 8 + len;
        }
        // Snapshots written before #47 still hold every cursor.
        state.prune_below_checkpoints();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&wal_path)?;
        if pos < buf.len() {
            tracing::warn!(wal = %wal_path.display(), lost_bytes = buf.len() - pos, "truncando registro parcial do WAL da fila");
            file.set_len(pos as u64)?;
            file.sync_all()?;
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            file,
            mirror: state,
            changes_since_snapshot: applied,
        })
    }

    /// Appends a batch of transitions, with `fsync` when `sync` (otherwise
    /// [`FsQueueStateStore::sync_all`] makes it durable).
    fn append(
        &mut self,
        changes: &[QueueStateChange],
        snapshot_every: usize,
        sync: bool,
    ) -> Result<(), StorageError> {
        let payload = postcard::to_stdvec(changes).map_err(codec_err)?;
        let mut rec = Vec::with_capacity(payload.len() + 8);
        rec.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        rec.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
        rec.extend_from_slice(&payload);
        let before = self.file.metadata()?.len();
        if let Err(e) = self
            .file
            .write_all(&rec)
            .and_then(|_| if sync { self.file.sync_data() } else { Ok(()) })
        {
            let _ = self.file.set_len(before);
            return Err(e.into());
        }
        for c in changes {
            self.mirror.apply(c);
        }
        self.changes_since_snapshot += changes.len();
        if self.changes_since_snapshot >= snapshot_every {
            self.snapshot()?;
        }
        Ok(())
    }

    /// Periodic checkpoint to compact the WAL.
    fn snapshot(&mut self) -> Result<(), StorageError> {
        let snap_dir = self.dir.join("snapshots");
        let tmp = snap_dir.join("snapshot.tmp");
        let bytes = postcard::to_stdvec(&self.mirror).map_err(codec_err)?;
        {
            let mut f = File::create(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        fs::rename(&tmp, snap_dir.join(SNAPSHOT_FILE))?;
        File::open(&snap_dir)?.sync_all()?;
        self.file.set_len(0)?;
        self.file.sync_all()?;
        self.changes_since_snapshot = 0;
        Ok(())
    }
}

/// `QueueStateStore` over local files (`data/queues/{queue}/`).
pub struct FsQueueStateStore {
    root: PathBuf,
    snapshot_every: usize,
    /// `fsync` every batch (default; see `FsLogConfig::sync_appends`).
    sync_appends: bool,
    wals: Mutex<HashMap<String, Arc<Mutex<QueueWal>>>>,
}

impl FsQueueStateStore {
    pub fn new(root: impl Into<PathBuf>, snapshot_every: usize) -> Result<Self, StorageError> {
        let root = root.into();
        fs::create_dir_all(&root)?;
        Ok(Self {
            root,
            snapshot_every: snapshot_every.max(1),
            sync_appends: true,
            wals: Mutex::new(HashMap::new()),
        })
    }

    /// Batches are written without `fsync`; [`QueueStateStore::sync_all`]
    /// makes them durable (the Raft state machine's checkpoints).
    pub fn with_lazy_appends(mut self) -> Self {
        self.sync_appends = false;
        self
    }

    fn wal(&self, queue: &str) -> Result<Arc<Mutex<QueueWal>>, StorageError> {
        let mut map = self.wals.lock().unwrap();
        if let Some(w) = map.get(queue) {
            return Ok(w.clone());
        }
        let w = Arc::new(Mutex::new(QueueWal::open(&self.root.join(fs_name(queue)))?));
        map.insert(queue.to_string(), w.clone());
        Ok(w)
    }

    async fn blocking<T: Send + 'static>(
        f: impl FnOnce() -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, StorageError> {
        tokio::task::spawn_blocking(f)
            .await
            .map_err(|e| StorageError::Io(format!("tarefa de I/O falhou: {e}")))?
    }

    /// WAL appends and fsyncs run on the dedicated write threads.
    async fn write<T: Send + 'static>(
        f: impl FnOnce() -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, StorageError> {
        crate::storage::io_lanes::write(f)
            .await
            .map_err(|e| StorageError::Io(e.to_string()))?
    }
}

#[async_trait]
impl QueueStateStore for FsQueueStateStore {
    async fn sync_all(&self) -> Result<(), StorageError> {
        if self.sync_appends {
            return Ok(());
        }
        let wals: Vec<_> = self.wals.lock().unwrap().values().cloned().collect();
        Self::write(move || {
            for w in wals {
                w.lock().unwrap().file.sync_data()?;
            }
            Ok(())
        })
        .await
    }

    async fn apply(&self, queue: &str, changes: Vec<QueueStateChange>) -> Result<(), StorageError> {
        if changes.is_empty() {
            return Ok(());
        }
        let wal = self.wal(queue)?;
        let (every, sync) = (self.snapshot_every, self.sync_appends);
        Self::write(move || wal.lock().unwrap().append(&changes, every, sync)).await
    }

    async fn load_recovered_state(&self, queue: &str) -> Result<QueueRecoveredState, StorageError> {
        let root = self.root.clone();
        let q = queue.to_string();
        let opened = {
            let map = self.wals.lock().unwrap();
            map.get(queue).cloned()
        };
        let wal = match opened {
            Some(w) => w,
            None => {
                let w = Self::blocking(move || QueueWal::open(&root.join(fs_name(&q)))).await?;
                let w = Arc::new(Mutex::new(w));
                self.wals
                    .lock()
                    .unwrap()
                    .entry(queue.to_string())
                    .or_insert(w)
                    .clone()
            }
        };
        let state = wal.lock().unwrap().mirror.clone();
        Ok(state)
    }

    async fn delete_queue(&self, queue: &str) -> Result<(), StorageError> {
        self.wals.lock().unwrap().remove(queue);
        let dir = self.root.join(fs_name(queue));
        Self::blocking(move || match fs::remove_dir_all(&dir) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::traits::AggregateQueueState;

    fn ack(agg: &str, off: u64) -> QueueStateChange {
        QueueStateChange::Ack {
            exchange: "ex".into(),
            aggregate_id: agg.into(),
            offset: off,
        }
    }

    #[tokio::test]
    async fn wal_persists_and_recovers() {
        let d = tempfile::tempdir().unwrap();
        {
            let s = FsQueueStateStore::new(d.path(), 1000).unwrap();
            s.apply("q", vec![ack("a", 3), ack("a", 5)]).await.unwrap();
            s.record_retry("q", "ex", 9, 2).await.unwrap();
            s.set_aggregate_state("q", "b", AggregateQueueState::Quarantined)
                .await
                .unwrap();
        }
        let s = FsQueueStateStore::new(d.path(), 1000).unwrap();
        let st = s.load_recovered_state("q").await.unwrap();
        assert_eq!(st.ack_cursors[&("ex".to_string(), "a".to_string())], 5);
        assert_eq!(st.retries[&("ex".to_string(), 9)], 2);
        assert_eq!(st.aggregate_states["b"], AggregateQueueState::Quarantined);
    }

    #[tokio::test]
    async fn lazy_wal_is_durable_after_sync_all() {
        let d = tempfile::tempdir().unwrap();
        {
            let s = FsQueueStateStore::new(d.path(), 1000).unwrap().with_lazy_appends();
            s.apply("q", vec![ack("a", 3), ack("a", 5)]).await.unwrap();
            s.sync_all().await.unwrap();
        }
        let s = FsQueueStateStore::new(d.path(), 1000).unwrap();
        let st = s.load_recovered_state("q").await.unwrap();
        assert_eq!(st.ack_cursors[&("ex".to_string(), "a".to_string())], 5);
    }

    #[tokio::test]
    async fn torn_wal_record_is_discarded() {
        let d = tempfile::tempdir().unwrap();
        {
            let s = FsQueueStateStore::new(d.path(), 1000).unwrap();
            s.apply("q", vec![ack("a", 1)]).await.unwrap();
            s.apply("q", vec![ack("a", 2)]).await.unwrap();
        }
        let wal = d.path().join("q").join("wal").join(WAL_FILE);
        let len = fs::metadata(&wal).unwrap().len();
        let f = OpenOptions::new().write(true).open(&wal).unwrap();
        f.set_len(len - 3).unwrap();
        let s = FsQueueStateStore::new(d.path(), 1000).unwrap();
        let st = s.load_recovered_state("q").await.unwrap();
        assert_eq!(st.ack_cursors[&("ex".to_string(), "a".to_string())], 1);
        // Keeps writing after the truncation.
        s.apply("q", vec![ack("a", 7)]).await.unwrap();
        drop(s);
        let s = FsQueueStateStore::new(d.path(), 1000).unwrap();
        let st = s.load_recovered_state("q").await.unwrap();
        assert_eq!(st.ack_cursors[&("ex".to_string(), "a".to_string())], 7);
    }

    #[tokio::test]
    async fn snapshot_compacts_wal() {
        let d = tempfile::tempdir().unwrap();
        {
            let s = FsQueueStateStore::new(d.path(), 10).unwrap();
            for i in 1..=25 {
                s.apply("q", vec![ack("a", i)]).await.unwrap();
            }
        }
        let wal = d.path().join("q").join("wal").join(WAL_FILE);
        assert!(fs::metadata(&wal).unwrap().len() < 200);
        assert!(
            d.path()
                .join("q")
                .join("snapshots")
                .join(SNAPSHOT_FILE)
                .exists()
        );
        let s = FsQueueStateStore::new(d.path(), 10).unwrap();
        let st = s.load_recovered_state("q").await.unwrap();
        assert_eq!(st.ack_cursors[&("ex".to_string(), "a".to_string())], 25);
    }

    #[tokio::test]
    async fn cursors_below_the_checkpoint_are_pruned() {
        let d = tempfile::tempdir().unwrap();
        let checkpoint = |offset| QueueStateChange::Checkpoint {
            exchange: "ex".into(),
            offset,
        };
        {
            let s = FsQueueStateStore::new(d.path(), 1000).unwrap();
            s.apply("q", vec![ack("a", 3), ack("b", 9), checkpoint(5)]).await.unwrap();
        }
        let s = FsQueueStateStore::new(d.path(), 1000).unwrap();
        let st = s.load_recovered_state("q").await.unwrap();
        assert_eq!(st.ack_cursors.len(), 1);
        assert_eq!(st.ack_cursors[&("ex".to_string(), "b".to_string())], 9);
    }

    #[tokio::test]
    async fn snapshot_from_before_pruning_is_pruned_on_load() {
        let d = tempfile::tempdir().unwrap();
        let mut old = QueueRecoveredState::default();
        for i in 0..100u64 {
            old.ack_cursors.insert(("ex".into(), format!("a{i}")), i + 1);
        }
        old.checkpoints.insert("ex".into(), 90);
        let snaps = d.path().join("q").join("snapshots");
        fs::create_dir_all(&snaps).unwrap();
        fs::write(snaps.join(SNAPSHOT_FILE), postcard::to_stdvec(&old).unwrap()).unwrap();
        let s = FsQueueStateStore::new(d.path(), 1000).unwrap();
        let st = s.load_recovered_state("q").await.unwrap();
        assert_eq!(st.ack_cursors.len(), 11, "offsets 90..=100 stay");
    }

    #[tokio::test]
    async fn delete_removes_state() {
        let d = tempfile::tempdir().unwrap();
        let s = FsQueueStateStore::new(d.path(), 10).unwrap();
        s.apply("q", vec![ack("a", 1)]).await.unwrap();
        s.delete_queue("q").await.unwrap();
        let st = s.load_recovered_state("q").await.unwrap();
        assert!(st.ack_cursors.is_empty());
    }
}
