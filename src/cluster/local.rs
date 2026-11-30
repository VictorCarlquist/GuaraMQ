//! v0.1 single-node coordinator: persists and increments `local_boot_epoch`
//! in `cluster/local_epoch.meta` on every broker startup.

use super::LeadershipCoordinator;
use std::fs;
use std::io::Write;
use std::path::Path;

#[derive(Debug)]
pub struct LocalCoordinator {
    epoch: u64,
}

impl LocalCoordinator {
    /// Reads the previous epoch, increments it and writes it durably
    /// (tmp + fsync + rename + directory fsync) before boot proceeds.
    pub fn open(cluster_dir: &Path) -> std::io::Result<Self> {
        fs::create_dir_all(cluster_dir)?;
        let path = cluster_dir.join("local_epoch.meta");
        let previous = match fs::read_to_string(&path) {
            Ok(s) => s.trim().parse::<u64>().map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("local_epoch.meta inválido: {e}"),
                )
            })?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e),
        };
        let epoch = previous + 1;
        if epoch > u32::MAX as u64 {
            return Err(std::io::Error::other("leader_epoch excedeu 32 bits"));
        }
        let tmp = cluster_dir.join("local_epoch.meta.tmp");
        {
            let mut f = fs::File::create(&tmp)?;
            writeln!(f, "{epoch}")?;
            f.sync_all()?;
        }
        fs::rename(&tmp, &path)?;
        fs::File::open(cluster_dir)?.sync_all()?;
        Ok(Self { epoch })
    }
}

impl LeadershipCoordinator for LocalCoordinator {
    fn leader_epoch(&self) -> u64 {
        self.epoch
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_is_monotonic_across_boots() {
        let d = tempfile::tempdir().unwrap();
        let a = LocalCoordinator::open(d.path()).unwrap().leader_epoch();
        let b = LocalCoordinator::open(d.path()).unwrap().leader_epoch();
        let c = LocalCoordinator::open(d.path()).unwrap().leader_epoch();
        assert_eq!((a, b, c), (1, 2, 3));
    }
}
