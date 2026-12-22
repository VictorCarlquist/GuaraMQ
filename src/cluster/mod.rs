//! Leadership coordination (Boundary 3). Actors only receive a monotonic
//! `leader_epoch: u64` used to build `x-lock-epoch`.
//!
//! v0.1: [`local::LocalCoordinator`] (single-node, epoch incremented on every
//! boot). Phase 2: DB Lease (`lease_epoch`). Phase 3: Multi-Raft (`raft_term`).

pub mod lease;
pub mod membership;
pub mod local;
pub mod metadata_group;
pub mod proxy;
pub mod raft_node;
pub mod raft_pipeline;
pub mod raft_storage;
pub mod raft_wal;
pub mod wire;

#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ClusterMode {
    SingleNode,
    Postgres,
    Raft,
    MultiRaft,
}

pub trait LeadershipCoordinator: Send + Sync {
    fn cluster_mode(&self) -> ClusterMode {
        ClusterMode::SingleNode
    }

    /// Current leadership term (strictly greater than any previous term
    /// for this resource).
    fn leader_epoch(&self) -> u64;

    /// Whether this node is the leader (always `true` in single-node mode).
    fn is_leader(&self) -> bool {
        true
    }
}
pub mod multi;
