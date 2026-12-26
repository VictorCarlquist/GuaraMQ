//! Replicated storage traits used by the Raft leader ("Group 0": topology,
//! queue state and exchange logs). Every mutation is proposed through
//! `client_write`, which returns only after the entry is committed by a
//! quorum and applied locally — so `Basic.Ack` / `Accepted` always means
//! "persisted on the majority". Reads are served from the leader's local
//! (already applied) connectors.

use super::raft_node::{Command, CommandResult, GuaraRaft};
use super::raft_storage::LocalStores;
use crate::storage::traits::{
    AggregateSnapshot, AppendReceipt, EventLogStore, ExchangeStorageOptions, NewEvent,
    QueueRecoveredState, QueueStateChange, QueueStateStore, StorageError, StoredEvent,
    TopologySnapshot, TopologyStore,
};
use async_trait::async_trait;
use openraft::raft::ReadPolicy;
use std::time::Duration;

/// How long a read waits for a quorum to confirm the leader.
pub const CONFIRM_READS: Duration = Duration::from_secs(3);

#[derive(Clone)]
pub struct Replicated {
    pub raft: GuaraRaft,
    pub local: LocalStores,
}

impl Replicated {
    async fn propose(&self, cmd: Command) -> Result<CommandResult, StorageError> {
        match self.raft.client_write(cmd).await {
            Ok(r) => match r.data {
                CommandResult::Err(e) => Err(e),
                ok => Ok(ok),
            },
            Err(e) => {
                tracing::warn!(error = %e, "raft proposal failed (not leader / no quorum)");
                Err(StorageError::NotLeader)
            }
        }
    }
}

#[async_trait]
impl EventLogStore for Replicated {
    /// A leader that was replaced without noticing fails here.
    async fn confirm_reads(&self) -> Result<u64, StorageError> {
        let confirmed = async {
            let l = self.raft.get_read_linearizer(ReadPolicy::ReadIndex).await.map_err(|e| e.to_string())?;
            let state = l.await_ready(&self.raft).await.map_err(|e| e.to_string())?;
            Ok::<u64, String>(state.read_log_id().index())
        };
        match tokio::time::timeout(CONFIRM_READS, confirmed).await {
            Ok(Ok(index)) => Ok(index),
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "read not confirmed (not leader / no quorum)");
                Err(StorageError::NotLeader)
            }
            Err(_) => Err(StorageError::NotLeader),
        }
    }

    async fn open_exchange(
        &self,
        exchange: &str,
        options: ExchangeStorageOptions,
    ) -> Result<(), StorageError> {
        self.propose(Command::OpenExchange {
            exchange: exchange.into(),
            options,
        })
        .await
        .map(|_| ())
    }

    async fn configure(
        &self,
        exchange: &str,
        options: ExchangeStorageOptions,
    ) -> Result<(), StorageError> {
        self.propose(Command::Configure {
            exchange: exchange.into(),
            options,
        })
        .await
        .map(|_| ())
    }

    async fn compact_cold(&self, max_segments: usize) -> Result<usize, StorageError> {
        self.local.events.compact_cold(max_segments).await
    }

    async fn delete_exchange(&self, exchange: &str) -> Result<(), StorageError> {
        self.propose(Command::DeleteExchange {
            exchange: exchange.into(),
        })
        .await
        .map(|_| ())
    }

    async fn append(
        &self,
        exchange: &str,
        batch: Vec<NewEvent>,
    ) -> Result<Vec<AppendReceipt>, StorageError> {
        // The ExchangeActor serializes appends per exchange, so the local
        // head is exactly what the state machine will see when this entry applies.
        let expected_first = self.local.events.latest_global_offset(exchange).await? + 1;
        match self
            .propose(Command::Append {
                exchange: exchange.into(),
                expected_first,
                events: batch,
            })
            .await?
        {
            CommandResult::Appended(offsets) => Ok(offsets
                .into_iter()
                .map(|global_offset| AppendReceipt { global_offset })
                .collect()),
            _ => Err(StorageError::Io("unexpected raft response".into())),
        }
    }

    async fn read_from(
        &self,
        exchange: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError> {
        self.local.events.read_from(exchange, from, limit).await
    }

    async fn read_many(&self, exchange: &str, offsets: &[u64]) -> Vec<Result<Option<StoredEvent>, StorageError>> {
        self.local.events.read_many(exchange, offsets).await
    }

    async fn latest_version(
        &self,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<Option<u64>, StorageError> {
        self.local
            .events
            .latest_version(exchange, aggregate_id)
            .await
    }

    async fn latest_global_offset(&self, exchange: &str) -> Result<u64, StorageError> {
        self.local.events.latest_global_offset(exchange).await
    }

    /// Replicated: every replica deletes the same range.
    async fn truncate_before(&self, exchange: &str, before: u64) -> Result<u64, StorageError> {
        match self
            .propose(Command::TruncateBefore {
                exchange: exchange.into(),
                before,
            })
            .await?
        {
            CommandResult::Offset(start) => Ok(start),
            _ => self.local.events.log_start(exchange).await,
        }
    }

    async fn log_start(&self, exchange: &str) -> Result<u64, StorageError> {
        self.local.events.log_start(exchange).await
    }

    /// Replicated: every replica restarts the log at the same offset.
    async fn reset_log(&self, exchange: &str, start: u64) -> Result<(), StorageError> {
        self.propose(Command::ResetLog {
            exchange: exchange.into(),
            start,
        })
        .await
        .map(|_| ())
    }

    async fn retired_versions(&self, exchange: &str) -> Result<Vec<(String, u64)>, StorageError> {
        self.local.events.retired_versions(exchange).await
    }

    /// Replicated: every replica raises the same floors.
    async fn seed_versions(&self, exchange: &str, versions: &[(String, u64)]) -> Result<(), StorageError> {
        if versions.is_empty() {
            return Ok(());
        }
        self.propose(Command::SeedVersions {
            exchange: exchange.into(),
            versions: versions.to_vec(),
        })
        .await
        .map(|_| ())
    }

    async fn segment_sizes(&self, exchange: &str) -> Result<Vec<(u64, u64, u64)>, StorageError> {
        self.local.events.segment_sizes(exchange).await
    }

    async fn first_within_size(&self, exchange: &str, max: u64, until: u64) -> Result<u64, StorageError> {
        self.local.events.first_within_size(exchange, max, until).await
    }

    async fn storage_health(
        &self,
        exchange: &str,
    ) -> Result<Option<crate::storage::traits::StorageHealth>, StorageError> {
        self.local.events.storage_health(exchange).await
    }

    /// Acknowledged on this node's local log only (each replica tracks its
    /// own physical integrity).
    async fn accept_data_loss(
        &self,
        exchange: &str,
    ) -> Result<crate::storage::traits::StorageHealth, StorageError> {
        self.local.events.accept_data_loss(exchange).await
    }

    /// Local read: the leader's state machine has applied every committed
    /// entry before its actors accept publishes.
    async fn find_message_ids(
        &self,
        exchange: &str,
        keys: &[crate::storage::traits::MessageKey],
        window_ms: u64,
    ) -> Result<Vec<Option<crate::storage::traits::MessageHit>>, StorageError> {
        self.local
            .events
            .find_message_ids(exchange, keys, window_ms)
            .await
    }

    async fn read_aggregate(
        &self,
        exchange: &str,
        aggregate_id: &str,
        from_version: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, StorageError> {
        self.local
            .events
            .read_aggregate(exchange, aggregate_id, from_version, limit)
            .await
    }

    async fn save_snapshot(
        &self,
        exchange: &str,
        aggregate_id: &str,
        snapshot: AggregateSnapshot,
    ) -> Result<(), StorageError> {
        self.propose(Command::SaveSnapshot {
            exchange: exchange.into(),
            aggregate_id: aggregate_id.into(),
            snapshot,
        })
        .await
        .map(|_| ())
    }

    async fn load_snapshot(
        &self,
        exchange: &str,
        aggregate_id: &str,
    ) -> Result<Option<AggregateSnapshot>, StorageError> {
        self.local
            .events
            .load_snapshot(exchange, aggregate_id)
            .await
    }
}

#[async_trait]
impl QueueStateStore for Replicated {
    async fn apply(&self, queue: &str, changes: Vec<QueueStateChange>) -> Result<(), StorageError> {
        if changes.is_empty() {
            return Ok(());
        }
        self.propose(Command::QueueApply {
            queue: queue.into(),
            changes,
        })
        .await
        .map(|_| ())
    }

    async fn load_recovered_state(&self, queue: &str) -> Result<QueueRecoveredState, StorageError> {
        self.local.queues.load_recovered_state(queue).await
    }

    async fn delete_queue(&self, queue: &str) -> Result<(), StorageError> {
        self.propose(Command::QueueDelete {
            queue: queue.into(),
        })
        .await
        .map(|_| ())
    }
}

#[async_trait]
impl TopologyStore for Replicated {
    async fn load(&self) -> Result<TopologySnapshot, StorageError> {
        self.local.topology.load().await
    }

    async fn save(&self, snapshot: &TopologySnapshot) -> Result<(), StorageError> {
        self.propose(Command::TopologySave {
            snapshot: snapshot.clone(),
        })
        .await
        .map(|_| ())
    }
}
