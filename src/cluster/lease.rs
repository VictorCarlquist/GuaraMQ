//! Leadership by distributed lease (PostgreSQL HA mode, Phase 2).
//!
//! - Acquisition/renewal always use the **database clock** (`now()`), removing
//!   clock skew between broker nodes.
//! - Every takeover increments `lease_epoch`, which becomes the
//!   `leader_epoch` of `x-lock-epoch = (lease_epoch << 32) | seq`.
//! - Writes re-validate the lease inside their own transaction (see
//!   `storage::connectors::postgres::Fence`), so a zombie leader can never
//!   commit.
//! - *Self-fencing*: if renewal does not succeed before only 25% of the TTL
//!   remains, the node abdicates locally (fail-stop) without waiting for the
//!   lease to expire.

use super::{ClusterMode, LeadershipCoordinator};
use sqlx::Row;
use sqlx::postgres::PgPool;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::Instant;

pub const CLUSTER_RESOURCE: &str = "cluster";

#[derive(Clone, Debug)]
pub struct LeaseConfig {
    pub node_id: String,
    pub resource: String,
    /// `x-lease-ttl-ms` (default 10000).
    pub ttl: Duration,
    /// `x-lease-renew-ms` (default 3000, 1/3 of the TTL).
    pub renew: Duration,
    /// Public addresses of this node, used by followers to proxy clients.
    pub advertise_amqp: String,
    pub advertise_admin: String,
    pub advertise_grpc: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaderInfo {
    pub node_id: String,
    pub epoch: u64,
    pub amqp: String,
    pub admin: String,
    pub grpc: String,
}

pub struct LeaseCoordinator {
    pool: PgPool,
    cfg: LeaseConfig,
    epoch: AtomicU64,
}

impl LeaseCoordinator {
    pub fn new(pool: PgPool, cfg: LeaseConfig) -> Arc<Self> {
        Arc::new(Self {
            pool,
            cfg,
            epoch: AtomicU64::new(0),
        })
    }

    pub fn config(&self) -> &LeaseConfig {
        &self.cfg
    }

    /// Tries to take the lease (only if expired, or if it is already ours from
    /// a previous process of the same node — the epoch still increments).
    pub async fn try_acquire(&self) -> Result<Option<u64>, sqlx::Error> {
        let row = sqlx::query(
            "INSERT INTO leadership_leases (resource_key, owner_node_id, lease_epoch, expires_at, leader_amqp, leader_admin, leader_grpc) \
             VALUES ($1, $2, 1, now() + make_interval(secs => $3), $4, $5, $6) \
             ON CONFLICT (resource_key) DO UPDATE SET owner_node_id = EXCLUDED.owner_node_id, \
               lease_epoch = leadership_leases.lease_epoch + 1, expires_at = EXCLUDED.expires_at, \
               leader_amqp = EXCLUDED.leader_amqp, leader_admin = EXCLUDED.leader_admin, leader_grpc = EXCLUDED.leader_grpc \
             WHERE leadership_leases.expires_at < now() OR leadership_leases.owner_node_id = EXCLUDED.owner_node_id \
             RETURNING lease_epoch",
        )
        .bind(&self.cfg.resource)
        .bind(&self.cfg.node_id)
        .bind(self.cfg.ttl.as_secs_f64())
        .bind(&self.cfg.advertise_amqp)
        .bind(&self.cfg.advertise_admin)
        .bind(&self.cfg.advertise_grpc)
        .fetch_optional(&self.pool)
        .await?;
        Ok(match row {
            Some(r) => {
                let e = r.try_get::<i64, _>("lease_epoch")? as u64;
                self.epoch.store(e, Ordering::SeqCst);
                Some(e)
            }
            None => None,
        })
    }

    /// Renews our lease; `false` means it was lost (expired or taken over).
    pub async fn renew(&self) -> Result<bool, sqlx::Error> {
        let r = sqlx::query(
            "UPDATE leadership_leases SET expires_at = now() + make_interval(secs => $4) \
             WHERE resource_key = $1 AND owner_node_id = $2 AND lease_epoch = $3 AND expires_at > now()",
        )
        .bind(&self.cfg.resource)
        .bind(&self.cfg.node_id)
        .bind(self.epoch.load(Ordering::SeqCst) as i64)
        .bind(self.cfg.ttl.as_secs_f64())
        .execute(&self.pool)
        .await?;
        Ok(r.rows_affected() == 1)
    }

    /// Releases the lease on graceful shutdown (followers take over at once).
    pub async fn release(&self) {
        let _ = sqlx::query(
            "UPDATE leadership_leases SET expires_at = now() - interval '1 second' \
             WHERE resource_key = $1 AND owner_node_id = $2 AND lease_epoch = $3",
        )
        .bind(&self.cfg.resource)
        .bind(&self.cfg.node_id)
        .bind(self.epoch.load(Ordering::SeqCst) as i64)
        .execute(&self.pool)
        .await;
    }

    /// Current (non-expired) leader, if any.
    pub async fn current_leader(&self) -> Result<Option<LeaderInfo>, sqlx::Error> {
        let row = sqlx::query(
            "SELECT owner_node_id, lease_epoch, leader_amqp, leader_admin, leader_grpc FROM leadership_leases \
             WHERE resource_key = $1 AND expires_at > now()",
        )
        .bind(&self.cfg.resource)
        .fetch_optional(&self.pool)
        .await?;
        Ok(match row {
            Some(r) => Some(LeaderInfo {
                node_id: r.try_get("owner_node_id")?,
                epoch: r.try_get::<i64, _>("lease_epoch")? as u64,
                amqp: r.try_get("leader_amqp")?,
                admin: r.try_get("leader_admin")?,
                grpc: r.try_get("leader_grpc")?,
            }),
            None => None,
        })
    }

    /// Renewal loop + self-fencing watchdog. Never returns while leadership
    /// holds; on loss it terminates the process (fail-stop), so a supervisor
    /// restarts the node as a follower.
    pub fn spawn_keeper(self: &Arc<Self>) {
        let me = self.clone();
        tokio::spawn(async move {
            let ttl = me.cfg.ttl;
            let fence_after = ttl.mul_f64(0.75);
            // Conservative: validity counted from when the request was sent.
            let mut last_ok = Instant::now();
            let mut tick = tokio::time::interval(me.cfg.renew.min(ttl / 3));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                if last_ok.elapsed() >= fence_after {
                    self_fence("lease not renewed within 75% of the TTL");
                }
                let sent = Instant::now();
                let budget = fence_after.saturating_sub(last_ok.elapsed());
                match tokio::time::timeout(budget, me.renew()).await {
                    Ok(Ok(true)) => last_ok = sent,
                    Ok(Ok(false)) => self_fence("lease lost (expired or taken over)"),
                    Ok(Err(e)) => tracing::warn!(error = %e, "lease renewal failed"),
                    Err(_) => {}
                }
            }
        });
    }
}

fn self_fence(reason: &str) -> ! {
    tracing::error!(
        reason,
        "SELF-FENCING: abdicating leadership and stopping (fail-stop)"
    );
    std::process::exit(75);
}

impl LeadershipCoordinator for LeaseCoordinator {
    fn cluster_mode(&self) -> ClusterMode {
        ClusterMode::Postgres
    }

    fn leader_epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }
}
