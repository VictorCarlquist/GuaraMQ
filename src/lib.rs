//! GuaraMQ — "Exchange-as-a-Log" message broker focused on Event Sourcing.
//!
//! Version 0.1 (Phase 1A): AMQP 0-9-1 (Pika-compatible), local `fs_log`
//! connector, Direct/Fanout routers, `QueueActor` with per-`AggregateId`
//! locks, fencing token (`x-lock-epoch`), `ack_timeout` sweeper,
//! DLQ with persistent quarantine and a KEDA HTTP endpoint.
//!
//! The four non-negotiable boundaries (Section 13.1 of the specification):
//! 1. Protocol: [`server::sniffer`] + [`core::command::CoreCommand`].
//! 2. Storage: [`storage::traits::EventLogStore`] and
//!    [`storage::traits::QueueStateStore`].
//! 3. Leadership: [`cluster::LeadershipCoordinator`].
//! 4. Routing: [`exchange::router::ExchangeRouter`].

pub mod admin;
pub mod alloc_stats;
pub mod auth;
pub mod backup;
pub mod cluster;
pub mod config;
pub mod core;
pub mod exchange;
pub mod protocol;
pub mod queue;
pub mod server;
pub mod storage;
pub mod tls;
