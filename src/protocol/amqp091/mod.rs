//! Pika-compatible AMQP 0-9-1 adapter.
//!
//! v0.1 rules: `heartbeat > 0` required, `no_ack=true` refused,
//! `Basic.Cancel` for graceful shutdown, *publisher confirms* reflecting the
//! outcome of optimistic version control.

pub mod convert;
mod session;

pub use session::serve;
