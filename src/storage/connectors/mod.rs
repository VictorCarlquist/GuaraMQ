//! Pluggable connectors (`x-storage-backend`), all implementing the same
//! *Storage Traits* and validated by the same conformance suite:
//! `fs_log` (local segments), `embedded_kv` (redb), `postgres` (PostgreSQL HA)
//! and `hybrid` (fs_log events + KV queue state/topology). `composite` routes
//! each exchange to the connector it declared.

pub mod composite;
pub mod embedded_kv;
pub mod fs_log;
mod log_size;
pub mod postgres;
mod redb_file;

/// Validates the `x-storage-backend` value declared on the exchange.
pub fn validate_backend(name: &str) -> Result<(), String> {
    match name {
        "fs_log" | "postgres" | "embedded_kv" | "hybrid" => Ok(()),
        other => Err(format!("x-storage-backend desconhecido: '{other}'")),
    }
}
