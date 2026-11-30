//! Administration and observability server (port 8080).
//!
//! v0.1: `GET /keda/queues/{name}` (KEDA `metrics-api` scaler),
//! `GET /metrics` (Prometheus), redrive, ReadAggregate/snapshots, runtime
//! config and topology inspection; `keda_grpc.rs` serves the KEDA External
//! Scaler on port 9090.

pub mod dashboard;
pub mod http;
pub mod keda_grpc;
pub mod membership_http;
pub mod multi_http;
pub mod stats;

use crate::core::Broker;
use tokio::net::TcpListener;

/// Admin server: routes + dashboard, behind the users' Basic auth when
/// named users are enforced, over HTTPS when `tls` is given.
pub async fn run(
    listener: TcpListener,
    broker: Broker,
    auth: Option<std::sync::Arc<crate::auth::Auth>>,
    tls: Option<std::sync::Arc<tokio_rustls::rustls::ServerConfig>>,
    extra: Option<axum::Router>,
) -> std::io::Result<()> {
    let ui = dashboard::router(std::sync::Arc::new(dashboard::BrokerBackend(broker.clone())));
    let mut app = http::router(broker).merge(ui);
    if let Some(x) = extra {
        app = app.merge(x);
    }
    let app = crate::auth::http::protect(app, auth);
    crate::tls::serve_http(listener, app, tls).await
}
