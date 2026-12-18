//! KEDA External Scaler (`externalscaler.ExternalScaler`, gRPC on port 9090).
//!
//! - `IsActive` / `GetMetrics` read the O(1) `active_aggregates` metric.
//! - `StreamIsActive` pushes as soon as a queue goes from 0 to >0 active
//!   aggregates (and back), enabling instant scale-from-zero without waiting
//!   for KEDA's `pollingInterval`.
//!
//! `scalerMetadata`: `queue` (required) and `targetValue` (default 5, aligned
//! with the consumers' `prefetch_count`).
//!
//! The metrics come from a [`QueueSource`]: the local broker (single node,
//! single Raft group: followers forward the port to the leader), or the
//! Multi-Raft router, which asks the leader of the queue's group. Where
//! this node does not hold a queue's live metrics, `StreamIsActive` polls
//! them every [`POLL`] instead of waiting for a change notification.

use crate::cluster::multi::router::Router;
use crate::core::Broker;
use crate::queue::metrics::QueueMetrics;
use async_trait::async_trait;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status};

pub mod pb {
    tonic::include_proto!("externalscaler");
}

use pb::external_scaler_server::{ExternalScaler, ExternalScalerServer};
use pb::{
    GetMetricSpecResponse, GetMetricsRequest, GetMetricsResponse, IsActiveResponse, MetricSpec,
    MetricValue, ScaledObjectRef,
};

/// How often `StreamIsActive` asks for metrics this node does not hold.
const POLL: Duration = Duration::from_millis(250);

/// Where the scaler reads queue metrics.
#[async_trait]
pub trait QueueSource: Send + Sync + 'static {
    /// Active aggregates of `queue`: `Ok(None)` when it does not exist,
    /// `Err` while its owner is unavailable (no leader).
    async fn active(&self, queue: &str) -> Result<Option<u64>, String>;
    /// The live metrics of `queue` when this node holds them.
    fn local(&self, queue: &str) -> Option<Arc<QueueMetrics>>;
}

#[async_trait]
impl QueueSource for Broker {
    async fn active(&self, queue: &str) -> Result<Option<u64>, String> {
        Ok(self.queue_metrics(queue).map(|m| m.active_aggregates))
    }

    fn local(&self, queue: &str) -> Option<Arc<QueueMetrics>> {
        self.queue_metrics_handle(queue)
    }
}

#[async_trait]
impl QueueSource for Arc<Router> {
    async fn active(&self, queue: &str) -> Result<Option<u64>, String> {
        self.queue_metrics_checked(queue)
            .await
            .map(|m| m.map(|m| m.active_aggregates))
            .map_err(|e| e.to_string())
    }

    fn local(&self, queue: &str) -> Option<Arc<QueueMetrics>> {
        self.local_queue_metrics(queue)
    }
}

pub struct Scaler {
    source: Arc<dyn QueueSource>,
}

fn queue_of(r: &ScaledObjectRef) -> Result<String, Status> {
    r.scaler_metadata
        .get("queue")
        .filter(|q| !q.is_empty())
        .cloned()
        .ok_or_else(|| Status::invalid_argument("scalerMetadata.queue is required"))
}

fn target_of(r: &ScaledObjectRef) -> i64 {
    r.scaler_metadata
        .get("targetValue")
        .and_then(|v| v.parse().ok())
        .filter(|v: &i64| *v > 0)
        .unwrap_or(5)
}

fn metric_name(queue: &str) -> String {
    format!("active_aggregates-{queue}")
}

impl Scaler {
    /// Without a leader the answer is `UNAVAILABLE` (never 0): KEDA then
    /// keeps the current replica count.
    async fn active(&self, queue: &str) -> Result<i64, Status> {
        match self.source.active(queue).await {
            Ok(Some(n)) => Ok(n as i64),
            Ok(None) => Err(Status::not_found(format!("queue '{queue}' not found"))),
            Err(e) => Err(Status::unavailable(e)),
        }
    }
}

type ActiveStream =
    Pin<Box<dyn tokio_stream::Stream<Item = Result<IsActiveResponse, Status>> + Send>>;

#[tonic::async_trait]
impl ExternalScaler for Scaler {
    async fn is_active(
        &self,
        req: Request<ScaledObjectRef>,
    ) -> Result<Response<IsActiveResponse>, Status> {
        let q = queue_of(req.get_ref())?;
        Ok(Response::new(IsActiveResponse {
            result: self.active(&q).await? > 0,
        }))
    }

    type StreamIsActiveStream = ActiveStream;

    async fn stream_is_active(
        &self,
        req: Request<ScaledObjectRef>,
    ) -> Result<Response<Self::StreamIsActiveStream>, Status> {
        let q = queue_of(req.get_ref())?;
        self.active(&q).await?;
        let source = self.source.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tokio::spawn(async move {
            let mut last: Option<bool> = None;
            loop {
                // Live metrics wake this up on every change; elsewhere
                // (another node leads the queue's group) poll them. Either
                // way, leadership moving is seen within a second.
                let (active, local) = match source.local(&q) {
                    Some(m) => (Some(m.active_aggregates.load(Ordering::Relaxed) > 0), Some(m)),
                    // Unknown or unavailable for now (a leader change):
                    // keep the last answer, KEDA keeps its replicas.
                    None => (source.active(&q).await.ok().flatten().map(|n| n > 0), None),
                };
                if let Some(active) = active
                    && last != Some(active)
                {
                    if tx.send(Ok(IsActiveResponse { result: active })).await.is_err() {
                        break;
                    }
                    last = Some(active);
                }
                match local {
                    Some(m) => {
                        let notified = m.changed.notified();
                        // A change between the read above and here is
                        // caught by the next pass: re-read before waiting.
                        if (m.active_aggregates.load(Ordering::Relaxed) > 0) != last.unwrap_or(false) {
                            continue;
                        }
                        tokio::select! {
                            _ = notified => {}
                            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                            _ = tx.closed() => break,
                        }
                    }
                    None => tokio::select! {
                        _ = tokio::time::sleep(POLL) => {}
                        _ = tx.closed() => break,
                    },
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn get_metric_spec(
        &self,
        req: Request<ScaledObjectRef>,
    ) -> Result<Response<GetMetricSpecResponse>, Status> {
        let r = req.get_ref();
        let q = queue_of(r)?;
        self.active(&q).await?;
        let target = target_of(r);
        Ok(Response::new(GetMetricSpecResponse {
            metric_specs: vec![MetricSpec {
                metric_name: metric_name(&q),
                target_size: target,
                target_size_float: target as f64,
            }],
        }))
    }

    async fn get_metrics(
        &self,
        req: Request<GetMetricsRequest>,
    ) -> Result<Response<GetMetricsResponse>, Status> {
        let r = req
            .get_ref()
            .scaled_object_ref
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("scaledObjectRef is required"))?;
        let q = queue_of(r)?;
        let active = self.active(&q).await?;
        Ok(Response::new(GetMetricsResponse {
            metric_values: vec![MetricValue {
                metric_name: metric_name(&q),
                metric_value: active,
                metric_value_float: active as f64,
            }],
        }))
    }
}

pub async fn run(listener: TcpListener, source: impl QueueSource) -> Result<(), tonic::transport::Error> {
    tonic::transport::Server::builder()
        .add_service(ExternalScalerServer::new(Scaler { source: Arc::new(source) }))
        .serve_with_incoming(TcpListenerStream::new(listener))
        .await
}
