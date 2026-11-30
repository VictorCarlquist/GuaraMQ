//! KEDA External Scaler (`externalscaler.ExternalScaler`, gRPC on port 9090).
//!
//! - `IsActive` / `GetMetrics` read the O(1) `active_aggregates` metric.
//! - `StreamIsActive` pushes as soon as a queue goes from 0 to >0 active
//!   aggregates (and back), enabling instant scale-from-zero without waiting
//!   for KEDA's `pollingInterval`.
//!
//! `scalerMetadata`: `queue` (required) and `targetValue` (default 5, aligned
//! with the consumers' `prefetch_count`).

use crate::core::Broker;
use std::pin::Pin;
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

pub struct Scaler {
    broker: Broker,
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
    fn active(&self, queue: &str) -> Result<i64, Status> {
        self.broker
            .queue_metrics(queue)
            .map(|m| m.active_aggregates as i64)
            .ok_or_else(|| Status::not_found(format!("queue '{queue}' not found")))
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
            result: self.active(&q)? > 0,
        }))
    }

    type StreamIsActiveStream = ActiveStream;

    async fn stream_is_active(
        &self,
        req: Request<ScaledObjectRef>,
    ) -> Result<Response<Self::StreamIsActiveStream>, Status> {
        let q = queue_of(req.get_ref())?;
        let metrics = self
            .broker
            .queue_metrics_handle(&q)
            .ok_or_else(|| Status::not_found(format!("queue '{q}' not found")))?;
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tokio::spawn(async move {
            let mut last: Option<bool> = None;
            loop {
                let notified = metrics.changed.notified();
                let active = metrics.active_aggregates.load(Ordering::Relaxed) > 0;
                if last != Some(active) {
                    if tx
                        .send(Ok(IsActiveResponse { result: active }))
                        .await
                        .is_err()
                    {
                        break;
                    }
                    last = Some(active);
                }
                tokio::select! {
                    _ = notified => {}
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    _ = tx.closed() => break,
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
        self.active(&q)?;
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
        let active = self.active(&q)?;
        Ok(Response::new(GetMetricsResponse {
            metric_values: vec![MetricValue {
                metric_name: metric_name(&q),
                metric_value: active,
                metric_value_float: active as f64,
            }],
        }))
    }
}

pub async fn run(listener: TcpListener, broker: Broker) -> Result<(), tonic::transport::Error> {
    tonic::transport::Server::builder()
        .add_service(ExternalScalerServer::new(Scaler { broker }))
        .serve_with_incoming(TcpListenerStream::new(listener))
        .await
}
