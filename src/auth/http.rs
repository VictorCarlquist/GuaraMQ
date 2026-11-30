//! Admin HTTP authentication (Basic) and audit trail.
//!
//! When users are enforced: `/health` stays open (probes); read-only
//! requests (`GET`/`HEAD`) need the `monitoring` or `administrator` tag;
//! anything that changes state needs `administrator` and is written to the
//! `audit` log target with the user, method, path and outcome.

use super::Auth;
use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use std::sync::Arc;

/// Protects `router` when `auth` enforces named users.
pub fn protect(router: Router, auth: Option<Arc<Auth>>) -> Router {
    match auth {
        Some(a) if a.enforced() => router.layer(from_fn_with_state(a, guard)),
        _ => router,
    }
}

fn credentials(req: &Request) -> Option<(String, String)> {
    let v = req.headers().get(header::AUTHORIZATION)?.to_str().ok()?;
    let b64 = v.strip_prefix("Basic ").or_else(|| v.strip_prefix("basic "))?;
    let raw = crate::storage::payload_serde::decode_b64(b64.trim()).ok()?;
    let s = String::from_utf8(raw).ok()?;
    let (u, p) = s.split_once(':')?;
    Some((u.to_string(), p.to_string()))
}

fn unauthorized() -> Response {
    let mut r = (StatusCode::UNAUTHORIZED, "authentication required").into_response();
    r.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Basic realm=\"GuaraMQ\", charset=\"UTF-8\""),
    );
    r
}

async fn guard(State(auth): State<Arc<Auth>>, req: Request, next: Next) -> Response {
    if req.uri().path() == "/health" {
        return next.run(req).await;
    }
    let Some(who) = credentials(&req).and_then(|(u, p)| auth.authenticate(&u, &p)) else {
        return unauthorized();
    };
    let read_only = matches!(*req.method(), Method::GET | Method::HEAD);
    let allowed = if read_only { who.can_monitor() } else { who.is_admin() };
    let (method, path) = (req.method().clone(), req.uri().path().to_string());
    if !allowed {
        tracing::warn!(target: "audit", user = %who.name, %method, %path, "admin request refused");
        return (StatusCode::FORBIDDEN, "insufficient permissions").into_response();
    }
    let resp = next.run(req).await;
    if !read_only {
        tracing::warn!(target: "audit", user = %who.name, %method, %path, status = resp.status().as_u16(), "admin action");
    }
    resp
}
