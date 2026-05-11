use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result};
use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::header::{CONTENT_TYPE, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tracing::{debug, error, info, warn};

use crate::metrics::{self, Metrics};
use crate::shutdown::shutdown_requested;

/// Bind the admin HTTP listener. Performed synchronously during startup so a
/// port conflict or permission error fails the process *before* relay tasks
/// are spawned and `ready` is flipped to true. Callers then hand the listener
/// to [`serve`] inside a spawned task.
pub(crate) async fn bind(addr: SocketAddr) -> Result<TcpListener> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind admin listener on {addr}"))?;
    let bound = listener.local_addr().unwrap_or(addr);
    info!(addr = %bound, "admin HTTP server bound");
    Ok(listener)
}

/// Run the admin HTTP server until shutdown is signalled.
///
/// Serves:
///   - `GET /metrics`  — Prometheus text exposition
///   - `GET /healthz`  — liveness probe (always 200 while the task is alive)
///   - `GET /readyz`   — readiness probe (200 once `ready` is set, else 503)
///
/// `in_flight_bytes` is snapshotted on each `/metrics` scrape so the
/// `hermes_in_flight_bytes_available` gauge always reflects current semaphore
/// state without needing a polling task.
pub(crate) async fn serve(
    listener: TcpListener,
    metrics: Arc<Metrics>,
    in_flight_bytes: Arc<Semaphore>,
    ready: Arc<AtomicBool>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    loop {
        tokio::select! {
            biased;

            shutdown_result = shutdown.changed() => {
                if shutdown_requested(shutdown_result, &shutdown) {
                    info!("admin HTTP server shutting down");
                    return Ok(());
                }
            }
            accept = listener.accept() => {
                let (stream, peer) = match accept {
                    Ok(pair) => pair,
                    Err(err) => {
                        warn!(error = %err, "admin listener accept failed");
                        continue;
                    }
                };

                let metrics = metrics.clone();
                let in_flight_bytes = in_flight_bytes.clone();
                let ready = ready.clone();

                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |req| {
                        let metrics = metrics.clone();
                        let in_flight_bytes = in_flight_bytes.clone();
                        let ready = ready.clone();
                        async move { handle(req, metrics, in_flight_bytes, ready).await }
                    });

                    if let Err(err) = http1::Builder::new()
                        .serve_connection(io, service)
                        .await
                    {
                        debug!(peer = %peer, error = %err, "admin connection ended with error");
                    }
                });
            }
        }
    }
}

async fn handle(
    req: Request<Incoming>,
    metrics: Arc<Metrics>,
    in_flight_bytes: Arc<Semaphore>,
    ready: Arc<AtomicBool>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let response = match (req.method().as_str(), req.uri().path()) {
        ("GET", "/metrics") | ("HEAD", "/metrics") => {
            metrics.set_in_flight_bytes_available(in_flight_bytes.available_permits() as i64);
            match metrics::render(metrics.registry()) {
                Ok(body) => {
                    let mut response = Response::new(Full::new(Bytes::from(body)));
                    response.headers_mut().insert(
                        CONTENT_TYPE,
                        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
                    );
                    response
                }
                Err(err) => {
                    error!(error = %err, "failed to render metrics");
                    plain_response(StatusCode::INTERNAL_SERVER_ERROR, "metrics render failed")
                }
            }
        }
        ("GET", "/healthz") | ("HEAD", "/healthz") => plain_response(StatusCode::OK, "ok"),
        ("GET", "/readyz") | ("HEAD", "/readyz") => {
            if ready.load(Ordering::Acquire) {
                plain_response(StatusCode::OK, "ready")
            } else {
                plain_response(StatusCode::SERVICE_UNAVAILABLE, "not ready")
            }
        }
        _ => plain_response(StatusCode::NOT_FOUND, "not found"),
    };

    Ok(response)
}

fn plain_response(status: StatusCode, body: &'static str) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from_static(body.as_bytes())));
    *response.status_mut() = status;
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}
