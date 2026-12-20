use std::{
    convert::Infallible,
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use gantry::metrics::Metrics;
use http_body_util::Full;
use hyper::{
    Request, Response, StatusCode, body::Incoming, header, server::conn::http1, service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_util::sync::CancellationToken;

pub async fn serve(
    listener: TcpListener,
    ready: Arc<AtomicBool>,
    metrics: Metrics,
    stop: CancellationToken,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => {},
            incoming = listener.accept() => {
                let (stream, _) = incoming?;
                let ready = ready.clone();
                let metrics = metrics.clone();
                let stop = stop.clone();
                connections.spawn(async move {
                    let service = service_fn(|request| {
                        std::future::ready(Ok::<_, Infallible>(route(request, &ready, &metrics)))
                    });
                    let mut builder = http1::Builder::new();
                    let connection = builder
                        .timer(TokioTimer::new())
                        .header_read_timeout(Duration::from_secs(10))
                        .serve_connection(TokioIo::new(stream), service);
                    tokio::pin!(connection);
                    tokio::select! {
                        _ = &mut connection => (),
                        _ = stop.cancelled() => {
                            connection.as_mut().graceful_shutdown();
                            let _ = connection.await;
                        }
                    }
                });
            }
        }
    }
    drop(listener);
    while connections.join_next().await.is_some() {}
    Ok(())
}

fn route(
    request: Request<Incoming>,
    ready: &AtomicBool,
    metrics: &Metrics,
) -> Response<Full<Bytes>> {
    const TEXT: &str = "text/plain; charset=utf-8";
    let started = Instant::now();
    let path = request.uri().path();
    let (status, content_type, body) = match path {
        "/metrics" => (
            StatusCode::OK,
            "text/plain; version=0.0.4; charset=utf-8",
            metrics.render().into(),
        ),
        "/livez" => (StatusCode::OK, TEXT, Bytes::from_static(b"alive\n")),
        "/readyz" if ready.load(Ordering::Acquire) => {
            (StatusCode::OK, TEXT, Bytes::from_static(b"ready\n"))
        }
        "/readyz" => (
            StatusCode::SERVICE_UNAVAILABLE,
            TEXT,
            Bytes::from_static(b"controller has not started\n"),
        ),
        _ => (
            StatusCode::NOT_FOUND,
            TEXT,
            Bytes::from_static(b"404 page not found\n"),
        ),
    };
    let result = if status.as_u16() >= 400 {
        "failure"
    } else {
        "success"
    };
    let operation = if path == "/metrics" {
        "metrics"
    } else {
        "health"
    };
    let method = match request.method().as_str() {
        method @ ("GET" | "POST" | "PUT" | "PATCH" | "DELETE" | "HEAD" | "OPTIONS" | "CONNECT"
        | "TRACE") => method,
        _ => "other",
    };
    let labels = [
        ("method", method),
        ("operation", operation),
        ("result", result),
    ];
    metrics.add("gantry_http_requests_total", &labels, 1);
    metrics.observe(
        "gantry_http_request_duration_seconds",
        &labels,
        started.elapsed(),
    );
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header("x-correlation-id", correlation_id(&request))
        .body(Full::new(body))
        .expect("static server response headers")
}

fn correlation_id(request: &Request<Incoming>) -> String {
    let incoming = request
        .headers()
        .get("x-correlation-id")
        .and_then(|value| value.to_str().ok());
    if let Some(incoming) = incoming.filter(|id| {
        !id.is_empty()
            && id.len() <= 128
            && id.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-')
            })
    }) {
        return incoming.into();
    }
    let mut random = [0; 16];
    if getrandom::fill(&mut random).is_err() {
        return "correlation-unavailable".into();
    }
    random.iter().map(|byte| format!("{byte:02x}")).collect()
}
