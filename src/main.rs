use std::{
    io,
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use chrono::Utc;
use gantry::{
    delivery::{
        Phase,
        controller::{Poll, Reconciler},
    },
    kubernetes::Kubernetes,
    metrics::Metrics,
};
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
};
use tokio_util::sync::CancellationToken;

mod config;
mod lease;
mod web;

const POLL_INTERVAL: Duration = Duration::from_secs(2);

#[tokio::main]
async fn main() -> ExitCode {
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("--help")) {
        println!("Gantry Kubernetes delivery controller");
        return ExitCode::SUCCESS;
    }
    let level = match config::log_level() {
        Ok(level) => level,
        Err(error) => {
            eprintln!("gantry stopped: {error}");
            return ExitCode::FAILURE;
        }
    };
    tracing_subscriber::fmt()
        .json()
        .with_current_span(false)
        .with_span_list(false)
        .with_max_level(level)
        .with_target(false)
        .init();
    if let Err(error) = run().await {
        tracing::error!(%error, "gantry stopped");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> config::Result<()> {
    let config = config::Config::load()?;
    let kube = Kubernetes::in_cluster(Duration::from_secs(30))
        .map_err(|error| io::Error::other(format!("configure Kubernetes client: {error}")))?;
    let writer = kube.fenced(std::env::var("POD_NAMESPACE")?, std::env::var("POD_UID")?);
    let cluster = match std::env::var("DELIVERY_ROLE").as_deref() {
        Ok("cluster") => true,
        Ok("application") => false,
        _ => return Err("expected explicit delivery role".into()),
    };
    let delivery = Reconciler::new(&writer, config::verifier()?)?.cluster_executor(cluster);
    let listener = TcpListener::bind(&config.listen).await?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    tracing::info!(
        listen = %listener.local_addr()?,
        namespaces = "all",
        drivers = "flux,flux-cluster",
        retention_seconds = config.retention.as_secs_f64(),
        "gantry started"
    );
    let stop = CancellationToken::new();
    let shutdown = stop.clone();
    let signals = tokio::spawn(async move {
        tokio::select! {
            _ = interrupt.recv() => (),
            _ = terminate.recv() => (),
        }
        shutdown.cancel();
    });
    let result = serve(
        Some(&kube),
        listener,
        delivery,
        config.retention,
        config.shutdown_timeout,
        &stop,
    )
    .await;
    signals.abort();
    result
}

async fn serve(
    lock: Option<&Kubernetes>,
    listener: TcpListener,
    delivery: Reconciler<'_>,
    retention: Duration,
    shutdown_timeout: Duration,
    stop: &CancellationToken,
) -> config::Result<()> {
    let metrics = Metrics::default();
    let delivery = delivery.with_metrics(metrics.clone());
    let ready = Arc::new(AtomicBool::new(false));
    let http = web::serve(listener, ready.clone(), metrics.clone(), stop.clone());
    tokio::pin!(http);

    let controllers = async {
        loop {
            let started = std::time::Instant::now();
            let work = delivery.poll(retention, || ready.store(true, Ordering::Release));
            let report = match lock {
                Some(client) => lease::guard(client, work).await?,
                None => Some(work.await),
            };
            if let Some(result) = report {
                ready.store(result.is_ok(), Ordering::Release);
                observe_poll(&metrics, started.elapsed(), result);
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
        #[allow(unreachable_code)]
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    };
    let result = tokio::select! {
        result = &mut http => {
            stop.cancel();
            return result.map_err(Into::into);
        }
        result = controllers => result,
        _ = stop.cancelled() => Ok(()),
    };
    ready.store(false, Ordering::Release);
    stop.cancel();
    match tokio::time::timeout(shutdown_timeout, &mut http).await {
        Ok(Err(error)) => tracing::warn!(%error, "shut down supervisor HTTP server"),
        Err(_) => tracing::warn!(?shutdown_timeout, "graceful shutdown timed out"),
        Ok(Ok(())) => {}
    }
    result
}

fn observe_poll(
    metrics: &Metrics,
    duration: Duration,
    poll: Result<Poll, gantry::delivery::controller::Error>,
) {
    let result = if poll.is_ok() { "success" } else { "failure" };
    let labels = [("result", result)];
    metrics.add("gantry_polls_total", &labels, 1);
    metrics.observe("gantry_poll_duration_seconds", &labels, duration);
    match poll {
        Ok(poll) => {
            metrics.add("gantry_runs_scanned_total", &[], poll.scanned as u64);
            for phase in [
                Phase::Pending,
                Phase::Reconciling,
                Phase::Verifying,
                Phase::VerifyingApplication,
                Phase::RollingBack,
                Phase::VerifyingRollback,
                Phase::Succeeded,
                Phase::RolledBack,
                Phase::Failed,
                Phase::TimedOut,
            ] {
                let label = format!("{phase:?}").to_ascii_lowercase();
                metrics.set(
                    "gantry_delivery_runs",
                    &[("phase", &label)],
                    *poll.phase_counts.get(&phase).unwrap_or(&0) as f64,
                );
            }
            for reconciliation in poll.reconciliations {
                let phase = format!("{:?}", reconciliation.phase);
                let result = if reconciliation.succeeded {
                    "success"
                } else {
                    "failure"
                };
                let labels = [("phase", phase.as_str()), ("result", result)];
                metrics.add("gantry_reconciliations_total", &labels, 1);
                metrics.observe(
                    "gantry_reconciliation_duration_seconds",
                    &labels,
                    reconciliation.duration,
                );
                if reconciliation.succeeded {
                    metrics.set(
                        "gantry_last_success_timestamp_seconds",
                        &[],
                        Utc::now().timestamp() as f64,
                    );
                }
            }
            tracing::debug!(
                namespace = "all",
                runs = poll.scanned,
                result,
                duration_ms = duration.as_millis() as u64,
                "Delivery Run poll completed"
            );
        }
        Err(error) => {
            metrics.add("gantry_runs_scanned_total", &[], 0);
            tracing::error!(namespace = "all", runs = 0, result, duration_ms = duration.as_millis() as u64, %error, "Delivery Run poll completed");
        }
    }
}
#[cfg(test)]
mod tests {
    use std::{convert::Infallible, sync::Arc};

    use bytes::Bytes;
    use gantry::delivery::event_probe::Verifier;
    use http_body_util::Full;
    use hyper::{Request, Response, body::Incoming, server::conn::http1, service::service_fn};
    use hyper_util::rt::TokioIo;
    use tokio::sync::Notify;
    use zeroize::Zeroizing;

    use super::*;

    #[test]
    fn supervisor_poll_emits_contract_metrics_and_structured_event() {
        let output = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .json()
            .with_writer(output.reopen().unwrap())
            .finish();
        let metrics = Metrics::default();
        tracing::subscriber::with_default(subscriber, || {
            observe_poll(&metrics, Duration::from_millis(5), Ok(Poll::default()));
        });
        let rendered = metrics.render();
        for sample in [
            "gantry_polls_total{result=\"success\"} 1",
            "gantry_poll_duration_seconds_count{result=\"success\"} 1",
            "gantry_runs_scanned_total 0",
        ] {
            assert!(rendered.contains(sample), "missing metric {sample}");
        }
        let output = std::fs::read_to_string(output.path()).unwrap();
        let event: serde_json::Value = serde_json::from_str(&output).unwrap();
        let fields = &event["fields"];
        assert_eq!(fields["message"], "Delivery Run poll completed");
        assert_eq!(fields["namespace"], "all");
        assert_eq!(fields["runs"], 0);
        assert_eq!(fields["result"], "success");
    }

    #[tokio::test]
    async fn service_waits_for_kubernetes_before_ready_and_drains_on_shutdown() {
        let kubernetes = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", kubernetes.local_addr().unwrap());
        let respond = Arc::new(Notify::new());
        let gate = respond.clone();
        let api = tokio::spawn(async move {
            let (stream, _) = kubernetes.accept().await.unwrap();
            http1::Builder::new()
                .serve_connection(
                    TokioIo::new(stream),
                    service_fn(|request: Request<Incoming>| {
                        let gate = gate.clone();
                        async move {
                            match request.uri().path() {
                                "/apis/gantry.jr200-labs.github.io/v1alpha1/deliveryruns" => {
                                    gate.notified().await
                                }
                                "/apis/gantry.jr200-labs.github.io/v1alpha1/gantrypolicies" => {}
                                path => panic!("unexpected path {path}"),
                            }
                            Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(
                                b"{\"items\":[]}",
                            ))))
                        }
                    }),
                )
                .await
                .unwrap();
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let service_stop = stop.clone();
        let server = tokio::spawn(async move {
            let kube = Kubernetes::new(&endpoint, None, None, Duration::from_secs(3)).unwrap();
            let application =
                Verifier::new(String::new(), Zeroizing::default(), Duration::from_secs(2)).unwrap();
            let reconciler = Reconciler::new(&kube, application).unwrap();
            serve(
                None,
                listener,
                reconciler,
                Duration::from_secs(3600),
                Duration::from_secs(1),
                &service_stop,
            )
            .await
            .unwrap();
        });
        let client = reqwest::Client::new();
        let live = client
            .get(format!("{url}/livez"))
            .header("x-correlation-id", "fixture:live")
            .send()
            .await
            .unwrap();
        assert_eq!(live.status(), 200);
        assert_eq!(live.headers()["x-correlation-id"], "fixture:live");
        assert_eq!(live.text().await.unwrap(), "alive\n");
        let ready = client.get(format!("{url}/readyz")).send().await.unwrap();
        assert_eq!(ready.status(), 503);
        assert_eq!(ready.text().await.unwrap(), "controller has not started\n");

        respond.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let ready = client.get(format!("{url}/readyz")).send().await.unwrap();
                if ready.status() == 200 {
                    assert_eq!(ready.text().await.unwrap(), "ready\n");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let metrics = client.get(format!("{url}/metrics")).send().await.unwrap();
        assert_eq!(
            metrics.headers()["content-type"],
            "text/plain; version=0.0.4; charset=utf-8"
        );
        let body = metrics.text().await.unwrap();
        assert!(body.contains("gantry_polls_total{result=\"success\"} 1\n"));
        let failures = body.lines()
            .find_map(|line| line.strip_prefix("gantry_http_requests_total{method=\"GET\",operation=\"health\",result=\"failure\"} "))
            .and_then(|sample| sample.parse::<u64>().ok());
        assert!(failures.is_some_and(|count| count >= 1));
        assert!(body.contains("gantry_delivery_runs{phase=\"pending\"} 0\n"));
        stop.cancel();
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        api.abort();
        assert!(client.get(format!("{url}/livez")).send().await.is_err());
    }
}
