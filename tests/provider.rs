use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};

use gantry::kubernetes::Kubernetes;
use serde_json::{Value, json};

fn read(stream: &TcpStream) -> (String, String, Value) {
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut request = String::new();
    reader.read_line(&mut request).unwrap();
    let mut headers = String::new();
    let mut length = 0;
    loop {
        let mut line = String::new();
        assert_ne!(reader.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((key, value)) = line.trim_end().split_once(':')
            && key.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().unwrap();
        }
        headers.push_str(&line);
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    (
        request.trim_end().to_owned(),
        headers,
        if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body).unwrap()
        },
    )
}

fn respond(mut stream: &TcpStream, status: &str, body: Value) {
    let body = body.to_string();
    write!(stream, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
}

fn accept(listener: &TcpListener) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match listener.accept() {
            Ok((stream, _)) => return stream,
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("waiting for API request: {error}"),
        }
    }
}

#[tokio::test]
async fn flux_release_reads_running_image_and_layered_helm_values() {
    use gantry::delivery::{Reference, Target, flux};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let deployment = json!({
        "apiVersion": "apps/v1", "kind":"Deployment",
        "metadata":{"namespace":"agents","name":"sample"},
        "spec":{"template":{"spec":{
            "initContainers":[{"name":"init","image":"init:v1"}],
            "containers":[{"name":"sample","image":"ghcr.io/example/sample:v53"}]
        }}}
    });
    let release = json!({
        "kind":"HelmRelease","metadata":{"namespace":"agents","name":"sample","generation":4},
        "spec":{
            "chart":{"spec":{"version":"9.3.1"}},
            "values":{"deployment":{"image":{"tag":"v52"}}},
            "valuesFrom":[
                {"kind":"ConfigMap","name":"default"},
                {"kind":"ConfigMap","name":"environment","valuesKey":"custom.yaml"},
                {"kind":"ConfigMap","name":"optional","optional":true}
            ]
        },
        "status":{"history":[{"appVersion":"9.3.1"}]}
    });
    let api = thread::spawn(move || {
        let selector = "?labelSelector=app.kubernetes.io%2Finstance%3Dsample";
        let requests = [
            (
                "/apis/helm.toolkit.fluxcd.io/v2/namespaces/agents/helmreleases/sample".into(),
                "200 OK",
                release,
            ),
            (
                "/apis/apps/v1/namespaces/agents/deployments/sample".into(),
                "200 OK",
                deployment.clone(),
            ),
            (
                "/api/v1/namespaces/agents/configmaps/default".into(),
                "200 OK",
                json!({"data":{"values.yaml":"deployment:\n  image:\n    tag: v54\n"}}),
            ),
            (
                "/api/v1/namespaces/agents/configmaps/environment".into(),
                "200 OK",
                json!({"data":{"custom.yaml":"deployment:\n  image:\n    tag: v55\n"}}),
            ),
            (
                "/api/v1/namespaces/agents/configmaps/optional".into(),
                "404 Not Found",
                json!({"reason":"NotFound"}),
            ),
            (
                format!("/apis/apps/v1/namespaces/agents/deployments{selector}"),
                "200 OK",
                json!({"items":[deployment]}),
            ),
            (
                format!("/apis/apps/v1/namespaces/agents/statefulsets{selector}"),
                "200 OK",
                json!({"items":[]}),
            ),
            (
                format!("/apis/apps/v1/namespaces/agents/daemonsets{selector}"),
                "200 OK",
                json!({"items":[]}),
            ),
            (
                format!("/apis/batch/v1/namespaces/agents/jobs{selector}"),
                "200 OK",
                json!({"items":[]}),
            ),
            (
                format!("/apis/batch/v1/namespaces/agents/cronjobs{selector}"),
                "404 Not Found",
                json!({"reason":"NotFound"}),
            ),
            (
                format!("/api/v1/namespaces/agents/configmaps{selector}"),
                "200 OK",
                json!({"items":[]}),
            ),
        ];
        for (path, status, body) in requests {
            let stream = accept(&listener);
            assert_eq!(read(&stream).0, format!("GET {path} HTTP/1.1"));
            respond(&stream, status, body);
        }
    });
    let client = Kubernetes::new(&url, None, None, Duration::from_secs(3)).unwrap();
    let target = Target {
        resource: Reference {
            api_version: "helm.toolkit.fluxcd.io/v2".into(),
            kind: "HelmRelease".into(),
            namespace: "agents".into(),
            name: "sample".into(),
        },
        ..Target::default()
    };
    let release = flux::release(&client, &target).await.unwrap();
    api.join().unwrap();
    assert_eq!(release.current, "v53");
    assert_eq!(release.target, "v52");
    assert_eq!(release.resources.len(), 1);
    assert_eq!(release.resources[0].images[0].container, "init");
    assert_eq!(
        release.resources[0].images[1].image,
        "ghcr.io/example/sample:v53"
    );
}

#[tokio::test]
async fn flux_logical_target_snapshots_only_its_inventory_workload() {
    use gantry::delivery::{Reference, Target, WorkloadExpectation, flux};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let api = thread::spawn(move || {
        let stream = accept(&listener);
        assert_eq!(
            read(&stream).0,
            "GET /apis/kustomize.toolkit.fluxcd.io/v1/namespaces/flux-system/kustomizations/services HTTP/1.1"
        );
        respond(
            &stream,
            "200 OK",
            json!({
                "kind":"Kustomization","metadata":{"name":"services","namespace":"flux-system","generation":107},
                "status":{"lastAppliedRevision":"main@sha1:abc","lastAttemptedRevision":"main@sha1:def"}
            }),
        );

        let stream = accept(&listener);
        assert_eq!(
            read(&stream).0,
            "GET /apis/apps/v1/namespaces/data-team/statefulsets/xtdb HTTP/1.1"
        );
        respond(
            &stream,
            "200 OK",
            json!({
                "kind":"StatefulSet","metadata":{"name":"xtdb","namespace":"data-team"},
                "spec":{"template":{"spec":{"containers":[{"name":"xtdb","image":"ghcr.io/xtdb/xtdb-aws:2.2.0-rc1"}]}}}
            }),
        );
    });
    let client = Kubernetes::new(&url, None, None, Duration::from_secs(3)).unwrap();
    let workload = Reference {
        api_version: "apps/v1".into(),
        kind: "StatefulSet".into(),
        namespace: "data-team".into(),
        name: "xtdb".into(),
    };
    let target = Target {
        name: workload.name.clone(),
        namespace: workload.namespace.clone(),
        resource: Reference {
            api_version: "kustomize.toolkit.fluxcd.io/v1".into(),
            kind: "Kustomization".into(),
            namespace: "flux-system".into(),
            name: "services".into(),
        },
        verify: vec![WorkloadExpectation {
            resource: workload.clone(),
            mode: "Complete".into(),
        }],
        ..Target::default()
    };
    let release = flux::release(&client, &target).await.unwrap();
    api.join().unwrap();
    assert_eq!(release.current, "main@sha1:abc");
    assert_eq!(release.target, "main@sha1:def");
    assert_eq!(release.resources.len(), 1);
    assert_eq!(release.resources[0].resource, workload);
    assert_eq!(
        release.resources[0].images[0].image,
        "ghcr.io/xtdb/xtdb-aws:2.2.0-rc1"
    );
}

#[tokio::test]
async fn flux_cluster_gates_reconciliation_and_fails_closed_on_approved_config_drift() {
    use gantry::delivery::{State, flux::cluster};

    const CONFIG: &str = "/api/v1/namespaces/agents/configmaps/gantry-cluster-rollout";
    const SOURCE: &str = "/apis/source.toolkit.fluxcd.io/v1";
    const KUSTOMIZE: &str = "/apis/kustomize.toolkit.fluxcd.io/v1";
    const HELM: &str = "/apis/helm.toolkit.fluxcd.io/v2";
    const RUN: &str = "cluster-1";
    const REQUEST: &str = "gantry.jr200-labs.github.io/cluster-rollout";
    const RESET: &str = "gantry.jr200-labs.github.io/cluster-reset";
    const BOOTSTRAP: &str = "gantry.jr200-labs.github.io/cluster-bootstrap";
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let api = thread::spawn(move || {
        let get = |path: &str, response: Value| {
            let stream = accept(&listener);
            assert_eq!(read(&stream).0, format!("GET {path} HTTP/1.1"));
            respond(&stream, "200 OK", response);
        };
        let probe = |path: &str, status: &str, response: Value| {
            let stream = accept(&listener);
            assert_eq!(read(&stream).0, format!("GET {path} HTTP/1.1"));
            respond(&stream, status, response);
        };
        let patch = |path: &str, uid: &str, reset: bool| {
            let stream = accept(&listener);
            let (request, headers, body) = read(&stream);
            assert_eq!(request, format!("PATCH {path} HTTP/1.1"));
            assert!(headers.contains("application/merge-patch+json"));
            let metadata = &body["metadata"];
            let annotations = &metadata["annotations"];
            assert_eq!(metadata["uid"], uid);
            assert_eq!(metadata["resourceVersion"], "50");
            assert_eq!(annotations[REQUEST], RUN);
            assert_eq!(annotations["reconcile.fluxcd.io/requestedAt"], RUN);
            if reset {
                assert_eq!(annotations[RESET], RUN);
                assert_eq!(annotations["reconcile.fluxcd.io/resetAt"], RUN);
            } else {
                assert!(annotations.get(RESET).is_none());
            }
            respond(&stream, "200 OK", body);
        };
        let config = json!({
            "metadata": {"uid":"config-uid"},
            "data": {"environment":"prod","artifact-host":"source-controller.flux-system.svc","excluded-namespaces":"kube-system"}
        });
        get(CONFIG, config.clone());
        let ready = json!({
            "lastHandledReconcileAt": RUN, "observedGeneration":2,
            "conditions":[{"type":"Ready","status":"True"}],
            "artifact":{"revision":"main@sha1:abc"},
        });
        let fixture = |kind: &str, namespace: &str, name: &str| {
            json!({
                "kind":kind, "metadata":{"namespace":namespace,"name":name,
                    "uid":format!("{name}-uid"),"generation":2,"resourceVersion":"50"},
            })
        };
        let mut root = fixture("GitRepository", "flux-system", "flux-system");
        let mut secrets = fixture("Kustomization", "flux-system", "secrets");
        let mut services = fixture("Kustomization", "flux-system", "services");
        let mut stalled = fixture("HelmRelease", "apps", "stalled");
        stalled["status"] = json!({"conditions":[{"type":"Stalled","status":"True"}]});
        let mut disabled = fixture("HelmRelease", "apps", "disabled");
        disabled["metadata"]["labels"] = json!({"gantry.jr200-labs.github.io/rollout":"disabled"});
        let excluded = fixture("HelmRelease", "kube-system", "excluded");
        let mut oci_reference = fixture("HelmRepository", "apps", "oci-reference");
        oci_reference["spec"] = json!({"type":"oci"});
        let mut added = fixture("HelmRelease", "apps", "new");
        for cycle in 0..6 {
            get(CONFIG, config.clone());
            get(
                &format!("{SOURCE}/gitrepositories"),
                json!({"items":[root]}),
            );
            probe(
                &format!("{SOURCE}/ocirepositories"),
                "404 Not Found",
                json!({"reason":"NotFound"}),
            );
            get(
                &format!("{SOURCE}/helmrepositories"),
                json!({"items":[oci_reference]}),
            );
            get(&format!("{SOURCE}/buckets"), json!({"items":[]}));
            get(&format!("{SOURCE}/helmcharts"), json!({"items":[]}));
            get(
                &format!("{KUSTOMIZE}/kustomizations"),
                json!({"items":[services, secrets]}),
            );
            let mut releases = vec![stalled.clone(), disabled.clone(), excluded.clone()];
            if cycle >= 4 {
                releases.push(added.clone());
            }
            get(&format!("{HELM}/helmreleases"), json!({"items":releases}));
            match cycle {
                0 => {
                    patch(
                        &format!("{SOURCE}/namespaces/flux-system/gitrepositories/flux-system"),
                        "flux-system-uid",
                        false,
                    );
                    patch(
                        &format!("{HELM}/namespaces/apps/helmreleases/stalled"),
                        "stalled-uid",
                        true,
                    );
                    root["metadata"]["annotations"] = json!({(REQUEST):RUN});
                    stalled["metadata"]["annotations"] = json!({(REQUEST):RUN,(RESET):RUN});
                }
                2 => {
                    root["status"] = ready.clone();
                    secrets["metadata"]["annotations"] = json!({(BOOTSTRAP):RUN});
                    services["metadata"]["annotations"] = json!({(BOOTSTRAP):RUN});
                }
                3 => {
                    patch(
                        &format!("{KUSTOMIZE}/namespaces/flux-system/kustomizations/secrets"),
                        "secrets-uid",
                        false,
                    );
                    secrets["metadata"]["annotations"][REQUEST] = json!(RUN);
                    secrets["status"] = ready.clone();
                    services["metadata"]["annotations"][REQUEST] = json!(RUN);
                    services["status"] = ready.clone();
                    stalled["status"] = ready.clone();
                    stalled["status"]["lastHandledResetAt"] = json!(RUN);
                }
                4 => {
                    patch(
                        &format!("{HELM}/namespaces/apps/helmreleases/new"),
                        "new-uid",
                        false,
                    );
                    added["metadata"]["annotations"] = json!({(REQUEST):RUN});
                    added["status"] = ready.clone();
                }
                _ => {}
            }
        }
        probe(
            CONFIG,
            "503 Service Unavailable",
            json!({"reason":"ServiceUnavailable"}),
        );
        let mut changed = config;
        changed["data"]["excluded-namespaces"] = json!("different");
        get(CONFIG, changed);
    });
    let client = Kubernetes::new(&url, None, None, Duration::from_secs(3)).unwrap();
    let driver = cluster::Driver::new(&client).unwrap();
    let target = driver.discover().await.unwrap();
    assert_eq!(target.generation, 1);
    let receipt = driver.trigger(&target, RUN).await.unwrap();
    assert_eq!(receipt.driver, cluster::DRIVER);
    assert_eq!(receipt.data, json!({"requestedAt":RUN}));
    assert_eq!(driver.trigger(&target, RUN).await.unwrap(), receipt);
    for expected in [
        "syncing Kubernetes delivery sources",
        "syncing cluster bootstrap secrets",
        "Kubernetes cluster sync: 4/5 resources ready",
    ] {
        let progress = driver.observe(&target, &receipt).await.unwrap();
        assert_eq!(progress.state, State::Progressing);
        assert_eq!(progress.message, expected);
    }
    let progress = driver.observe(&target, &receipt).await.unwrap();
    assert_eq!(progress.state, State::Converged);
    assert_eq!(progress.observed_revision, "main@sha1:abc");
    assert!(matches!(
        driver.observe(&target, &receipt).await,
        Err(cluster::Error::Kubernetes(_))
    ));
    let drift = driver.observe(&target, &receipt).await.unwrap();
    assert_eq!(drift.state, State::Failed);
    assert!(drift.permanent_failure);
    assert_eq!(
        drift.message,
        "IaC cluster rollout configuration changed after approval"
    );
    api.join().unwrap();
}

#[tokio::test]
async fn event_probe_distinguishes_stale_releases_unavailability_and_incompatible_state() {
    use gantry::delivery::{ApplicationVerification, State, event_probe::Verifier};
    use zeroize::Zeroizing;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let api = thread::spawn(move || {
        let verified = |revision: &str, state: &str| {
            json!({
                "release": revision,
                "event": {"id":"fixture","timestamp":"2026-11-27T17:01:03+01:00",
                    "kind":"ConversationStateUpdateEvent","key":"execution_status","value":state}
            })
        };
        for (status, body) in [
            ("503 Service Unavailable", Value::Null),
            ("200 OK", verified("previous", "running")),
            ("403 Forbidden", Value::Null),
            ("200 OK", verified("expected", "unknown")),
            ("200 OK", verified("expected", "running")),
        ] {
            let stream = accept(&listener);
            let (request, headers, _) = read(&stream);
            assert_eq!(request, "GET /api/gantry/rollout-verification HTTP/1.1");
            assert!(headers.contains("x-session-api-key: target-key\r\n"));
            assert!(headers.contains("x-gantry-delivery-run: run-id\r\n"));
            assert!(headers.contains("x-gantry-release: expected\r\n"));
            respond(&stream, status, body);
        }
    });
    let verifier = Verifier::new(
        url,
        Zeroizing::new("target-key".into()),
        Duration::from_secs(3),
    )
    .unwrap();
    let mut application = ApplicationVerification {
        verifier: "event-probe".into(),
        data: Value::Null,
        ..ApplicationVerification::default()
    };
    for (expected_state, expected_message) in [
        (State::Progressing, "Event probe is temporarily unavailable"),
        (
            State::Progressing,
            "Event probe has not observed the deployed release",
        ),
        (State::Failed, "Event probe authentication failed"),
        (
            State::Failed,
            "Event probe Conversation execution state is incompatible",
        ),
        (State::Converged, "Event contract verified"),
    ] {
        let progress = verifier.verify(&application, "run-id", "expected").await;
        assert_eq!(progress.state, expected_state);
        assert_eq!(progress.message, expected_message);
        assert_eq!(progress.permanent_failure, expected_state == State::Failed);
    }
    api.join().unwrap();
    application.data["probePath"] = json!("https://other-origin.invalid/health");
    let progress = verifier.verify(&application, "run-id", "expected").await;
    assert_eq!(progress.state, State::Failed);
    assert_eq!(
        progress.message,
        "Event probe verification overrides are disabled"
    );
}

#[tokio::test]
async fn supervisor_retention_bounds_deletes_and_pins_the_listed_resource_version() {
    use gantry::delivery::{Phase, controller::Reconciler, event_probe::Verifier};
    use zeroize::Zeroizing;

    const PREFIX: &str = "/apis/gantry.jr200-labs.github.io/v1alpha1";
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let api = thread::spawn(move || {
        let stream = accept(&listener);
        assert_eq!(
            read(&stream).0,
            format!("GET {PREFIX}/deliveryruns HTTP/1.1")
        );
        let runs: Vec<_> = (0..12).map(|index| json!({
            "metadata":{"namespace":"agents","name":format!("failed-{index}"),"uid":format!("uid-{index}"),"resourceVersion":"41"},
            "status":{"phase":"Failed","completedAt":"2020-01-01T00:00:00Z"},
        })).collect();
        respond(&stream, "200 OK", json!({"items":runs}));
        let stream = accept(&listener);
        assert_eq!(
            read(&stream).0,
            format!("GET {PREFIX}/gantrypolicies HTTP/1.1")
        );
        respond(&stream, "200 OK", json!({"items":[]}));
        for index in [0, 1, 10, 11, 2, 3, 4, 5, 6, 7] {
            let stream = accept(&listener);
            let (request, _, body) = read(&stream);
            assert_eq!(
                request,
                format!("DELETE {PREFIX}/namespaces/agents/deliveryruns/failed-{index} HTTP/1.1")
            );
            assert_eq!(
                body["preconditions"],
                json!({"uid":format!("uid-{index}"),"resourceVersion":"41"})
            );
            let (status, reason) = match index {
                0 => ("409 Conflict", Some("Conflict")),
                1 => ("404 Not Found", Some("NotFound")),
                _ => ("200 OK", None),
            };
            respond(&stream, status, json!({"kind":"Status","reason":reason}));
        }
    });
    let client = Kubernetes::new(&url, None, None, Duration::from_secs(3)).unwrap();
    let verifier =
        Verifier::new(String::new(), Zeroizing::default(), Duration::from_secs(3)).unwrap();
    let controller = Reconciler::new(&client, verifier).unwrap();
    let report = controller.poll(Duration::ZERO, || {}).await.unwrap();
    assert_eq!(report.scanned, 12);
    assert_eq!(report.phase_counts[&Phase::Failed], 12);
    assert_eq!(report.pruned, 9);
    assert!(report.reconciliations.is_empty());
    api.join().unwrap();
}
