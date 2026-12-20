use gantry::{
    delivery::{RUNS, controller::Reconciler, event_probe::Verifier},
    kubernetes::Kubernetes,
};
use std::{path::PathBuf, time::Duration};

#[tokio::test]
#[ignore = "run via tests/admission.sh with a disposable Kubernetes API server"]
async fn reconcile_as_operator() {
    let root = PathBuf::from(std::env::var("DELIVERY_ENVTEST").unwrap());
    let timeout = Duration::from_secs(5);
    let kube = Kubernetes::new(
        "https://127.0.0.1:16443",
        Some(root.join("operator")),
        Some(&root.join("server.crt")),
        timeout,
    )
    .unwrap();
    let verifier = Verifier::new(String::new(), Default::default(), timeout).unwrap();
    let controller = Reconciler::new(&kube, verifier).unwrap();
    let steps = match std::env::var("ACK").as_deref() {
        Ok("stale") => vec![("c-2", "Reconciling")],
        Ok(_) => vec![("c-2", "Verifying"), ("c-2", "Succeeded")],
        Err(_) => vec![("c-1", "Failed"), ("c-2", "Reconciling")],
    };
    for (name, expected) in steps {
        controller
            .reconcile("apps", name, chrono::Utc::now())
            .await
            .unwrap();
        let run = kube.get(RUNS, Some("apps"), name).await.unwrap();
        assert_eq!(run["status"]["phase"], expected, "{run}");
    }
}
