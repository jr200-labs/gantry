use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Error, PROGRESS_RETRY, Reference, State, WorkloadExpectation, integer, string};
use crate::kubernetes::{Kubernetes, Resource};

pub(super) const DEPLOYMENTS: Resource = Resource::new("apps", "v1", "deployments");

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Observation {
    pub resource: Reference,
    pub state: State,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub image_version: String,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Progress {
    pub state: State,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub observed: Vec<Observation>,
    #[serde(skip)]
    pub retry_after: Duration,
}

pub async fn observe(
    client: &Kubernetes,
    expected: &[WorkloadExpectation],
    pin: Option<(&Reference, &str)>,
) -> Result<Progress, Error> {
    let mut result = Progress {
        state: State::Converged,
        message: "all expected workloads are available".into(),
        observed: Vec::with_capacity(expected.len()),
        retry_after: Duration::ZERO,
    };
    for expectation in expected {
        let reference = &expectation.resource;
        let resource = workload_resource(reference)?;
        let (ready, message, image_version) = match client
            .get(resource, Some(&reference.namespace), &reference.name)
            .await
        {
            Ok(object) => {
                let tag = pin
                    .filter(|(release, _)| {
                        release.namespace == reference.namespace
                            && release.name == reference.name
                            && reference.kind == "Deployment"
                    })
                    .map(|(_, tag)| tag);
                inspect_workload(&object, tag)
            }
            Err(error) if error.not_found() => {
                (false, "workload is not present".into(), String::new())
            }
            Err(error) => return Err(error.into()),
        };
        let state = if ready {
            State::Converged
        } else {
            result.state = State::Progressing;
            result.message.clone_from(&message);
            result.retry_after = PROGRESS_RETRY;
            State::Progressing
        };
        result.observed.push(Observation {
            resource: reference.clone(),
            state,
            message,
            image_version,
        });
    }
    Ok(result)
}

pub(super) fn workload_resource(reference: &Reference) -> Result<Resource, Error> {
    match (reference.api_version.as_str(), reference.kind.as_str()) {
        ("apps/v1", "Deployment") => Ok(DEPLOYMENTS),
        ("apps/v1", "StatefulSet") => Ok(Resource::new("apps", "v1", "statefulsets")),
        ("apps/v1", "DaemonSet") => Ok(Resource::new("apps", "v1", "daemonsets")),
        _ => Err(Error::UnsupportedResource {
            version: reference.api_version.clone(),
            kind: reference.kind.clone(),
        }),
    }
}

// Prefer the workload's named application container. A sidecar or chart
// version cannot establish which application release is running.
fn inspect_workload(object: &Value, expected: Option<&str>) -> (bool, String, String) {
    let (ready, message) = workload_ready(object);
    let containers = object
        .pointer("/spec/template/spec/containers")
        .and_then(Value::as_array);
    let image = containers
        .and_then(|cs| {
            cs.iter()
                .find(|c| c["name"] == object["metadata"]["name"])
                .or_else(|| (cs.len() == 1).then(|| &cs[0]))
        })
        .and_then(|c| c["image"].as_str())
        .unwrap_or("");
    let tag = image
        .split('@')
        .next()
        .unwrap_or("")
        .rsplit('/')
        .next()
        .and_then(|s| s.split_once(':'))
        .map_or("", |(_, v)| v);
    let serving = match string(object, "/kind") {
        "Deployment" => {
            integer(object, "/status/availableReplicas") > 0
                && integer(object, "/status/replicas") == integer(object, "/spec/replicas")
        }
        "StatefulSet" => integer(object, "/status/readyReplicas") > 0,
        "DaemonSet" => integer(object, "/status/numberAvailable") > 0,
        _ => false,
    };
    if let Some(expected) = expected
        && (tag != expected || !serving || !ready)
    {
        return (
            false,
            format!(
                "Waiting for {expected}; observed {} ({message})",
                if tag.is_empty() { "unknown" } else { tag }
            ),
            tag.into(),
        );
    }
    let running = if ready && serving { tag } else { "" };
    (ready, message, running.into())
}

fn workload_ready(object: &Value) -> (bool, String) {
    let observed = integer(object, "/status/observedGeneration");
    let generation = integer(object, "/metadata/generation");
    let current = observed >= generation;
    let desired = integer(object, "/spec/replicas");
    let updated = integer(object, "/status/updatedReplicas");
    let ready = integer(object, "/status/readyReplicas");
    match string(object, "/kind") {
        "Deployment" => {
            let available = integer(object, "/status/availableReplicas");
            (
                current && updated == desired && ready == desired && available == desired,
                format!(
                    "generation={observed}/{generation} replicas updated={updated} ready={ready} available={available} desired={desired}"
                ),
            )
        }
        "StatefulSet" => {
            let replicas = integer(object, "/status/currentReplicas");
            let current_revision = string(object, "/status/currentRevision");
            let update_revision = string(object, "/status/updateRevision");
            (
                current
                    && replicas == desired
                    && updated == desired
                    && ready == desired
                    && !current_revision.is_empty()
                    && current_revision == update_revision,
                format!(
                    "generation={observed}/{generation} replicas current={replicas} updated={updated} ready={ready} desired={desired} revision={current_revision}/{update_revision}"
                ),
            )
        }
        "DaemonSet" => {
            let desired = integer(object, "/status/desiredNumberScheduled");
            let updated = integer(object, "/status/updatedNumberScheduled");
            let ready = integer(object, "/status/numberReady");
            let available = integer(object, "/status/numberAvailable");
            (
                current
                    && desired > 0
                    && updated == desired
                    && ready == desired
                    && available == desired,
                format!(
                    "generation={observed}/{generation} nodes updated={updated} ready={ready} available={available} desired={desired}"
                ),
            )
        }
        kind => (false, format!("unsupported workload kind {kind:?}")),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn healthy_old_image_does_not_satisfy_a_pinned_rollout() {
        let mut object = json!({
            "kind":"Deployment","metadata":{"name":"broker","generation":45},
            "spec":{"replicas":1,"template":{"spec":{"containers":[
                {"name":"sidecar","image":"example/sidecar:v1.8.2"},
                {"name":"broker","image":"registry:5000/broker:v1.8.1"}]}}},
            "status":{"observedGeneration":45,"replicas":1,"readyReplicas":1,"availableReplicas":1,"updatedReplicas":1}
        });
        let pin = Some("v1.8.2");
        let (ready, detail, version) = inspect_workload(&object, pin);
        assert!(!ready && detail.contains("v1.8.2"));
        assert_eq!(version, "v1.8.1");
        assert!(inspect_workload(&object, None).0);
        object["spec"]["template"]["spec"]["containers"][1]["image"] =
            json!("registry:5000/broker:v1.8.2@sha256:abcdef");
        object["metadata"]["generation"] = json!(46);
        assert!(!inspect_workload(&object, pin).0);
        object["status"]["observedGeneration"] = json!(46);
        assert!(inspect_workload(&object, pin).0);
    }

    #[test]
    fn stateful_set_requires_current_generation_and_matching_revision() {
        let mut object = json!({
            "kind": "StatefulSet", "metadata": {"generation": 2}, "spec": {"replicas": 1},
            "status": {"observedGeneration": 1, "currentReplicas": 1, "updatedReplicas": 1,
                "readyReplicas": 1, "currentRevision": "old", "updateRevision": "new"}
        });
        assert!(!workload_ready(&object).0);
        object["status"]["observedGeneration"] = json!(2);
        assert!(!workload_ready(&object).0);
        object["status"]["currentRevision"] = json!("new");
        assert!(workload_ready(&object).0);
    }

    #[test]
    fn deployment_can_scale_to_zero_but_daemon_set_needs_scheduled_nodes() {
        let mut object = json!({
            "kind": "Deployment", "metadata": {"generation": 1}, "spec": {"replicas": 0},
            "status": {"observedGeneration": 1}
        });
        assert!(workload_ready(&object).0);
        object["kind"] = json!("DaemonSet");
        assert!(!workload_ready(&object).0);
        object["status"] = json!({"observedGeneration": 1, "desiredNumberScheduled": 1,
            "updatedNumberScheduled": 1, "numberReady": 1, "numberAvailable": 1});
        assert!(workload_ready(&object).0);
    }
}
