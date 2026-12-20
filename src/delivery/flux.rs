use std::time::Duration;

pub mod cluster;
mod discovery;
mod release;
pub use discovery::{discover, supports_namespace};
pub use release::release;

use chrono::{SecondsFormat, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::workload::DEPLOYMENTS;
use super::{Error, Progress, Receipt, Reference, State, Target, integer, string};
use crate::kubernetes::{Kubernetes, Resource};

const DRIVER: &str = "flux";
const RUN: &str = "gantry.jr200-labs.github.io/delivery-run";

const REQUESTED: &str = "reconcile.fluxcd.io/requestedAt";
const RESET: &str = "reconcile.fluxcd.io/resetAt";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Request {
    requested_at: String,
    #[serde(default)]
    reset_at: String,
}

pub fn valid_image_tag(tag: &str) -> bool {
    !tag.is_empty()
        && tag.len() <= 128
        && tag.bytes().enumerate().all(|(i, b)| {
            b.is_ascii_alphanumeric() || b == b'_' || (i > 0 && matches!(b, b'.' | b'-'))
        })
}

pub fn expected_version(target: &Target) -> Option<&str> {
    target.driver_config.get("expectedVersion")?.as_str()
}

pub fn validate(target: &Target) -> Result<(), Error> {
    if target.resource.namespace.is_empty() || target.resource.name.is_empty() {
        return Err(Error::Invalid(
            "delivery resource namespace and name are required",
        ));
    }
    if let Some(value) = target.driver_config.get("expectedVersion")
        && !(value.as_str().is_some_and(valid_image_tag)
            && target.driver == DRIVER
            && target.resource.kind == "HelmRelease"
            && target.verify.iter().any(|w| {
                w.resource.kind == "Deployment"
                    && w.resource.name == target.resource.name
                    && w.resource.namespace == target.resource.namespace
            }))
    {
        return Err(Error::Invalid(
            "a version pin requires an image tag and a HelmRelease with a matching Deployment",
        ));
    }
    resource(&target.resource)?;
    Ok(())
}

fn resource(reference: &Reference) -> Result<Resource, Error> {
    match reference.kind.as_str() {
        "Kustomization" if reference.api_version != "kustomize.toolkit.fluxcd.io/v1" => Err(
            Error::Invalid("Flux Kustomization must use kustomize.toolkit.fluxcd.io/v1"),
        ),
        "HelmRelease" if reference.api_version != "helm.toolkit.fluxcd.io/v2" => Err(
            Error::Invalid("Flux HelmRelease must use helm.toolkit.fluxcd.io/v2"),
        ),
        "HelmRelease" | "Kustomization" => reference.resource(),
        _ => Err(Error::UnsupportedResource {
            kind: reference.kind.clone(),
            version: reference.api_version.clone(),
        }),
    }
}

pub async fn trigger(client: &Kubernetes, target: &Target, run: &str) -> Result<Receipt, Error> {
    validate(target)?;
    let reference = &target.resource;
    let resource = resource(reference)?;
    let object = client
        .get(resource, Some(&reference.namespace), &reference.name)
        .await?;
    if string(&object, "/metadata/uid") != target.uid
        || integer(&object, "/metadata/generation") != target.generation
        || object["metadata"]["labels"]["gantry.jr200-labs.github.io/rollout"] == "disabled"
    {
        return Err(Error::Invalid(
            "target changed or was disabled after approval",
        ));
    }
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::AutoSi, true);
    let (receipt, patch) = reconciliation_request(&object, &reference.kind, run, &now);
    if let Some(mut patch) = patch {
        let version = string(&object, "/metadata/resourceVersion");
        if version.is_empty() {
            return Err(Error::Invalid("missing resource version"));
        }
        patch["metadata"]["resourceVersion"] = json!(version);
        client
            .merge_patch(resource, &reference.namespace, &reference.name, &patch)
            .await?;
    }
    Ok(receipt)
}

fn reconciliation_request(
    object: &Value,
    kind: &str,
    run: &str,
    now: &str,
) -> (Receipt, Option<Value>) {
    let annotation = |key| {
        object["metadata"]["annotations"][key]
            .as_str()
            .unwrap_or("")
    };
    let requested = annotation(REQUESTED);
    if annotation(RUN) == run && !requested.is_empty() {
        let reset = annotation(RESET) == requested;
        return (receipt(requested, reset), None);
    }

    let reset = kind == "HelmRelease" && condition(object, "Stalled").0;
    let mut annotations = json!({ (RUN): run, (REQUESTED): now });
    if reset {
        annotations[RESET] = json!(now);
    }
    (
        receipt(now, reset),
        Some(json!({"metadata": {"annotations": annotations}})),
    )
}

fn receipt(requested: &str, reset: bool) -> Receipt {
    let mut data = json!({ "requestedAt": requested });
    if reset {
        data["resetAt"] = json!(requested);
    }
    Receipt {
        driver: DRIVER.into(),
        data,
    }
}

pub async fn observe(
    client: &Kubernetes,
    target: &Target,
    receipt: &Receipt,
) -> Result<Progress, Error> {
    let request: Request = serde_json::from_value(receipt.data.clone())
        .ok()
        .filter(|request: &Request| receipt.driver == DRIVER && !request.requested_at.is_empty())
        .ok_or(Error::Invalid("invalid Flux delivery receipt"))?;
    let reference = &target.resource;
    let object = client
        .get(
            resource(reference)?,
            Some(&reference.namespace),
            &reference.name,
        )
        .await?;
    let mut progress = observe_request(&object, &request);
    if progress.state == State::Converged && reference.kind == "HelmRelease" {
        if let Ok(deployment) = client
            .get(DEPLOYMENTS, Some(&reference.namespace), &reference.name)
            .await
            && let Some(version) = running_image_version(&deployment)
        {
            progress.observed_revision = version.into();
        } else if progress.observed_revision.is_empty() {
            progress.observed_revision = helm_history_version(&object).into();
        }
    }
    Ok(progress)
}

fn observe_request(object: &Value, request: &Request) -> Progress {
    if string(object, "/status/lastHandledReconcileAt") != request.requested_at {
        return Progress::progressing("delivery system has not acknowledged this request");
    }
    if !request.reset_at.is_empty()
        && string(object, "/status/lastHandledResetAt") != request.reset_at
    {
        return Progress::progressing("delivery system has not acknowledged the failure reset");
    }
    let (stalled, failure) = condition(object, "Stalled");
    if stalled {
        return Progress {
            state: State::Failed,
            message: failure.into(),
            observed_revision: String::new(),
            retry_after: Duration::ZERO,
            permanent_failure: true,
        };
    }
    let (ready, message) = condition(object, "Ready");
    let message = if message.is_empty() {
        "Ready condition is absent"
    } else {
        message
    };
    if ready && observed(object) {
        return Progress {
            state: State::Converged,
            message: message.into(),
            observed_revision: string(object, "/status/lastAppliedRevision").into(),
            retry_after: Duration::ZERO,
            permanent_failure: false,
        };
    }
    Progress::progressing(message)
}

fn observed(object: &Value) -> bool {
    let generation = integer(object, "/metadata/generation");
    object["status"]["observedGeneration"]
        .as_i64()
        .is_some_and(|value| value >= generation)
}

// Shared approval wire vector. Keep the requester and controller byte-compatible.
#[test]
fn approval_wire_v1() {
    let input = r#"{"target":{"z":"<&>\u2028\u2029","a":[{"b":2,"a":"caf\u00e9"},false,null]},"requestID":"C-example"}"#;
    let value: Value = serde_json::from_str(input).unwrap();
    assert_eq!(
        go_json_digest(value),
        "sha256:61b07ea2ba2e54a747e033e0845c94a4c5a3544c208c1854cad5e35ff4bc49b3"
    );
}

pub(super) fn go_json_digest(mut value: Value) -> String {
    // encoding/json sorts map keys and escapes HTML characters and line separators.
    value.sort_all_objects();
    let encoded = value
        .to_string()
        .replace('&', "\\u0026")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029");
    sha256(encoded.as_bytes())
}

fn sha256(value: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(value))
}

fn condition<'a>(object: &'a Value, kind: &str) -> (bool, &'a str) {
    object["status"]["conditions"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|condition| condition["type"] == kind)
        .map_or((false, ""), |condition| {
            (condition["status"] == "True", string(condition, "/message"))
        })
}

fn running_image_version(deployment: &Value) -> Option<&str> {
    let containers = deployment
        .pointer("/spec/template/spec/containers")?
        .as_array()?;
    let mut fallback = None;
    for container in containers {
        let image = string(container, "/image");
        if image.is_empty() {
            continue;
        }
        if string(container, "/name").is_empty() {
            return Some(image);
        }
        fallback.get_or_insert_with(|| image_version(image));
    }
    fallback.filter(|version| !version.is_empty())
}

fn image_version(image: &str) -> &str {
    let image = image
        .split_once('@')
        .map_or(image, |(reference, _)| reference);
    let leaf = image.rsplit('/').next().unwrap_or(image);
    leaf.rsplit_once(':').map_or(image, |(_, tag)| tag)
}

fn helm_history_version(object: &Value) -> &str {
    let app = string(object, "/status/history/0/appVersion");
    if app.is_empty() {
        string(object, "/status/history/0/chartVersion")
    } else {
        app
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_recovers_the_previous_receipt_without_rewriting_annotations() {
        let (first, patch) = reconciliation_request(
            &json!({"status": {"conditions": [{"type": "Stalled", "status": "True"}]}}),
            "HelmRelease",
            "run-1",
            "timestamp",
        );
        assert_eq!(
            serde_json::to_value(&first).unwrap(),
            json!({
                "driver": "flux", "data": {"requestedAt": "timestamp", "resetAt": "timestamp"}
            })
        );
        let (retried, patch) =
            reconciliation_request(&patch.unwrap(), "HelmRelease", "run-1", "later");
        assert_eq!(retried, first);
        assert!(patch.is_none());

        let (new, patch) = reconciliation_request(
            &json!({"metadata": {"annotations": {(RUN): "run-2", (REQUESTED): "old", (RESET): "stale"}}}),
            "HelmRelease",
            "run-2",
            "later",
        );
        assert_eq!(new.data, json!({"requestedAt": "old"}));
        assert!(patch.is_none());
    }

    #[test]
    fn observe_waits_for_acknowledgments_and_the_current_generation() {
        let request = Request {
            requested_at: "new".into(),
            reset_at: "new".into(),
        };
        let mut object = json!({
            "metadata": {"generation": 2},
            "status": {
                "observedGeneration": 1, "lastHandledReconcileAt": "old",
                "lastAppliedRevision": "main@sha1:123",
                "conditions": [{"type": "Ready", "status": "True", "message": "ready"}],
            }
        });
        assert_eq!(
            observe_request(&object, &request).message,
            "delivery system has not acknowledged this request"
        );
        object["status"]["lastHandledReconcileAt"] = json!("new");
        assert_eq!(
            observe_request(&object, &request).message,
            "delivery system has not acknowledged the failure reset"
        );
        object["status"]["lastHandledResetAt"] = json!("new");
        assert_eq!(observe_request(&object, &request).state, State::Progressing);
        object["status"]["observedGeneration"] = json!(2);
        assert_eq!(
            observe_request(&object, &request).observed_revision,
            "main@sha1:123"
        );
        object["status"]["conditions"] =
            json!([{"type": "Stalled", "status": "True", "message": "retry exhausted"}]);
        let failure = observe_request(&object, &request);
        assert_eq!(failure.state, State::Failed);
        assert_eq!(failure.message, "retry exhausted");
        assert!(failure.permanent_failure);
    }

    #[test]
    fn image_revision_uses_tag_without_registry_port_or_digest() {
        assert_eq!(image_version("registry:5000/team/app:v1@sha256:abc"), "v1");
        assert_eq!(
            image_version("registry:5000/team/app@sha256:abc"),
            "registry:5000/team/app"
        );
    }
}
