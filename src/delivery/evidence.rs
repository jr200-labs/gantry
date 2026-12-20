//! Read-only observation of Git and manually triggered Helm attempts.
//! Persist only public identity, not values, Helm secrets or failure output.
use super::{integer, string};
use crate::kubernetes::{Kubernetes, Resource, Result};
use serde_json::{Value, json};

const RELEASES: Resource = Resource::new("helm.toolkit.fluxcd.io", "v2", "helmreleases");
const MAPS: Resource = Resource::new("", "v1", "configmaps");
const LEDGER: &str = "delivery-evidence";

fn condition(hr: &Value, name: &str) -> bool {
    hr["status"]["conditions"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|c| {
            c["type"] == name
                && c["status"] == "True"
                && c["observedGeneration"] == hr["metadata"]["generation"]
        })
}

pub fn evidence(hr: &Value) -> Value {
    let latest = &hr["status"]["history"][0];
    let digest = string(latest, "/configDigest");
    let revision = integer(latest, "/version");
    let uid = string(hr, "/metadata/uid");
    let generation = integer(hr, "/metadata/generation");
    let current = generation > 0 && generation == integer(hr, "/status/observedGeneration");
    let tested = hr["spec"]["test"]["enable"] == true
        && hr["spec"]["test"]["ignoreFailures"] != true
        && hr["spec"]["upgrade"]["remediation"]["ignoreTestFailures"] != true
        && condition(hr, "TestSuccess")
        && latest["testHooks"].as_object().is_some_and(|tests| {
            !tests.is_empty() && tests.values().all(|hook| hook["phase"] == "Succeeded")
        });
    let restored = current
        && condition(hr, "Remediated")
        && hr["status"]["conditions"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|c| {
                c["type"] == "Remediated"
                    && c["reason"] == "RollbackSucceeded"
                    && c["status"] == "True"
                    && c["observedGeneration"] == generation
            });
    let state = if !current || digest.is_empty() || uid.is_empty() || revision < 1 {
        "Unverified"
    } else if restored && latest["status"] == "deployed" {
        "VerifyingRollback"
    } else if condition(hr, "Stalled") || latest["status"] == "failed" {
        "Failed"
    } else if condition(hr, "Ready")
        && latest["status"] == "deployed"
        && tested
        && hr["status"]["lastAttemptedConfigDigest"] == digest
        && hr["status"]["lastAttemptedRevision"] == latest["chartVersion"]
        && !string(latest, "/chartVersion").is_empty()
    {
        "Verified"
    } else {
        "Unverified"
    };
    json!({"uid":uid,"generation":generation,"revision":revision,"configDigest":digest,"chartVersion":latest["chartVersion"],
        "attemptedRevision":hr["status"]["lastAttemptedRevision"],"attemptedDigest":hr["status"]["lastAttemptedConfigDigest"],
        "state":state,"request":hr["status"]["lastHandledReconcileAt"]})
}

// A rollback condition alone only reports Helm's action. Match the restored
// chart to our last good observation and the post-rollback hook for this attempt.
fn restored(hr: &Value, previous: &Value, job: &Value, deployment: &Value) -> Option<Value> {
    let latest = &hr["status"]["history"][0];
    let digest = string(previous, "/deployment/digest");
    let started = chrono::DateTime::parse_from_rfc3339(string(latest, "/lastDeployed")).ok()?;
    let completed =
        chrono::DateTime::parse_from_rfc3339(string(job, "/status/completionTime")).ok()?;
    if previous["state"] != "Verified"
        || previous["uid"] != hr["metadata"]["uid"]
        || previous["configDigest"] != latest["configDigest"]
        || previous["chartVersion"] != latest["chartVersion"]
        || integer(previous, "/revision") >= integer(latest, "/version")
        || completed < started
        || job["status"]["succeeded"] != 1
        || job["metadata"]["annotations"]["helm.sh/hook"] != "post-rollback"
        || job["metadata"]["annotations"]["gantry.jr200-labs.github.io/candidate"] != digest
        || previous["deployment"]["uid"] != deployment["metadata"]["uid"]
    {
        return None;
    }
    let mut restored = hr.clone();
    let values = &mut restored["spec"]["values"];
    values["deliveryChecks"]["candidate"] = json!(digest);
    values["deployment"]["image"]["tag"] = previous["tag"].clone();
    values["deliveryImage"] = previous["image"].clone();
    live_identity(&restored, deployment)
}

pub async fn checked(kube: &Kubernetes, hr: &Value) -> Result<Value> {
    let mut observation = evidence(hr);
    if observation["state"] != "VerifyingRollback" {
        return Ok(observation);
    }
    let name = string(hr, "/metadata/name");
    let ns = Some(string(hr, "/metadata/namespace"));
    let ledger = kube.get(MAPS, ns, LEDGER).await?;
    let previous: Value = serde_json::from_str(
        ledger["data"][format!("{name}.verified.json")]
            .as_str()
            .unwrap_or(""),
    )
    .unwrap_or_default();
    let jobs = Resource::new("batch", "v1", "jobs");
    let job = match kube
        .get(jobs, ns, &format!("{name}-delivery-restore"))
        .await
    {
        Ok(job) => job,
        Err(e) if e.not_found() => return Ok(observation),
        Err(e) => return Err(e),
    };
    let deployment = kube.get(super::workload::DEPLOYMENTS, ns, name).await?;
    if let Some(identity) = restored(hr, &previous, &job, &deployment) {
        observation["state"] = json!("RolledBack");
        observation["deployment"] = identity;
    }
    Ok(observation)
}

pub fn fingerprint(policy: &Value) -> String {
    use sha2::{Digest, Sha256};
    if !policy["metadata"]["deletionTimestamp"].is_null() || !policy["spec"].is_object() {
        return String::new();
    }
    let mut spec = policy["spec"].clone();
    spec.sort_all_objects();
    format!("{:x}", Sha256::digest(spec.to_string().as_bytes()))
}

#[test]
fn policy_identity_excludes_metadata_and_tracks_checks() {
    let mut p = json!({"spec":{"verification":{"checks":[{"http":{"path":"/readyz"}}]},"strategy":"single-writer"}});
    let key = fingerprint(&p);
    p["metadata"] = json!({"generation":2});
    assert_eq!(fingerprint(&p), key);
    p["spec"]["verification"]["checks"][0]["http"]["path"] = json!("/live");
    assert_ne!(fingerprint(&p), key);
}
pub fn policy_matches(hr: &Value, expected: &str) -> bool {
    expected.len() == 64
        && expected.bytes().all(|b| b.is_ascii_hexdigit())
        && hr["metadata"]["annotations"]["gantry.jr200-labs.github.io/policy"] == expected
        && hr["spec"]["values"]["deliveryChecks"]["enabled"] == true
        && hr["spec"]["values"]["deliveryChecks"]["policy"] == expected
        && hr["spec"]["test"]["enable"] == true
        && hr["spec"]["test"]["ignoreFailures"] != true
        && hr["spec"]["upgrade"]["remediation"]["ignoreTestFailures"] != true
        && hr["spec"]["rollback"]["disableHooks"] != true
        && hr["spec"]["upgrade"]["disableHooks"] != true
}

#[test]
fn managed_policy_is_mandatory() {
    let key = "a".repeat(64);
    let mut hr = json!({"metadata":{"annotations":{"gantry.jr200-labs.github.io/policy":key}},"spec":{"test":{"enable":true},"values":{"deliveryChecks":{"enabled":true,"policy":key}}}});
    assert!(policy_matches(&hr, &key));
    assert!(!policy_matches(&hr, ""));
    assert!(!policy_matches(&hr, &"b".repeat(64)));
    hr["spec"]["rollback"] = json!({"disableHooks":true});
    assert!(!policy_matches(&hr, &key));
}

pub async fn record(kube: &Kubernetes, ns: &str, name: &str, policy: &str) -> Result<bool> {
    let hr = kube.get(RELEASES, Some(ns), name).await?;
    let mut observation = checked(kube, &hr).await?;
    if !policy_matches(&hr, policy) {
        observation["state"] = json!("PolicyMismatch");
    }
    if observation["state"] == "Verified" {
        let deployment = kube
            .get(super::workload::DEPLOYMENTS, Some(ns), name)
            .await?;
        if let Some(identity) = live_identity(&hr, &deployment) {
            observation["deployment"] = identity;
            let values = &hr["spec"]["values"];
            observation["tag"] = values["deployment"]["image"]["tag"].clone();
            observation["image"] = values
                .get("deliveryImage")
                .unwrap_or(&values["image"])
                .clone();
        } else {
            observation["state"] = json!("Unverified");
        }
    }
    let verified = observation["state"] == "Verified";
    let mut ledger = kube.get(MAPS, Some(ns), LEDGER).await?;
    let key = format!("{name}.json");
    let encoded = Value::String(observation.to_string());
    if ledger["data"][&key] == encoded {
        return Ok(verified);
    }
    if observation["state"] == "Verified" {
        ledger["data"][format!("{name}.verified.json")] = encoded.clone();
    }
    ledger["data"][key] = encoded;
    kube.update(MAPS, ns, LEDGER, &ledger).await?;
    tracing::info!(namespace=ns,release=name, evidence=%observation,"Helm attempt observed");
    Ok(verified)
}

#[test]
fn stale_or_ignored_tests_do_not_verify_new_inputs() {
    let mut hr = json!({"metadata":{"uid":"a","generation":2},"spec":{"test":{"enable":true}},
      "status":{"observedGeneration":2,"lastAttemptedConfigDigest":"abc","lastAttemptedRevision":"1",
      "history":[{"version":3,"chartVersion":"1","configDigest":"abc","status":"deployed","testHooks":{"smoke":{"phase":"Succeeded"}}}],
      "conditions":[{"type":"Ready","status":"True","observedGeneration":2},{"type":"TestSuccess","status":"True","observedGeneration":2}]}});
    assert_eq!(evidence(&hr)["state"], "Verified");
    hr["spec"]["test"]["ignoreFailures"] = json!(true);
    assert_eq!(evidence(&hr)["state"], "Unverified");
    hr["spec"]["test"]["ignoreFailures"] = json!(false);
    hr["status"]["lastAttemptedConfigDigest"] = json!("new");
    assert_eq!(evidence(&hr)["state"], "Unverified");
    hr["status"]["conditions"][0] = json!({"type":"Remediated","status":"True","reason":"RollbackSucceeded","observedGeneration":2});
    assert_eq!(evidence(&hr)["state"], "VerifyingRollback");
    hr["metadata"]["generation"] = json!(3);
    assert_eq!(evidence(&hr)["state"], "Unverified");
}

/// Match the live, single-writer Deployment to the exact image tested by Helm.
pub fn live_identity(hr: &Value, deployment: &Value) -> Option<Value> {
    let name = string(hr, "/metadata/name");
    let uid = string(deployment, "/metadata/uid");
    let generation = integer(deployment, "/metadata/generation");
    let digest = string(hr, "/spec/values/deliveryChecks/candidate");
    let values = &hr["spec"]["values"];
    let image = values["deliveryImage"]
        .as_str()
        .or_else(|| values["image"].as_str())?;
    let tag = string(values, "/deployment/image/tag");
    if uid.is_empty()
        || name.is_empty()
        || generation <= 0
        || tag.is_empty()
        || !digest
            .strip_prefix("sha256:")
            .is_some_and(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()))
        || !image.ends_with(&format!(":{tag}@{digest}"))
        || values["deliveryChecks"]["enabled"] != true
        || deployment["metadata"]["name"] != name
        || deployment["metadata"]["namespace"] != hr["metadata"]["namespace"]
        || !deployment["metadata"]["deletionTimestamp"].is_null()
        || generation != integer(deployment, "/status/observedGeneration")
        || (if values["deliveryChecks"]["strategy"] == "rolling" {
            integer(deployment, "/spec/replicas") < 2
        } else {
            deployment["spec"]["replicas"] != 1
        })
        || [
            "availableReplicas",
            "readyReplicas",
            "updatedReplicas",
            "replicas",
        ]
        .iter()
        .any(|k| deployment["status"][k] != deployment["spec"]["replicas"])
        || !deployment["spec"]["template"]["spec"]["containers"]
            .as_array()?
            .iter()
            .any(|c| c["name"] == name && c["image"] == image)
    {
        return None;
    }
    Some(json!({"uid":uid,"generation":generation,"digest":digest}))
}

#[test]
fn managed_identity_rejects_stale_rollouts_and_retagged_images() {
    let digest = format!("sha256:{}", "a".repeat(64));
    let image = format!("example/app:v1@{digest}");
    let mut hr = json!({"metadata":{"name":"app","namespace":"ns"},"spec":{"values":{"deployment":{"image":{"tag":"v1"}},"image":image,"deliveryChecks":{"enabled":true,"candidate":digest}}}});
    let mut d = json!({"metadata":{"name":"app","namespace":"ns","uid":"d","generation":3},"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"app","image":image}]}}},"status":{"observedGeneration":3,"readyReplicas":1,"updatedReplicas":1,"replicas":1,"availableReplicas":1}});
    assert!(live_identity(&hr, &d).is_some());
    d["status"]["observedGeneration"] = json!(2);
    assert!(live_identity(&hr, &d).is_none());
    d["status"]["observedGeneration"] = json!(3);
    hr["spec"]["values"]["deliveryChecks"]["candidate"] =
        json!(format!("sha256:{}", "b".repeat(64)));
    assert!(live_identity(&hr, &d).is_none());
}

#[test]
fn restored_release_needs_current_hook_and_live_previous_digest() {
    let digest = format!("sha256:{}", "a".repeat(64));
    let image = format!("example/app:v1@{digest}");
    let hr = json!({"metadata":{"uid":"hr","name":"app","namespace":"ns"},"spec":{"values":{"deliveryChecks":{"enabled":true}}},"status":{"history":[{"configDigest":"good","chartVersion":"1","version":4,"lastDeployed":"2026-01-01T01:00:00Z"}]}});
    let prior = json!({"uid":"hr","state":"Verified","configDigest":"good","chartVersion":"1","revision":2,"image":image,"tag":"v1","deployment":{"uid":"d","digest":digest}});
    let mut job = json!({"metadata":{"annotations":{"helm.sh/hook":"post-rollback","gantry.jr200-labs.github.io/candidate":digest}},"status":{"succeeded":1,"completionTime":"2026-01-01T01:01:00Z"}});
    let mut d = json!({"metadata":{"uid":"d","name":"app","namespace":"ns","generation":4},"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"app","image":image}]}}},"status":{"observedGeneration":4,"replicas":1,"updatedReplicas":1,"readyReplicas":1,"availableReplicas":1}});
    assert!(restored(&hr, &prior, &job, &d).is_some());
    d["status"]["readyReplicas"] = json!(0);
    assert!(restored(&hr, &prior, &job, &d).is_none());
    d["status"]["readyReplicas"] = json!(1);
    job["status"]["completionTime"] = json!("2026-01-01T00:59:00Z");
    assert!(restored(&hr, &prior, &job, &d).is_none());
}
