use std::collections::HashSet;

use serde_json::Value;

use super::DRIVER;
use crate::delivery::workload::{DEPLOYMENTS, workload_resource};
use crate::delivery::{
    ApplicationVerification, Error, Reference, Target, WorkloadExpectation, integer, string,
};
use crate::kubernetes::{Kubernetes, Resource};

const DISCOVERABLE: [(Resource, &str, &str); 2] = [
    (
        Resource::new("helm.toolkit.fluxcd.io", "v2", "helmreleases"),
        "helm.toolkit.fluxcd.io/v2",
        "HelmRelease",
    ),
    (
        Resource::new("kustomize.toolkit.fluxcd.io", "v1", "kustomizations"),
        "kustomize.toolkit.fluxcd.io/v1",
        "Kustomization",
    ),
];

pub fn supports_namespace(namespace: &str) -> bool {
    !matches!(namespace, "ios" | "macos")
}

pub async fn discover(
    client: &Kubernetes,
    namespace: &str,
    excluded: &HashSet<String>,
) -> Result<Vec<Target>, Error> {
    let namespace = match namespace.trim() {
        "" => None,
        namespace => Some(namespace),
    };
    let mut targets = Vec::new();
    for (resource, version, kind) in DISCOVERABLE {
        let objects = match client.list(resource, namespace, &[]).await {
            Ok(objects) => objects,
            Err(error) if error.not_found() => continue,
            Err(source) => return Err(Error::FluxDiscovery { kind, source }),
        };
        for object in objects {
            let namespace = string(&object, "/metadata/namespace");
            let name = string(&object, "/metadata/name");
            if !supports_namespace(namespace)
                || namespace == "delivery-system"
                || excluded.contains(namespace)
                || object["metadata"]["labels"]["gantry.jr200-labs.github.io/rollout"] == "disabled"
            {
                continue;
            }
            let mut target = delivery_target(&object, version, kind);
            let selector = format!("app.kubernetes.io/instance={name}");
            let deployments = match client
                .list(
                    DEPLOYMENTS,
                    Some(namespace),
                    &[("labelSelector", &selector)],
                )
                .await
            {
                Ok(deployments) => deployments,
                Err(error) if error.not_found() => Vec::new(),
                Err(source) => {
                    return Err(Error::FluxWorkloadDiscovery {
                        kind,
                        namespace: namespace.into(),
                        name: name.into(),
                        source,
                    });
                }
            };
            target.verify = deployments
                .iter()
                .map(|deployment| {
                    expectation(
                        namespace,
                        string(deployment, "/metadata/name"),
                        "Deployment",
                    )
                })
                .collect();
            target
                .verify
                .sort_by(|a, b| a.resource.name.cmp(&b.resource.name));

            if kind == "Kustomization" {
                targets.extend(inventory_targets(&object, &target, excluded));
            }
            targets.push(target);
        }
    }
    targets.sort_by(|a, b| {
        (&a.namespace, &a.resource.kind, &a.name).cmp(&(&b.namespace, &b.resource.kind, &b.name))
    });
    Ok(targets)
}

fn delivery_target(object: &Value, version: &str, kind: &str) -> Target {
    let namespace = string(object, "/metadata/namespace");
    let name = string(object, "/metadata/name");
    let reference = |namespace: &str, name: &str| Reference {
        api_version: version.into(),
        kind: kind.into(),
        namespace: namespace.into(),
        name: name.into(),
    };
    let dependencies = object["spec"]["dependsOn"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let name = string(entry, "/name");
            if name.is_empty() {
                return None;
            }
            let namespace = match string(entry, "/namespace") {
                "" => namespace,
                explicit => explicit,
            };
            Some(reference(namespace, name))
        })
        .collect();
    let annotations = &object["metadata"]["annotations"];
    let verifier = annotations["gantry.jr200-labs.github.io/application-verifier"]
        .as_str()
        .unwrap_or("")
        .trim();
    let window = annotations["gantry.jr200-labs.github.io/application-verification-window"]
        .as_str()
        .unwrap_or("")
        .trim();
    Target {
        name: name.into(),
        namespace: namespace.into(),
        uid: string(object, "/metadata/uid").into(),
        generation: integer(object, "/metadata/generation"),
        driver: DRIVER.into(),
        resource: reference(namespace, name),
        dependencies,
        application: (!verifier.is_empty()).then(|| ApplicationVerification {
            verifier: verifier.into(),
            observation_window: window.into(),
            data: Value::Null,
        }),
        ..Target::default()
    }
}

fn inventory_targets(object: &Value, owner: &Target, excluded: &HashSet<String>) -> Vec<Target> {
    object["status"]["inventory"]["entries"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let id = string(entry, "/id");
            let mut parts = id.split('_');
            let (Some(namespace), Some(name), Some("apps"), Some(kind), None) = (
                parts.next(),
                parts.next(),
                parts.next(),
                parts.next(),
                parts.next(),
            ) else {
                return None;
            };
            if !supports_namespace(namespace)
                || namespace == "delivery-system"
                || namespace.is_empty()
                || name.is_empty()
                || excluded.contains(namespace)
                || entry["v"] != "v1"
            {
                return None;
            }
            let expected = expectation(namespace, name, kind);
            workload_resource(&expected.resource).ok()?;
            Some(Target {
                namespace: namespace.into(),
                name: name.into(),
                verify: vec![expected],
                ..owner.clone()
            })
        })
        .collect()
}

fn expectation(namespace: &str, name: &str, kind: &str) -> WorkloadExpectation {
    WorkloadExpectation {
        resource: Reference {
            api_version: "apps/v1".into(),
            kind: kind.into(),
            namespace: namespace.into(),
            name: name.into(),
        },
        mode: "Complete".into(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn kustomization_inventory_preserves_owner_and_exposes_only_supported_workloads() {
        let object = json!({
            "metadata": { "namespace": "flux-system", "name": "services", "uid": "uid", "generation": 107,
                "annotations": {"gantry.jr200-labs.github.io/application-verifier": " event-probe ",
                    "gantry.jr200-labs.github.io/application-verification-window": " 1m "}
            },
            "spec": { "dependsOn": [{ "name": "local" }, { "name": "remote", "namespace": "other" }, {}] },
            "status": { "inventory": { "entries": [
                {"id": "apps_api_apps_Deployment", "v": "v1"},
                {"id": "data_xtdb_apps_StatefulSet", "v": "v1"},
                {"id": "blocked_app_apps_DaemonSet", "v": "v1"},
                {"id": "apps_hook_batch_Job", "v": "v1"},
                {"id": "apps_old_apps_Deployment", "v": "v1beta2"},
                {"id": "_invalid_apps_Deployment", "v": "v1"}
            ] } }
        });
        let owner = delivery_target(&object, "kustomize.toolkit.fluxcd.io/v1", "Kustomization");
        assert_eq!(owner.dependencies[0].namespace, "flux-system");
        assert_eq!(owner.dependencies[1].namespace, "other");
        assert_eq!(owner.dependencies.len(), 2);
        assert_eq!(owner.application.as_ref().unwrap().verifier, "event-probe");
        assert_eq!(owner.application.as_ref().unwrap().observation_window, "1m");
        let targets = inventory_targets(&object, &owner, &HashSet::from(["blocked".into()]));
        assert_eq!(targets.len(), 2);
        assert_eq!(
            (&*targets[1].namespace, &*targets[1].name),
            ("data", "xtdb")
        );
        assert_eq!(targets[1].resource, owner.resource);
        assert_eq!(targets[1].uid, "uid");
        assert_eq!(targets[1].generation, 107);
        assert_eq!(
            targets[1].verify,
            vec![expectation("data", "xtdb", "StatefulSet")]
        );
        assert!(!supports_namespace("ios"));
        assert!(!supports_namespace("macos"));
        assert!(supports_namespace("flux-system"));
    }
}
