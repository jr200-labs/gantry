use serde_json::{Value, json};

use super::{go_json_digest, helm_history_version, resource, running_image_version};
use crate::delivery::workload::{DEPLOYMENTS, workload_resource};
use crate::delivery::{
    ContainerImage, Error, Reference, Release, ResourceSnapshot, Target, integer, string,
};
use crate::kubernetes::{Kubernetes, Resource};

const CONFIG_MAPS: Resource = Resource::new("", "v1", "configmaps");
const RELEASE_RESOURCES: [(Resource, &str, &str); 6] = [
    (DEPLOYMENTS, "apps/v1", "Deployment"),
    (
        Resource::new("apps", "v1", "statefulsets"),
        "apps/v1",
        "StatefulSet",
    ),
    (
        Resource::new("apps", "v1", "daemonsets"),
        "apps/v1",
        "DaemonSet",
    ),
    (Resource::new("batch", "v1", "jobs"), "batch/v1", "Job"),
    (
        Resource::new("batch", "v1", "cronjobs"),
        "batch/v1",
        "CronJob",
    ),
    (CONFIG_MAPS, "v1", "ConfigMap"),
];

pub async fn release(client: &Kubernetes, target: &Target) -> Result<Release, Error> {
    let reference = &target.resource;
    let object = client
        .get(
            resource(reference)?,
            Some(&reference.namespace),
            &reference.name,
        )
        .await?;
    let mut current = string(&object, "/status/lastAppliedRevision").to_owned();
    let mut desired = string(&object, "/status/lastAttemptedRevision").to_owned();
    if reference.kind == "HelmRelease" {
        if let Ok(deployment) = client
            .get(DEPLOYMENTS, Some(&reference.namespace), &reference.name)
            .await
            && let Some(version) = running_image_version(&deployment)
        {
            current = version.to_owned();
        } else if current.is_empty() {
            current = helm_history_version(&object).to_owned();
        }

        let version = desired_image_version(client, &object).await?;
        if !version.is_empty() {
            desired = version;
        } else {
            let chart = string(&object, "/spec/chart/spec/version");
            if !chart.is_empty() {
                desired = chart.to_owned();
            }
        }
    }
    if current.is_empty() {
        current = "unknown".to_owned();
    }
    if desired.is_empty() {
        desired = format!("generation {}", integer(&object, "/metadata/generation"));
    }

    let resources = snapshot_resources(client, target).await?;
    Ok(Release {
        current,
        target: desired,
        resources,
    })
}

async fn desired_image_version(client: &Kubernetes, object: &Value) -> Result<String, Error> {
    let mut version = String::new();
    let namespace = string(object, "/metadata/namespace");
    for reference in object["spec"]["valuesFrom"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let name = string(reference, "/name");
        if string(reference, "/kind") != "ConfigMap" || name.is_empty() {
            continue;
        }
        let key = match string(reference, "/valuesKey") {
            "" => "values.yaml",
            key => key,
        };
        let config = match client.get(CONFIG_MAPS, Some(namespace), name).await {
            Ok(config) => config,
            Err(error) if error.not_found() && reference["optional"] == true => continue,
            Err(source) => {
                return Err(Error::HelmValuesRead {
                    namespace: namespace.into(),
                    name: name.into(),
                    source,
                });
            }
        };
        let yaml = config["data"][key].as_str().unwrap_or("");
        if !yaml.is_empty() {
            let error = |source| Error::HelmValuesParse {
                namespace: namespace.into(),
                name: name.into(),
                key: key.into(),
                source,
            };
            let mapping: Option<serde_yaml_ng::Mapping> =
                serde_yaml_ng::from_str(yaml).map_err(error)?;
            let mut values =
                mapping.map_or(serde_yaml_ng::Value::Null, serde_yaml_ng::Value::Mapping);
            values.apply_merge().map_err(error)?;
            if let Some(tag) = values["deployment"]["image"]["tag"]
                .as_str()
                .filter(|tag| !tag.is_empty())
            {
                version = tag.into();
            }
        }
    }
    // Helm inline values override the ordered valuesFrom layers.
    let inline = string(object, "/spec/values/deployment/image/tag");
    if !inline.is_empty() {
        version = inline.into()
    }
    Ok(version)
}

async fn snapshot_resources(
    client: &Kubernetes,
    target: &Target,
) -> Result<Vec<ResourceSnapshot>, Error> {
    let mut result = Vec::new();
    let reference = &target.resource;
    let logical_workload = !target.name.is_empty()
        && !target.namespace.is_empty()
        && (target.name != reference.name || target.namespace != reference.namespace);
    if logical_workload {
        for expected in &target.verify {
            let reference = &expected.resource;
            let object = client
                .get(
                    workload_resource(reference)?,
                    Some(&reference.namespace),
                    &reference.name,
                )
                .await?;
            result.push(snapshot_resource(&object, reference.clone()));
        }
    } else {
        let selector = format!("app.kubernetes.io/instance={}", reference.name);
        for (resource, version, kind) in RELEASE_RESOURCES {
            let objects = match client
                .list(
                    resource,
                    Some(&reference.namespace),
                    &[("labelSelector", &selector)],
                )
                .await
            {
                Ok(objects) => objects,
                Err(error) if error.not_found() => continue,
                Err(error) => return Err(error.into()),
            };
            result.extend(objects.iter().map(|object| {
                snapshot_resource(
                    object,
                    Reference {
                        api_version: version.into(),
                        kind: kind.into(),
                        namespace: string(object, "/metadata/namespace").into(),
                        name: string(object, "/metadata/name").into(),
                    },
                )
            }));
        }
    }
    result.sort_by_cached_key(|snapshot| {
        let r = &snapshot.resource;
        format!("{}/{}/{}/{}", r.api_version, r.kind, r.namespace, r.name)
    });
    Ok(result)
}

fn snapshot_resource(object: &Value, resource: Reference) -> ResourceSnapshot {
    let mut annotations = string_map(&object["metadata"]["annotations"]);
    if let Some(annotations) = annotations.as_object_mut() {
        annotations.remove("deployment.kubernetes.io/revision");
        annotations.remove("deprecated.daemonset.template.generation");
    }
    let mut desired = json!({"metadata": {
        "labels": string_map(&object["metadata"]["labels"]),
        "annotations": annotations,
    }});
    if string(object, "/kind") == "ConfigMap" {
        desired["data"] = string_map(&object["data"]);
        desired["binaryData"] = string_map(&object["binaryData"]);
        desired["immutable"] = json!(object["immutable"].as_bool().unwrap_or_default());
    } else {
        desired["spec"] = object
            .get("spec")
            .filter(|value| value.is_object())
            .cloned()
            .unwrap_or_default();
    }
    let digest = go_json_digest(desired);
    ResourceSnapshot {
        resource,
        digest,
        images: pod_images(object),
    }
}

fn string_map(value: &Value) -> Value {
    if value
        .as_object()
        .is_some_and(|fields| fields.values().all(Value::is_string))
    {
        return value.clone();
    }
    Value::Null
}

fn pod_images(object: &Value) -> Vec<ContainerImage> {
    let path = match string(object, "/kind") {
        "Deployment" | "StatefulSet" | "DaemonSet" | "Job" => "/spec/template/spec",
        "CronJob" => "/spec/jobTemplate/spec/template/spec",
        _ => return Vec::new(),
    };
    let Some(spec) = object.pointer(path) else {
        return Vec::new();
    };
    ["initContainers", "containers"]
        .into_iter()
        .flat_map(|field| spec[field].as_array().into_iter().flatten())
        .filter_map(|container| {
            let name = string(container, "/name");
            let image = string(container, "/image");
            (!name.is_empty() && !image.is_empty()).then(|| ContainerImage {
                container: name.into(),
                image: image.into(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_map_digest_matches_the_go_driver() {
        let mut object = json!({
            "kind": "ConfigMap",
            "metadata": {
                "labels": {"app": "sample"},
                "annotations": {"deployment.kubernetes.io/revision": "7", "note": "a<&>\u{2028}b"},
            },
            "data": {"settings.yaml": "payload"},
        });
        let snapshot = snapshot_resource(&object, Reference::default());
        assert_eq!(
            snapshot.digest,
            "sha256:c5d4eaeb2d9f27bd625caacc510c3b67fef6f6f051269a893fef493d9666545a"
        );
        assert!(snapshot.images.is_empty());
        object["metadata"]["annotations"]["deployment.kubernetes.io/revision"] = json!("8");
        assert_eq!(snapshot_resource(&object, Reference::default()), snapshot);
        object["data"]["settings.yaml"] = json!("changed");
        assert_ne!(
            snapshot_resource(&object, Reference::default()).digest,
            snapshot.digest
        );
    }
}
