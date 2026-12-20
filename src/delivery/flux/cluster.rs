use std::{collections::BTreeMap, io, time::Duration};

use reqwest::Client;
use serde_json::{Value, json};

use super::{REQUESTED, RESET, condition, go_json_digest, observed};
use crate::delivery::{Progress, Receipt, Reference, State, Target, integer, string};
use crate::kubernetes::{self, Kubernetes, Resource};

mod artifact;

pub const DRIVER: &str = "flux-cluster";
const CONFIG_NAMESPACE: &str = "agents";
const CONFIG_NAME: &str = "gantry-cluster-rollout";
const SYSTEM: &str = "flux-system";
fn bootstrap_names() -> [&'static str; 2] {
    static NAME: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let name = NAME
        .get_or_init(|| std::env::var("GANTRY_SECRETS_ROOT").unwrap_or_else(|_| "secrets".into()));
    [name.as_str(), "services"]
}
const CLUSTER_REQUEST: &str = "gantry.jr200-labs.github.io/cluster-rollout";
const CLUSTER_RESET: &str = "gantry.jr200-labs.github.io/cluster-reset";
const CLUSTER_BOOTSTRAP: &str = "gantry.jr200-labs.github.io/cluster-bootstrap";
const CONFIG_MAPS: Resource = Resource::new("", "v1", "configmaps");
const SOURCE_GROUP: &str = "source.toolkit.fluxcd.io";
const KUSTOMIZATION_VERSION: &str = "kustomize.toolkit.fluxcd.io/v1";
const GIT: Resource = Resource::new(SOURCE_GROUP, "v1", "gitrepositories");
const KUSTOMIZATIONS: Resource =
    Resource::new("kustomize.toolkit.fluxcd.io", "v1", "kustomizations");
const HELM_RELEASES: Resource = Resource::new("helm.toolkit.fluxcd.io", "v2", "helmreleases");
const RESOURCES: [(Resource, &str); 7] = [
    (GIT, "GitRepository"),
    (
        Resource::new(SOURCE_GROUP, "v1", "ocirepositories"),
        "OCIRepository",
    ),
    (
        Resource::new(SOURCE_GROUP, "v1", "helmrepositories"),
        "HelmRepository",
    ),
    (Resource::new(SOURCE_GROUP, "v1", "buckets"), "Bucket"),
    (Resource::new(SOURCE_GROUP, "v1", "helmcharts"), "HelmChart"),
    (KUSTOMIZATIONS, "Kustomization"),
    (HELM_RELEASES, "HelmRelease"),
];

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(&'static str),
    #[error("IaC cluster rollout configuration changed after approval")]
    ConfigurationChanged,
    #[error("IaC cluster rollout configuration data must contain strings")]
    ConfigurationData(#[source] serde_json::Error),
    #[error("read IaC cluster rollout configuration: {0}")]
    Discovery(#[source] kubernetes::Error),
    #[error("list cluster {kind}: {source}")]
    List {
        kind: &'static str,
        source: kubernetes::Error,
    },
    #[error("request {kind} {namespace}/{name}: {source}")]
    Request {
        kind: String,
        namespace: String,
        name: String,
        source: kubernetes::Error,
    },
    #[error("apply bootstrap {name}: {source}")]
    Bootstrap {
        name: String,
        source: kubernetes::Error,
    },
    #[error("IaC cluster rollout configuration requires {0}.yaml")]
    MissingBootstrap(&'static str),
    #[error("parse cluster bootstrap {name}: {source}")]
    BootstrapYaml {
        name: &'static str,
        source: serde_yaml_ng::Error,
    },
    #[error("invalid IaC cluster bootstrap manifest {0}")]
    InvalidBootstrap(&'static str),
    #[error("cluster bootstrap {0} requires spec")]
    MissingSpec(&'static str),
    #[error("read Flux artifact: {0}")]
    ArtifactRequest(#[source] reqwest::Error),
    #[error("Flux artifact returned HTTP {0}")]
    ArtifactStatus(u16),
    #[error("decode Flux artifact: {0}")]
    ArtifactArchive(#[from] io::Error),
    #[error(transparent)]
    Kubernetes(#[from] kubernetes::Error),
}

pub struct Driver<'a> {
    kube: &'a Kubernetes,
    artifact: Client,
}

struct Config {
    environment: String,
    artifact_host: String,
    excluded: Vec<String>,
}

impl Config {
    fn parse(data: &BTreeMap<String, String>) -> Result<Self, Error> {
        let value = |key| data.get(key).map_or("", String::as_str);
        let environment = value("environment");
        let mut chars = environment.bytes();
        let lowercase_alphanumeric = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
        if !chars.next().is_some_and(lowercase_alphanumeric)
            || !chars.all(|byte| lowercase_alphanumeric(byte) || byte == b'-')
        {
            return Err(Error::Invalid(
                "IaC cluster rollout environment is required",
            ));
        }
        let artifact_host = value("artifact-host");
        if artifact_host.is_empty() || artifact_host.contains(['/', ':', '@', ' ']) {
            return Err(Error::Invalid("IaC source artifact host is required"));
        }
        Ok(Self {
            environment: environment.into(),
            artifact_host: artifact_host.into(),
            excluded: value("excluded-namespaces")
                .split_whitespace()
                .map(str::to_owned)
                .collect(),
        })
    }
}

struct FluxObject {
    resource: Resource,
    value: Value,
}

impl FluxObject {
    fn identity(&self, resource: Resource, namespace: &str, name: &str) -> bool {
        self.resource == resource
            && string(&self.value, "/metadata/namespace") == namespace
            && string(&self.value, "/metadata/name") == name
    }

    fn annotation(&self, name: &str) -> &str {
        self.value["metadata"]["annotations"][name]
            .as_str()
            .unwrap_or("")
    }

    fn request_annotations(&self, stamp: &str, reset_only: bool) -> Option<Value> {
        let reset = self.resource == HELM_RELEASES
            && condition(&self.value, "Stalled").0
            && self.annotation(CLUSTER_RESET) != stamp;
        if !reset && (reset_only || self.annotation(CLUSTER_REQUEST) == stamp) {
            return None;
        }
        let mut annotations = json!({ (REQUESTED): stamp, (CLUSTER_REQUEST): stamp });
        if reset {
            annotations[RESET] = json!(stamp);
            annotations[CLUSTER_RESET] = json!(stamp);
        }
        Some(annotations)
    }

    fn status(&self, stamp: &str) -> ObjectStatus<'_> {
        if self.annotation(CLUSTER_REQUEST) != stamp
            || string(&self.value, "/status/lastHandledReconcileAt") != stamp
            || (self.annotation(CLUSTER_RESET) == stamp
                && string(&self.value, "/status/lastHandledResetAt") != stamp)
            || !observed(&self.value)
        {
            return ObjectStatus::Pending;
        }
        let (stalled, message) = condition(&self.value, "Stalled");
        if stalled {
            let kind = string(&self.value, "/kind");
            let namespace = string(&self.value, "/metadata/namespace");
            let name = string(&self.value, "/metadata/name");
            ObjectStatus::Failed(format!("{kind} {namespace}/{name}: {message}"))
        } else if condition(&self.value, "Ready").0 {
            ObjectStatus::Ready(string(&self.value, "/status/artifact/revision"))
        } else {
            ObjectStatus::Pending
        }
    }
}

enum ObjectStatus<'a> {
    Pending,
    Ready(&'a str),
    Failed(String),
}

impl<'a> Driver<'a> {
    pub fn new(kube: &'a Kubernetes) -> Result<Self, Error> {
        let artifact = artifact::client_builder()
            .build()
            .map_err(|source| Error::ArtifactRequest(source.without_url()))?;
        Ok(Self { kube, artifact })
    }

    pub async fn discover(&self) -> Result<Target, Error> {
        let object = self
            .kube
            .get(CONFIG_MAPS, Some(CONFIG_NAMESPACE), CONFIG_NAME)
            .await
            .map_err(Error::Discovery)?;
        Config::parse(&config_data(&object)?)?;
        Ok(Target {
            name: CONFIG_NAME.into(),
            namespace: CONFIG_NAMESPACE.into(),
            uid: string(&object, "/metadata/uid").into(),
            generation: integer(&object, "/metadata/generation").max(1),
            driver: DRIVER.into(),
            resource: config_reference(),
            driver_config: json!({"digest": config_digest(&object)}),
            ..Target::default()
        })
    }

    pub async fn validate(&self, target: &Target) -> Result<(), Error> {
        self.configuration(target).await.map(|_| ())
    }

    async fn configuration(&self, target: &Target) -> Result<Config, Error> {
        if target.driver != DRIVER || target.resource != config_reference() || target.uid.is_empty()
        {
            return Err(Error::Invalid(
                "cluster rollout requires the configured IaC ConfigMap",
            ));
        }
        let digest = string(&target.driver_config, "/digest");
        if digest.is_empty() {
            return Err(Error::Invalid(
                "cluster rollout configuration digest is required",
            ));
        }
        let object = self
            .kube
            .get(CONFIG_MAPS, Some(CONFIG_NAMESPACE), CONFIG_NAME)
            .await?;
        let data = config_data(&object)?;
        if string(&object, "/metadata/uid") != target.uid || config_digest(&object) != digest {
            return Err(Error::ConfigurationChanged);
        }
        Config::parse(&data)
    }

    pub async fn trigger(&self, target: &Target, run: &str) -> Result<Receipt, Error> {
        let config = self.configuration(target).await?;
        if run.is_empty() {
            return Err(Error::Invalid("cluster rollout run identity is required"));
        }
        for mut object in self.resources(&config).await? {
            let reset_only = object.resource.group != SOURCE_GROUP;
            self.request(&mut object, run, reset_only).await?;
        }
        Ok(Receipt {
            driver: DRIVER.into(),
            data: json!({"requestedAt": run}),
        })
    }

    pub async fn observe(&self, target: &Target, receipt: &Receipt) -> Result<Progress, Error> {
        let config = match self.configuration(target).await {
            Ok(config) => config,
            Err(Error::ConfigurationChanged) => {
                return Ok(failed(Error::ConfigurationChanged.to_string()));
            }
            Err(error) => return Err(error),
        };
        let stamp = string(&receipt.data, "/requestedAt");
        if receipt.driver != DRIVER || stamp.is_empty() {
            return Err(Error::Invalid("invalid cluster rollout receipt"));
        }
        let mut objects = self.resources(&config).await?;
        if objects.is_empty() {
            return Err(Error::Invalid(
                "no Kubernetes delivery resources are available",
            ));
        }
        let root = objects
            .iter()
            .find(|object| object.identity(GIT, SYSTEM, SYSTEM))
            .ok_or(Error::Invalid(
                "cluster GitRepository flux-system/flux-system is missing",
            ))?;
        let revision = match root.status(stamp) {
            ObjectStatus::Pending => {
                return Ok(Progress::progressing("syncing Kubernetes delivery sources"));
            }
            ObjectStatus::Failed(message) => return Ok(failed(message)),
            ObjectStatus::Ready(revision) => revision.to_owned(),
        };
        let bootstrapped = bootstrap_names().into_iter().all(|name| {
            objects.iter().any(|object| {
                object.identity(KUSTOMIZATIONS, SYSTEM, name)
                    && object.annotation(CLUSTER_BOOTSTRAP) == stamp
            })
        });
        if !bootstrapped {
            let manifests = artifact::fetch(&self.artifact, &root.value, &config).await?;
            self.apply_bootstrap(manifests, stamp).await?;
            objects = self.resources(&config).await?;
        }

        // Refresh bootstrap secrets before reconciling services that use their substitutions.
        if let Some(secrets) = objects
            .iter_mut()
            .find(|object| object.identity(KUSTOMIZATIONS, SYSTEM, bootstrap_names()[0]))
        {
            self.request(secrets, stamp, false).await?;
            match secrets.status(stamp) {
                ObjectStatus::Pending => {
                    return Ok(Progress::progressing("syncing cluster bootstrap secrets"));
                }
                ObjectStatus::Failed(message) => return Ok(failed(message)),
                ObjectStatus::Ready(_) => {}
            }
        }

        let mut ready = 0;
        let mut failures = Vec::new();
        for object in &mut objects {
            self.request(object, stamp, false).await?;
            match object.status(stamp) {
                ObjectStatus::Pending => {}
                ObjectStatus::Ready(_) => ready += 1,
                ObjectStatus::Failed(message) => failures.push(message),
            }
        }
        if !failures.is_empty() {
            return Ok(failed(failures.join("; ")));
        }
        if ready != objects.len() {
            return Ok(Progress::progressing(format!(
                "Kubernetes cluster sync: {ready}/{} resources ready",
                objects.len()
            )));
        }
        Ok(Progress {
            state: State::Converged,
            message: format!("Kubernetes cluster synced; {ready} resources ready"),
            observed_revision: revision,
            retry_after: Duration::ZERO,
            permanent_failure: false,
        })
    }

    async fn resources(&self, config: &Config) -> Result<Vec<FluxObject>, Error> {
        let mut resources = Vec::new();
        for (resource, kind) in RESOURCES {
            let mut items = match self.kube.list(resource, None, &[]).await {
                Ok(items) => items,
                Err(error) if error.not_found() => continue,
                Err(source) => return Err(Error::List { kind, source }),
            };
            items.retain(|item| {
                let namespace = string(item, "/metadata/namespace");
                !(matches!(
                    namespace,
                    "ios" | "macos" | "delivery-system" | "kube-system"
                ) || config.excluded.iter().any(|excluded| excluded == namespace)
                    || item["metadata"]["labels"]["gantry.jr200-labs.github.io/rollout"]
                        == "disabled"
                    || (kind == "HelmRepository" && string(item, "/spec/type") == "oci"))
            });
            items.sort_by_cached_key(|object| {
                format!(
                    "{}/{}",
                    string(object, "/metadata/namespace"),
                    string(object, "/metadata/name")
                )
            });
            resources.extend(
                items
                    .into_iter()
                    .map(|value| FluxObject { resource, value }),
            );
        }
        Ok(resources)
    }

    async fn request(
        &self,
        object: &mut FluxObject,
        stamp: &str,
        reset_only: bool,
    ) -> Result<(), Error> {
        let Some(annotations) = object.request_annotations(stamp, reset_only) else {
            return Ok(());
        };
        let namespace = string(&object.value, "/metadata/namespace");
        let name = string(&object.value, "/metadata/name");
        let patch = json!({"metadata": {
            "uid": string(&object.value, "/metadata/uid"),
            "resourceVersion": string(&object.value, "/metadata/resourceVersion"),
            "annotations": annotations,
        }});
        self.kube
            .merge_patch(object.resource, namespace, name, &patch)
            .await
            .map_err(|source| Error::Request {
                kind: string(&object.value, "/kind").into(),
                namespace: namespace.into(),
                name: name.into(),
                source,
            })?;

        // The resource list still has the pre-reset status. Record the annotations so that
        // observation waits for the reset acknowledgement before interpreting Stalled.
        if let Some(annotations) = annotations.as_object() {
            for (key, value) in annotations {
                object.value["metadata"]["annotations"][key] = value.clone();
            }
        }
        Ok(())
    }

    async fn apply_bootstrap(&self, manifests: Vec<Value>, stamp: &str) -> Result<(), Error> {
        for mut desired in manifests {
            let name = string(&desired, "/metadata/name");
            let current = match self.kube.get(KUSTOMIZATIONS, Some(SYSTEM), name).await {
                Ok(current) => current,
                Err(error) if error.not_found() => {
                    desired["metadata"]["annotations"] = json!({ (CLUSTER_BOOTSTRAP): stamp });
                    self.kube.create(KUSTOMIZATIONS, SYSTEM, &desired).await?;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            if current["metadata"]["annotations"][CLUSTER_BOOTSTRAP] == stamp {
                continue;
            }
            let patch = bootstrap_patch(&current, &desired, stamp);
            self.kube
                .json_patch(KUSTOMIZATIONS, SYSTEM, name, &patch)
                .await
                .map_err(|source| Error::Bootstrap {
                    name: name.into(),
                    source,
                })?;
        }
        Ok(())
    }
}

fn bootstrap_patch(current: &Value, desired: &Value, stamp: &str) -> Value {
    let mut annotations = current["metadata"]["annotations"].clone();
    annotations[CLUSTER_BOOTSTRAP] = json!(stamp);
    // Guard against overwriting a concurrent GitOps update.
    json!([
        {"op": "test", "path": "/metadata/resourceVersion", "value": string(current, "/metadata/resourceVersion")},
        {"op": "add", "path": "/spec", "value": desired["spec"]},
        {"op": "add", "path": "/metadata/annotations", "value": annotations},
    ])
}

fn config_reference() -> Reference {
    Reference {
        api_version: "v1".into(),
        kind: "ConfigMap".into(),
        namespace: CONFIG_NAMESPACE.into(),
        name: CONFIG_NAME.into(),
    }
}

fn config_data(object: &Value) -> Result<BTreeMap<String, String>, Error> {
    serde_json::from_value::<Option<_>>(object["data"].clone())
        .map(Option::unwrap_or_default)
        .map_err(Error::ConfigurationData)
}

fn config_digest(object: &Value) -> String {
    go_json_digest(object["data"].clone())
}

fn failed(message: String) -> Progress {
    Progress {
        state: State::Failed,
        message,
        observed_revision: String::new(),
        retry_after: Duration::ZERO,
        permanent_failure: true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_stall_waits_for_reset_acknowledgment_and_does_not_repeat_the_reset() {
        let stamp = "run-1";
        let mut object = FluxObject {
            resource: HELM_RELEASES,
            value: json!({
                "kind": "HelmRelease",
                "metadata": {"namespace":"apps", "name":"sample", "generation": 2,
                    "annotations": {(CLUSTER_REQUEST):stamp}},
                "status": {"observedGeneration":2, "lastHandledReconcileAt":stamp,
                    "conditions":[{"type":"Stalled","status":"True","message":"RetriesExceeded"}]},
            }),
        };
        let annotations = object.request_annotations(stamp, false).unwrap();
        assert_eq!(annotations[RESET], stamp);
        object.value["metadata"]["annotations"] = annotations;
        assert!(matches!(object.status(stamp), ObjectStatus::Pending));
        assert!(object.request_annotations(stamp, false).is_none());
        object.value["status"]["lastHandledResetAt"] = json!(stamp);
        assert!(matches!(object.status(stamp), ObjectStatus::Failed(message)
            if message == "HelmRelease apps/sample: RetriesExceeded"));
    }

    #[test]
    fn bootstrap_replaces_spec_with_a_resource_version_guard() {
        let current =
            json!({"metadata": {"annotations": {"keep":"annotation"}, "resourceVersion":"42"}});
        let desired = json!({"spec":{"path":"./new/services"}});
        let patch = bootstrap_patch(&current, &desired, "run-1");
        assert_eq!(
            patch,
            json!([
                {"op":"test", "path":"/metadata/resourceVersion", "value":"42"},
                {"op":"add", "path":"/spec", "value":{"path":"./new/services"}},
                {"op":"add", "path":"/metadata/annotations", "value":{"keep":"annotation",(CLUSTER_BOOTSTRAP):"run-1"}}
            ])
        );
    }
}
