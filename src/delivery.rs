mod approval;
use std::fmt::Write;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::kubernetes::{self, Kubernetes, Resource};

pub mod controller;
pub mod event_probe;
pub mod evidence;
pub mod flux;
pub mod workload;

pub const POLICIES: Resource =
    Resource::new("gantry.jr200-labs.github.io", "v1alpha1", "gantrypolicies");
pub const RUNS: Resource = Resource::new("gantry.jr200-labs.github.io", "v1alpha1", "deliveryruns");
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(600);

fn sha256_hex(value: &[u8]) -> String {
    let digest = Sha256::digest(value);
    let mut encoded = String::with_capacity(digest.len() * 2);
    for byte in digest {
        write!(&mut encoded, "{byte:02x}").expect("writing to a String cannot fail");
    }
    encoded
}

#[derive(Clone, Debug, Default, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Reference {
    pub api_version: String,
    pub kind: String,
    pub namespace: String,
    pub name: String,
}

impl Reference {
    pub fn resource(&self) -> Result<Resource, Error> {
        match (self.api_version.as_str(), self.kind.as_str()) {
            ("v1", "ConfigMap") => Ok(Resource::new("", "v1", "configmaps")),
            ("helm.toolkit.fluxcd.io/v2", "HelmRelease") => Ok(Resource::new(
                "helm.toolkit.fluxcd.io",
                "v2",
                "helmreleases",
            )),
            ("kustomize.toolkit.fluxcd.io/v1", "Kustomization") => Ok(Resource::new(
                "kustomize.toolkit.fluxcd.io",
                "v1",
                "kustomizations",
            )),
            _ => Err(Error::UnsupportedResource {
                version: self.api_version.clone(),
                kind: self.kind.clone(),
            }),
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct WorkloadExpectation {
    #[serde(flatten)]
    pub resource: Reference,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub mode: String,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ApplicationVerification {
    pub verifier: String,
    #[serde(skip_serializing_if = "Value::is_null")]
    pub data: Value,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub observation_window: String,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Target {
    pub name: String,
    pub namespace: String,
    pub uid: String,
    pub generation: i64,
    pub driver: String,
    pub resource: Reference,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub dependencies: Vec<Reference>,
    #[serde(skip_serializing_if = "Value::is_null")]
    pub driver_config: Value,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub verify: Vec<WorkloadExpectation>,
    #[serde(
        rename = "applicationVerification",
        skip_serializing_if = "Option::is_none"
    )]
    pub application: Option<ApplicationVerification>,
    #[serde(skip)]
    pub timeout: Duration,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize)]
pub enum Phase {
    Pending,
    Reconciling,
    Verifying,
    VerifyingApplication,
    RollingBack,
    VerifyingRollback,
    Succeeded,
    RolledBack,
    Failed,
    TimedOut,
}

impl Phase {
    pub fn read(run: &Value) -> Option<Self> {
        Some(match string(run, "/status/phase") {
            "" | "Pending" => Self::Pending,
            "Reconciling" => Self::Reconciling,
            "Verifying" => Self::Verifying,
            "VerifyingApplication" => Self::VerifyingApplication,
            "RollingBack" => Self::RollingBack,
            "VerifyingRollback" => Self::VerifyingRollback,
            "Succeeded" => Self::Succeeded,
            "RolledBack" => Self::RolledBack,
            "Failed" => Self::Failed,
            "TimedOut" => Self::TimedOut,
            _ => return None,
        })
    }

    pub fn terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::RolledBack | Self::Failed | Self::TimedOut
        )
    }
}

pub const PROGRESS_RETRY: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum State {
    Pending,
    Progressing,
    Converged,
    Failed,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Receipt {
    pub driver: String,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub data: Value,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Release {
    pub current: String,
    pub target: String,
    pub resources: Vec<ResourceSnapshot>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ContainerImage {
    pub container: String,
    pub image: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ResourceSnapshot {
    pub resource: Reference,
    pub digest: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<ContainerImage>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Progress {
    pub state: State,
    pub message: String,
    pub observed_revision: String,
    pub retry_after: Duration,
    pub permanent_failure: bool,
}

impl Progress {
    fn progressing(message: impl Into<String>) -> Self {
        Self {
            state: State::Progressing,
            message: message.into(),
            observed_revision: String::new(),
            retry_after: PROGRESS_RETRY,
            permanent_failure: false,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(&'static str),
    #[error("unsupported delivery resource {version} {kind}")]
    UnsupportedResource { version: String, kind: String },
    #[error("list Flux {kind} objects: {source}")]
    FluxDiscovery {
        kind: &'static str,
        source: kubernetes::Error,
    },
    #[error("discover workloads for Flux {kind} {namespace}/{name}: {source}")]
    FluxWorkloadDiscovery {
        kind: &'static str,
        namespace: String,
        name: String,
        source: kubernetes::Error,
    },
    #[error("read Helm values ConfigMap {namespace}/{name}: {source}")]
    HelmValuesRead {
        namespace: String,
        name: String,
        source: kubernetes::Error,
    },
    #[error("parse Helm values ConfigMap {namespace}/{name} key {key}: {source}")]
    HelmValuesParse {
        namespace: String,
        name: String,
        key: String,
        source: serde_yaml_ng::Error,
    },
    #[error(transparent)]
    Api(#[from] kubernetes::Error),
    #[error("invalid delivery target: {0}")]
    Decode(#[from] serde_json::Error),
}

pub async fn load_target(client: &Kubernetes, run: &Value) -> Result<Target, Error> {
    if let Some(snapshot) = run
        .pointer("/spec/target")
        .filter(|value| value.is_object())
    {
        let mut target: Target = serde_json::from_value(snapshot.clone())?;
        if target.uid.is_empty() || target.generation < 1 || target.driver.is_empty() {
            return Err(Error::Invalid("approved target snapshot is incomplete"));
        }
        let resource = target.resource.resource()?;
        let current = client
            .get(
                resource,
                Some(&target.resource.namespace),
                &target.resource.name,
            )
            .await?;
        let generation_changed =
            integer(&current, "/metadata/generation").max(1) != target.generation;
        if string(&current, "/metadata/uid") != target.uid || generation_changed {
            return Err(Error::Invalid("delivery resource changed after approval"));
        }
        target.timeout = DEFAULT_TIMEOUT;
        return Ok(target);
    }

    Err(Error::Invalid("missing approved target snapshot"))
}

pub fn expired(run: &Value, timeout: Duration, now: DateTime<Utc>) -> bool {
    let has_expired = DateTime::parse_from_rfc3339(string(run, "/spec/expiresAt"))
        .is_ok_and(|deadline| now >= deadline);
    has_expired
        || DateTime::parse_from_rfc3339(string(run, "/metadata/creationTimestamp"))
            .ok()
            .and_then(|start| (now - start.to_utc()).to_std().ok())
            .is_some_and(|age| age > timeout)
}

pub fn parse_duration(mut input: &str) -> Option<Duration> {
    input = input.strip_prefix('+').unwrap_or(input);
    let mut nanos = 0_u128;
    while !input.is_empty() {
        let start =
            input.find(|character: char| !character.is_ascii_digit() && character != '.')?;
        let (number, rest) = input.split_at(start);
        let split = rest
            .find(|character: char| character.is_ascii_digit() || character == '.')
            .unwrap_or(rest.len());
        let (unit, next) = rest.split_at(split);
        let scale = match unit {
            "ns" => 1,
            "us" | "µs" | "μs" => 1000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return None,
        };
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        if whole.is_empty() && fraction.is_empty() {
            return None;
        }
        let whole = if whole.is_empty() {
            0
        } else {
            whole.parse::<u128>().ok()?
        };
        let mut digits = 0_u128;
        let mut divisor = 1_u128;
        for (index, digit) in fraction.bytes().enumerate() {
            if !digit.is_ascii_digit() {
                return None;
            }
            if index < 24 {
                digits = digits * 10 + u128::from(digit - b'0');
                divisor *= 10;
            }
        }
        nanos = nanos
            .checked_add(whole.checked_mul(scale)?)?
            .checked_add(digits * scale / divisor)?;
        input = next;
    }
    if nanos == 0 || nanos > i64::MAX as u128 {
        return None;
    }
    Some(Duration::from_nanos(nanos as u64))
}

pub fn string<'a>(raw: &'a Value, pointer: &str) -> &'a str {
    raw.pointer(pointer)
        .and_then(Value::as_str)
        .unwrap_or_default()
}

pub fn integer(raw: &Value, pointer: &str) -> i64 {
    raw.pointer(pointer)
        .and_then(Value::as_i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn timeout_uses_approved_deadline_then_creation_age() {
        let now = DateTime::<Utc>::from_timestamp(1000, 0).unwrap();
        let run = json!({
            "metadata":{"creationTimestamp":"1970-01-01T00:10:00Z"},
            "spec":{"expiresAt":"1970-01-01T00:20:00Z"},
        });
        assert!(!expired(&run, Duration::from_secs(400), now));
        assert!(expired(&run, Duration::from_secs(399), now));
        assert!(expired(
            &run,
            Duration::from_secs(900),
            DateTime::<Utc>::from_timestamp(1200, 0).unwrap()
        ));
        assert!(
            Phase::read(&json!({"status":{"phase":"RolledBack"}}))
                .unwrap()
                .terminal()
        );
        assert!(!Phase::read(&json!({})).unwrap().terminal());
    }

    #[test]
    fn parses_go_duration_units_and_checks_overflow() {
        assert_eq!(parse_duration("1m2.5s"), Some(Duration::from_millis(62500)));
        assert_eq!(parse_duration("1µs4ns"), Some(Duration::from_nanos(1004)));
        for invalid in ["", "0", "-1s", "1", "1..2s", "99999999999999999999h"] {
            assert!(parse_duration(invalid).is_none(), "{invalid}");
        }
    }
}
