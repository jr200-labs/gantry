use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    ApplicationVerification, ContainerImage, PROGRESS_RETRY, Phase, RUNS, Receipt, Reference,
    ResourceSnapshot, State, Target, event_probe, expired, flux, load_target, parse_duration,
    string, workload,
};
use crate::{
    kubernetes::{self, Kubernetes},
    metrics::Metrics,
};

mod poll;

pub use poll::{DEFAULT_RETENTION, Poll, Reconciliation};

const OBSERVATION_WINDOW: Duration = Duration::from_secs(120);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Kubernetes(#[from] kubernetes::Error),
    #[error(transparent)]
    Delivery(#[from] super::Error),
    #[error(transparent)]
    Cluster(#[from] flux::cluster::Error),
    #[error("encode Delivery Run status: {0}")]
    Status(#[from] serde_json::Error),
    #[error("delivery status field {0} is not an object")]
    InvalidStatus(String),
}

pub struct Reconciler<'a> {
    cluster_only: bool,
    kube: &'a Kubernetes,
    cluster: flux::cluster::Driver<'a>,
    application: event_probe::Verifier,
    metrics: Metrics,
}

#[derive(Clone, Copy)]
enum Driver {
    Flux,
    Cluster,
}

impl Driver {
    fn name(self) -> &'static str {
        match self {
            Self::Flux => "flux",
            Self::Cluster => flux::cluster::DRIVER,
        }
    }

    fn by_name(name: &str) -> Option<Self> {
        match name {
            "flux" => Some(Self::Flux),
            flux::cluster::DRIVER => Some(Self::Cluster),
            _ => None,
        }
    }
}

impl<'a> Reconciler<'a> {
    pub fn new(kube: &'a Kubernetes, application: event_probe::Verifier) -> Result<Self, Error> {
        Ok(Self {
            kube,
            cluster_only: false,
            cluster: flux::cluster::Driver::new(kube)?,
            application,
            metrics: Metrics::default(),
        })
    }

    pub fn cluster_executor(mut self, cluster: bool) -> Self {
        self.cluster_only = cluster;
        self
    }

    fn owns(&self, run: &Value) -> bool {
        (string(run, "/spec/target/driver") == "flux-cluster") == self.cluster_only
    }

    async fn managed_policy(&self, t: &Target) -> Result<Option<String>, Error> {
        let r = &t.resource;
        if r.kind != "HelmRelease" {
            return Ok(None);
        }
        match self
            .kube
            .get(super::POLICIES, Some(&r.namespace), &r.name)
            .await
        {
            Ok(policy) => Ok(Some(super::evidence::fingerprint(&policy))),
            Err(e) if e.not_found() => {
                let hr = self
                    .kube
                    .get(r.resource()?, Some(&r.namespace), &r.name)
                    .await?;
                // An opted-in release must never fall back to ordinary Flux handling.
                Ok((hr["spec"]["values"]["deliveryChecks"]["enabled"] == true
                    || hr["metadata"]["annotations"]["gantry.jr200-labs.github.io/policy"]
                        .is_string())
                .then(String::new))
            }
            Err(e) => Err(e.into()),
        }
    }

    pub fn with_metrics(mut self, metrics: Metrics) -> Self {
        self.metrics = metrics;
        self
    }

    pub async fn reconcile(
        &self,
        namespace: &str,
        name: &str,
        now: DateTime<Utc>,
    ) -> Result<Duration, Error> {
        let mut run = match self.kube.get(RUNS, Some(namespace), name).await {
            Ok(run) => run,
            Err(error) if error.not_found() => return Ok(Duration::ZERO),
            Err(error) => return Err(error.into()),
        };
        if !self.owns(&run) {
            return Ok(Duration::ZERO);
        }
        let phase = Phase::read(&run).unwrap_or(Phase::Verifying);
        if phase.terminal() {
            return Ok(Duration::ZERO);
        }
        if !super::approval::valid(&run, now) {
            return self
                .transition(
                    &mut run,
                    Phase::Failed,
                    "InvalidApproval",
                    "approval identity or snapshot mismatch",
                    now,
                )
                .await;
        }
        let target = match load_target(self.kube, &run).await {
            Ok(target) => target,
            Err(super::Error::Api(error)) if error.retryable() => {
                let timeout = super::DEFAULT_TIMEOUT;
                if expired(&run, timeout, now) {
                    return self
                        .transition(
                            &mut run,
                            Phase::TimedOut,
                            "DeadlineExceeded",
                            "delivery target could not be read before the approved deadline",
                            now,
                        )
                        .await;
                }
                return Err(error.into());
            }
            Err(error) => {
                return self
                    .transition(
                        &mut run,
                        Phase::Failed,
                        "InvalidTarget",
                        &error.to_string(),
                        now,
                    )
                    .await;
            }
        };
        if expired(&run, target.timeout, now) && phase != Phase::VerifyingApplication {
            let mut detail = "delivery run exceeded its approved deadline".to_owned();
            if let Some(version) = flux::expected_version(&target) {
                detail = format!(
                    "{detail} waiting for {version}. {}",
                    string(&run, "/status/workloads/message")
                );
            }
            return self
                .transition(&mut run, Phase::TimedOut, "DeadlineExceeded", &detail, now)
                .await;
        }
        let Some(driver) = Driver::by_name(&target.driver) else {
            let message = format!("delivery driver {:?} is not registered", target.driver);
            return self
                .transition(&mut run, Phase::Failed, "DriverUnavailable", &message, now)
                .await;
        };
        match phase {
            Phase::Pending => self.pending(&mut run, &target, driver, now).await,
            Phase::Reconciling => self.observe_delivery(&mut run, &target, driver, now).await,
            Phase::VerifyingApplication => {
                self.verify_application(&mut run, &target, driver, now)
                    .await
            }
            _ => self.verify_workloads(&mut run, &target, driver, now).await,
        }
    }

    async fn pending(
        &self,
        run: &mut Value,
        target: &Target,
        driver: Driver,
        now: DateTime<Utc>,
    ) -> Result<Duration, Error> {
        let validated = match driver {
            Driver::Flux => flux::validate(target).map_err(Error::from),
            Driver::Cluster => self.cluster.validate(target).await.map_err(Error::from),
        };
        if let Err(error) = validated {
            return self
                .transition(run, Phase::Failed, "InvalidTarget", &error.to_string(), now)
                .await;
        }
        if let Some(policy) = self.managed_policy(target).await? {
            let r = &target.resource;
            let object = self
                .kube
                .get(r.resource()?, Some(&r.namespace), &r.name)
                .await?;
            if !super::evidence::policy_matches(&object, &policy) {
                return self
                    .transition(
                        run,
                        Phase::Failed,
                        "PolicyMismatch",
                        "Missing or mismatched release verification policy",
                        now,
                    )
                    .await;
            }
        }
        if matches!(driver, Driver::Flux) && run.pointer("/status/release/baseline").is_none() {
            let release = flux::release(self.kube, target).await?;
            if let Some(tag) = flux::expected_version(target)
                && tag != release.target
            {
                return self.transition(run,Phase::Failed,"GitPinMismatch","Requested version does not match the reviewed Git image. Update the Git pin before retrying.",now).await;
            }
            set(run, &["release", "current"], json!(release.current))?;
            set(run, &["release", "target"], json!(release.target))?;
            set(
                run,
                &["release", "baseline"],
                slice_value(&release.resources)?,
            )?;
            self.update_status(run).await?;
        }
        let name = string(run, "/metadata/name");
        let started = Instant::now();
        let receipt = match driver {
            Driver::Flux => flux::trigger(self.kube, target, name)
                .await
                .map_err(Error::from),
            Driver::Cluster => self
                .cluster
                .trigger(target, name)
                .await
                .map_err(Error::from),
        };
        self.observe_driver("trigger", driver.name(), started, receipt.is_ok());
        tracing::info!(
            delivery_run = name,
            driver = driver.name(),
            succeeded = receipt.is_ok(),
            "Delivery Driver trigger completed"
        );
        let receipt = receipt?;
        set(
            run,
            &["delivery", "receipt"],
            serde_json::to_value(receipt)?,
        )?;
        self.transition(
            run,
            Phase::Reconciling,
            "DeliveryTriggered",
            "delivery reconciliation requested",
            now,
        )
        .await
    }

    async fn observe_delivery(
        &self,
        run: &mut Value,
        target: &Target,
        driver: Driver,
        now: DateTime<Utc>,
    ) -> Result<Duration, Error> {
        let receipt = match read_receipt(run) {
            Ok(receipt) => receipt,
            Err(error) => {
                return self
                    .transition(run, Phase::Failed, "InvalidReceipt", &error, now)
                    .await;
            }
        };
        let started = Instant::now();
        let progress = match driver {
            Driver::Flux => flux::observe(self.kube, target, &receipt)
                .await
                .map_err(Error::from),
            Driver::Cluster => self
                .cluster
                .observe(target, &receipt)
                .await
                .map_err(Error::from),
        };
        self.observe_driver("observe", driver.name(), started, progress.is_ok());
        let progress = progress?;
        set(run, &["delivery", "state"], json!(progress.state))?;
        set(run, &["delivery", "message"], json!(progress.message))?;
        if !progress.observed_revision.is_empty() {
            set(
                run,
                &["delivery", "observedRevision"],
                json!(progress.observed_revision),
            )?;
        }
        if let Some(policy) = self.managed_policy(target).await? {
            let object = self
                .kube
                .get(
                    target.resource.resource()?,
                    Some(&target.resource.namespace),
                    &target.resource.name,
                )
                .await?;
            if !super::evidence::policy_matches(&object, &policy) {
                return self
                    .transition(
                        run,
                        Phase::Failed,
                        "PolicyMismatch",
                        "Release verification policy changed",
                        now,
                    )
                    .await;
            }
            let evidence = super::evidence::checked(self.kube, &object).await?;
            let state = string(&evidence, "/state");
            set(run, &["delivery", "evidence"], evidence.clone())?;
            if evidence["request"] == receipt.data["requestedAt"] {
                if state == "VerifyingRollback" {
                    return self
                        .transition(
                            run,
                            Phase::Failed,
                            "RollbackUnverified",
                            "Helm rolled back but restoration evidence is missing or stale",
                            now,
                        )
                        .await;
                }
                if state == "RolledBack" {
                    self.capture_release_changes(run, target, driver).await?;
                    return self
                        .transition(
                            run,
                            Phase::RolledBack,
                            "FluxRollback",
                            "Flux restored the previous release after failed verification",
                            now,
                        )
                        .await;
                }
                if progress.state == State::Converged && state != "Verified" {
                    set(
                        run,
                        &["delivery", "message"],
                        json!("Waiting for matching Helm test evidence"),
                    )?;
                    self.update_status(run).await?;
                    return Ok(PROGRESS_RETRY);
                }
            } else if progress.state == State::Converged {
                return Ok(PROGRESS_RETRY);
            }
        }
        if progress.state == State::Failed || progress.permanent_failure {
            return self
                .transition(run, Phase::Failed, "DeliveryFailed", &progress.message, now)
                .await;
        }
        if progress.state != State::Converged {
            self.update_status(run).await?;
            return Ok(retry(progress.retry_after));
        }
        self.transition(
            run,
            Phase::Verifying,
            "DeliveryConverged",
            &progress.message,
            now,
        )
        .await
    }

    async fn verify_workloads(
        &self,
        run: &mut Value,
        target: &Target,
        driver: Driver,
        now: DateTime<Utc>,
    ) -> Result<Duration, Error> {
        let progress = self
            .workload_progress(target, flux::expected_version(target))
            .await?;
        set(run, &["workloads"], serde_json::to_value(&progress)?)?;
        if let Some(policy) = self.managed_policy(target).await? {
            let r = &target.resource;
            let hr = self
                .kube
                .get(r.resource()?, Some(&r.namespace), &r.name)
                .await?;
            let proof = super::evidence::evidence(&hr);
            if !super::evidence::policy_matches(&hr, &policy)
                || proof["state"] != "Verified"
                || proof != run["status"]["delivery"]["evidence"]
            {
                return self
                    .transition(
                        run,
                        Phase::Failed,
                        "AttemptChanged",
                        "Helm attempt changed during verification",
                        now,
                    )
                    .await;
            }
            let deployment = self
                .kube
                .get(workload::DEPLOYMENTS, Some(&r.namespace), &r.name)
                .await?;
            let identity = super::evidence::live_identity(&hr, &deployment);
            if progress.state != State::Converged || identity.is_none() {
                set(run, &["delivery", "stable"], Value::Null)?;
                self.update_status(run).await?;
                return Ok(PROGRESS_RETRY);
            }
            let identity = identity.unwrap_or_default();
            if run["status"]["delivery"]["stable"]["identity"] != identity {
                set(
                    run,
                    &["delivery", "stable"],
                    json!({"identity":identity,"since":timestamp(now)}),
                )?;
                self.update_status(run).await?;
                return Ok(PROGRESS_RETRY);
            }
            if date(run, "/status/delivery/stable/since")
                .is_none_or(|t| now - t < chrono::Duration::seconds(30))
            {
                return Ok(PROGRESS_RETRY);
            }
        }
        if progress.state != State::Converged {
            self.update_status(run).await?;
            return Ok(retry(progress.retry_after));
        }
        let Some(application) = application(target) else {
            self.capture_release_changes(run, target, driver).await?;
            return self
                .transition(
                    run,
                    Phase::Succeeded,
                    "WorkloadsAvailable",
                    &progress.message,
                    now,
                )
                .await;
        };

        let window = parse_duration(&application.observation_window)
            .filter(|window| *window <= target.timeout)
            .unwrap_or(OBSERVATION_WINDOW);
        let calculated = now + window;
        let deadline =
            date(run, "/spec/expiresAt").map_or(calculated, |approved| calculated.min(approved));
        set(
            run,
            &["applicationVerification", "startedAt"],
            json!(timestamp(now)),
        )?;
        set(
            run,
            &["applicationVerification", "deadline"],
            json!(timestamp(deadline)),
        )?;
        self.transition(
            run,
            Phase::VerifyingApplication,
            "WorkloadsAvailable",
            "Application workloads available; verifying application",
            now,
        )
        .await
    }

    async fn verify_application(
        &self,
        run: &mut Value,
        target: &Target,
        driver: Driver,
        now: DateTime<Utc>,
    ) -> Result<Duration, Error> {
        let verifier = application(target).map_or("", |app| app.verifier.as_str());
        let Some(application) =
            application(target).filter(|app| app.verifier == event_probe::VERIFIER)
        else {
            return self
                .verification_failed(
                    run,
                    driver,
                    "VerifierUnavailable",
                    &format!("application verifier {verifier:?} is not registered"),
                    now,
                )
                .await;
        };
        let started = Instant::now();
        let progress = self
            .application
            .verify(
                application,
                string(run, "/metadata/name"),
                string(run, "/status/delivery/observedRevision"),
            )
            .await;
        let result = format!("{:?}", progress.state).to_ascii_lowercase();
        let labels = [("provider", event_probe::VERIFIER), ("result", &result)];
        self.metrics
            .add("gantry_application_verifications_total", &labels, 1);
        self.metrics.observe(
            "gantry_application_verification_duration_seconds",
            &labels,
            started.elapsed(),
        );
        let message = sanitize(&progress.message);
        set(
            run,
            &["applicationVerification", "state"],
            json!(progress.state),
        )?;
        set(run, &["applicationVerification", "message"], json!(message))?;
        let past_deadline = date(run, "/status/applicationVerification/deadline")
            .is_some_and(|deadline| now + started.elapsed() >= deadline);
        if progress.permanent_failure
            || progress.state == State::Failed
            || (progress.state != State::Converged && past_deadline)
        {
            let reason = if message.is_empty() {
                "application verification deadline exceeded"
            } else {
                &message
            };
            return self
                .verification_failed(run, driver, "ApplicationVerificationFailed", reason, now)
                .await;
        }
        if progress.state != State::Converged {
            self.update_status(run).await?;
            return Ok(retry(progress.retry_after));
        }
        if let Some(tag) = flux::expected_version(target) {
            let workloads = self.workload_progress(target, Some(tag)).await?;
            set(run, &["workloads"], serde_json::to_value(&workloads)?)?;
            if workloads.state != State::Converged {
                return self
                    .transition(
                        run,
                        Phase::Verifying,
                        "WaitingForVersion",
                        &workloads.message,
                        now,
                    )
                    .await;
            }
        }
        self.capture_release_changes(run, target, driver).await?;
        self.transition(
            run,
            Phase::Succeeded,
            "ApplicationVerified",
            &progress.message,
            now,
        )
        .await
    }

    // Flux owns Helm remediation. Never copy a Helm spec (which can include
    // credentials) into status or patch it over a newer Git revision.
    async fn verification_failed(
        &self,
        run: &mut Value,
        _driver: Driver,
        reason: &str,
        message: &str,
        now: DateTime<Utc>,
    ) -> Result<Duration, Error> {
        self.transition(run, Phase::Failed, reason, &sanitize(message), now)
            .await
    }

    async fn capture_release_changes(
        &self,
        run: &mut Value,
        target: &Target,
        driver: Driver,
    ) -> Result<(), Error> {
        if matches!(driver, Driver::Cluster) {
            return Ok(());
        }
        let after = flux::release(self.kube, target).await?;
        if !after.current.is_empty() && after.current != "unknown" {
            set(run, &["release", "target"], json!(after.current))?;
        }
        let before: Vec<ResourceSnapshot> = run
            .pointer("/status/release/baseline")
            .and_then(|value| serde_json::from_value(value.clone()).ok())
            .unwrap_or_default();
        let changes = diff_resources(&before, &after.resources);
        set(run, &["release", "changes"], slice_value(&changes)?)?;
        set(
            run,
            &["release", "observedResources"],
            slice_value(&after.resources)?,
        )
    }

    async fn transition(
        &self,
        run: &mut Value,
        phase: Phase,
        reason: &str,
        message: &str,
        now: DateTime<Utc>,
    ) -> Result<Duration, Error> {
        let old_phase = Phase::read(run).filter(|_| !string(run, "/status/phase").is_empty());
        let previous_updated = date(run, "/status/updatedAt");
        let time = timestamp(now);
        if phase.terminal() {
            set(run, &["completedAt"], json!(time))?;
        }
        set(run, &["phase"], json!(phase))?;
        set(run, &["updatedAt"], json!(time))?;
        set(
            run,
            &["conditions"],
            json!([{
                "type":phase, "status":"True", "reason":reason, "message":message, "lastTransitionTime":time,
            }]),
        )?;
        self.update_status(run).await?;
        let name = format!("{phase:?}");
        self.metrics
            .add("gantry_delivery_transitions_total", &[("phase", &name)], 1);
        if let (Some(phase), Some(time)) = (old_phase, previous_updated)
            && let Ok(elapsed) = (now - time).to_std()
        {
            let phase = format!("{phase:?}").to_ascii_lowercase();
            self.metrics.observe(
                "gantry_delivery_phase_duration_seconds",
                &[("phase", &phase)],
                elapsed,
            );
        }
        tracing::info!(delivery_run = %run_key(run), from = ?old_phase, to = ?phase, reason, "Delivery Run phase changed");
        Ok(Duration::ZERO)
    }

    fn observe_driver(&self, operation: &str, driver: &str, started: Instant, succeeded: bool) {
        let result = if succeeded { "success" } else { "failure" };
        let labels = [
            ("operation", operation),
            ("driver", driver),
            ("result", result),
        ];
        self.metrics
            .add("gantry_driver_operations_total", &labels, 1);
        self.metrics.observe(
            "gantry_driver_operation_duration_seconds",
            &labels,
            started.elapsed(),
        );
    }

    async fn workload_progress(
        &self,
        target: &Target,
        version: Option<&str>,
    ) -> Result<workload::Progress, Error> {
        let started = Instant::now();
        let progress = workload::observe(
            self.kube,
            &target.verify,
            version.map(|tag| (&target.resource, tag)),
        )
        .await;
        let result = if progress.is_ok() {
            "success"
        } else {
            "failure"
        };
        self.metrics.add(
            "gantry_workload_verifications_total",
            &[("result", result)],
            1,
        );
        self.metrics.observe(
            "gantry_driver_operation_duration_seconds",
            &[
                ("operation", "verify"),
                ("driver", "kubernetes"),
                ("result", result),
            ],
            started.elapsed(),
        );
        Ok(progress?)
    }

    async fn update_status(&self, run: &mut Value) -> Result<(), Error> {
        let updated = self
            .kube
            .update_status(
                RUNS,
                string(run, "/metadata/namespace"),
                string(run, "/metadata/name"),
                run,
            )
            .await?;
        run["metadata"]["resourceVersion"] = updated["metadata"]["resourceVersion"].clone();
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
struct Change {
    resource: Reference,
    action: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    before: Vec<ContainerImage>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    after: Vec<ContainerImage>,
}

fn diff_resources(before: &[ResourceSnapshot], after: &[ResourceSnapshot]) -> Vec<Change> {
    let mut previous: BTreeMap<_, _> = before
        .iter()
        .map(|snapshot| (identity(&snapshot.resource), snapshot))
        .collect();
    let mut changes = BTreeMap::new();
    for resource in after {
        let key = identity(&resource.resource);
        let (action, before) = match previous.remove(&key) {
            None => ("created", Vec::new()),
            Some(old) if old.digest != resource.digest => ("updated", old.images.clone()),
            Some(_) => continue,
        };
        changes.insert(
            key,
            Change {
                resource: resource.resource.clone(),
                action: action.into(),
                before,
                after: resource.images.clone(),
            },
        );
    }
    for (key, resource) in previous {
        changes.insert(
            key,
            Change {
                resource: resource.resource.clone(),
                action: "deleted".into(),
                before: resource.images.clone(),
                after: Vec::new(),
            },
        );
    }
    changes.into_values().collect()
}

fn identity(reference: &Reference) -> String {
    format!(
        "{}/{}/{}/{}",
        reference.api_version, reference.kind, reference.namespace, reference.name
    )
}

fn slice_value<T: Serialize>(slice: &[T]) -> Result<Value, Error> {
    Ok(if slice.is_empty() {
        Value::Null
    } else {
        serde_json::to_value(slice)?
    })
}

fn application(target: &Target) -> Option<&ApplicationVerification> {
    target
        .application
        .as_ref()
        .filter(|app| !app.verifier.is_empty())
}

fn read_receipt(run: &Value) -> Result<Receipt, String> {
    let value = run
        .pointer("/status/delivery/receipt")
        .ok_or_else(|| "delivery receipt is absent".to_owned())?;
    serde_json::from_value(value.clone()).map_err(|error| error.to_string())
}

fn set(run: &mut Value, fields: &[&str], value: Value) -> Result<(), Error> {
    let mut parent = run;
    for field in std::iter::once(&"status").chain(fields) {
        if parent.is_null() {
            *parent = json!({});
        }
        let map = parent
            .as_object_mut()
            .ok_or_else(|| Error::InvalidStatus(fields.join(".")))?;
        parent = map.entry(*field).or_insert(Value::Null);
    }
    *parent = value;
    Ok(())
}

fn timestamp(now: DateTime<Utc>) -> String {
    now.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

fn date(run: &Value, pointer: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(string(run, pointer))
        .ok()
        .map(|time| time.to_utc())
}

fn retry(duration: Duration) -> Duration {
    if duration.is_zero() {
        PROGRESS_RETRY
    } else {
        duration
    }
}

fn sanitize(message: &str) -> String {
    let mut value = message.split_whitespace().collect::<Vec<_>>().join(" ");
    value.truncate(value.floor_char_boundary(512));
    value
}

fn run_key(run: &Value) -> String {
    format!(
        "{}/{}",
        string(run, "/metadata/namespace"),
        string(run, "/metadata/name")
    )
}
