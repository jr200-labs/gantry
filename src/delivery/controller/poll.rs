use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use tokio::time::{MissedTickBehavior, interval};
use tokio_util::sync::CancellationToken;

use super::{Error, Phase, RUNS, Reconciler, date, run_key, string};

pub const DEFAULT_RETENTION: Duration = Duration::from_secs(7 * 24 * 3600);
const MAX_PRUNES: usize = 10;

#[derive(Debug, Default)]
pub struct Poll {
    pub scanned: usize,
    pub pruned: usize,
    pub phase_counts: HashMap<Phase, usize>,
    pub reconciliations: Vec<Reconciliation>,
}

#[derive(Debug)]
pub struct Reconciliation {
    pub phase: Phase,
    pub duration: Duration,
    pub succeeded: bool,
}

impl Reconciler<'_> {
    pub async fn run(
        &self,
        stop: &CancellationToken,
        period: Duration,
        retention: Duration,
        on_healthy: impl Fn(),
        mut observe: impl FnMut(Duration, Result<Poll, Error>),
    ) {
        let period = if period.is_zero() {
            Duration::from_secs(2)
        } else {
            period
        };
        let mut tick = interval(period);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => return,
                _ = tick.tick() => (),
            }
            let started = Instant::now();
            tokio::select! {
                biased;
                _ = stop.cancelled() => return,
                report = self.poll(retention, &on_healthy) => observe(started.elapsed(), report),
            }
        }
    }

    pub async fn poll(
        &self,
        retention: Duration,
        on_healthy: impl FnOnce(),
    ) -> Result<Poll, Error> {
        let mut runs = self.kube.list(RUNS, None, &[]).await?;
        if !self.cluster_only {
            for object in self.kube.list(crate::delivery::POLICIES, None, &[]).await? {
                let ns = string(&object, "/metadata/namespace");
                let name = string(&object, "/metadata/name");
                let policy = &crate::delivery::evidence::fingerprint(&object);
                let observed = crate::delivery::evidence::record(self.kube, ns, name, policy).await;
                self.metrics.set(
                    "gantry_observation_available",
                    &[("namespace", ns), ("release", name)],
                    if observed.is_ok() { 1.0 } else { 0.0 },
                );
                self.metrics.set(
                    "gantry_release_verified",
                    &[("namespace", ns), ("release", name)],
                    if matches!(observed, Ok(true)) {
                        1.0
                    } else {
                        0.0
                    },
                );
                if let Err(error) = observed {
                    tracing::warn!(%error,namespace=ns,release=name,"cannot record Helm evidence");
                }
            }
        }
        // Existing work has priority. A queued cluster operation forms a
        // barrier behind older target work and ahead of newer requests.
        runs.sort_by_cached_key(|r| {
            (
                Phase::read(r) == Some(Phase::Pending),
                string(r, "/metadata/creationTimestamp").to_owned(),
                run_key(r),
            )
        });
        let mut claimed = std::collections::HashSet::new();
        let mut barrier = false;
        on_healthy();
        let mut report = Poll {
            scanned: runs.len(),
            ..Poll::default()
        };
        for run in &runs {
            let phase = Phase::read(run).unwrap_or(Phase::Verifying);
            *report.phase_counts.entry(phase).or_default() += 1;
            if phase.terminal() {
                continue;
            }
            if barrier {
                continue;
            }
            if string(run, "/spec/target/driver") == "flux-cluster" {
                barrier = true;
                if !claimed.is_empty() {
                    continue;
                }
            }
            if !claimed.insert(string(run, "/spec/target/uid")) {
                continue;
            }
            if !self.owns(run) {
                continue;
            }
            let started = Instant::now();
            let result = self
                .reconcile(
                    string(run, "/metadata/namespace"),
                    string(run, "/metadata/name"),
                    Utc::now(),
                )
                .await;
            report.reconciliations.push(Reconciliation {
                phase,
                duration: started.elapsed(),
                succeeded: result.is_ok(),
            });
            if let Err(error) = result {
                tracing::error!(%error, ?phase, delivery_run = %run_key(run), "reconcile Delivery Run");
            }
        }
        let retention = if retention.is_zero() {
            DEFAULT_RETENTION
        } else {
            retention
        };
        let cutoff = Utc::now() - retention;
        for run in prune_candidates(&runs, cutoff)
            .filter(|r| self.owns(r))
            .take(MAX_PRUNES)
        {
            let namespace = string(run, "/metadata/namespace");
            let name = string(run, "/metadata/name");
            let mut options = json!({});
            let uid = string(run, "/metadata/uid");
            let version = string(run, "/metadata/resourceVersion");
            if !uid.is_empty() {
                options["preconditions"]["uid"] = json!(uid);
            }
            if !version.is_empty() {
                options["preconditions"]["resourceVersion"] = json!(version);
            }
            match self.kube.delete(RUNS, namespace, name, &options).await {
                Ok(()) => report.pruned += 1,
                Err(error) if error.not_found() => report.pruned += 1,
                Err(error) => {
                    tracing::error!(%error, delivery_run = %run_key(run), "prune terminal Delivery Run")
                }
            }
        }
        if report.pruned != 0 {
            tracing::info!(
                runs = report.pruned,
                ?retention,
                "terminal Delivery Runs pruned"
            );
        }
        Ok(report)
    }
}

fn prune_candidates(runs: &[Value], cutoff: DateTime<Utc>) -> impl Iterator<Item = &Value> {
    let mut latest = HashMap::new();
    for (index, run) in runs.iter().enumerate() {
        if Phase::read(run) != Some(Phase::Succeeded) {
            continue;
        }
        let target = target_key(run);
        if target.is_empty() {
            continue;
        }
        let order = (
            date(run, "/status/completedAt"),
            string(run, "/metadata/name"),
        );
        let (current, selected) = latest.entry(target).or_insert((order, index));
        if order > *current {
            *current = order;
            *selected = index;
        }
    }
    runs.iter().enumerate().filter_map(move |(index, run)| {
        let phase = Phase::read(run)?;
        if !phase.terminal()
            || !date(run, "/status/completedAt").is_some_and(|time| time < cutoff)
            || run
                .pointer("/status/notifications/pending")
                .is_some_and(|v| v.as_object().is_some_and(|m| !m.is_empty()))
        {
            return None;
        }
        let target = target_key(run);
        if phase == Phase::Succeeded
            && (target.is_empty()
                || latest
                    .get(&target)
                    .is_some_and(|(_, selected)| *selected == index))
        {
            return None;
        }
        Some(run)
    })
}

fn target_key(run: &Value) -> String {
    let key = string(run, "/status/release/targetKey");
    if !key.is_empty() {
        return key.to_owned();
    }
    let namespace = string(run, "/spec/target/resource/namespace");
    let name = string(run, "/spec/target/resource/name");
    if !namespace.is_empty() && !name.is_empty() {
        return format!("{namespace}/{name}");
    }
    let legacy = string(run, "/spec/targetRef/name");
    if legacy.is_empty() {
        return String::new();
    }
    format!("{}/{legacy}", string(run, "/metadata/namespace"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_old_terminal_runs_without_pending_delivery_are_pruned() {
        let fixture = |name: &str, phase: &str, time: &str, key: &str| {
            json!({
                "metadata":{"namespace":"agents","name":name},
                "status":{"phase":phase,"completedAt":time,"release":{"targetKey":key}},
            })
        };
        let old = "2026-09-01T12:00:00Z";
        let cutoff = "2026-09-11T12:00:00Z".parse().unwrap();
        let mut runs = vec![
            fixture("older-success", "Succeeded", old, "agents/sample"),
            fixture(
                "latest-success",
                "Succeeded",
                "2026-09-02T12:00:00Z",
                "agents/sample",
            ),
            fixture("keyless-success", "Succeeded", old, ""),
            fixture("old-failed", "Failed", old, "agents/sample"),
            fixture("old-rolled-back", "RolledBack", old, "agents/sample"),
            fixture("pending-notification", "TimedOut", old, "agents/sample"),
            fixture(
                "recent-failed",
                "Failed",
                "2026-09-11T12:00:00Z",
                "agents/sample",
            ),
            fixture("active", "Verifying", old, "agents/sample"),
        ];
        runs[5]["status"]["notifications"] = json!({"pending":{"started":"retry"}});
        let pruned: Vec<_> = prune_candidates(&runs, cutoff)
            .map(|run| string(run, "/metadata/name"))
            .collect();
        assert_eq!(pruned, ["older-success", "old-failed", "old-rolled-back"]);
    }
}
