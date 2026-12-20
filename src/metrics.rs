use std::{
    collections::BTreeMap,
    fmt::Write,
    sync::{Arc, Mutex},
    time::Duration,
};

const BOUNDS: [f64; 13] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
];

#[derive(Clone, Default)]
pub struct Metrics(Arc<Mutex<Samples>>);

#[derive(Default)]
struct Samples {
    values: BTreeMap<String, f64>,
    durations: BTreeMap<(String, String), Histogram>,
}

#[derive(Default)]
struct Histogram {
    buckets: [u64; BOUNDS.len()],
    count: u64,
    sum: f64,
}

impl Metrics {
    pub fn add(&self, name: &str, labels: &[(&str, &str)], amount: u64) {
        let Some(labels) = metric_labels(labels) else {
            return;
        };
        *self
            .0
            .lock()
            .unwrap()
            .values
            .entry(format!("{name}{labels}"))
            .or_default() += amount as f64;
    }

    pub fn set(&self, name: &str, labels: &[(&str, &str)], value: f64) {
        let Some(labels) = metric_labels(labels) else {
            return;
        };
        self.0
            .lock()
            .unwrap()
            .values
            .insert(format!("{name}{labels}"), value);
    }

    pub fn observe(&self, name: &str, labels: &[(&str, &str)], duration: Duration) {
        let Some(labels) = metric_labels(labels) else {
            return;
        };
        let mut metrics = self.0.lock().unwrap();
        let histogram = metrics.durations.entry((name.into(), labels)).or_default();
        let value = duration.as_secs_f64();
        histogram.count += 1;
        histogram.sum += value;
        for (bound, bucket) in BOUNDS.into_iter().zip(histogram.buckets.iter_mut()) {
            if value <= bound {
                *bucket += 1;
            }
        }
    }

    pub fn render(&self) -> String {
        let samples = self.0.lock().unwrap();
        let mut body = String::new();
        for (key, sample) in &samples.values {
            let _ = writeln!(body, "{key} {sample}");
        }
        for ((name, labels), histogram) in &samples.durations {
            let labels_with_bound = if labels.is_empty() {
                "{".into()
            } else {
                format!("{},", labels.trim_end_matches('}'))
            };
            let mut bucket = |bound: &str, value: u64| {
                let _ = writeln!(
                    body,
                    "{name}_bucket{labels_with_bound}le=\"{bound}\"}} {value}"
                );
            };
            for (bound, count) in BOUNDS.into_iter().zip(histogram.buckets) {
                bucket(&bound.to_string(), count);
            }
            bucket("+Inf", histogram.count);
            let _ = writeln!(body, "{name}_sum{labels} {}", histogram.sum);
            let _ = writeln!(body, "{name}_count{labels} {}", histogram.count);
        }
        body
    }
}

fn metric_labels(labels: &[(&str, &str)]) -> Option<String> {
    if labels.is_empty() {
        return Some(String::new());
    }
    let mut labels = labels.to_vec();
    labels.sort_unstable();
    let mut output = String::from("{");
    for (key, value) in labels {
        if !matches!(
            key,
            "result"
                | "operation"
                | "action"
                | "stage"
                | "outcome"
                | "status"
                | "tool"
                | "provider"
                | "backend"
                | "loop"
                | "method"
                | "driver"
                | "phase"
                | "source"
                | "kind"
                | "from"
                | "to"
                | "trigger"
                | "state"
                | "destination"
                | "caller"
                | "credential"
                | "resource"
                | "namespace"
                | "release"
        ) || value.len() > 64
            || value.contains(['\n', '\r', '"', '\\'])
        {
            return None;
        }
        if output.len() > 1 {
            output.push(',');
        }
        let _ = write!(output, "{key}=\"{value}\"");
    }
    output.push('}');
    Some(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn emits_stable_prometheus_series_and_histogram_buckets() {
        let metrics = Metrics::default();
        let labels = [("result", "success"), ("phase", "Pending")];
        metrics.add("reconciliations_total", &labels, 1);
        metrics.observe(
            "reconciliation_duration_seconds",
            &labels,
            Duration::from_millis(15),
        );
        metrics.set("invalid", &[("task_id", "task-1")], 1.0);
        let body = metrics.render();
        assert!(body.contains("reconciliations_total{phase=\"Pending\",result=\"success\"} 1\n"));
        assert!(body.contains("reconciliation_duration_seconds_bucket{phase=\"Pending\",result=\"success\",le=\"0.01\"} 0\n"));
        assert!(body.contains("reconciliation_duration_seconds_bucket{phase=\"Pending\",result=\"success\",le=\"0.025\"} 1\n"));
        assert!(body.contains(
            "reconciliation_duration_seconds_count{phase=\"Pending\",result=\"success\"} 1\n"
        ));
        assert!(!body.contains("invalid"));
    }
}

#[test]
fn release_observations_are_exported() {
    let metrics = Metrics::default();
    metrics.set(
        "gantry_release_verified",
        &[("namespace", "apps"), ("release", "demo")],
        1.0,
    );
    assert!(
        metrics
            .render()
            .contains("gantry_release_verified{namespace=\"apps\",release=\"demo\"} 1")
    );
}
