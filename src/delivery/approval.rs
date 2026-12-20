//! Admission authenticates the requester. This check detects corruption or
//! pruning between approval and execution, independently of field ordering.
use super::{flux, string};
use chrono::{DateTime, Utc};
use serde_json::Value;

pub fn valid(run: &Value, now: DateTime<Utc>) -> bool {
    let mut spec = run["spec"].clone();
    let Some(map) = spec.as_object_mut() else {
        return false;
    };
    let Some(digest) = map.remove("approvalDigest") else {
        return false;
    };
    let (Ok(start), Ok(end)) = (
        DateTime::parse_from_rfc3339(string(&spec, "/approvedAt")),
        DateTime::parse_from_rfc3339(string(&spec, "/expiresAt")),
    ) else {
        return false;
    };
    let namespace = string(run, "/metadata/namespace");
    let id = string(&spec, "/requestID").to_ascii_lowercase();
    let cluster = string(&spec, "/target/driver") == "flux-cluster";
    let name = if cluster { format!("{id}-001") } else { id };
    !namespace.is_empty()
        && namespace == string(&spec, "/target/namespace")
        && name == string(run, "/metadata/name")
        && start <= now
        && start < end
        && digest == flux::go_json_digest(spec)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn detects_pruned_dependencies_and_replay_in_another_namespace() {
        let mut spec = json!({"requestID":"C-123","originDigest":format!("sha256:{}", "a".repeat(64)),
            "approvedAt":"2026-01-01T00:00:00Z","expiresAt":"2026-01-01T00:05:00Z",
            "target":{"namespace":"apps","driver":"flux","dependencies":[{"name":"db"}]}});
        spec["approvalDigest"] = json!(flux::go_json_digest(spec.clone()));
        let now = "2026-01-01T00:01:00Z".parse().unwrap();
        let mut run = json!({"metadata":{"namespace":"apps","name":"c-123"},"spec":spec});
        assert!(valid(&run, now));
        run["metadata"]["namespace"] = json!("other");
        assert!(!valid(&run, now));
        run["metadata"]["namespace"] = json!("apps");
        run["spec"]["target"]
            .as_object_mut()
            .unwrap()
            .remove("dependencies");
        assert!(!valid(&run, now));
    }
}
