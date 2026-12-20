//! The install chart pre-creates the lease. Compare-and-swap its resourceVersion
//! and stop the controller future on renewal failure, before ownership expires.
use chrono::{DateTime, SecondsFormat, Utc};
use gantry::kubernetes::{Kubernetes, Resource};
use serde_json::{Value, json};
use std::{io, time::Duration};
const LEASE: Resource = Resource::new("coordination.k8s.io", "v1", "leases");
const NAME: &str = "gantry";
const TTL: i64 = 30;
type Result<T> = super::config::Result<T>;

fn claim(lease: &mut Value, id: &str, now: DateTime<Utc>, renewing: bool) -> bool {
    let current = lease["spec"]["holderIdentity"].as_str().unwrap_or("");
    let fresh = lease["spec"]["renewTime"]
        .as_str()
        .and_then(|v| DateTime::parse_from_rfc3339(v).ok())
        .is_some_and(|stamp| stamp + chrono::Duration::seconds(TTL) > now);
    if (renewing && (current != id || !fresh)) || (!current.is_empty() && current != id && fresh) {
        return false;
    }
    lease["spec"] = json!({"holderIdentity":id,"renewTime":now.to_rfc3339_opts(SecondsFormat::Micros,true),"leaseDurationSeconds":TTL});
    true
}

async fn update(client: &Kubernetes, ns: &str, id: &str, renewing: bool) -> Result<bool> {
    let mut lease = client.get(LEASE, Some(ns), NAME).await?;
    if !claim(&mut lease, id, Utc::now(), renewing) {
        return Ok(false);
    }
    client.update(LEASE, ns, NAME, &lease).await?;
    Ok(true)
}

pub async fn guard<T>(client: &Kubernetes, work: impl Future<Output = T>) -> Result<Option<T>> {
    let ns = std::env::var("POD_NAMESPACE")?;
    let id = std::env::var("POD_UID")?;
    if id.is_empty() || ns.is_empty() {
        return Err(io::Error::other("empty lease identity").into());
    }
    let renew =
        |active| tokio::time::timeout(Duration::from_secs(5), update(client, &ns, &id, active));
    match renew(false).await? {
        Ok(true) => {}
        Ok(false) => return Ok(None),
        Err(e)
            if e.downcast_ref::<gantry::kubernetes::Error>()
                .is_some_and(|e| e.conflict()) =>
        {
            return Ok(None);
        }
        Err(e) => return Err(e),
    }
    let watchdog = async {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            if !renew(true).await?? {
                return Err(io::Error::other("lost delivery lease").into());
            }
        }
    };
    let value = tokio::select! {biased; failure=watchdog=>return failure,result=work=>result};
    // Release only our own lease using a resourceVersion precondition.
    let mut lease = client.get(LEASE, Some(&ns), NAME).await?;
    if lease["spec"]["holderIdentity"] == id {
        lease["spec"] = json!({});
        client.update(LEASE, &ns, NAME, &lease).await?;
    }
    Ok(Some(value))
}

#[test]
fn exclusive_until_expiry_and_no_late_renewal() {
    let mut l = json!({});
    let now = Utc::now();
    assert!(claim(&mut l, "a", now, false));
    assert!(!claim(&mut l, "b", now, false));
    let later = now + chrono::Duration::seconds(TTL + 1);
    assert!(!claim(&mut l, "a", later, true));
    assert!(claim(&mut l, "b", later, false));
    assert!(!claim(&mut l, "a", later, true));
}
