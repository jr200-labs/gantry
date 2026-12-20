use std::time::Duration;

use reqwest::{Client, StatusCode, Url, header::HeaderValue, redirect::Policy};
use serde::Deserialize;
use zeroize::Zeroizing;

use super::{ApplicationVerification, Progress, State};
use crate::conversation_event::ConversationEvent;

pub const VERIFIER: &str = "event-probe";
const PROBE_PATH: &str = "/api/gantry/rollout-verification";
const RESPONSE_LIMIT: usize = 64 << 10;

pub struct Verifier {
    base_url: String,
    api_key: Zeroizing<String>,
    client: Client,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Probe {
    release: Option<String>,
    event: Option<ConversationEvent>,
}

impl Verifier {
    pub fn new(
        base_url: String,
        api_key: Zeroizing<String>,
        timeout: Duration,
    ) -> Result<Self, reqwest::Error> {
        let client = Client::builder()
            .timeout(timeout)
            .redirect(Policy::none())
            .build()?;
        Ok(Self {
            base_url,
            api_key,
            client,
        })
    }

    pub async fn verify(
        &self,
        target: &ApplicationVerification,
        run_name: &str,
        revision: &str,
    ) -> Progress {
        if !target.data.is_null() && !target.data.as_object().is_some_and(|map| map.is_empty()) {
            return permanent("Event probe verification overrides are disabled");
        }
        let base = &self.base_url;
        let path = PROBE_PATH;
        if base.trim().is_empty() {
            return permanent("Event probe verification configuration is invalid");
        }
        let Ok(base) = Url::parse(base) else {
            return permanent("Event probe verification URL is invalid");
        };
        if !matches!(base.scheme(), "http" | "https")
            || !base.has_host()
            || !base.username().is_empty()
            || base.password().is_some()
        {
            return permanent("Event probe verification URL is invalid");
        }
        let Ok(endpoint) = base.join(path) else {
            return permanent("Event probe verification path is invalid");
        };
        // The custom API key header must stay on the selected event probe origin.
        if endpoint.origin() != base.origin()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
        {
            return permanent("Event probe verification path is invalid");
        }
        let key = &self.api_key;
        let Ok(mut key) = HeaderValue::from_str(key) else {
            return Progress::progressing("Event probe is temporarily unreachable");
        };
        key.set_sensitive(true);
        let response = self
            .client
            .get(endpoint)
            .header("X-Session-API-Key", key)
            .header("X-Gantry-Delivery-Run", run_name)
            .header("X-Gantry-Release", revision)
            .send()
            .await;
        let mut response = match response {
            Ok(response) => response,
            Err(_) => return Progress::progressing("Event probe is temporarily unreachable"),
        };
        let status = match response.status() {
            StatusCode::OK => None,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                Some(permanent("Event probe authentication failed"))
            }
            status if status.is_server_error() => Some(Progress::progressing(
                "Event probe is temporarily unavailable",
            )),
            status => Some(permanent(format!(
                "Event probe returned HTTP {}",
                status.as_u16()
            ))),
        };
        if let Some(status) = status {
            return status;
        }
        let mut bytes = Vec::new();
        while bytes.len() < RESPONSE_LIMIT {
            match response.chunk().await {
                Ok(Some(chunk)) => {
                    bytes.extend_from_slice(&chunk[..chunk.len().min(RESPONSE_LIMIT - bytes.len())])
                }
                Ok(None) => break,
                Err(_) => return permanent("Event probe compatibility response cannot be decoded"),
            }
        }
        let Some(Ok(probe)) = serde_json::Deserializer::from_slice(&bytes)
            .into_iter::<Probe>()
            .next()
        else {
            return permanent("Event probe compatibility response cannot be decoded");
        };
        if !revision.is_empty() && probe.release.as_deref() != Some(revision) {
            return Progress::progressing("Event probe has not observed the deployed release");
        }

        let event = probe.event.unwrap_or_default();
        if let Err(message) = validate_event(&event) {
            return permanent(message);
        }
        Progress {
            state: State::Converged,
            message: "Event contract verified".into(),
            observed_revision: String::new(),
            retry_after: Duration::ZERO,
            permanent_failure: false,
        }
    }
}

fn validate_event(event: &ConversationEvent) -> Result<(), String> {
    if event.id.as_deref().is_none_or(str::is_empty) {
        return Err("Event probe Conversation event identity is incompatible".into());
    }
    let timestamp = event.timestamp.as_deref().unwrap_or("");
    // Keep the legacy timezone-naive fallback in the relay decoder for stored events.
    // The application probe requires the current server to include a timezone.
    let has_zone = timestamp.as_bytes().get(10..).is_some_and(|time| {
        time.iter()
            .any(|byte| matches!(byte, b'Z' | b'z' | b'+' | b'-'))
    });
    if !has_zone {
        return Err("Event probe event timestamp has no timezone".into());
    }
    let (status, _) = event
        .state_transition()
        .map_err(|error| format!("Event probe {error}"))?;
    if !matches!(
        status,
        "running" | "waiting_for_confirmation" | "finished" | "error" | "paused" | "stopped"
    ) {
        return Err("Event probe Conversation execution state is incompatible".into());
    }
    Ok(())
}

fn permanent(message: impl Into<String>) -> Progress {
    Progress {
        state: State::Failed,
        message: message.into(),
        observed_revision: String::new(),
        retry_after: Duration::ZERO,
        permanent_failure: true,
    }
}
