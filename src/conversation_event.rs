use chrono::{DateTime, NaiveDateTime, Utc};
use serde::Deserialize;
use serde_json::Value;

/// The event fields used to update Conversation Relay execution state.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct ConversationEvent {
    pub id: Option<String>,
    pub timestamp: Option<String>,
    pub kind: Option<String>,
    pub key: Option<String>,
    pub value: Value,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ConversationStateError {
    #[error("Conversation state fields are incompatible")]
    Fields,
    #[error("Conversation state value is incompatible")]
    Value,
    #[error("Conversation event timestamp is incompatible")]
    Timestamp,
}

impl ConversationEvent {
    pub fn state_transition(&self) -> Result<(&str, DateTime<Utc>), ConversationStateError> {
        if self.kind.as_deref() != Some("ConversationStateUpdateEvent")
            || self.key.as_deref() != Some("execution_status")
        {
            return Err(ConversationStateError::Fields);
        }
        let status = self
            .value
            .as_str()
            .filter(|status| !status.is_empty())
            .ok_or(ConversationStateError::Value)?;
        let timestamp = self.timestamp.as_deref().unwrap_or_default();
        let time = DateTime::parse_from_rfc3339(timestamp)
            .map(|time| time.to_utc())
            .or_else(|_| {
                NaiveDateTime::parse_from_str(timestamp, "%Y-%m-%dT%H:%M:%S%.f")
                    .map(|time| time.and_utc())
            })
            .map_err(|_| ConversationStateError::Timestamp)?;
        Ok((status, time))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn state_transition_normalizes_offsets_and_legacy_naive_times() {
        let mut event = ConversationEvent {
            kind: Some("ConversationStateUpdateEvent".into()),
            key: Some("execution_status".into()),
            value: json!("running"),
            timestamp: Some("2026-09-01T13:30:00.123456789+01:00".into()),
            ..ConversationEvent::default()
        };
        let (status, time) = event.state_transition().unwrap();
        assert_eq!(status, "running");
        assert_eq!(time.to_rfc3339(), "2026-09-01T12:30:00.123456789+00:00");
        event.timestamp = Some("2026-09-01T12:30:00.123456789".into());
        assert_eq!(event.state_transition().unwrap().1, time);
        event.value = Value::Bool(true);
        assert_eq!(event.state_transition(), Err(ConversationStateError::Value));
    }
}
