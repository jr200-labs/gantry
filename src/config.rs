use std::{env, fs, io, time::Duration};

use gantry::delivery::{controller::DEFAULT_RETENTION, event_probe::Verifier, parse_duration};
use tracing::Level;
use zeroize::Zeroizing;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub fn env_string(name: &str, default: &str) -> String {
    let value = env::var(name).unwrap_or_default();
    let value = value.trim();
    if value.is_empty() {
        default.into()
    } else {
        value.into()
    }
}

pub fn log_level() -> Result<Level> {
    let configured = env_string("GANTRY_LOG_LEVEL", "info");
    parse_level(&configured).map_err(|()| {
        io::Error::other(format!("parse log level: invalid level {configured:?}")).into()
    })
}

fn parse_level(configured: &str) -> std::result::Result<Level, ()> {
    let value = configured.to_ascii_uppercase();
    for (name, base) in [("DEBUG", -4_i64), ("INFO", 0), ("WARN", 4), ("ERROR", 8)] {
        let Some(suffix) = value.strip_prefix(name) else {
            continue;
        };
        let offset = if suffix.is_empty() {
            0
        } else if suffix.starts_with(['+', '-']) {
            suffix.parse::<i64>().map_err(|_| ())?
        } else {
            return Err(());
        };
        return Ok(match base.saturating_add(offset) {
            i64::MIN..=-4 => Level::DEBUG,
            -3..=0 => Level::INFO,
            1..=4 => Level::WARN,
            _ => Level::ERROR,
        });
    }
    Err(())
}

pub struct Config {
    pub listen: String,
    pub shutdown_timeout: Duration,
    pub retention: Duration,
}

impl Config {
    pub fn load() -> Result<Self> {
        let listen = env_string("GANTRY_LISTEN_ADDR", ":8080");
        // Accept Go's ":port" form and bind to all IPv6 and IPv4 interfaces.
        let listen = if listen.starts_with(':') {
            format!("[::]{listen}")
        } else {
            listen
        };
        Ok(Self {
            listen,
            shutdown_timeout: positive_duration("GANTRY_SHUTDOWN_TIMEOUT", Duration::from_secs(5))?,
            retention: positive_duration("GANTRY_DELIVERY_RUN_RETENTION", DEFAULT_RETENTION)?,
        })
    }
}

fn positive_duration(name: &str, fallback: Duration) -> Result<Duration> {
    let value = env_string(name, "");
    if value.is_empty() {
        return Ok(fallback);
    }
    parse_duration(&value)
        .ok_or_else(|| io::Error::other(format!("{name} must be a positive duration")).into())
}

fn read_secret(path: &str) -> io::Result<Zeroizing<String>> {
    let mut raw = Zeroizing::new(fs::read_to_string(path)?);
    let trimmed = raw.trim();
    if trimmed.len() != raw.len() {
        raw = Zeroizing::new(trimmed.into());
    }
    Ok(raw)
}

pub fn verifier() -> Result<Verifier> {
    let variable = "GANTRY_EVENT_PROBE_API_KEY_FILE";
    let path = env_string(variable, "");
    let key = if path.is_empty() {
        Zeroizing::default()
    } else {
        read_secret(&path).unwrap_or_else(|error| {
            tracing::warn!(%error, name = variable, "read optional verifier secret");
            Zeroizing::default()
        })
    };
    Ok(Verifier::new(
        env_string("GANTRY_EVENT_PROBE_URL", ""),
        key,
        Duration::from_secs(15),
    )?)
}
