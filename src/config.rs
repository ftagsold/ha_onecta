//! Runtime configuration, read from environment variables.
//!
//! The Daikin OIDC endpoints and the app `client_id` below are the values used
//! by the official Onecta Android app. The matching `client_secret` is NOT
//! shipped in this repository: provide it via `DAIKIN_CLIENT_SECRET`. Extract
//! both from your own copy of the app with `tools/extract_secrets.sh`. All of
//! these can be overridden via environment variables if Daikin rotates them.

use anyhow::{bail, Context, Result};
use std::time::Duration;

/// OIDC + API endpoints and the app client credentials for one environment.
#[derive(Clone, Debug)]
pub struct DaikinConfig {
    /// OIDC issuer. Discovery document lives at `{issuer}/.well-known/openid-configuration`.
    pub issuer: String,
    /// REST API base, e.g. `https://api.onecta.daikineurope.com/v1`.
    pub api_base: String,
    /// WebSocket endpoint for real-time characteristic pushes.
    pub ws_base: String,
    pub client_id: String,
    pub client_secret: String,
    /// Custom-scheme redirect registered by the app: `daikinunified://cdc/`
    /// (the trailing slash is required).
    pub redirect_uri: String,
    /// Space-separated OAuth scopes.
    pub scope: String,
}

impl DaikinConfig {
    /// Values embedded in the Android production build of the Onecta app.
    pub fn android_production() -> Self {
        Self {
            issuer: "https://idp.onecta.daikineurope.com/v1/oidc".into(),
            api_base: "https://api.onecta.daikineurope.com/v1".into(),
            ws_base: "wss://wsapi.onecta.daikineurope.com".into(),
            client_id: "t9HeC5m7XjkjRXGKNdX7idCa".into(),
            // Not shipped: supply via DAIKIN_CLIENT_SECRET (see tools/extract_secrets.sh).
            client_secret: String::new(),
            redirect_uri: "daikinunified://cdc/".into(),
            scope: "openid email profile offline_access onecta:onecta.application".into(),
        }
    }

    /// The well-known OIDC discovery URL.
    pub fn discovery_url(&self) -> String {
        format!(
            "{}/.well-known/openid-configuration",
            self.issuer.trim_end_matches('/')
        )
    }
}

/// How the initial authorization code / token set is obtained when none is persisted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthMode {
    /// Automate the hosted Daikin/Gigya login with email + password from the environment.
    Headless,
    /// Print the authorize URL; the operator logs in and pastes back the
    /// `daikinunified://cdc?code=...` redirect. Reliable, used once to bootstrap.
    Interactive,
}

#[derive(Clone, Debug)]
pub struct MqttConfig {
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    /// Home Assistant MQTT discovery prefix (default `homeassistant`).
    pub discovery_prefix: String,
    /// Topic namespace for this bridge (default `daikin_onecta`).
    pub base_topic: String,
    /// MQTT client id.
    pub client_id: String,
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub daikin: DaikinConfig,
    pub email: String,
    pub password: String,
    pub auth_mode: AuthMode,
    pub token_store_path: String,
    pub mqtt: MqttConfig,
    pub poll_interval: Duration,
    /// Home Assistant base URL (e.g. `http://192.168.1.192:8123`) for importing
    /// long-term energy statistics. Optional.
    pub ha_url: Option<String>,
    /// Home Assistant long-lived access token. Enables statistics import.
    pub ha_token: Option<String>,
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn env_opt(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|s| !s.is_empty())
}

impl Settings {
    /// Load all settings from the process environment.
    pub fn from_env() -> Result<Self> {
        let mut daikin = DaikinConfig::android_production();
        for (key, field) in [
            ("DAIKIN_CLIENT_ID", &mut daikin.client_id),
            ("DAIKIN_CLIENT_SECRET", &mut daikin.client_secret),
            ("DAIKIN_ISSUER", &mut daikin.issuer),
            ("DAIKIN_API_BASE", &mut daikin.api_base),
            ("DAIKIN_WS_BASE", &mut daikin.ws_base),
            ("DAIKIN_REDIRECT_URI", &mut daikin.redirect_uri),
            ("DAIKIN_SCOPE", &mut daikin.scope),
        ] {
            // Ignore leftover "<PLACEHOLDER>" values from the compose template.
            if let Some(v) = env_opt(key).filter(|v| !v.contains('<')) {
                *field = v;
            }
        }

        if daikin.client_secret.is_empty() {
            bail!(
                "DAIKIN_CLIENT_SECRET is required (extract it from the Onecta app \
                 with tools/extract_secrets.sh)"
            );
        }

        let email = env_opt("DAIKIN_EMAIL").context("DAIKIN_EMAIL is required")?;
        let password = env_opt("DAIKIN_PASSWORD").context("DAIKIN_PASSWORD is required")?;

        let auth_mode = match env_or("AUTH_MODE", "headless")
            .to_ascii_lowercase()
            .as_str()
        {
            "headless" => AuthMode::Headless,
            "interactive" => AuthMode::Interactive,
            other => bail!("AUTH_MODE must be `headless` or `interactive`, got `{other}`"),
        };

        let mqtt = MqttConfig {
            host: env_opt("MQTT_HOST").context("MQTT_HOST is required")?,
            port: env_or("MQTT_PORT", "1883")
                .parse()
                .context("MQTT_PORT must be a number")?,
            username: env_opt("MQTT_USERNAME"),
            password: env_opt("MQTT_PASSWORD"),
            discovery_prefix: env_or("MQTT_DISCOVERY_PREFIX", "homeassistant"),
            base_topic: env_or("MQTT_BASE_TOPIC", "daikin_onecta"),
            client_id: env_or("MQTT_CLIENT_ID", "ha-onecta"),
        };

        let poll_secs: u64 = env_or("POLL_INTERVAL_SECONDS", "300")
            .parse()
            .context("POLL_INTERVAL_SECONDS must be a number")?;

        Ok(Self {
            daikin,
            email,
            password,
            auth_mode,
            token_store_path: env_or("TOKEN_STORE_PATH", "/data/tokens.json"),
            mqtt,
            poll_interval: Duration::from_secs(poll_secs.max(30)),
            // Ignore leftover "<PLACEHOLDER>" values from the compose template.
            ha_url: env_opt("HA_URL").filter(|v| !v.contains('<')),
            ha_token: env_opt("HA_TOKEN").filter(|v| !v.contains('<')),
        })
    }
}
