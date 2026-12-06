//! Thin client for the Onecta REST API (`api.onecta.daikineurope.com/v1`).

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, warn};

use crate::auth::Authenticator;

#[derive(Clone)]
pub struct ApiClient {
    http: reqwest::Client,
    api_base: String,
    auth: Arc<Mutex<Authenticator>>,
}

impl ApiClient {
    pub fn new(http: reqwest::Client, api_base: String, auth: Arc<Mutex<Authenticator>>) -> Self {
        Self {
            http,
            api_base,
            auth,
        }
    }

    async fn bearer(&self) -> Result<String> {
        let mut auth = self.auth.lock().await;
        auth.access_token().await
    }

    /// GET the full `gateway-devices` list as raw JSON.
    pub async fn get_devices(&self) -> Result<Value> {
        let token = self.bearer().await?;
        let url = format!("{}/gateway-devices", self.api_base);
        let resp = self
            .http
            .get(&url)
            .bearer_auth(&token)
            .send()
            .await
            .context("GET gateway-devices")?;
        log_rate_limit(&resp);
        let status = resp.status();
        if status == reqwest::StatusCode::UNAUTHORIZED {
            bail!("gateway-devices returned 401 (token rejected)");
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!("gateway-devices returned {status}: {body}");
        }
        resp.json::<Value>()
            .await
            .context("parsing gateway-devices JSON")
    }

    /// PATCH a single characteristic. `path` is the JSON pointer inside the
    /// characteristic (empty for a top-level scalar).
    pub async fn set_characteristic(
        &self,
        device_id: &str,
        embedded_id: &str,
        characteristic: &str,
        path: &str,
        value: Value,
    ) -> Result<()> {
        let token = self.bearer().await?;
        let url = format!(
            "{}/gateway-devices/{}/management-points/{}/characteristics/{}",
            self.api_base, device_id, embedded_id, characteristic
        );
        let body = if path.is_empty() {
            json!({ "value": value })
        } else {
            json!({ "value": value, "path": path })
        };
        debug!(%url, %body, "PATCH characteristic");
        let resp = self
            .http
            .patch(&url)
            .bearer_auth(&token)
            .json(&body)
            .send()
            .await
            .context("PATCH characteristic")?;
        log_rate_limit(&resp);
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            bail!("PATCH {characteristic} returned {status}: {text}");
        }
        Ok(())
    }
}

fn log_rate_limit(resp: &reqwest::Response) {
    let get = |h: &str| {
        resp.headers()
            .get(h)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<i64>().ok())
    };
    if let Some(remaining) = get("x-ratelimit-remaining").or_else(|| get("ratelimit-remaining")) {
        if remaining <= 5 {
            warn!(remaining, "Onecta API rate limit almost exhausted");
        } else {
            debug!(remaining, "Onecta API rate limit");
        }
    }
}
