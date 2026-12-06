//! Thin client for the Onecta REST API (`api.onecta.daikineurope.com/v1`).

use anyhow::{anyhow, Context, Result};
use reqwest::StatusCode;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tracing::{debug, warn};

use crate::auth::Authenticator;
use crate::retry::Backoff;

/// Tries per request (first attempt included).
const ATTEMPTS: u32 = 3;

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

    /// Send a request built by `build` (given the bearer token), retrying
    /// transient failures: network errors, timeouts, 5xx, and a 401 once the
    /// token is refreshed. Returns the successful response.
    async fn send(
        &self,
        what: &str,
        build: impl Fn(&str) -> reqwest::RequestBuilder,
    ) -> Result<reqwest::Response> {
        let mut backoff = Backoff::new(Duration::from_secs(2), Duration::from_secs(10));
        let mut attempt = 1;
        loop {
            let token = self.bearer().await?;
            let err = match build(&token).send().await {
                Ok(resp) => {
                    log_rate_limit(&resp);
                    let status = resp.status();
                    if status.is_success() {
                        return Ok(resp);
                    }
                    if status == StatusCode::UNAUTHORIZED {
                        // Token rejected: force a refresh before the retry.
                        self.auth.lock().await.invalidate();
                    }
                    let body = resp.text().await.unwrap_or_default();
                    let e = anyhow!("{what} returned {status}: {body}");
                    if !(status == StatusCode::UNAUTHORIZED || status.is_server_error()) {
                        return Err(e);
                    }
                    e
                }
                Err(e) => anyhow::Error::new(e).context(format!("{what} request failed")),
            };
            if attempt >= ATTEMPTS {
                return Err(err);
            }
            let delay = backoff.next_delay();
            debug!(error = %format!("{err:#}"), attempt, retry_in_ms = delay.as_millis() as u64, "retrying {what}");
            tokio::time::sleep(delay).await;
            attempt += 1;
        }
    }

    /// GET the full `gateway-devices` list as raw JSON.
    pub async fn get_devices(&self) -> Result<Value> {
        let url = format!("{}/gateway-devices", self.api_base);
        let resp = self
            .send("GET gateway-devices", |token| {
                self.http.get(&url).bearer_auth(token)
            })
            .await?;
        resp.json::<Value>()
            .await
            .context("parsing gateway-devices JSON")
    }

    /// PATCH a single characteristic. `path` is the JSON pointer inside the
    /// characteristic (empty for a top-level scalar). Setting a value is
    /// idempotent, so transient failures are retried.
    pub async fn set_characteristic(
        &self,
        device_id: &str,
        embedded_id: &str,
        characteristic: &str,
        path: &str,
        value: Value,
    ) -> Result<()> {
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
        self.send(&format!("PATCH {characteristic}"), |token| {
            self.http.patch(&url).bearer_auth(token).json(&body)
        })
        .await?;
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
