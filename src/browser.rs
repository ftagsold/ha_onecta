//! Headless-browser login: drives the Node/Playwright engine in `browser/`.
//!
//! The hosted Daikin/Gigya login runs client-side JavaScript that the plain
//! HTTP flow cannot reproduce, so we render it in a real Chromium. This module
//! only orchestrates: it hands the engine the authorize URL and credentials and
//! reads back the authorization code. PKCE and the token exchange stay in
//! `auth.rs`.

use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use serde::Deserialize;
use tokio::process::Command;
use tracing::{debug, info};

/// Upper bound for one complete browser login.
const LOGIN_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Deserialize)]
struct LoginOutput {
    code: Option<String>,
    verifier: Option<String>,
    error: Option<String>,
    detail: Option<String>,
}

/// Run the browser engine and return the authorization `code` and the PKCE
/// `code_verifier` it generated (needed for the token exchange).
pub async fn headless_login(
    auth_endpoint: &str,
    client_id: &str,
    redirect_uri: &str,
    scope: &str,
    email: &str,
    password: &str,
) -> Result<(String, String)> {
    let node = std::env::var("NODE_BIN").unwrap_or_else(|_| "node".into());
    let script =
        std::env::var("BROWSER_LOGIN_SCRIPT").unwrap_or_else(|_| "/app/browser/login.js".into());

    info!(%script, "starting headless browser login");
    let mut cmd = Command::new(&node);
    cmd.arg(&script)
        .env("AUTH_ENDPOINT", auth_endpoint)
        .env("CLIENT_ID", client_id)
        .env("REDIRECT_URI", redirect_uri)
        .env("SCOPE", scope)
        .env("DAIKIN_EMAIL", email)
        .env("DAIKIN_PASSWORD", password)
        .kill_on_drop(true);
    // Pass through optional tuning / browser-location variables if set.
    for key in [
        "PW_CHROME",
        "HEADLESS",
        "CAPTCHA_OCR",
        "PLAYWRIGHT_BROWSERS_PATH",
    ] {
        if let Ok(v) = std::env::var(key) {
            cmd.env(key, v);
        }
    }

    // A hung browser must not block authentication forever; dropping the
    // future kills the child (`kill_on_drop`).
    let output = tokio::time::timeout(LOGIN_TIMEOUT, cmd.output())
        .await
        .map_err(|_| anyhow!("browser login timed out after {}s", LOGIN_TIMEOUT.as_secs()))?
        .context("spawning the browser login engine (is node installed?)")?;
    for line in String::from_utf8_lossy(&output.stderr).lines() {
        debug!(target: "browser", "{line}");
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let json_line = stdout
        .lines()
        .rfind(|l| l.trim_start().starts_with('{'))
        .ok_or_else(|| anyhow!("browser engine produced no JSON output"))?;
    let parsed: LoginOutput = serde_json::from_str(json_line)
        .with_context(|| format!("parsing browser engine output: {json_line}"))?;

    if let (Some(code), Some(verifier)) = (parsed.code, parsed.verifier) {
        return Ok((code, verifier));
    }
    bail!(
        "browser login failed: {}{}",
        parsed.error.unwrap_or_else(|| "unknown error".into()),
        parsed.detail.map(|d| format!(" ({d})")).unwrap_or_default()
    );
}
