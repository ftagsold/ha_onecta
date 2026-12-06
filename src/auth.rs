//! OIDC authentication against the Daikin Onecta IdP using the embedded app
//! client (Authorization Code + PKCE, `client_secret_basic`).
//!
//! Two ways to obtain the initial token set:
//!   * [`AuthMode::Interactive`] — print the authorize URL, operator logs in in
//!     a browser and pastes back the `daikinunified://cdc?code=...` redirect.
//!     This mirrors exactly what the app does and always works.
//!   * [`AuthMode::Headless`] — drive the hosted Daikin/Gigya login with
//!     email + password in a real Chromium (see [`crate::browser`]). Fails with
//!     an actionable error if a CAPTCHA blocks it.
//!
//! Once a refresh token is held it is persisted and reused across restarts, so
//! the service runs unattended regardless of how it was first bootstrapped.

use anyhow::{anyhow, bail, Context, Result};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tracing::{debug, info, warn};

use crate::config::{AuthMode, DaikinConfig, Settings};
use crate::retry::Backoff;

/// The OIDC endpoints we use (static, or from the well-known document).
#[derive(Clone, Debug, Deserialize)]
struct Discovery {
    authorization_endpoint: String,
    token_endpoint: String,
}

/// Persisted set of tokens.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TokenSet {
    pub access_token: String,
    #[serde(default)]
    pub refresh_token: Option<String>,
    #[serde(default)]
    pub id_token: Option<String>,
    /// Unix seconds at which the access token expires.
    #[serde(default)]
    pub expires_at: u64,
    #[serde(default)]
    pub token_type: String,
}

impl TokenSet {
    fn is_fresh(&self, skew_secs: u64) -> bool {
        !self.access_token.is_empty() && now() + skew_secs < self.expires_at
    }
}

/// Raw OIDC token endpoint response.
#[derive(Debug, Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    id_token: Option<String>,
    #[serde(default)]
    expires_in: Option<u64>,
    #[serde(default)]
    token_type: Option<String>,
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// A freshly generated PKCE verifier/challenge pair.
struct Pkce {
    verifier: String,
    challenge: String,
}

impl Pkce {
    fn generate() -> Self {
        let mut bytes = [0u8; 48];
        rand::thread_rng().fill_bytes(&mut bytes);
        let verifier = URL_SAFE_NO_PAD.encode(bytes);
        let digest = Sha256::digest(verifier.as_bytes());
        let challenge = URL_SAFE_NO_PAD.encode(digest);
        Self {
            verifier,
            challenge,
        }
    }
}

/// Opaque random value for the OAuth `state` parameter.
fn random_state() -> String {
    let mut bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

/// Holds HTTP client, config and current tokens; the single source of valid access tokens.
pub struct Authenticator {
    http: reqwest::Client,
    cfg: DaikinConfig,
    discovery: Discovery,
    tokens: TokenSet,
    store_path: String,
    settings: Settings,
    /// Earliest time for the next full (browser) login after a failed one.
    next_login: Option<Instant>,
    login_backoff: Backoff,
}

/// The IdP answered and refused the grant (expired / revoked refresh token,
/// bad code). Retrying the same grant cannot succeed; a full login is needed.
/// Any other token error (network, timeout, 5xx) is transient.
#[derive(Debug)]
pub struct TokenRejected(pub String);

impl std::fmt::Display for TokenRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "token endpoint rejected the grant: {}", self.0)
    }
}

impl std::error::Error for TokenRejected {}

fn is_rejected(e: &anyhow::Error) -> bool {
    e.downcast_ref::<TokenRejected>().is_some()
}

impl Authenticator {
    /// Build an authenticator: discover endpoints and load any persisted tokens.
    pub async fn new(settings: &Settings, http: reqwest::Client) -> Result<Self> {
        let cfg = settings.daikin.clone();
        let discovery = discover(&http, &cfg).await;
        let tokens = load_tokens(&settings.token_store_path).unwrap_or_default();
        Ok(Self {
            http,
            cfg,
            discovery,
            tokens,
            store_path: settings.token_store_path.clone(),
            settings: settings.clone(),
            next_login: None,
            login_backoff: Backoff::new(Duration::from_secs(300), Duration::from_secs(3600)),
        })
    }

    /// Re-read the persisted token store. Lets a daemon pick up a refresh token
    /// written by a separate interactive-bootstrap process sharing the volume.
    pub fn reload_tokens(&mut self) {
        if let Some(t) = load_tokens(&self.store_path) {
            self.tokens = t;
        }
    }

    /// Return a valid access token, refreshing if it is expired or about to expire.
    ///
    /// If the IdP rejects the refresh token (expired / revoked) a headless
    /// daemon logs in again on its own, at most once per login backoff, so a
    /// long outage never needs a restart. Transient errors are returned as-is
    /// for the caller to retry later.
    pub async fn access_token(&mut self) -> Result<String> {
        if self.tokens.is_fresh(60) {
            return Ok(self.tokens.access_token.clone());
        }
        // Another process (interactive bootstrap) may have renewed the store.
        self.reload_tokens();
        if self.tokens.is_fresh(60) {
            return Ok(self.tokens.access_token.clone());
        }
        match self.refresh().await {
            Ok(()) => {}
            Err(e) if is_rejected(&e) || self.tokens.refresh_token.is_none() => {
                if self.settings.auth_mode != AuthMode::Headless {
                    return Err(e.context("re-login required (AUTH_MODE=interactive)"));
                }
                warn!(error = %e, "refresh token unusable; performing a full login");
                self.full_login().await?;
            }
            Err(e) => return Err(e),
        }
        Ok(self.tokens.access_token.clone())
    }

    /// Mark the access token stale (the API answered 401), so the next
    /// [`Self::access_token`] refreshes it.
    pub fn invalidate(&mut self) {
        self.tokens.expires_at = 0;
    }

    /// Bootstrap tokens when none are persisted, using the configured [`AuthMode`].
    ///
    /// A stored refresh token is tried first. Only when the IdP rejects it is a
    /// full login started; if the IdP is unreachable the error is returned so
    /// the caller retries later, instead of a needless browser login.
    pub async fn bootstrap(&mut self) -> Result<()> {
        if self.tokens.is_fresh(60) {
            return Ok(());
        }
        if self.tokens.refresh_token.is_some() {
            match self.refresh().await {
                Ok(()) => return Ok(()),
                Err(e) if is_rejected(&e) => {
                    warn!(error = %e, "stored refresh token rejected; performing a full login");
                }
                Err(e) => return Err(e.context("refreshing the stored token")),
            }
        }
        self.full_login().await
    }

    /// Full login using the configured [`AuthMode`], rate-limited after
    /// failures so a broken login never hammers the IdP (CAPTCHA risk).
    async fn full_login(&mut self) -> Result<()> {
        if let Some(at) = self.next_login {
            let now = Instant::now();
            if at > now {
                bail!(
                    "login failed recently; next attempt in {}s",
                    (at - now).as_secs()
                );
            }
        }
        let result = async {
            let (code, verifier) = match self.settings.auth_mode {
                AuthMode::Interactive => self.login_interactive().await?,
                AuthMode::Headless => self.login_headless().await?,
            };
            self.exchange_code(&code, &verifier).await
        }
        .await;
        match result {
            Ok(()) => {
                self.next_login = None;
                self.login_backoff.reset();
                info!("obtained new token set");
                Ok(())
            }
            Err(e) => {
                self.next_login = Some(Instant::now() + self.login_backoff.next_delay());
                Err(e)
            }
        }
    }

    /// Build the full authorization URL for a given PKCE challenge and state.
    fn authorize_url(&self, pkce: &Pkce, state: &str) -> String {
        let mut url = url::Url::parse(&self.discovery.authorization_endpoint).unwrap();
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", &self.cfg.client_id)
            .append_pair("redirect_uri", &self.cfg.redirect_uri)
            .append_pair("scope", &self.cfg.scope)
            .append_pair("state", state)
            .append_pair("code_challenge", &pkce.challenge)
            .append_pair("code_challenge_method", "S256");
        url.to_string()
    }

    /// Interactive bootstrap: operator completes the login in a browser.
    /// Returns the authorization code and the PKCE verifier used to build it.
    async fn login_interactive(&self) -> Result<(String, String)> {
        let pkce = Pkce::generate();
        let state = random_state();
        let url = self.authorize_url(&pkce, &state);
        println!("\n=== Daikin Onecta login required ===");
        println!("1. Open this URL in a browser and sign in with your Daikin account:\n");
        println!("{url}\n");
        println!("2. After approving, the browser is redirected to a URL starting with");
        println!("   `daikinunified://cdc?...`. It will not open — copy the whole URL");
        println!("   (or just the `code` value) from the address bar and paste it here.\n");
        print!("Paste redirect URL or code: ");
        use std::io::Write;
        std::io::stdout().flush().ok();

        let mut line = String::new();
        std::io::stdin()
            .read_line(&mut line)
            .context("reading code from stdin")?;
        let code = extract_code(line.trim())
            .ok_or_else(|| anyhow!("could not find an authorization code in the input"))?;
        Ok((code, pkce.verifier))
    }

    /// Headless bootstrap: drive the hosted Daikin/Gigya login in a browser.
    async fn login_headless(&self) -> Result<(String, String)> {
        let settings = &self.settings;
        crate::browser::headless_login(
            &self.discovery.authorization_endpoint,
            &self.cfg.client_id,
            &self.cfg.redirect_uri,
            &self.cfg.scope,
            &settings.email,
            &settings.password,
        )
        .await
        .context(
            "headless browser login failed. If a CAPTCHA blocked it, set \
             AUTH_MODE=interactive once to bootstrap a refresh token, then switch back.",
        )
    }

    /// Exchange an authorization code for tokens.
    async fn exchange_code(&mut self, code: &str, verifier: &str) -> Result<()> {
        let params = [
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", self.cfg.redirect_uri.as_str()),
            ("code_verifier", verifier),
            ("client_id", self.cfg.client_id.as_str()),
        ];
        let resp = self.post_token(&params).await?;
        self.store_response(resp)
    }

    /// Refresh using the stored refresh token.
    async fn refresh(&mut self) -> Result<()> {
        let refresh = self
            .tokens
            .refresh_token
            .clone()
            .ok_or_else(|| anyhow!("no refresh token available"))?;
        debug!("refreshing access token");
        let params = [
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh.as_str()),
            ("client_id", self.cfg.client_id.as_str()),
        ];
        let resp = self.post_token(&params).await?;
        self.store_response(resp)
    }

    /// POST to the token endpoint with HTTP Basic client authentication.
    async fn post_token(&self, params: &[(&str, &str)]) -> Result<TokenResponse> {
        let resp = self
            .http
            .post(&self.discovery.token_endpoint)
            .basic_auth(&self.cfg.client_id, Some(&self.cfg.client_secret))
            .form(params)
            .send()
            .await
            .context("token endpoint request failed")?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        // 400/401: the grant itself is refused (invalid_grant & co.).
        if status == reqwest::StatusCode::BAD_REQUEST || status == reqwest::StatusCode::UNAUTHORIZED
        {
            return Err(TokenRejected(format!("{status}: {body}")).into());
        }
        if !status.is_success() {
            bail!("token endpoint returned {status}: {body}");
        }
        serde_json::from_str::<TokenResponse>(&body)
            .with_context(|| format!("parsing token response: {body}"))
    }

    fn store_response(&mut self, resp: TokenResponse) -> Result<()> {
        self.tokens.access_token = resp.access_token;
        if let Some(rt) = resp.refresh_token {
            self.tokens.refresh_token = Some(rt);
        }
        if let Some(idt) = resp.id_token {
            self.tokens.id_token = Some(idt);
        }
        self.tokens.token_type = resp.token_type.unwrap_or_else(|| "Bearer".into());
        self.tokens.expires_at = now() + resp.expires_in.unwrap_or(3600);
        save_tokens(&self.store_path, &self.tokens)?;
        Ok(())
    }
}

/// Resolve the OIDC endpoints.
///
/// The Onecta IdP serves `/authorize` and `/token` under the issuer, but its
/// `.well-known/openid-configuration` document is unreliable (it hangs on some
/// networks). So the static issuer-relative paths — the ones the app itself
/// uses — are the default; `DAIKIN_OIDC_DISCOVERY=1` forces a discovery fetch
/// (8 s timeout, falling back to the static paths).
async fn discover(http: &reqwest::Client, cfg: &DaikinConfig) -> Discovery {
    let issuer = cfg.issuer.trim_end_matches('/');
    let fallback = Discovery {
        authorization_endpoint: format!("{issuer}/authorize"),
        token_endpoint: format!("{issuer}/token"),
    };

    if std::env::var("DAIKIN_OIDC_DISCOVERY").ok().as_deref() != Some("1") {
        debug!("using static issuer-relative OIDC endpoints");
        return fallback;
    }

    let url = cfg.discovery_url();
    match http
        .get(&url)
        .timeout(std::time::Duration::from_secs(8))
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => match resp.json::<Discovery>().await {
            Ok(d) => {
                debug!("using discovered OIDC endpoints");
                return d;
            }
            Err(e) => warn!(error = %e, "discovery parse failed; using static endpoints"),
        },
        Ok(resp) => warn!(status = %resp.status(), "discovery non-200; using static endpoints"),
        Err(_) => debug!("discovery unavailable; using static issuer-relative endpoints"),
    }
    fallback
}

/// Extract an authorization `code` from a pasted redirect URL or a bare code.
fn extract_code(input: &str) -> Option<String> {
    if let Ok(u) = url::Url::parse(input) {
        if let Some((_, v)) = u.query_pairs().find(|(k, _)| k == "code") {
            return Some(v.into_owned());
        }
    }
    // Maybe the operator pasted "code=..." or just the code.
    if let Some(rest) = input.strip_prefix("code=") {
        return Some(rest.split('&').next().unwrap_or(rest).to_string());
    }
    if !input.is_empty() && !input.contains(' ') && !input.contains("://") {
        return Some(input.to_string());
    }
    None
}

fn load_tokens(path: &str) -> Option<TokenSet> {
    let data = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&data).ok()
}

fn save_tokens(path: &str, tokens: &TokenSet) -> Result<()> {
    let json = serde_json::to_string_pretty(tokens)?;
    write_atomic(Path::new(path), json.as_bytes())
        .with_context(|| format!("writing token store {path}"))
}

/// Write via a temp file + rename so a crash never leaves a truncated file.
/// Mode 0600 on Unix: the token store holds a long-lived refresh token.
pub fn write_atomic(path: &Path, data: &[u8]) -> Result<()> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    let mut file = opts.open(&tmp)?;
    file.write_all(data)?;
    file.sync_all()?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pkce_challenge_is_sha256_of_verifier() {
        let p = Pkce::generate();
        let expect = URL_SAFE_NO_PAD.encode(Sha256::digest(p.verifier.as_bytes()));
        assert_eq!(p.challenge, expect);
        assert!(p.verifier.len() >= 43);
    }

    #[test]
    fn extract_code_from_redirect() {
        assert_eq!(
            extract_code("daikinunified://cdc?state=x&code=ABC123&foo=1").as_deref(),
            Some("ABC123")
        );
        assert_eq!(extract_code("code=XYZ&state=1").as_deref(), Some("XYZ"));
        assert_eq!(extract_code("PLAINCODE").as_deref(), Some("PLAINCODE"));
        assert_eq!(extract_code("has space").as_deref(), None);
    }
}
