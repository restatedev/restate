// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::ffi::OsString;
use std::fs::{File, OpenOptions, TryLockError};
use std::future::Future;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use toml_edit::{DocumentMut, table, value};

use restate_cli_util::{CliContext, c_warn};

use super::{CloudConfig, Credentials, TokenClaims};
use crate::build_info;
use crate::cli_env::write_config_atomic;
use crate::error::{ErrorKind, RestateCliError};

const WORKOS_AUTHENTICATE_URL: &str = "https://api.workos.com/user_management/authenticate";
pub(crate) const REFRESH_SKEW: chrono::TimeDelta = chrono::TimeDelta::seconds(120);
const REFRESH_HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const LOCK_TIMEOUT: Duration = Duration::from_secs(20);
const LOCK_POLL_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) struct ConfigLock {
    _file: File,
}

fn lock_file_path(config_file: &Path) -> PathBuf {
    let mut os: OsString = config_file.as_os_str().to_os_string();
    os.push(".lock");
    PathBuf::from(os)
}

pub(crate) async fn acquire_config_lock(config_file: &Path) -> Result<ConfigLock> {
    acquire_config_lock_with_timeout(config_file, LOCK_TIMEOUT).await
}

pub(crate) async fn acquire_config_lock_with_timeout(
    config_file: &Path,
    timeout: Duration,
) -> Result<ConfigLock> {
    let lock_path = lock_file_path(config_file);
    let parent = match lock_path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    std::fs::create_dir_all(parent)
        .with_context(|| format!("Failed to create {}", parent.display()))?;

    let mut opts = OpenOptions::new();
    opts.create(true).read(true).write(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let file = opts
        .open(&lock_path)
        .with_context(|| format!("Failed to open credential lock {}", lock_path.display()))?;

    let deadline = Instant::now() + timeout;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(ConfigLock { _file: file }),
            Err(TryLockError::WouldBlock) => {
                if Instant::now() >= deadline {
                    return Err(anyhow!(
                        "Timed out waiting for credential lock {} (another `restate` process may still be updating it)",
                        lock_path.display()
                    ));
                }
                tokio::time::sleep(LOCK_POLL_INTERVAL).await;
            }
            Err(TryLockError::Error(err)) => {
                return Err(err).with_context(|| {
                    format!("Failed to acquire credential lock {}", lock_path.display())
                });
            }
        }
    }
}

pub(crate) fn read_user_credentials(
    config_file: &Path,
    user_id: &str,
) -> Result<Option<Credentials>> {
    if !config_file.is_file() {
        return Ok(None);
    }
    let raw = std::fs::read_to_string(config_file)
        .with_context(|| format!("Failed to read {}", config_file.display()))?;
    let doc = raw
        .parse::<DocumentMut>()
        .with_context(|| format!("Failed to parse {} as TOML", config_file.display()))?;

    let Some(user) = doc
        .get("global")
        .and_then(|g| g.get("cloud"))
        .and_then(|c| c.get("users"))
        .and_then(|u| u.get(user_id))
    else {
        return Ok(None);
    };

    let Some(access_token) = user.get("access_token").and_then(|v| v.as_str()) else {
        return Ok(None);
    };
    let refresh_token = user
        .get("refresh_token")
        .and_then(|v| v.as_str())
        .map(str::to_owned)
        .filter(|t| !t.is_empty());

    Ok(Some(Credentials::new(
        access_token.to_owned(),
        refresh_token,
    )))
}

fn load_document_for_update(config_file: &Path) -> Result<DocumentMut> {
    if config_file.is_file() {
        let raw = std::fs::read_to_string(config_file)
            .with_context(|| format!("Failed to read {}", config_file.display()))?;
        raw.parse::<DocumentMut>()
            .with_context(|| format!("Failed to parse {} as TOML", config_file.display()))
    } else {
        Ok(DocumentMut::new())
    }
}

fn persist_refreshed_credentials(
    config_file: &Path,
    user_id: &str,
    access_token: &str,
    refresh_token: Option<&str>,
) -> Result<()> {
    let mut doc = load_document_for_update(config_file)?;
    let user = doc["global"].or_insert(table())["cloud"].or_insert(table())["users"]
        .or_insert(table())[user_id]
        .or_insert(table());

    user["access_token"] = value(access_token);
    match refresh_token.filter(|t| !t.is_empty()) {
        Some(rt) => user["refresh_token"] = value(rt),
        None => {
            if let Some(table) = user.as_table_like_mut() {
                table.remove("refresh_token");
            }
        }
    }

    write_config_atomic(config_file, &doc.to_string())
}

fn clear_refresh_token_if_matches(
    config_file: &Path,
    user_id: &str,
    expected_refresh_token: &str,
) -> Result<bool> {
    if !config_file.is_file() {
        return Ok(false);
    }
    let mut doc = load_document_for_update(config_file)?;
    let Some(user) = doc
        .get_mut("global")
        .and_then(|g| g.get_mut("cloud"))
        .and_then(|c| c.get_mut("users"))
        .and_then(|u| u.get_mut(user_id))
        .and_then(|u| u.as_table_like_mut())
    else {
        return Ok(false);
    };

    if user.get("refresh_token").and_then(|v| v.as_str()) != Some(expected_refresh_token) {
        return Ok(false);
    }

    user.remove("refresh_token");
    write_config_atomic(config_file, &doc.to_string())?;
    Ok(true)
}

pub(crate) enum RefreshHttpOutcome {
    Ok {
        access_token: String,
        refresh_token: Option<String>,
    },
    Rejected {
        status: u16,
        detail: String,
    },
    Transient(String),
}

pub(crate) trait RefreshHttp {
    fn refresh<'a>(
        &'a self,
        client_id: &'a str,
        refresh_token: &'a str,
    ) -> impl Future<Output = RefreshHttpOutcome> + Send + 'a;
}

struct ReqwestRefreshHttp {
    client: reqwest::Client,
}

impl ReqwestRefreshHttp {
    fn new() -> Result<Self> {
        let client = reqwest::Client::builder()
            .user_agent(format!(
                "{}/{} {}-{}",
                env!("CARGO_PKG_NAME"),
                build_info::RESTATE_CLI_VERSION,
                std::env::consts::OS,
                std::env::consts::ARCH,
            ))
            .https_only(true)
            .connect_timeout(CliContext::get().connect_timeout())
            .timeout(REFRESH_HTTP_TIMEOUT)
            .build()
            .context("Failed to build HTTP client for token refresh")?;
        Ok(Self { client })
    }
}

#[derive(Deserialize)]
struct WorkOSRefreshResponse {
    access_token: Option<String>,
    refresh_token: Option<String>,
    error: Option<String>,
    error_description: Option<String>,
}

#[derive(Deserialize)]
struct WorkOSErrorResponse {
    error: Option<String>,
    error_description: Option<String>,
}

fn format_workos_error(
    status: u16,
    error: Option<String>,
    error_description: Option<String>,
) -> String {
    match (
        error.filter(|s| !s.is_empty()),
        error_description.filter(|s| !s.is_empty()),
    ) {
        (Some(err), Some(desc)) => format!("{err}: {desc}"),
        (Some(err), None) => err,
        (None, Some(desc)) => desc,
        (None, None) => format!("HTTP {status}"),
    }
}

impl RefreshHttp for ReqwestRefreshHttp {
    async fn refresh(&self, client_id: &str, refresh_token: &str) -> RefreshHttpOutcome {
        let response = match self
            .client
            .post(WORKOS_AUTHENTICATE_URL)
            .form(&[
                ("grant_type", "refresh_token"),
                ("client_id", client_id),
                ("refresh_token", refresh_token),
            ])
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => return RefreshHttpOutcome::Transient(err.to_string()),
        };

        let status = response.status();
        let status_code = status.as_u16();
        let bytes = match response.bytes().await {
            Ok(bytes) => bytes,
            Err(err) => return RefreshHttpOutcome::Transient(err.to_string()),
        };

        if status.is_success() {
            let parsed: WorkOSRefreshResponse = match serde_json::from_slice(&bytes) {
                Ok(parsed) => parsed,
                Err(err) => {
                    return RefreshHttpOutcome::Transient(format!(
                        "invalid WorkOS refresh response: {err}"
                    ));
                }
            };
            if let Some(access_token) = parsed.access_token.filter(|t| !t.is_empty()) {
                return RefreshHttpOutcome::Ok {
                    access_token,
                    refresh_token: parsed.refresh_token.filter(|t| !t.is_empty()),
                };
            }
            let detail = format_workos_error(status_code, parsed.error, parsed.error_description);
            return RefreshHttpOutcome::Transient(format!(
                "WorkOS refresh response missing access_token ({detail})"
            ));
        }

        let err_payload = serde_json::from_slice::<WorkOSErrorResponse>(&bytes).ok();
        let detail = match err_payload {
            Some(payload) => {
                format_workos_error(status_code, payload.error, payload.error_description)
            }
            None => format!("HTTP {status_code}"),
        };

        if status_code == 400 || status_code == 401 {
            RefreshHttpOutcome::Rejected {
                status: status_code,
                detail,
            }
        } else {
            RefreshHttpOutcome::Transient(detail)
        }
    }
}

fn validate_refreshed_token(
    stored_claims: &TokenClaims,
    new_access_token: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> std::result::Result<(), String> {
    let Some(new_claims) = Credentials::decode_jwt_claims(new_access_token) else {
        return Err("refreshed token is not a valid JWT".to_owned());
    };
    let Some(exp) = chrono::DateTime::from_timestamp(new_claims.exp, 0) else {
        return Err("refreshed token has an out-of-range expiry".to_owned());
    };
    if exp <= now {
        return Err("refreshed token is already expired".to_owned());
    }
    if let Some(expected_iss) = stored_claims.iss.as_deref()
        && new_claims.iss.as_deref() != Some(expected_iss)
    {
        return Err("refreshed token issuer does not match stored session".to_owned());
    }
    if let Some(expected_sub) = stored_claims.sub.as_deref()
        && new_claims.sub.as_deref() != Some(expected_sub)
    {
        return Err("refreshed token subject does not match stored session".to_owned());
    }
    Ok(())
}

fn invalid_credentials_error(who: &str) -> RestateCliError {
    RestateCliError::new(
        ErrorKind::Auth,
        format!("The Restate Cloud credentials of {who} are invalid; run `restate cloud login` and log in as them"),
    )
    .with_unformatted_next_step("restate cloud login", "log in to Restate Cloud")
}

fn expired_credentials_error(who: &str) -> RestateCliError {
    RestateCliError::new(
        ErrorKind::Auth,
        format!("The Restate Cloud credentials of {who} have expired; run `restate cloud login` and log in as them"),
    )
    .with_unformatted_next_step("restate cloud login", "log in to Restate Cloud")
}

fn try_fast_path(
    who: &str,
    stored: &Credentials,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Option<String>> {
    let Ok(expiry) = stored.expiry() else {
        return Err(invalid_credentials_error(who).into());
    };
    if !stored.needs_refresh_at(now, REFRESH_SKEW) {
        let remaining_secs = (expiry - now).num_seconds();
        tracing::debug!(
            remaining_secs,
            "Restate Cloud access token for {who} is still fresh; skipping refresh"
        );
        return Ok(Some(stored.raw_access_token().to_owned()));
    }
    if !stored.has_refresh_token() {
        if stored.is_valid_at(now) {
            return Ok(Some(stored.raw_access_token().to_owned()));
        }
        return Err(expired_credentials_error(who).into());
    }
    Ok(None)
}

pub(crate) async fn resolve_cloud_access_token(
    config_file: &Path,
    user_id: &str,
    who: &str,
    stored: &Credentials,
    cloud_config: &CloudConfig,
) -> Result<String> {
    if let Some(token) = try_fast_path(who, stored, chrono::Utc::now())? {
        return Ok(token);
    }
    let http = Arc::new(ReqwestRefreshHttp::new()?);
    resolve_cloud_access_token_with(
        config_file,
        user_id,
        who,
        stored,
        cloud_config,
        http,
        chrono::Utc::now,
        LOCK_TIMEOUT,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_cloud_access_token_with<H, F>(
    config_file: &Path,
    user_id: &str,
    who: &str,
    stored: &Credentials,
    cloud_config: &CloudConfig,
    http: Arc<H>,
    now: F,
    lock_timeout: Duration,
) -> Result<String>
where
    H: RefreshHttp + Send + Sync + 'static,
    F: Fn() -> chrono::DateTime<chrono::Utc> + Clone + Send + Sync + 'static,
{
    if let Some(token) = try_fast_path(who, stored, now())? {
        return Ok(token);
    }

    let client_id = match cloud_config.resolve_workos_client_id().await {
        Ok(client_id) => client_id,
        Err(err) => {
            if stored.is_valid_at(now()) {
                tracing::warn!(
                    "Failed to resolve WorkOS client_id for {who}; using remaining cached access token: {err:#}"
                );
                return Ok(stored.raw_access_token().to_owned());
            }
            return Err(err);
        }
    };

    let lock = match acquire_config_lock_with_timeout(config_file, lock_timeout).await {
        Ok(lock) => lock,
        Err(err) => {
            if stored.is_valid_at(now()) {
                tracing::warn!(
                    "Failed to lock CLI config for {who}; using remaining cached access token: {err:#}"
                );
                return Ok(stored.raw_access_token().to_owned());
            }
            return Err(err);
        }
    };

    let config_file = config_file.to_path_buf();
    let user_id = user_id.to_owned();
    let who = who.to_owned();
    let stored = stored.clone();

    // Run refresh and persistence inside an uncancelled task while holding the lock so dropping
    // the caller's future mid-request cannot lose a rotated single-use refresh token.
    tokio::spawn(async move {
        let _lock = lock;

        let current = match read_user_credentials(&config_file, &user_id) {
            Ok(Some(creds)) => creds,
            Ok(None) => stored,
            Err(err) => {
                tracing::warn!(
                    "Failed to re-read {} while refreshing credentials for {who}: {err:#}",
                    config_file.display()
                );
                stored
            }
        };

        let check_now = now();
        let Ok(current_expiry) = current.expiry() else {
            return Err(invalid_credentials_error(&who).into());
        };
        if !current.needs_refresh_at(check_now, REFRESH_SKEW) && current.is_valid_at(check_now) {
            tracing::info!(
                "Reusing Restate Cloud access token for {who} refreshed by another process"
            );
            return Ok(current.raw_access_token().to_owned());
        }
        let Some(refresh_token) = current.refresh_token().map(str::to_owned) else {
            if current.is_valid_at(check_now) {
                return Ok(current.raw_access_token().to_owned());
            }
            return Err(expired_credentials_error(&who).into());
        };
        let current_claims = match current.claims() {
            Ok(claims) => claims,
            Err(_) => return Err(invalid_credentials_error(&who).into()),
        };

        let remaining_secs = (current_expiry - check_now).num_seconds();
        if remaining_secs >= 0 {
            tracing::info!(
                "Refreshing Restate Cloud access token for {who} (expires in {remaining_secs}s, client_id={client_id})"
            );
        } else {
            let expired_ago_secs = -remaining_secs;
            tracing::info!(
                "Refreshing Restate Cloud access token for {who} (expired {expired_ago_secs}s ago, client_id={client_id})"
            );
        }

        match http.refresh(&client_id, &refresh_token).await {
            RefreshHttpOutcome::Ok {
                access_token,
                refresh_token: next_refresh_token,
            } => {
                let after = now();
                if let Err(reason) = validate_refreshed_token(&current_claims, &access_token, after)
                {
                    tracing::warn!(
                        "Ignoring invalid refreshed WorkOS token for {who}: {reason}"
                    );
                    if current.is_valid_at(after) {
                        return Ok(current.raw_access_token().to_owned());
                    }
                    return Err(RestateCliError::new(
                        ErrorKind::Auth,
                        format!(
                            "Received invalid credentials when refreshing the Restate Cloud session for {who} ({reason}); run `restate cloud login` and log in again"
                        ),
                    )
                    .with_unformatted_next_step("restate cloud login", "log in to Restate Cloud")
                    .into());
                }

                if let Err(err) = persist_refreshed_credentials(
                    &config_file,
                    &user_id,
                    &access_token,
                    next_refresh_token.as_deref(),
                ) {
                    c_warn!(
                        "Refreshed Restate Cloud credentials for {who}, but failed to save them to {}: {err:#}. Run `restate cloud login` if the next command fails.",
                        config_file.display()
                    );
                } else {
                    let new_ttl_secs = Credentials::decode_jwt_claims(&access_token)
                        .and_then(|claims| chrono::DateTime::from_timestamp(claims.exp, 0))
                        .map(|exp| (exp - after).num_seconds());
                    let rotation = if next_refresh_token.as_deref().is_some_and(|t| !t.is_empty()) {
                        "rotated"
                    } else {
                        "cleared"
                    };
                    match new_ttl_secs {
                        Some(ttl_secs) => tracing::info!(
                            "Refreshed Restate Cloud access token for {who} (valid for {ttl_secs}s, refresh token {rotation})"
                        ),
                        None => tracing::info!(
                            "Refreshed Restate Cloud access token for {who} (refresh token {rotation})"
                        ),
                    }
                }
                Ok(access_token)
            }
            RefreshHttpOutcome::Rejected { status, detail } => {
                if let Err(err) =
                    clear_refresh_token_if_matches(&config_file, &user_id, &refresh_token)
                {
                    tracing::warn!(
                        "Failed to clear rejected refresh token in {}: {err:#}",
                        config_file.display()
                    );
                }

                let after = now();
                if current.is_valid_at(after) {
                    c_warn!(
                        "Restate Cloud token refresh for {who} was rejected (HTTP {status}: {detail}); using remaining cached access token. Run `restate cloud login` to log in again."
                    );
                    return Ok(current.raw_access_token().to_owned());
                }

                Err(RestateCliError::new(
                    ErrorKind::Auth,
                    format!(
                        "The Restate Cloud session for {who} has expired or been revoked; run `restate cloud login` and log in again"
                    ),
                )
                .with_unformatted_next_step("restate cloud login", "log in to Restate Cloud")
                .into())
            }
            RefreshHttpOutcome::Transient(reason) => {
                let after = now();
                if current.is_valid_at(after) {
                    tracing::warn!(
                        "Failed to refresh Restate Cloud token for {who} ({reason}); using remaining cached access token"
                    );
                    return Ok(current.raw_access_token().to_owned());
                }

                Err(RestateCliError::new(
                    ErrorKind::Network,
                    format!(
                        "The Restate Cloud access token for {who} has expired and refreshing it failed: {reason}"
                    ),
                )
                .with_unformatted_next_step(
                    "restate cloud login",
                    "log in again if the problem persists",
                )
                .into())
            }
        }
    })
    .await
    .map_err(|err| anyhow!("Credential refresh task failed: {err}"))?
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use base64::Engine;
    use figment::Profile;
    use futures::future::join_all;
    use url::Url;

    use restate_cli_util::OsEnv;

    use super::*;
    use crate::app::GlobalOpts;
    use crate::cli_env::{CLI_CONFIG_HOME_ENV, CONFIG_FILENAME, CliEnv};
    use crate::commands::cloud::UserCredentials;

    const NOW_SECS: i64 = 1_750_000_000;
    const TEST_ISS: &str = "https://api.workos.com/user_management/client_test";
    const TEST_SUB: &str = "user_01";

    fn now() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp(NOW_SECS, 0).unwrap()
    }

    fn make_jwt(exp: i64, iss: Option<&str>, sub: Option<&str>) -> String {
        let mut payload = serde_json::Map::new();
        payload.insert("exp".to_owned(), serde_json::json!(exp));
        if let Some(iss) = iss {
            payload.insert("iss".to_owned(), serde_json::json!(iss));
        }
        if let Some(sub) = sub {
            payload.insert("sub".to_owned(), serde_json::json!(sub));
        }
        let encoded =
            base64::prelude::BASE64_URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap());
        format!("hdr.{encoded}.sig")
    }

    fn test_cloud_config() -> CloudConfig {
        CloudConfig {
            environment_info: None,
            api_base_url: Some(Url::parse("https://api.test.restate.cloud").unwrap()),
            client_id: Some("client_test".to_owned()),
            users: Default::default(),
        }
    }

    type MockAction = Box<dyn FnOnce(&str, &str) -> RefreshHttpOutcome + Send>;

    struct MockRefreshHttp {
        calls: AtomicUsize,
        seen: Mutex<Vec<(String, String)>>,
        actions: Mutex<VecDeque<MockAction>>,
        delay: Duration,
    }

    impl MockRefreshHttp {
        fn new(actions: Vec<MockAction>) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                seen: Mutex::new(Vec::new()),
                actions: Mutex::new(actions.into_iter().collect()),
                delay: Duration::ZERO,
            }
        }

        fn with_delay(actions: Vec<MockAction>, delay: Duration) -> Self {
            Self {
                delay,
                ..Self::new(actions)
            }
        }

        fn call_count(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }

        fn seen_requests(&self) -> Vec<(String, String)> {
            self.seen.lock().unwrap().clone()
        }
    }

    impl RefreshHttp for MockRefreshHttp {
        async fn refresh(&self, client_id: &str, refresh_token: &str) -> RefreshHttpOutcome {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.seen
                .lock()
                .unwrap()
                .push((client_id.to_owned(), refresh_token.to_owned()));
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            let action = self
                .actions
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected RefreshHttp call");
            action(client_id, refresh_token)
        }
    }

    fn error_kind(err: &anyhow::Error) -> Option<ErrorKind> {
        err.chain()
            .find_map(|cause| cause.downcast_ref::<RestateCliError>())
            .map(RestateCliError::kind)
    }

    #[tokio::test]
    async fn fresh_token_and_legacy_without_refresh_token() {
        let dir = restate_test_util::tempdir().unwrap();
        let config_file = dir.path().join(CONFIG_FILENAME);
        let cloud_config = test_cloud_config();
        let http = Arc::new(MockRefreshHttp::new(vec![]));

        let serialized = toml::to_string(&UserCredentials {
            email: Some("alice@acme.dev".into()),
            credentials: Credentials::new("tok_only".into(), None),
        })
        .unwrap();
        assert!(!serialized.contains("refresh_token"));
        let roundtrip: UserCredentials = toml::from_str(&serialized).unwrap();
        assert!(!roundtrip.credentials.has_refresh_token());

        let fresh = make_jwt(NOW_SECS + 600, Some(TEST_ISS), Some(TEST_SUB));
        let creds_fresh = Credentials::new(fresh.clone(), Some("rt_fresh".into()));
        let resolved = resolve_cloud_access_token_with(
            &config_file,
            TEST_SUB,
            "alice@acme.dev",
            &creds_fresh,
            &cloud_config,
            Arc::clone(&http),
            now,
            LOCK_TIMEOUT,
        )
        .await
        .unwrap();
        assert_eq!(resolved, fresh);
        assert_eq!(http.call_count(), 0);
        assert!(!lock_file_path(&config_file).exists());

        // Legacy credentials without refresh_token: valid inside skew window succeeds, expired fails.
        let near_expiry = make_jwt(NOW_SECS + 60, Some(TEST_ISS), Some(TEST_SUB));
        let legacy_valid = Credentials::new(near_expiry.clone(), None);
        assert_eq!(
            resolve_cloud_access_token_with(
                &config_file,
                TEST_SUB,
                "alice@acme.dev",
                &legacy_valid,
                &cloud_config,
                Arc::clone(&http),
                now,
                LOCK_TIMEOUT,
            )
            .await
            .unwrap(),
            near_expiry
        );

        let expired = Credentials::new(
            make_jwt(NOW_SECS - 10, Some(TEST_ISS), Some(TEST_SUB)),
            None,
        );
        let err = resolve_cloud_access_token_with(
            &config_file,
            TEST_SUB,
            "alice@acme.dev",
            &expired,
            &cloud_config,
            Arc::clone(&http),
            now,
            LOCK_TIMEOUT,
        )
        .await
        .unwrap_err();
        assert_eq!(error_kind(&err), Some(ErrorKind::Auth));
        assert!(err.to_string().contains("alice@acme.dev"));
        assert!(err.to_string().contains("restate cloud login"));
        assert_eq!(http.call_count(), 0);

        let invalid = Credentials::new("not-a-jwt".into(), Some("rt".into()));
        let err = resolve_cloud_access_token_with(
            &config_file,
            TEST_SUB,
            "alice@acme.dev",
            &invalid,
            &cloud_config,
            http,
            now,
            LOCK_TIMEOUT,
        )
        .await
        .unwrap_err();
        assert_eq!(error_kind(&err), Some(ErrorKind::Auth));
    }

    #[tokio::test]
    async fn refreshes_near_expiry_and_expired_tokens_and_persists_rotation() {
        let dir = restate_test_util::tempdir().unwrap();
        let config_file = dir.path().join(CONFIG_FILENAME);
        let cloud_config = test_cloud_config();

        let old_near = make_jwt(NOW_SECS + 60, Some(TEST_ISS), Some(TEST_SUB));
        let new_at_1 = make_jwt(NOW_SECS + 600, Some(TEST_ISS), Some(TEST_SUB));
        let new_at_2 = make_jwt(NOW_SECS + 1200, Some(TEST_ISS), Some(TEST_SUB));

        let initial_config = format!(
            "[global]\nprofile = \"alice-prof\"\n\n[global.cloud.users.{TEST_SUB}]\nemail = \"alice@acme.dev\"\naccess_token = \"{old_near}\"\nrefresh_token = \"rt_1\"\n\n[global.cloud.users.u2]\naccess_token = \"other_user_tok\"\n\n[alice-prof]\nenvironment_type = \"cloud\"\ncloud = {{ user_id = \"{TEST_SUB}\", account_id = \"acc\", environment_id = \"env\" }}\n"
        );
        std::fs::write(&config_file, initial_config).unwrap();

        let expected_1 = new_at_1.clone();
        let expected_2 = new_at_2.clone();
        let http = Arc::new(MockRefreshHttp::new(vec![
            Box::new(move |_, _| RefreshHttpOutcome::Ok {
                access_token: expected_1,
                refresh_token: Some("rt_2".into()),
            }),
            Box::new(move |_, _| RefreshHttpOutcome::Ok {
                access_token: expected_2,
                refresh_token: None,
            }),
        ]));

        // 1. Near-expiry rotates both access_token and refresh_token and preserves other sections.
        let stored_near = Credentials::new(old_near, Some("rt_1".into()));
        let out_1 = resolve_cloud_access_token_with(
            &config_file,
            TEST_SUB,
            "alice@acme.dev",
            &stored_near,
            &cloud_config,
            Arc::clone(&http),
            now,
            LOCK_TIMEOUT,
        )
        .await
        .unwrap();
        assert_eq!(out_1, new_at_1);
        assert_eq!(
            http.seen_requests(),
            vec![("client_test".into(), "rt_1".into())]
        );

        let disk_1 = read_user_credentials(&config_file, TEST_SUB)
            .unwrap()
            .unwrap();
        assert_eq!(disk_1.raw_access_token(), new_at_1);
        assert_eq!(disk_1.refresh_token(), Some("rt_2"));
        let raw_text = std::fs::read_to_string(&config_file).unwrap();
        assert!(raw_text.contains("profile = \"alice-prof\""));
        assert!(raw_text.contains("other_user_tok"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&config_file)
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        // 2. Expired token where WorkOS omits new refresh_token removes spent refresh_token.
        let expired = make_jwt(NOW_SECS - 60, Some(TEST_ISS), Some(TEST_SUB));
        persist_refreshed_credentials(&config_file, TEST_SUB, &expired, Some("rt_2")).unwrap();
        let stored_expired = Credentials::new(expired, Some("rt_2".into()));
        let out_2 = resolve_cloud_access_token_with(
            &config_file,
            TEST_SUB,
            "alice@acme.dev",
            &stored_expired,
            &cloud_config,
            Arc::clone(&http),
            now,
            LOCK_TIMEOUT,
        )
        .await
        .unwrap();
        assert_eq!(out_2, new_at_2);
        let disk_2 = read_user_credentials(&config_file, TEST_SUB)
            .unwrap()
            .unwrap();
        assert_eq!(disk_2.raw_access_token(), new_at_2);
        assert_eq!(disk_2.refresh_token(), None);
    }

    #[tokio::test]
    async fn double_check_under_lock_and_concurrent_callers_share_single_refresh() {
        let dir = restate_test_util::tempdir().unwrap();
        let config_file = dir.path().join(CONFIG_FILENAME);
        let cloud_config = test_cloud_config();

        // Part A: disk already holds a fresh token while caller has stale in-memory credentials.
        let fresh_disk = make_jwt(NOW_SECS + 600, Some(TEST_ISS), Some(TEST_SUB));
        persist_refreshed_credentials(&config_file, TEST_SUB, &fresh_disk, Some("rt_disk"))
            .unwrap();
        let stale_mem = Credentials::new(
            make_jwt(NOW_SECS - 10, Some(TEST_ISS), Some(TEST_SUB)),
            Some("rt_old".into()),
        );
        let empty_http = Arc::new(MockRefreshHttp::new(vec![]));
        let got = resolve_cloud_access_token_with(
            &config_file,
            TEST_SUB,
            "alice@acme.dev",
            &stale_mem,
            &cloud_config,
            Arc::clone(&empty_http),
            now,
            LOCK_TIMEOUT,
        )
        .await
        .unwrap();
        assert_eq!(got, fresh_disk);
        assert_eq!(empty_http.call_count(), 0);

        // Part B: concurrent callers on expired credentials hit WorkOS once and all receive the rotated token.
        let expired = make_jwt(NOW_SECS - 10, Some(TEST_ISS), Some(TEST_SUB));
        persist_refreshed_credentials(&config_file, TEST_SUB, &expired, Some("rt_shared")).unwrap();
        let stale = Credentials::new(expired, Some("rt_shared".into()));

        let rotated = make_jwt(NOW_SECS + 600, Some(TEST_ISS), Some(TEST_SUB));
        let rotated_resp = rotated.clone();
        let http = Arc::new(MockRefreshHttp::with_delay(
            vec![Box::new(move |_, _| RefreshHttpOutcome::Ok {
                access_token: rotated_resp,
                refresh_token: Some("rt_rotated".into()),
            })],
            Duration::from_millis(50),
        ));

        let tasks = (0..4).map(|_| {
            let config_file = config_file.clone();
            let stale = stale.clone();
            let cloud_config = cloud_config.clone();
            let http = Arc::clone(&http);
            tokio::spawn(async move {
                resolve_cloud_access_token_with(
                    &config_file,
                    TEST_SUB,
                    "alice@acme.dev",
                    &stale,
                    &cloud_config,
                    http,
                    now,
                    LOCK_TIMEOUT,
                )
                .await
            })
        });
        let results: Vec<_> = join_all(tasks).await;
        for res in results {
            assert_eq!(res.unwrap().unwrap(), rotated);
        }
        assert_eq!(http.call_count(), 1);
        let disk = read_user_credentials(&config_file, TEST_SUB)
            .unwrap()
            .unwrap();
        assert_eq!(disk.raw_access_token(), rotated);
        assert_eq!(disk.refresh_token(), Some("rt_rotated"));
    }

    #[tokio::test]
    async fn permanent_rejection_clears_matching_refresh_token_and_preserves_newer_one() {
        let dir = restate_test_util::tempdir().unwrap();
        let config_file = dir.path().join(CONFIG_FILENAME);
        let cloud_config = test_cloud_config();

        // 1. 400 with unexpired access_token: clears refresh_token, falls back to valid access_token.
        let valid_at = make_jwt(NOW_SECS + 60, Some(TEST_ISS), Some(TEST_SUB));
        persist_refreshed_credentials(&config_file, TEST_SUB, &valid_at, Some("rt_bad")).unwrap();
        let http = Arc::new(MockRefreshHttp::new(vec![
            Box::new(|_, _| RefreshHttpOutcome::Rejected {
                status: 400,
                detail: "invalid_grant".into(),
            }),
            Box::new(|_, _| RefreshHttpOutcome::Rejected {
                status: 401,
                detail: "revoked".into(),
            }),
        ]));
        let res = resolve_cloud_access_token_with(
            &config_file,
            TEST_SUB,
            "alice@acme.dev",
            &Credentials::new(valid_at.clone(), Some("rt_bad".into())),
            &cloud_config,
            Arc::clone(&http),
            now,
            LOCK_TIMEOUT,
        )
        .await
        .unwrap();
        assert_eq!(res, valid_at);
        let disk = read_user_credentials(&config_file, TEST_SUB)
            .unwrap()
            .unwrap();
        assert_eq!(disk.raw_access_token(), valid_at);
        assert_eq!(disk.refresh_token(), None);

        // 2. 401 with expired access_token: clears refresh_token and fails with Auth error.
        let expired_at = make_jwt(NOW_SECS - 10, Some(TEST_ISS), Some(TEST_SUB));
        persist_refreshed_credentials(&config_file, TEST_SUB, &expired_at, Some("rt_revoked"))
            .unwrap();
        let err = resolve_cloud_access_token_with(
            &config_file,
            TEST_SUB,
            "alice@acme.dev",
            &Credentials::new(expired_at, Some("rt_revoked".into())),
            &cloud_config,
            Arc::clone(&http),
            now,
            LOCK_TIMEOUT,
        )
        .await
        .unwrap_err();
        assert_eq!(error_kind(&err), Some(ErrorKind::Auth));
        assert_eq!(
            read_user_credentials(&config_file, TEST_SUB)
                .unwrap()
                .unwrap()
                .refresh_token(),
            None
        );

        // 3. Clearing check never deletes a newer refresh_token written concurrently.
        let new_at = make_jwt(NOW_SECS + 600, Some(TEST_ISS), Some(TEST_SUB));
        persist_refreshed_credentials(&config_file, TEST_SUB, &new_at, Some("rt_newer")).unwrap();
        assert!(!clear_refresh_token_if_matches(&config_file, TEST_SUB, "rt_stale").unwrap());
        assert_eq!(
            read_user_credentials(&config_file, TEST_SUB)
                .unwrap()
                .unwrap()
                .refresh_token(),
            Some("rt_newer")
        );
    }

    #[tokio::test]
    async fn transient_errors_preserve_refresh_token_and_fallback_when_unexpired() {
        let dir = restate_test_util::tempdir().unwrap();
        let config_file = dir.path().join(CONFIG_FILENAME);
        let cloud_config = test_cloud_config();

        let valid_at = make_jwt(NOW_SECS + 60, Some(TEST_ISS), Some(TEST_SUB));
        persist_refreshed_credentials(&config_file, TEST_SUB, &valid_at, Some("rt_keep")).unwrap();
        let http = Arc::new(MockRefreshHttp::new(vec![
            Box::new(|_, _| RefreshHttpOutcome::Transient("HTTP 503".into())),
            Box::new(|_, _| RefreshHttpOutcome::Transient("HTTP 429".into())),
        ]));

        let out = resolve_cloud_access_token_with(
            &config_file,
            TEST_SUB,
            "alice@acme.dev",
            &Credentials::new(valid_at.clone(), Some("rt_keep".into())),
            &cloud_config,
            Arc::clone(&http),
            now,
            LOCK_TIMEOUT,
        )
        .await
        .unwrap();
        assert_eq!(out, valid_at);
        assert_eq!(
            read_user_credentials(&config_file, TEST_SUB)
                .unwrap()
                .unwrap()
                .refresh_token(),
            Some("rt_keep")
        );

        let expired_at = make_jwt(NOW_SECS - 10, Some(TEST_ISS), Some(TEST_SUB));
        persist_refreshed_credentials(&config_file, TEST_SUB, &expired_at, Some("rt_keep"))
            .unwrap();
        let err = resolve_cloud_access_token_with(
            &config_file,
            TEST_SUB,
            "alice@acme.dev",
            &Credentials::new(expired_at.clone(), Some("rt_keep".into())),
            &cloud_config,
            Arc::clone(&http),
            now,
            LOCK_TIMEOUT,
        )
        .await
        .unwrap_err();
        assert_eq!(error_kind(&err), Some(ErrorKind::Network));
        assert_eq!(
            read_user_credentials(&config_file, TEST_SUB)
                .unwrap()
                .unwrap()
                .refresh_token(),
            Some("rt_keep")
        );

        // Lock timeout falls back cleanly if still valid, and errors if expired.
        let held_lock = acquire_config_lock(&config_file).await.unwrap();
        let empty_http = Arc::new(MockRefreshHttp::new(vec![]));
        let fallback = resolve_cloud_access_token_with(
            &config_file,
            TEST_SUB,
            "alice@acme.dev",
            &Credentials::new(valid_at.clone(), Some("rt_keep".into())),
            &cloud_config,
            Arc::clone(&empty_http),
            now,
            Duration::from_millis(80),
        )
        .await
        .unwrap();
        assert_eq!(fallback, valid_at);

        let timeout_err = resolve_cloud_access_token_with(
            &config_file,
            TEST_SUB,
            "alice@acme.dev",
            &Credentials::new(expired_at, Some("rt_keep".into())),
            &cloud_config,
            empty_http,
            now,
            Duration::from_millis(80),
        )
        .await
        .unwrap_err();
        assert!(timeout_err.to_string().contains("Timed out waiting"));
        drop(held_lock);
    }

    #[tokio::test]
    async fn rejects_invalid_refreshed_jwt_claims_without_persisting() {
        let dir = restate_test_util::tempdir().unwrap();
        let config_file = dir.path().join(CONFIG_FILENAME);
        let cloud_config = test_cloud_config();

        let bad_sub = make_jwt(NOW_SECS + 600, Some(TEST_ISS), Some("user_other"));
        let bad_iss = make_jwt(
            NOW_SECS + 600,
            Some("https://api.workos.com/user_management/client_other"),
            Some(TEST_SUB),
        );
        let bad_exp = make_jwt(NOW_SECS - 1, Some(TEST_ISS), Some(TEST_SUB));

        let http = Arc::new(MockRefreshHttp::new(vec![
            Box::new(move |_, _| RefreshHttpOutcome::Ok {
                access_token: bad_sub,
                refresh_token: Some("rt_evil_1".into()),
            }),
            Box::new(move |_, _| RefreshHttpOutcome::Ok {
                access_token: bad_iss,
                refresh_token: Some("rt_evil_2".into()),
            }),
            Box::new(move |_, _| RefreshHttpOutcome::Ok {
                access_token: bad_exp,
                refresh_token: Some("rt_evil_3".into()),
            }),
            Box::new(|_, _| RefreshHttpOutcome::Ok {
                access_token: "not-even-jwt".into(),
                refresh_token: Some("rt_evil_4".into()),
            }),
        ]));

        let valid_near = make_jwt(NOW_SECS + 60, Some(TEST_ISS), Some(TEST_SUB));
        persist_refreshed_credentials(&config_file, TEST_SUB, &valid_near, Some("rt_good"))
            .unwrap();
        for _ in 0..2 {
            let fallback = resolve_cloud_access_token_with(
                &config_file,
                TEST_SUB,
                "alice@acme.dev",
                &Credentials::new(valid_near.clone(), Some("rt_good".into())),
                &cloud_config,
                Arc::clone(&http),
                now,
                LOCK_TIMEOUT,
            )
            .await
            .unwrap();
            assert_eq!(fallback, valid_near);
            let disk = read_user_credentials(&config_file, TEST_SUB)
                .unwrap()
                .unwrap();
            assert_eq!(disk.raw_access_token(), valid_near);
            assert_eq!(disk.refresh_token(), Some("rt_good"));
        }

        let expired = make_jwt(NOW_SECS - 10, Some(TEST_ISS), Some(TEST_SUB));
        persist_refreshed_credentials(&config_file, TEST_SUB, &expired, Some("rt_good")).unwrap();
        for _ in 0..2 {
            let err = resolve_cloud_access_token_with(
                &config_file,
                TEST_SUB,
                "alice@acme.dev",
                &Credentials::new(expired.clone(), Some("rt_good".into())),
                &cloud_config,
                Arc::clone(&http),
                now,
                LOCK_TIMEOUT,
            )
            .await
            .unwrap_err();
            assert_eq!(error_kind(&err), Some(ErrorKind::Auth));
            let disk = read_user_credentials(&config_file, TEST_SUB)
                .unwrap()
                .unwrap();
            assert_eq!(disk.raw_access_token(), expired);
            assert_eq!(disk.refresh_token(), Some("rt_good"));
        }
    }

    #[tokio::test]
    async fn explicit_bearer_token_never_triggers_cloud_refresh() {
        let dir = restate_test_util::tempdir().unwrap();
        let config_file = dir.path().join(CONFIG_FILENAME);
        let expired = make_jwt(1, Some(TEST_ISS), Some(TEST_SUB));
        let original = format!(
            "[global.cloud.users.{TEST_SUB}]\naccess_token = \"{expired}\"\nrefresh_token = \"rt_unused\"\n\n[cloud_with_key]\nenvironment_type = \"cloud\"\nbearer_token = \"api-key\"\ncloud = {{ user_id = \"{TEST_SUB}\", account_id = \"a\", environment_id = \"e\", api_base_url = \"http://127.0.0.1:1\" }}\n"
        );
        std::fs::write(&config_file, &original).unwrap();

        let mut os_env = OsEnv::default();
        os_env.insert(CLI_CONFIG_HOME_ENV, dir.path().display().to_string());
        let env = CliEnv::load_from_env(
            &os_env,
            &GlobalOpts {
                profile: Some(Profile::new("cloud_with_key")),
            },
        )
        .unwrap();

        assert_eq!(
            env.bearer_token().await.unwrap(),
            Some("api-key".to_owned())
        );
        assert_eq!(std::fs::read_to_string(&config_file).unwrap(), original);
        assert!(!lock_file_path(&config_file).exists());
    }
}
