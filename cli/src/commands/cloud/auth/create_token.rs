// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::io::{IsTerminal, Read};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use clap::ValueEnum;
use cling::prelude::*;
use serde::Deserialize;
use serde_json::Value;
use url::{Host, Url};

use restate_cli_util::{CliContext, c_eprintln, c_println};

use super::key_proof::{ApiKey, KeyProofInput, build_key_proof};
use crate::cli_env::{CliEnv, EnvironmentType};
use crate::error::{ErrorKind, RestateCliError};

const STS_TOKEN_EXCHANGE_GRANT: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
const STS_API_KEY_PROOF_TOKEN_TYPE: &str = "urn:restate:token-type:api-key-proof:v1";
const STS_WORKOS_ACCESS_TOKEN_TYPE: &str = "urn:restate:token-type:workos-access-token:v1";
const STS_ENVIRONMENT_API_AUDIENCE: &str = "urn:restate:environment-api";
const DEFAULT_ENVIRONMENT_SCOPE: &str = "environment:read";
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenFormat {
    /// Print only the raw Scoped Access Token
    Raw,
    /// Print the full OAuth token exchange JSON response
    Json,
}

/// Exchange a Restate Cloud login or environment API key for a Scoped Access Token
///
/// Prints only the resulting token (or the full exchange JSON with `--format json` / `--json`) to
/// stdout so it can be captured cleanly (`SAT=$(restate cloud auth create-token ...)`). Refuses to
/// print a token to an interactive terminal unless stdout is piped/captured or `--print-token` is
/// passed.
///
/// Credential precedence: `--api-key-file` > `--from-login` > `$RESTATE_API_KEY` > active
/// `restate cloud login` session. When exchanging an API key, the CLI derives an Ed25519 proof of
/// possession locally so the key secret never leaves this machine. Omitting `--scope` defaults to
/// read-only `environment:read` (and prints a notice to stderr); pass `--scope` to request other
/// scopes (for example `--scope environment:invoke` for an ingress-only API key).
///
/// When pairing `$RESTATE_AUTH_TOKEN` with `restate` commands, also set `$RESTATE_ADMIN_URL` or
/// `$RESTATE_INGRESS_URL` (setting `$RESTATE_AUTH_TOKEN` alone selects an ad-hoc variable server
/// rather than the Cloud profile).
///
/// Environment scopes (tokens can only narrow, never widen, the source credential):
///   environment:read     Read-only Admin API, SQL queries (`restate sql` / `/query`), logs, metrics
///   environment:invoke   Invoke services and complete awakeables on Ingress
///   environment:operate  Cancel/kill/pause/resume/purge invocations, modify services/state/subscriptions
///   environment:deploy   Register, update, and delete deployments
///   environment:admin    Full environment administration (update/destroy env, keys, tunnels)
#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_create_token")]
#[command(after_help = after_help!(
    examples: [
        "SAT=$(restate cloud auth create-token --duration 15m)",
        "RESTATE_ADMIN_URL=https://201....env.us.restate.cloud:9070 RESTATE_AUTH_TOKEN=\"$SAT\" restate sql \"SELECT id, status FROM sys_invocation LIMIT 10\"",
        "SAT=$(RESTATE_API_KEY=key_... restate cloud auth create-token --environment-id env_... --scope environment:read)",
        "restate cloud auth create-token --api-key-file ./restate.key --environment-id env_... --format json | jq .",
    ],
    learn_more: "https://docs.restate.dev/cloud",
))]
pub struct CreateToken {
    /// Restate Cloud environment id (`env_...`). Defaults to the active Cloud profile's environment
    #[clap(long, alias = "env-id", value_name = "ENV_ID")]
    environment_id: Option<String>,

    /// Path to a file containing an environment API key (`-` for stdin); overrides `$RESTATE_API_KEY` and login
    #[clap(long, value_name = "PATH", conflicts_with = "from_login")]
    api_key_file: Option<String>,

    /// Force using the active `restate cloud login` session (ignores `$RESTATE_API_KEY`)
    #[clap(long, conflicts_with = "api_key_file")]
    from_login: bool,

    /// Requested scope(s), repeatable or space-separated; defaults to `environment:read` (environment:read, environment:invoke, environment:operate, environment:deploy, environment:admin)
    #[clap(long, value_name = "SCOPE", action = clap::ArgAction::Append)]
    scope: Vec<String>,

    /// Requested token lifetime (e.g. `15m`, `1h`, or `900`)
    #[clap(long, value_name = "DURATION")]
    duration: Option<String>,

    /// Output format (`raw` prints the token only; `json` prints the full exchange response)
    #[clap(long, value_enum)]
    format: Option<TokenFormat>,

    /// Allow printing the token to an interactive terminal (by default requires piping or capturing stdout)
    #[clap(long)]
    print_token: bool,

    /// Override the Restate Cloud STS token exchange URL (HTTPS, or HTTP loopback for local tests)
    #[clap(long, value_name = "URL", hide = true)]
    endpoint: Option<Url>,
}

#[derive(Deserialize)]
struct OAuthError {
    error: Option<String>,
    error_description: Option<String>,
    message: Option<String>,
}

pub async fn run_create_token(State(env): State<CliEnv>, opts: &CreateToken) -> Result<()> {
    let format = resolve_format(opts.format, CliContext::get().json_output())?;
    ensure_safe_output_destination(std::io::stdout().is_terminal(), opts.print_token)?;
    let endpoint = resolve_sts_endpoint(&env.config.cloud, opts.endpoint.as_ref())?;
    let environment = resolve_environment_id(&env, opts.environment_id.as_deref())?;
    let scope = normalize_scopes(&opts.scope)?;
    let duration_seconds = opts
        .duration
        .as_deref()
        .map(parse_duration_seconds)
        .transpose()?;
    let env_api_key = std::env::var("RESTATE_API_KEY").ok();
    let source = resolve_auth_source(
        opts.api_key_file.as_deref(),
        opts.from_login,
        env_api_key.as_deref(),
    );

    let (effective_scope, defaulted_scope) = resolve_effective_scope(scope.as_deref());
    if defaulted_scope {
        c_eprintln!(
            "No `--scope` specified; defaulting to read-only `{DEFAULT_ENVIRONMENT_SCOPE}` (pass `--scope` to request other scopes)"
        );
    }

    let response = match source {
        AuthSource::Login => {
            let workos_token = if opts.from_login {
                env.cloud_access_token().await?
            } else {
                env.cloud_access_token().await.map_err(|err| {
                    anyhow!(
                        "{err}; run `restate cloud login`, or supply an API key with `--api-key-file` / `$RESTATE_API_KEY`"
                    )
                })?
            };
            exchange_login(
                &endpoint,
                &workos_token,
                &environment,
                effective_scope,
                duration_seconds,
            )
            .await?
        }
        AuthSource::ApiKeyFile(path) => {
            let raw_key = read_api_key_file(path)?;
            let api_key = ApiKey::parse(&raw_key)
                .map_err(|err| RestateCliError::bad_input(format!("{err}")))?;
            exchange_api_key(
                &endpoint,
                &api_key,
                &environment,
                effective_scope,
                duration_seconds,
                chrono::Utc::now().timestamp(),
            )
            .await?
        }
        AuthSource::ApiKeyEnv(raw_key) => {
            c_eprintln!(
                "Using API key from `$RESTATE_API_KEY` (pass `--from-login` to use your `restate cloud login` session instead)"
            );
            let api_key = ApiKey::parse(&raw_key)
                .map_err(|err| RestateCliError::bad_input(format!("{err}")))?;
            exchange_api_key(
                &endpoint,
                &api_key,
                &environment,
                effective_scope,
                duration_seconds,
                chrono::Utc::now().timestamp(),
            )
            .await?
        }
    };

    c_println!("{}", render_response(&response, format)?);
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum AuthSource<'a> {
    ApiKeyFile(&'a str),
    ApiKeyEnv(String),
    Login,
}

fn resolve_auth_source<'a>(
    api_key_file: Option<&'a str>,
    from_login: bool,
    env_api_key: Option<&str>,
) -> AuthSource<'a> {
    if let Some(path) = api_key_file {
        return AuthSource::ApiKeyFile(path);
    }
    if from_login {
        return AuthSource::Login;
    }
    if let Some(trimmed) = env_api_key.map(str::trim).filter(|s| !s.is_empty()) {
        return AuthSource::ApiKeyEnv(trimmed.to_owned());
    }
    AuthSource::Login
}

fn resolve_format(explicit: Option<TokenFormat>, global_json: bool) -> Result<TokenFormat> {
    match (explicit, global_json) {
        (Some(TokenFormat::Raw), true) => {
            Err(RestateCliError::bad_input("Cannot combine `--format raw` with `--json`").into())
        }
        (Some(format), _) => Ok(format),
        (None, true) => Ok(TokenFormat::Json),
        (None, false) => Ok(TokenFormat::Raw),
    }
}

fn ensure_safe_output_destination(stdout_is_terminal: bool, print_token: bool) -> Result<()> {
    if stdout_is_terminal && !print_token {
        return Err(RestateCliError::bad_input(
            "Refusing to print a token to an interactive terminal; capture or pipe stdout instead (e.g. `SAT=$(restate cloud auth create-token ...)`), or pass `--print-token` to print it anyway",
        )
        .into());
    }
    Ok(())
}

fn is_loopback_host(host: Option<Host<&str>>) -> bool {
    match host {
        Some(Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

fn resolve_sts_endpoint(
    cloud: &crate::commands::cloud::CloudConfig,
    explicit: Option<&Url>,
) -> Result<String> {
    if let Some(url) = explicit {
        let allowed_scheme =
            url.scheme() == "https" || (url.scheme() == "http" && is_loopback_host(url.host()));
        if !allowed_scheme
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(RestateCliError::bad_input(format!(
                "Invalid STS `--endpoint` URL `{url}`: expected an https URL (or http loopback) without credentials, query, or fragment"
            ))
            .into());
        }
        return Ok(url.as_str().to_owned());
    }

    let api_base = cloud.api_base_url();
    let valid_host = api_base
        .host_str()
        .and_then(|host| host.strip_prefix("api."))
        .filter(|rest| {
            *rest == "restate.cloud" || (rest.ends_with(".restate.cloud") && !rest.starts_with('.'))
        });
    if api_base.scheme() == "https"
        && api_base.port().is_none()
        && api_base.username().is_empty()
        && api_base.password().is_none()
        && let Some(rest) = valid_host
    {
        return Ok(format!("https://sts.{rest}/oauth/token"));
    }

    Err(RestateCliError::bad_input(format!(
        "Cannot infer STS exchange URL from Cloud API URL `{api_base}`; pass `--endpoint <URL>`"
    ))
    .into())
}

fn resolve_environment_id(env: &CliEnv, explicit: Option<&str>) -> Result<String> {
    if let Some(raw) = explicit {
        let trimmed = raw.trim();
        if !trimmed.starts_with("env_")
            || trimmed.len() <= "env_".len()
            || trimmed.chars().any(char::is_whitespace)
        {
            return Err(RestateCliError::bad_input(format!(
                "Invalid `--environment-id` `{trimmed}`: expected an id starting with `env_`"
            ))
            .into());
        }
        return Ok(trimmed.to_owned());
    }

    match (
        &env.config.environment_type,
        &env.config.cloud.environment_info,
    ) {
        (EnvironmentType::Cloud, Some(info)) => Ok(info.environment_id.clone()),
        _ => Err(RestateCliError::bad_input(format!(
            "The current profile \"{}\" is not a Restate Cloud environment and `--environment-id` was not passed",
            env.profile
        ))
        .with_next_step("restate profile use", "switch to a Cloud profile")
        .with_unformatted_next_step("restate cloud login", "import Cloud profiles")
        .into()),
    }
}

fn resolve_effective_scope(scope: Option<&str>) -> (&str, bool) {
    match scope {
        Some(explicit) => (explicit, false),
        None => (DEFAULT_ENVIRONMENT_SCOPE, true),
    }
}

fn normalize_scopes(scopes: &[String]) -> Result<Option<String>> {
    if scopes.is_empty() {
        return Ok(None);
    }
    let tokens: Vec<&str> = scopes.iter().flat_map(|s| s.split_whitespace()).collect();
    if tokens.is_empty() {
        return Err(RestateCliError::bad_input("`--scope` cannot be empty").into());
    }
    Ok(Some(tokens.join(" ")))
}

fn parse_duration_seconds(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(RestateCliError::bad_input("`--duration` cannot be empty").into());
    }
    let seconds = if trimmed.chars().all(|c| c.is_ascii_digit()) {
        trimmed
            .parse::<u64>()
            .map_err(|_| RestateCliError::bad_input(format!("Invalid `--duration` `{trimmed}`")))?
    } else {
        let parsed = humantime::parse_duration(trimmed).map_err(|err| {
            RestateCliError::bad_input(format!("Invalid `--duration` `{trimmed}`: {err}"))
        })?;
        if parsed.subsec_nanos() != 0 {
            return Err(RestateCliError::bad_input(format!(
                "`--duration` `{trimmed}` must be a whole number of seconds"
            ))
            .into());
        }
        parsed.as_secs()
    };
    if seconds == 0 {
        return Err(RestateCliError::bad_input("`--duration` must be at least 1 second").into());
    }
    Ok(seconds)
}

fn read_api_key_file(path: &str) -> Result<String> {
    let raw = if path == "-" {
        let mut input = String::new();
        std::io::stdin()
            .read_to_string(&mut input)
            .context("Failed to read API key from stdin")?;
        input
    } else {
        std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read API key file `{path}`"))?
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(RestateCliError::bad_input("API key input was empty").into());
    }
    Ok(trimmed.to_owned())
}

async fn exchange_api_key(
    endpoint: &str,
    api_key: &ApiKey,
    environment: &str,
    scope: &str,
    duration_seconds: Option<u64>,
    now_seconds: i64,
) -> Result<Value> {
    let proof = build_key_proof(&KeyProofInput {
        key_id: &api_key.key_id,
        secret_bytes: &api_key.secret_bytes,
        htm: "POST",
        htu: endpoint,
        now_seconds,
        jti: None,
    })?;
    let mut form = vec![
        ("grant_type", STS_TOKEN_EXCHANGE_GRANT.to_owned()),
        (
            "subject_token_type",
            STS_API_KEY_PROOF_TOKEN_TYPE.to_owned(),
        ),
        ("subject_token", proof),
        ("resource", environment.to_owned()),
        ("scope", scope.to_owned()),
    ];
    if let Some(duration) = duration_seconds {
        form.push(("requested_duration", duration.to_string()));
    }
    post_exchange(endpoint, &form, "ensure the local clock is accurate").await
}

async fn exchange_login(
    endpoint: &str,
    workos_token: &str,
    environment: &str,
    scope: &str,
    duration_seconds: Option<u64>,
) -> Result<Value> {
    let mut form = vec![
        ("grant_type", STS_TOKEN_EXCHANGE_GRANT.to_owned()),
        (
            "subject_token_type",
            STS_WORKOS_ACCESS_TOKEN_TYPE.to_owned(),
        ),
        ("subject_token", workos_token.to_owned()),
        ("audience", STS_ENVIRONMENT_API_AUDIENCE.to_owned()),
        ("resource", environment.to_owned()),
        ("scope", scope.to_owned()),
    ];
    if let Some(duration) = duration_seconds {
        form.push(("requested_duration", duration.to_string()));
    }
    post_exchange(
        endpoint,
        &form,
        "run `restate cloud login` if your Cloud session expired",
    )
    .await
}

async fn post_exchange(
    endpoint: &str,
    form: &[(&str, String)],
    invalid_grant_hint: &str,
) -> Result<Value> {
    let client = reqwest::Client::builder()
        .user_agent(format!(
            "{}/{} {}-{}",
            env!("CARGO_PKG_NAME"),
            crate::build_info::RESTATE_CLI_VERSION,
            std::env::consts::OS,
            std::env::consts::ARCH,
        ))
        .connect_timeout(CliContext::get().connect_timeout())
        .timeout(HTTP_TIMEOUT)
        .build()
        .context("Failed to build HTTP client for STS exchange")?;
    let response = client
        .post(endpoint)
        .form(form)
        .send()
        .await
        .map_err(|err| {
            RestateCliError::new(
                ErrorKind::Network,
                format!("Failed to reach STS exchange `{endpoint}`: {err}"),
            )
        })?;
    let status = response.status();
    let body = response
        .text()
        .await
        .context("Failed to read STS exchange response")?;
    if !status.is_success() {
        return Err(exchange_error(status.as_u16(), &body, invalid_grant_hint));
    }
    let parsed: Value =
        serde_json::from_str(&body).context("STS exchange returned an unexpected JSON response")?;
    if !parsed
        .get("access_token")
        .and_then(Value::as_str)
        .is_some_and(|token| !token.is_empty())
    {
        return Err(anyhow!(
            "STS exchange response is missing a non-empty `access_token`"
        ));
    }
    Ok(parsed)
}

fn exchange_error(status: u16, body: &str, invalid_grant_hint: &str) -> anyhow::Error {
    let parsed: Option<OAuthError> = serde_json::from_str(body).ok();
    let code = parsed
        .as_ref()
        .and_then(|err| err.error.as_deref().or(err.message.as_deref()))
        .unwrap_or("request_failed");
    let description = parsed
        .as_ref()
        .and_then(|err| err.error_description.as_deref())
        .unwrap_or("the STS exchange returned no error description");
    let kind = match status {
        401 | 403 => ErrorKind::Auth,
        500..=599 => ErrorKind::Server,
        _ if code == "invalid_grant" => ErrorKind::Auth,
        400 => ErrorKind::BadInput,
        _ => ErrorKind::Generic,
    };
    let message = if code == "invalid_grant" {
        format!(
            "STS exchange rejected credentials ({code}, HTTP {status}): {description}; {invalid_grant_hint}"
        )
    } else {
        format!("STS exchange failed ({code}, HTTP {status}): {description}")
    };
    RestateCliError::new(kind, message).into()
}

fn render_response(response: &Value, format: TokenFormat) -> Result<String> {
    match format {
        TokenFormat::Raw => Ok(response["access_token"]
            .as_str()
            .context("STS exchange response missing `access_token`")?
            .to_owned()),
        TokenFormat::Json => Ok(serde_json::to_string_pretty(response)?),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use axum::body::Bytes;
    use axum::http::{Method, StatusCode};
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    use serde_json::{Value, json};

    use restate_cli_util::OsEnv;

    use super::*;
    use crate::app::{CliApp, GlobalOpts};
    use crate::cli_env::{CLI_CONFIG_HOME_ENV, CONFIG_FILENAME};
    use crate::commands::cloud::{CloudConfig, EnvironmentInfo};

    fn cloud_config(api_base_url: Option<&str>) -> CloudConfig {
        CloudConfig {
            environment_info: Some(EnvironmentInfo {
                account_id: "acc_123".to_owned(),
                environment_id: "env_201k2pmerext4jcm79tjhyg0ahe".to_owned(),
                user_id: Some("user_1".to_owned()),
                account_name: None,
                environment_name: None,
            }),
            api_base_url: api_base_url.map(|u| Url::parse(u).unwrap()),
            client_id: None,
            users: Default::default(),
        }
    }

    fn cloud_env_with_user(api_base_url: &str, user_token: &str) -> (tempfile::TempDir, CliEnv) {
        let home = restate_test_util::tempdir().unwrap();
        let toml = format!(
            "[global.cloud.users.user_1]\n\
             email = \"alice@example.com\"\n\
             access_token = \"{user_token}\"\n\n\
             [prof]\n\
             environment_type = \"cloud\"\n\
             cloud = {{ user_id = \"user_1\", account_id = \"acc_123\", environment_id = \"env_201k2pmerext4jcm79tjhyg0ahe\", api_base_url = \"{api_base_url}\" }}\n"
        );
        std::fs::write(home.path().join(CONFIG_FILENAME), toml).unwrap();
        let mut os_env = OsEnv::default();
        os_env.insert(CLI_CONFIG_HOME_ENV, home.path().display().to_string());
        let env = CliEnv::load_from_env(
            &os_env,
            &GlobalOpts {
                profile: Some(figment::Profile::new("prof")),
            },
        )
        .unwrap();
        (home, env)
    }

    fn fake_jwt(exp: i64) -> String {
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(&json!({ "exp": exp, "sub": "user_1" })).unwrap());
        format!("{header}.{payload}.sig")
    }

    type Seen = Arc<Mutex<Vec<(Method, HashMap<String, String>)>>>;

    async fn stub_exchange(status: StatusCode, body: Value) -> (String, Seen) {
        let seen: Seen = Arc::default();
        let router = axum::Router::new().route(
            "/oauth/token",
            axum::routing::post({
                let seen = seen.clone();
                move |method: Method, raw_body: Bytes| async move {
                    let parsed: HashMap<String, String> = url::form_urlencoded::parse(&raw_body)
                        .into_owned()
                        .collect();
                    seen.lock().unwrap().push((method, parsed));
                    (status, body.to_string())
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/oauth/token", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        (url, seen)
    }

    #[test]
    fn endpoint_resolution_duration_and_cli_conflicts_work() {
        assert_eq!(
            resolve_sts_endpoint(&cloud_config(None), None).unwrap(),
            "https://sts.us.restate.cloud/oauth/token"
        );
        assert_eq!(
            resolve_sts_endpoint(&cloud_config(Some("https://api.dev.restate.cloud")), None)
                .unwrap(),
            "https://sts.dev.restate.cloud/oauth/token"
        );
        assert_eq!(
            resolve_sts_endpoint(&cloud_config(Some("https://api.restate.cloud")), None).unwrap(),
            "https://sts.restate.cloud/oauth/token"
        );
        assert_eq!(
            resolve_sts_endpoint(
                &cloud_config(Some("https://api.staging.restate.cloud")),
                None
            )
            .unwrap(),
            "https://sts.staging.restate.cloud/oauth/token"
        );
        assert!(resolve_sts_endpoint(&cloud_config(Some("http://127.0.0.1:8080")), None).is_err());
        assert!(
            resolve_sts_endpoint(&cloud_config(Some("https://api.example.com")), None).is_err()
        );
        assert!(
            resolve_sts_endpoint(&cloud_config(Some("http://api.dev.restate.cloud")), None)
                .is_err()
        );
        assert!(
            resolve_sts_endpoint(
                &cloud_config(Some("https://api.dev.restate.cloud:8443")),
                None
            )
            .is_err()
        );
        assert!(
            resolve_sts_endpoint(&cloud_config(Some("https://api..restate.cloud")), None).is_err()
        );
        assert!(
            resolve_sts_endpoint(
                &cloud_config(None),
                Some(&Url::parse("http://sts.example.com/oauth/token").unwrap()),
            )
            .is_err()
        );
        let override_url = Url::parse("http://127.0.0.1:8080/oauth/token").unwrap();
        assert_eq!(
            resolve_sts_endpoint(
                &cloud_config(Some("http://127.0.0.1:8080")),
                Some(&override_url),
            )
            .unwrap(),
            "http://127.0.0.1:8080/oauth/token"
        );

        assert_eq!(parse_duration_seconds("15m").unwrap(), 900);
        assert_eq!(parse_duration_seconds("1h").unwrap(), 3600);
        assert_eq!(parse_duration_seconds("45").unwrap(), 45);
        assert!(parse_duration_seconds("0s").is_err());
        assert!(parse_duration_seconds("500ms").is_err());
        assert!(parse_duration_seconds("not-a-duration").is_err());

        assert_eq!(normalize_scopes(&[]).unwrap(), None);
        assert!(normalize_scopes(&["".to_owned()]).is_err());
        assert!(normalize_scopes(&["   ".to_owned()]).is_err());
        assert_eq!(
            normalize_scopes(&[
                "environment:read".to_owned(),
                "environment:invoke  deployments:read".to_owned()
            ])
            .unwrap()
            .as_deref(),
            Some("environment:read environment:invoke deployments:read")
        );

        assert!(
            CliApp::try_parse_from([
                "restate",
                "cloud",
                "auth",
                "create-token",
                "--environment-id",
                "env_123",
                "--scope",
                "environment:read",
            ])
            .is_ok()
        );
        assert!(
            CliApp::try_parse_from([
                "restate",
                "cloud",
                "auth",
                "mint",
                "--environment-id",
                "env_123",
                "--scope",
                "environment:read",
            ])
            .is_ok()
        );
        assert!(
            CliApp::try_parse_from([
                "restate",
                "cloud",
                "auth",
                "create-token",
                "--print-token",
                "--scope",
                "environment:read",
            ])
            .is_ok()
        );
        assert!(
            CliApp::try_parse_from([
                "restate",
                "cloud",
                "auth",
                "create-token",
                "--from-login",
                "--api-key-file",
                "key.txt",
            ])
            .is_err()
        );

        let tty_err = ensure_safe_output_destination(true, false)
            .unwrap_err()
            .to_string();
        assert!(tty_err.contains("--print-token"), "{tty_err}");
        assert!(ensure_safe_output_destination(true, true).is_ok());
        assert!(ensure_safe_output_destination(false, false).is_ok());

        assert_eq!(
            resolve_auth_source(Some("key.txt"), false, Some("key_env")),
            AuthSource::ApiKeyFile("key.txt")
        );
        assert_eq!(
            resolve_auth_source(None, true, Some("key_env")),
            AuthSource::Login
        );
        assert_eq!(
            resolve_auth_source(None, false, Some(" key_env ")),
            AuthSource::ApiKeyEnv("key_env".to_owned())
        );
        assert_eq!(
            resolve_auth_source(None, false, Some("   ")),
            AuthSource::Login
        );
        assert_eq!(resolve_auth_source(None, false, None), AuthSource::Login);
        assert_eq!(
            resolve_effective_scope(None),
            (DEFAULT_ENVIRONMENT_SCOPE, true)
        );
        assert_eq!(
            resolve_effective_scope(Some("environment:invoke")),
            ("environment:invoke", false)
        );
    }

    #[tokio::test]
    async fn api_key_exchange_posts_rfc8693_form_with_key_proof() {
        let (endpoint, seen) = stub_exchange(
            StatusCode::OK,
            json!({
                "access_token": "sat_header.payload.sig",
                "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "token_type": "Bearer",
                "expires_in": 900,
                "scope": "environment:read",
                "extra_claim": "kept",
            }),
        )
        .await;

        let raw_key = "key_10vykeyidentifier.8hZCgEh3mtrMxvMqcyVCumtvBQxLFdsUqihJN7eCpu8L";
        let api_key = ApiKey::parse(raw_key).unwrap();
        let response = exchange_api_key(
            &endpoint,
            &api_key,
            "env_201k2pmerext4jcm79tjhyg0ahe",
            "environment:read",
            Some(900),
            1767225600,
        )
        .await
        .unwrap();

        assert_eq!(
            render_response(&response, TokenFormat::Raw).unwrap(),
            "sat_header.payload.sig"
        );
        let json_out: Value =
            serde_json::from_str(&render_response(&response, TokenFormat::Json).unwrap()).unwrap();
        assert_eq!(json_out["expires_in"], 900);
        assert_eq!(json_out["extra_claim"], "kept");

        let recorded = seen.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, Method::POST);
        let form = &recorded[0].1;
        assert_eq!(form.get("grant_type").unwrap(), STS_TOKEN_EXCHANGE_GRANT);
        assert_eq!(
            form.get("subject_token_type").unwrap(),
            STS_API_KEY_PROOF_TOKEN_TYPE
        );
        assert_eq!(
            form.get("resource").unwrap(),
            "env_201k2pmerext4jcm79tjhyg0ahe"
        );
        assert_eq!(form.get("scope").unwrap(), "environment:read");
        assert_eq!(form.get("requested_duration").unwrap(), "900");
        let proof = form.get("subject_token").unwrap();
        assert_ne!(proof, raw_key);

        // Receiver-side cryptographic and claim verification on the posted proof.
        let parts: Vec<&str> = proof.split('.').collect();
        assert_eq!(parts.len(), 3);
        let header: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[0]).unwrap()).unwrap();
        assert_eq!(header["typ"], "restate-key-proof+jwt");
        assert_eq!(header["alg"], "EdDSA");
        assert_eq!(header["kid"], api_key.key_id);
        let claims: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
        assert_eq!(claims["htm"], "POST");
        assert_eq!(claims["htu"], endpoint);
        assert_eq!(claims["iat"], 1767225600);
        let pub_b64 = super::super::key_proof::derive_proof_key_pair(&api_key.secret_bytes)
            .unwrap()
            .public_key_base64url();
        let pub_bytes = URL_SAFE_NO_PAD.decode(pub_b64).unwrap();
        let sig_bytes = URL_SAFE_NO_PAD.decode(parts[2]).unwrap();
        let signing_input = format!("{}.{}", parts[0], parts[1]);
        ring::signature::UnparsedPublicKey::new(&ring::signature::ED25519, &pub_bytes)
            .verify(signing_input.as_bytes(), &sig_bytes)
            .unwrap();
    }

    #[tokio::test]
    async fn from_login_and_oauth_error_paths_work_without_leaking_secrets() {
        let (endpoint, seen) = stub_exchange(
            StatusCode::OK,
            json!({
                "access_token": "sat_login_tok",
                "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "token_type": "Bearer",
                "expires_in": 300,
                "scope": "environment:read",
            }),
        )
        .await;

        let future_exp = chrono::Utc::now().timestamp() + 3_600;
        let workos_tok = fake_jwt(future_exp);
        let (_home, env) = cloud_env_with_user(&endpoint, &workos_tok);
        let token = env.cloud_access_token().await.unwrap();
        let environment = resolve_environment_id(&env, None).unwrap();
        assert_eq!(DEFAULT_ENVIRONMENT_SCOPE, "environment:read");
        let response = exchange_login(
            &endpoint,
            &token,
            &environment,
            DEFAULT_ENVIRONMENT_SCOPE,
            None,
        )
        .await
        .unwrap();
        assert_eq!(response["access_token"], "sat_login_tok");
        {
            let recorded = seen.lock().unwrap();
            assert_eq!(
                recorded[0].1.get("subject_token_type").unwrap(),
                STS_WORKOS_ACCESS_TOKEN_TYPE
            );
            assert_eq!(
                recorded[0].1.get("audience").unwrap(),
                STS_ENVIRONMENT_API_AUDIENCE
            );
            assert_eq!(recorded[0].1.get("subject_token").unwrap(), &workos_tok);
        }

        let (err_endpoint, _) = stub_exchange(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "invalid_grant",
                "error_description": "proof replay detected",
            }),
        )
        .await;
        let raw_key = "key_10vykeyidentifier.8hZCgEh3mtrMxvMqcyVCumtvBQxLFdsUqihJN7eCpu8L";
        let api_key = ApiKey::parse(raw_key).unwrap();
        let err = exchange_api_key(
            &err_endpoint,
            &api_key,
            "env_201k2pmerext4jcm79tjhyg0ahe",
            "environment:read",
            None,
            1767225600,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("invalid_grant"), "{err}");
        assert!(err.contains("proof replay detected"), "{err}");
        assert!(!err.contains(raw_key), "{err}");
        assert!(!err.contains("8hZCgEh3"), "{err}");
    }
}
