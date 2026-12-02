// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::path::Path;

use anyhow::Result;
use cling::prelude::*;
use itertools::Itertools;
use serde_json::{Value, json};
use strum::IntoEnumIterator;

use restate_admin_rest_model::version::AdminApiVersion;
use restate_cli_util::_unicode_width::UnicodeWidthStr;
use restate_cli_util::ui::stylesheet::SUCCESS_ICON;
use restate_cli_util::{CliContext, c_eprintln, c_error, c_println, c_success, exit};
use restate_types::art::render_restate_logo;

use crate::build_info;
use crate::cli_env::{CliEnv, EnvironmentType, LOCAL_PROFILE, ProfileSource};
use crate::clients::cloud::{CloudClient, CloudClientInterface, types::GetUserIdentityResponse};
use crate::clients::{AdminClientInterface, MAX_ADMIN_API_VERSION, MIN_ADMIN_API_VERSION};
use crate::commands::cloud::{CloudConfig, Credentials};
use crate::ui::fmt::{Field, Formatter, OutputFormatter};

/// Show the server the CLI talks to, and check that it's reachable
///
/// Prints the admin and ingress URLs in use, whether a bearer token is set (never the token),
/// the selected profile and where it comes from, the CLI config paths, and the CLI build.
/// Then checks the admin API: exits with code 5 (network error) if it can't be reached, 8
/// (server error) if it's unhealthy.
#[derive(Run, Parser, Clone)]
#[cling(run = "run")]
#[command(after_help = after_help!(
    examples: [
        "restate whoami --json",
        "restate -e prod whoami",
    ],
    learn_more: "https://docs.restate.dev/references/cli-config",
))]
pub struct WhoAmI {}

pub async fn run(State(env): State<CliEnv>) -> Result<()> {
    let json_output = CliContext::get().json_output();

    // Human-only preamble: the logo and the project banner never belong in the
    // structured JSON document.
    if !json_output {
        c_println!(
            "{}",
            render_restate_logo(CliContext::get().colors_enabled())
        );
        c_println!("            Restate");
        c_println!("       https://restate.dev/");
        c_println!();
    }

    let mut f = Formatter::new();
    let or_none = |value: Option<String>| match value {
        Some(v) => Field::new(v),
        None => Field::with_display(Value::Null, "(NONE)"),
    };

    // Connection. Only whether a token is set is reported, never the token itself;
    // humans see the row only when it is.
    let mut connection = vec![
        (
            "ingress_base_url",
            or_none(env.ingress_base_url().map(|u| u.to_string()).ok()),
        ),
        (
            "admin_base_url",
            or_none(env.admin_base_url().map(|u| u.to_string()).ok()),
        ),
    ];
    let token_set = env.config.bearer_token.is_some();
    if token_set || json_output {
        connection.push((
            "authentication_token",
            Field::with_display(token_set, "(set)"),
        ));
    }
    f.title("🔗", "Connection");
    f.detail("connection", &connection);

    // The profile and the config paths. Paths are `{path, exists}` in JSON, annotated for humans.
    let path_field = |path: &Path| {
        let exists = path.exists();
        let annotation = if exists { "exists" } else { "does not exist" };
        Field::with_display(
            json!({ "path": path.display().to_string(), "exists": exists }),
            format!("{} ({annotation})", path.display()),
        )
    };
    let (name, source) = (env.profile.to_string(), env.profile_source.to_string());
    let display =
        if env.profile == LOCAL_PROFILE && matches!(env.profile_source, ProfileSource::None) {
            name.clone()
        } else {
            format!("{name} (source: {source})")
        };
    let profile = Field::with_display(json!({ "name": name, "source": source }), display);
    f.title("🏠", "Profile");
    f.detail(
        "profile",
        [
            ("profile", profile),
            ("config_dir", path_field(&env.config_home)),
            ("config_file", path_field(&env.config_file)),
        ],
    );

    // Build information.
    let supported_admin_api = if MIN_ADMIN_API_VERSION == MAX_ADMIN_API_VERSION {
        Field::new(MIN_ADMIN_API_VERSION.as_repr())
    } else {
        let reprs: Vec<u16> = AdminApiVersion::iter()
            .skip_while(|value| *value < MIN_ADMIN_API_VERSION)
            .take_while(|value| *value <= MAX_ADMIN_API_VERSION)
            .map(|value| value.as_repr())
            .collect();
        let display = format!("[{}]", reprs.iter().join(","));
        Field::with_display(Value::from(reprs), display)
    };
    let build = vec![
        ("version", Field::new(build_info::RESTATE_CLI_VERSION)),
        ("target", Field::new(build_info::RESTATE_CLI_TARGET_TRIPLE)),
        ("debug_build", Field::new(build_info::is_debug())),
        ("build_time", Field::new(build_info::RESTATE_CLI_BUILD_TIME)),
        (
            "build_features",
            Field::new(build_info::RESTATE_CLI_BUILD_FEATURES),
        ),
        ("supported_admin_api", supported_admin_api),
        ("git_sha", Field::new(build_info::RESTATE_CLI_COMMIT_SHA)),
        (
            "git_commit_date",
            Field::new(build_info::RESTATE_CLI_COMMIT_DATE),
        ),
        ("git_branch", Field::new(build_info::RESTATE_CLI_BRANCH)),
    ];
    f.title("🔧", "Restate CLI Build Information");
    f.detail("build", &build);

    // Refresh Cloud credentials (via `AdminClient::new`) before displaying Cloud status so
    // `logged_in` reflects the updated expiry.
    let admin_client_result = crate::clients::AdminClient::new(&env).await;

    // Cloud.
    match env.config.environment_type {
        EnvironmentType::Default => {}
        EnvironmentType::Cloud => {
            let info = env.config.cloud.environment_info.as_ref();
            let user_id = info.and_then(|info| info.user_id.as_deref());
            let in_memory_creds = env.cloud_credentials();
            let disk_creds = user_id.and_then(|id| {
                crate::commands::cloud::refresh::read_user_credentials(&env.config_file, id)
                    .ok()
                    .flatten()
            });
            let creds_ref = match (&disk_creds, &in_memory_creds) {
                (Some(creds), _) => Some(creds),
                (None, Ok((_, creds))) => Some(*creds),
                (None, Err(_)) => None,
            };

            let now = chrono::Utc::now();
            let active_access_token = creds_ref
                .filter(|creds| creds.is_valid_at(now))
                .map(Credentials::raw_access_token);
            let (logged_in, logged_in_status) = cloud_login_status(
                creds_ref,
                info.is_some_and(|info| info.user_id.is_none()),
                env.config.bearer_token.is_some(),
                CliContext::get().verbose(),
                now,
            );

            let identity = match active_access_token {
                Some(token) if env.config.bearer_token.is_none() => {
                    fetch_cloud_identity(&env, token).await
                }
                _ => None,
            };

            let local_email = user_id
                .and_then(|id| env.config.cloud.users.get(id))
                .and_then(|u| u.email.as_deref());
            let fields: Vec<(&'static str, Field)> = build_cloud_rows(
                &env.config.cloud,
                local_email,
                identity.as_ref(),
                logged_in,
                &logged_in_status,
            )
            .into_iter()
            .map(|(key, val, display)| {
                let field = match display {
                    Some(display) => Field::with_display(val, display),
                    None => Field::new(val),
                };
                (key, field)
            })
            .collect();
            f.title("☁️", "Cloud");
            f.detail("cloud", fields);
        }
    }

    // Admin service health. A failed probe is reported in the output, then signalled
    // through the exit code so automation gets a liveness signal. Humans get styled
    // status messages (errors on stderr), which the formatter has no block for.
    let mut health = Vec::new();
    let mut health_exit_code = None;
    let (headline, details) = match admin_client_result {
        Ok(client) => {
            let base_url = client.base_url.to_string();
            health.push(("base_url", Field::new(base_url.as_str())));
            match client.health().await {
                Ok(envelope) if envelope.status_code().is_success() => {
                    let server_version = client.restate_server_version.to_string();
                    let headline = format!(
                        "Admin Service '{base_url}' is healthy! (server version {server_version})"
                    );
                    health.push(("server_version", Field::new(server_version)));
                    let mut details = Vec::new();
                    if let Some(address) = client.advertised_ingress_address {
                        details.push(format!("Advertised ingress address: {address}"));
                        health.push(("advertised_ingress_address", Field::new(address)));
                    }
                    (headline, details)
                }
                Ok(envelope) => {
                    health_exit_code = Some(exit::SERVER);
                    let status_code = envelope.status_code().to_string();
                    let url = envelope.url().to_string();
                    let body = envelope.into_text().await.unwrap_or_default();
                    let details = vec![format!("[{status_code}] from '{url}'"), body.clone()];
                    health.extend([
                        ("status_code", Field::new(status_code)),
                        ("url", Field::new(url)),
                        ("error", Field::new(body)),
                    ]);
                    (format!("Admin Service '{base_url}' is unhealthy:"), details)
                }
                Err(e) => {
                    health_exit_code = Some(exit::NETWORK);
                    health.push(("error", Field::new(e.to_string())));
                    (
                        format!("Admin Service '{base_url}' is unhealthy:"),
                        vec![e.to_string()],
                    )
                }
            }
        }
        Err(e) => {
            health_exit_code = Some(exit::NETWORK);
            health.push(("error", Field::new(e.to_string())));
            (
                "Could not connect to Admin Service:".to_owned(),
                vec![e.to_string()],
            )
        }
    };
    health.insert(0, ("healthy", Field::new(health_exit_code.is_none())));

    f.title("🩺", "Admin Service Health");
    if json_output {
        f.detail("admin_health", &health);
    } else if health_exit_code.is_none() {
        c_success!("{headline}");
        // Align with the text after the (color-dependent) success icon.
        let indent = SUCCESS_ICON.to_string().width() + 1;
        for line in details {
            c_println!("{:indent$}{line}", "");
        }
    } else {
        c_error!("{headline}");
        for line in details {
            c_eprintln!("   >> {line}");
        }
    }

    f.finish()?;

    // Output is already written; signal admin-probe failure via the exit code without
    // letting the error reporter print a second (duplicate) message.
    match health_exit_code {
        Some(code) => Err(exit::AlreadyReported { code }.into()),
        None => Ok(()),
    }
}

fn cloud_login_status(
    creds: Option<&Credentials>,
    legacy_missing_user_id: bool,
    has_bearer_token_override: bool,
    verbose: bool,
    now: chrono::DateTime<chrono::Utc>,
) -> (bool, String) {
    match creds {
        Some(credentials) => match credentials.expiry() {
            Ok(expiry) => {
                let delta = expiry.signed_duration_since(now);
                if delta > chrono::TimeDelta::zero() {
                    if credentials.has_refresh_token() {
                        if verbose {
                            let left = restate_cli_util::ui::duration_to_human_rough(
                                delta,
                                chrono_humanize::Tense::Present,
                            );
                            (
                                true,
                                format!("refreshes automatically; access token expires in {left}"),
                            )
                        } else {
                            (true, "refreshes automatically".to_string())
                        }
                    } else {
                        let left = restate_cli_util::ui::duration_to_human_rough(
                            delta,
                            chrono_humanize::Tense::Present,
                        );
                        (true, format!("expires in {left}"))
                    }
                } else if has_bearer_token_override && credentials.has_refresh_token() {
                    (true, "refreshes automatically".to_string())
                } else {
                    (false, "token expired".to_string())
                }
            }
            Err(_) => (false, "invalid token".to_string()),
        },
        None if legacy_missing_user_id => (
            false,
            "written by an older CLI; run `restate cloud login`".to_string(),
        ),
        None => (false, "no token".to_string()),
    }
}

async fn fetch_cloud_identity(env: &CliEnv, access_token: &str) -> Option<GetUserIdentityResponse> {
    let client = match CloudClient::with_token(env, access_token.to_owned()) {
        Ok(client) => client,
        Err(err) => {
            tracing::debug!("Failed to build CloudClient for identity lookup: {err:#}");
            return None;
        }
    };
    let response = match client.get_user_identity().await {
        Ok(resp) => resp,
        Err(err) => {
            tracing::debug!("Failed to fetch Restate Cloud identity: {err:#}");
            return None;
        }
    };
    match response.into_body().await {
        Ok(identity) => Some(identity),
        Err(err) => {
            tracing::debug!("Failed to decode Restate Cloud identity response: {err:#}");
            None
        }
    }
}

fn build_cloud_rows(
    cloud: &CloudConfig,
    local_email: Option<&str>,
    identity: Option<&GetUserIdentityResponse>,
    logged_in: bool,
    logged_in_status: &str,
) -> Vec<(&'static str, Value, Option<String>)> {
    let info = cloud.environment_info.as_ref();
    let user_id = info.and_then(|info| info.user_id.as_deref());

    let resolved_user_id = identity.map(|i| i.user_id.as_str()).or(user_id);
    let resolved_email = identity
        .and_then(|i| i.email.as_deref())
        .filter(|s| !s.is_empty())
        .or(local_email);
    let resolved_name = identity
        .and_then(|i| i.name.as_deref())
        .filter(|s| !s.is_empty());

    let user_row = match resolved_user_id {
        Some(id) => {
            let display = match (resolved_name, resolved_email) {
                (Some(name), Some(email)) if name != email => format!("{name} ({email})"),
                (Some(name), _) => name.to_owned(),
                (None, Some(email)) => email.to_owned(),
                (None, None) => id.to_owned(),
            };
            (
                "user",
                json!({
                    "id": id,
                    "name": resolved_name.or(resolved_email),
                    "email": resolved_email,
                }),
                Some(display),
            )
        }
        None => ("user", Value::Null, Some("(NONE)".to_owned())),
    };

    let mut rows = Vec::new();
    if let Some(api_base_url) = cloud.custom_api_base_url() {
        rows.push(("api_base_url", json!(api_base_url.as_str()), None));
    }
    rows.push(user_row);

    if let Some(org) = identity.and_then(|i| i.organization.as_ref()) {
        rows.push((
            "organization",
            json!({ "id": org.organization_id, "name": org.name }),
            Some(org.name.clone()),
        ));
        if !org.roles.is_empty() {
            rows.push(("roles", json!(org.roles), Some(org.roles.join(", "))));
        }
    }

    let named = |key: &'static str, id: Option<&str>, name: Option<&str>| match id {
        Some(id) => (
            key,
            json!({ "id": id, "name": name }),
            Some(name.unwrap_or(id).to_owned()),
        ),
        None => (key, Value::Null, Some("(NONE)".to_owned())),
    };

    rows.push(named(
        "account",
        info.map(|info| info.account_id.as_str()),
        info.and_then(|info| info.account_name.as_deref()),
    ));
    rows.push(named(
        "environment",
        info.map(|info| info.environment_id.as_str()),
        info.and_then(|info| info.environment_name.as_deref()),
    ));
    rows.push((
        "logged_in",
        json!({ "value": logged_in, "status": logged_in_status }),
        Some(format!("{logged_in} ({logged_in_status})")),
    ));

    rows
}

#[cfg(test)]
mod tests {
    use axum::{Router, http::StatusCode, routing::post};
    use base64::Engine;
    use url::Url;

    use restate_cli_util::OsEnv;

    use super::*;
    use crate::app::GlobalOpts;
    use crate::cli_env::{CLI_CONFIG_HOME_ENV, CONFIG_FILENAME};

    fn test_cloud_env(api_base_url: Url) -> CliEnv {
        let home = restate_test_util::tempdir().unwrap();
        std::fs::write(
            home.path().join(CONFIG_FILENAME),
            format!(
                "[global.cloud.users.usr_10v1IfwmGxbYDA13VfH0Rq4]\nemail = \"pavel@restate.dev\"\naccess_token = \"tok\"\n\n[cloud_prof]\nenvironment_type = \"cloud\"\ncloud = {{ user_id = \"usr_10v1IfwmGxbYDA13VfH0Rq4\", account_id = \"acc_1\", account_name = \"pavel\", environment_id = \"env_1\", environment_name = \"hooks\", api_base_url = \"{api_base_url}\" }}\n"
            ),
        )
        .unwrap();
        let mut os_env = OsEnv::default();
        os_env.insert(CLI_CONFIG_HOME_ENV, home.path().display().to_string());
        CliEnv::load_from_env(
            &os_env,
            &GlobalOpts {
                profile: Some(figment::Profile::new("cloud_prof")),
            },
        )
        .unwrap()
    }

    #[tokio::test]
    async fn fetch_cloud_identity_and_formats_org_personal_and_fallback_rows() {
        // 1. Organization user
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = Router::new().route(
            "/cloud/GetUserIdentity",
            post(|| async {
                (
                    StatusCode::OK,
                    axum::response::Json(json!({
                        "userId": "usr_10v1IfwmGxbYDA13VfH0Rq4",
                        "email": "pavel@restate.dev",
                        "name": "Pavel Tcholakov",
                        "username": "pavel@restate.dev",
                        "organization": {
                            "organizationId": "org_10v5b4UA0uXD8TIZbamIqKw",
                            "name": "Restate (Development)",
                            "roles": ["restate/OrganizationOwner"]
                        }
                    })),
                )
            }),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let api_url = Url::parse(&format!("http://{addr}")).unwrap();
        let env = test_cloud_env(api_url.clone());
        let identity = fetch_cloud_identity(&env, "tok").await.unwrap();
        server.abort();

        let org_rows = build_cloud_rows(
            &env.config.cloud,
            Some("pavel@restate.dev"),
            Some(&identity),
            true,
            "expires in 4 days",
        );
        assert_eq!(org_rows[0], ("api_base_url", json!(api_url.as_str()), None));
        assert_eq!(
            org_rows[1],
            (
                "user",
                json!({
                    "id": "usr_10v1IfwmGxbYDA13VfH0Rq4",
                    "name": "Pavel Tcholakov",
                    "email": "pavel@restate.dev",
                }),
                Some("Pavel Tcholakov (pavel@restate.dev)".to_owned()),
            )
        );
        assert_eq!(
            org_rows[2],
            (
                "organization",
                json!({
                    "id": "org_10v5b4UA0uXD8TIZbamIqKw",
                    "name": "Restate (Development)",
                }),
                Some("Restate (Development)".to_owned()),
            )
        );
        assert_eq!(
            org_rows[3],
            (
                "roles",
                json!(["restate/OrganizationOwner"]),
                Some("restate/OrganizationOwner".to_owned()),
            )
        );
        assert_eq!(org_rows[4].0, "account");
        assert_eq!(org_rows[5].0, "environment");
        assert_eq!(org_rows[6].0, "logged_in");

        // 2. Personal user (no organization)
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = Router::new().route(
            "/cloud/GetUserIdentity",
            post(|| async {
                (
                    StatusCode::OK,
                    axum::response::Json(json!({
                        "userId": "usr_personal",
                        "email": "alice@example.com",
                        "name": null,
                        "organization": null
                    })),
                )
            }),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let personal_api_url = Url::parse(&format!("http://{addr}")).unwrap();
        let personal_env = test_cloud_env(personal_api_url.clone());
        let personal_identity = fetch_cloud_identity(&personal_env, "tok").await.unwrap();
        server.abort();

        let personal_rows = build_cloud_rows(
            &personal_env.config.cloud,
            None,
            Some(&personal_identity),
            true,
            "expires in 4 days",
        );
        assert_eq!(
            personal_rows.iter().map(|(k, _, _)| *k).collect::<Vec<_>>(),
            vec![
                "api_base_url",
                "user",
                "account",
                "environment",
                "logged_in"
            ]
        );
        assert_eq!(
            personal_rows[0],
            ("api_base_url", json!(personal_api_url.as_str()), None)
        );
        assert_eq!(personal_rows[1].2.as_deref(), Some("alice@example.com"));

        // 3. Best-effort fallback when Cloud API returns 500
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = Router::new().route(
            "/cloud/GetUserIdentity",
            post(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let failing_api_url = Url::parse(&format!("http://{addr}")).unwrap();
        let failing_env = test_cloud_env(failing_api_url.clone());
        assert!(fetch_cloud_identity(&failing_env, "tok").await.is_none());
        server.abort();

        let fallback_rows = build_cloud_rows(
            &failing_env.config.cloud,
            Some("pavel@restate.dev"),
            None,
            true,
            "expires in 4 days",
        );
        assert_eq!(
            fallback_rows[0],
            ("api_base_url", json!(failing_api_url.as_str()), None)
        );
        assert_eq!(fallback_rows[1].2.as_deref(), Some("pavel@restate.dev"));
        assert_eq!(
            fallback_rows.iter().map(|(k, _, _)| *k).collect::<Vec<_>>(),
            vec![
                "api_base_url",
                "user",
                "account",
                "environment",
                "logged_in"
            ]
        );

        // 4. Default production API URL (unset or explicitly default) omits api_base_url
        let mut unset_cloud = env.config.cloud.clone();
        unset_cloud.api_base_url = None;
        let unset_rows = build_cloud_rows(
            &unset_cloud,
            Some("pavel@restate.dev"),
            Some(&identity),
            true,
            "expires in 4 days",
        );
        assert_eq!(unset_rows[0].0, "user");

        let mut default_cloud = env.config.cloud.clone();
        default_cloud.api_base_url =
            Some(Url::parse(crate::commands::cloud::DEFAULT_API_BASE_URL).unwrap());
        let default_rows = build_cloud_rows(
            &default_cloud,
            Some("pavel@restate.dev"),
            Some(&identity),
            true,
            "expires in 4 days",
        );
        assert_eq!(default_rows[0].0, "user");
    }

    fn test_jwt(exp: i64) -> String {
        let header = base64::prelude::BASE64_URL_SAFE_NO_PAD.encode(r#"{"alg":"none"}"#);
        let payload = base64::prelude::BASE64_URL_SAFE_NO_PAD.encode(format!(r#"{{"exp":{exp}}}"#));
        format!("{header}.{payload}.sig")
    }

    #[test]
    fn cloud_login_status_distinguishes_refreshable_legacy_and_expired_tokens() {
        let now = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let valid_jwt = test_jwt(now.timestamp() + 240);
        let expired_jwt = test_jwt(now.timestamp() - 60);

        let refreshable = Credentials::new(valid_jwt.clone(), Some("rt_valid".to_owned()));
        assert_eq!(
            cloud_login_status(Some(&refreshable), false, false, false, now),
            (true, "refreshes automatically".to_string())
        );
        let (logged_in, status) = cloud_login_status(Some(&refreshable), false, false, true, now);
        assert!(logged_in);
        assert!(
            status.starts_with("refreshes automatically; access token expires in "),
            "got {status}"
        );

        let legacy = Credentials::new(valid_jwt, None);
        let (logged_in, status) = cloud_login_status(Some(&legacy), false, false, false, now);
        assert!(logged_in);
        assert!(status.starts_with("expires in "), "got {status}");

        let expired_with_refresh = Credentials::new(expired_jwt, Some("rt_valid".to_owned()));
        assert_eq!(
            cloud_login_status(Some(&expired_with_refresh), false, true, false, now),
            (true, "refreshes automatically".to_string())
        );
        assert_eq!(
            cloud_login_status(Some(&expired_with_refresh), false, false, false, now),
            (false, "token expired".to_string())
        );

        let (logged_in, status) = cloud_login_status(None, true, false, false, now);
        assert!(!logged_in);
        assert!(status.contains("restate cloud login"), "got {status}");

        assert_eq!(
            cloud_login_status(None, false, false, false, now),
            (false, "no token".to_string())
        );
    }
}
