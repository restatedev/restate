// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use anyhow::{Context, Result, anyhow};
use cling::prelude::*;
use futures::stream::{self, StreamExt};
use indicatif::ProgressBar;
use serde::Deserialize;
use serde_json::json;
use toml_edit::{DocumentMut, table, value};

use restate_cli_util::{CliContext, c_println, c_warn};

use super::{CloudConfig, DEFAULT_API_BASE_URL};

use crate::{
    build_info,
    cli_env::{CliEnv, set_saved_profile},
    clients::{
        ClientError,
        cloud::{CloudClient, CloudClientInterface, types::GetUserIdentityResponse},
    },
    commands::profile::sections::{CloudEnvironment, SyncReport, sync_cloud_profiles},
    console::choose,
    error::RestateCliError,
    ui::{
        fmt::{Field, Formatter, IfEmpty, IncludeFormatting, Outcome, OutputFormatter},
        with_progress,
    },
};

/// Log in to Restate Cloud and import its environments as profiles
///
/// The browser decides who you log in as. Back here, every account and environment that
/// user can reach becomes a profile named `<email>/<account>/<environment>` (existing ones
/// are refreshed under their current name, none is removed), and one is selected: the
/// current profile when it is that user's, the only one, or the one you pick. Logging in as
/// another user adds their profiles alongside.
#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_login")]
#[command(after_help = after_help!(
    examples: [
        "restate cloud login",
        "restate cloud login --no-select    # import the profiles, keep the current selection",
    ],
    learn_more: "https://docs.restate.dev/cloud",
))]
pub struct Login {
    /// Import the profiles without selecting one
    #[clap(long, alias = "no-env")]
    no_select: bool,
    /// Override the Restate Cloud API base URL for this login
    #[clap(long, hide = true)]
    api_base_url: Option<url::Url>,
}

fn resolve_login_cloud_config(
    current: &CloudConfig,
    api_base_url_override: Option<&url::Url>,
) -> CloudConfig {
    let mut cloud = current.clone();
    if let Some(url) = api_base_url_override {
        let default = url::Url::parse(DEFAULT_API_BASE_URL).expect("default API URL is valid");
        cloud.api_base_url = (url != &default).then(|| url.clone());
        cloud.client_id = None;
    }
    cloud
}

pub async fn run_login(State(env): State<CliEnv>, opts: &Login) -> Result<()> {
    // The device flow needs someone at a browser, so without a terminal (CI, piped
    // output, `--yes`) fail before touching the config or the network.
    if !CliContext::get().can_prompt() {
        return Err(RestateCliError::bad_input(
            "`restate cloud login` isn't supported in non-interactive mode: logging in needs a browser",
        )
        .with_unformatted_next_step("restate cloud login", "log in from a terminal")
        .into());
    }

    let login_cloud = resolve_login_cloud_config(&env.config.cloud, opts.api_base_url.as_ref());
    let mut login_env = env.clone();
    login_env.config.cloud = login_cloud.clone();

    let client_id = login_cloud.resolve_workos_client_id().await?;
    let tokens = workos_auth_flow(&client_id).await?;

    let client = CloudClient::with_token(&login_env, tokens.access_token.clone())?;
    let identity = with_progress("Checking who you are...", async {
        client.get_user_identity().await?.into_body().await
    })
    .await
    .context("Failed to get the user's identity")?;
    let user_label = identity
        .email
        .clone()
        .unwrap_or_else(|| identity.user_id.clone());
    let environments = fetch_environments(&client).await?;

    let mut doc = env.load_config_document()?;
    if doc
        .get("global")
        .and_then(|g| g.get("cloud"))
        .and_then(|c| c.get("api_base_url"))
        .is_some()
    {
        c_warn!(
            "`[global.cloud] api_base_url` overrides every profile (including production). \
             Remove it from `{}` and pass `restate cloud login --api-base-url <url>` instead.",
            env.config_file.display()
        );
    }
    write_user_credentials(&mut doc, &identity, &tokens);
    let report = sync_cloud_profiles(
        &mut doc,
        &login_cloud,
        &identity.user_id,
        &user_label,
        &environments,
    );

    let login_target = match login_cloud.custom_api_base_url() {
        Some(url) => format!(" ({})", url.as_str().trim_end_matches('/')),
        None => String::new(),
    };
    let mut f = Formatter::new();
    f.outcome(
        "login",
        Field::with_display(
            json!({ "user_id": identity.user_id, "email": identity.email }),
            format!("Logged in to Restate Cloud{login_target} as {user_label}"),
        ),
        Outcome::Success,
    );
    report_profiles(&mut f, &report, &environments);

    let selected = if opts.no_select {
        None
    } else {
        select_profile(&env, &mut doc, &report, &environments)?
    };

    {
        let _lock = super::refresh::acquire_config_lock(&env.config_file).await?;
        let mut fresh_doc = env.load_config_document()?;
        write_user_credentials(&mut fresh_doc, &identity, &tokens);
        sync_cloud_profiles(
            &mut fresh_doc,
            &login_cloud,
            &identity.user_id,
            &user_label,
            &environments,
        );
        if let Some(Selection { name, kept: false }) = &selected {
            set_saved_profile(&mut fresh_doc, Some(name));
        }
        env.write_config(&fresh_doc.to_string())
            .context("Failed to write the config file")?;
    }

    match selected {
        Some(Selection { name, kept: true }) => f.outcome(
            "result",
            Field::with_display(
                json!({ "selected": name, "changed": false }),
                format!("Kept \"{name}\" as the current profile"),
            ),
            Outcome::Success,
        ),
        Some(Selection { name, kept: false }) => f.outcome(
            "result",
            Field::with_display(
                json!({ "selected": name, "changed": true }),
                format!("Current profile is now \"{name}\""),
            ),
            Outcome::Success,
        ),
        None if report.kept().next().is_none() => {
            f.outcome(
                "result",
                Field::with_display(
                    "no_environments",
                    format!(
                        "{user_label} can't reach any Restate Cloud environment yet; create one at https://cloud.restate.dev and log in again"
                    ),
                ),
                Outcome::NothingToDo,
            );
        }
        None => {}
    }
    f.next_step(
        "restate whoami",
        "see the server the CLI talks to",
        IncludeFormatting::Yes,
    );
    f.next_step(
        "restate profile use",
        "switch to another profile",
        IncludeFormatting::No,
    );
    f.finish()
}

const MAX_DISCOVERY_CONCURRENCY: usize = 8;

fn is_skippable_discovery_error(err: &ClientError) -> bool {
    matches!(
        err,
        ClientError::Api(api)
            if matches!(
                api.http_status_code,
                reqwest::StatusCode::FORBIDDEN | reqwest::StatusCode::NOT_FOUND
            )
    )
}

/// Every environment of every account the user can reach.
async fn fetch_environments(client: &CloudClient) -> Result<Vec<CloudEnvironment>> {
    let accounts = with_progress("Listing accounts...", async {
        client.list_accounts().await?.into_body().await
    })
    .await
    .context("Failed to list the accounts")?
    .accounts;
    if accounts.is_empty() {
        return Ok(Vec::new());
    }

    let account_outcomes = with_progress("Listing environments...", async {
        stream::iter(accounts)
            .map(|account| async move {
                let result: Result<_, ClientError> = async {
                    client
                        .list_environments(&account.account_id)
                        .await?
                        .into_body()
                        .await
                }
                .await;
                match result {
                    Ok(listed) => Ok(Ok((account, listed.environments))),
                    Err(err) if is_skippable_discovery_error(&err) => Ok(Err(format!(
                        "Skipping account {} ({}): {err}",
                        account.name, account.account_id
                    ))),
                    Err(err) => Err(anyhow::Error::from(err).context(format!(
                        "Failed to list the environments of account {}",
                        account.name
                    ))),
                }
            })
            .buffered(MAX_DISCOVERY_CONCURRENCY)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
    })
    .await?;

    let mut env_targets = Vec::new();
    for outcome in account_outcomes {
        match outcome {
            Ok((account, items)) => {
                for item in items {
                    env_targets.push((account.account_id.clone(), account.name.clone(), item));
                }
            }
            Err(warning) => c_warn!("{warning}"),
        }
    }
    if env_targets.is_empty() {
        return Ok(Vec::new());
    }

    let env_outcomes = with_progress("Describing environments...", async {
        stream::iter(env_targets)
            .map(|(account_id, account_name, item)| async move {
                let result: Result<_, ClientError> = async {
                    client
                        .describe_environment(&account_id, &item.environment_id)
                        .await?
                        .into_body()
                        .await
                }
                .await;
                match result {
                    Ok(environment) => Ok(Ok(CloudEnvironment {
                        account_id,
                        account_name,
                        environment,
                    })),
                    Err(err) if is_skippable_discovery_error(&err) => Ok(Err(format!(
                        "Skipping environment {account_name}/{} ({}): {err}",
                        item.name, item.environment_id
                    ))),
                    Err(err) => Err(anyhow::Error::from(err)
                        .context(format!("Failed to describe environment {}", item.name))),
                }
            })
            .buffered(MAX_DISCOVERY_CONCURRENCY)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
    })
    .await?;

    let mut environments = Vec::with_capacity(env_outcomes.len());
    for outcome in env_outcomes {
        match outcome {
            Ok(env) => environments.push(env),
            Err(warning) => c_warn!("{warning}"),
        }
    }
    Ok(environments)
}

/// Store the user's token under `[global.cloud.users.<id>]`, dropping the single token of
/// older logins: profiles still relying on it were adopted by the sync when they were this
/// user's, and need a login as their user otherwise.
fn write_user_credentials(
    doc: &mut DocumentMut,
    identity: &GetUserIdentityResponse,
    tokens: &WorkOSAuthTokens,
) {
    let cloud = doc["global"].or_insert(table())["cloud"].or_insert(table());
    if let Some(cloud) = cloud.as_table_like_mut() {
        cloud.remove("access_token");
        cloud.remove("refresh_token");
    }
    let user = cloud["users"].or_insert(table())[&identity.user_id].or_insert(table());
    match &identity.email {
        Some(email) => user["email"] = value(email),
        None => {
            if let Some(user) = user.as_table_like_mut() {
                user.remove("email");
            }
        }
    }
    user["access_token"] = value(&tokens.access_token);
    match &tokens.refresh_token {
        Some(refresh_token) => user["refresh_token"] = value(refresh_token),
        None => {
            if let Some(user) = user.as_table_like_mut() {
                user.remove("refresh_token");
            }
        }
    }
}

/// The profiles table: what the sync did to each.
fn report_profiles(f: &mut Formatter, report: &SyncReport, environments: &[CloudEnvironment]) {
    let row = |change: &str, name: &str, e: &CloudEnvironment| {
        [
            Field::new(change),
            Field::new(name),
            Field::new(e.account_name.as_str()),
            Field::new(e.environment.name.as_str()),
            Field::new(e.environment.region.as_str()),
        ]
    };
    // The sync yields one profile per environment, in order.
    let rows: Vec<[Field; 5]> = report
        .profiles
        .iter()
        .zip(environments)
        .map(|((name, change), environment)| row(change.as_str(), name, environment))
        .collect();
    f.table(
        "profiles",
        &["change", "profile", "account", "environment", "region"],
        rows,
        IfEmpty::Say("No environments to import"),
    );
}

struct Selection {
    name: String,
    kept: bool,
}

/// Which of the user's profiles to make current: the one already selected when it is
/// theirs, else the only one, else the one they pick. `None` when they have none.
fn select_profile(
    env: &CliEnv,
    doc: &mut DocumentMut,
    report: &SyncReport,
    environments: &[CloudEnvironment],
) -> Result<Option<Selection>> {
    let names: Vec<&str> = report.kept().collect();
    let saved = env.saved_profile()?;
    if let Some(saved) = saved.as_deref().filter(|saved| names.contains(saved)) {
        return Ok(Some(Selection {
            name: saved.to_owned(),
            kept: true,
        }));
    }
    let name = match names.as_slice() {
        [] => return Ok(None),
        [only] => *only,
        _ => {
            // The user is known: `account/environment` identifies each profile.
            let labels: Vec<String> = environments
                .iter()
                .map(|e| format!("{}/{}", e.account_name, e.environment.name))
                .collect();
            names[choose("Select the environment to use:", &labels)?]
        }
    };
    set_saved_profile(doc, Some(name));
    Ok(Some(Selection {
        name: name.to_owned(),
        kept: false,
    }))
}

struct WorkOSAuthTokens {
    access_token: String,
    refresh_token: Option<String>,
}

async fn workos_auth_flow(client_id: &str) -> Result<WorkOSAuthTokens> {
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
        .build()
        .context("Failed to build HTTP client")?;

    let device_auth_response: DeviceAuthorizationResponse = client
        .post("https://api.workos.com/user_management/authorize/device")
        .form(&[("client_id", client_id)])
        .send()
        .await
        .context("Failed to request device authorization")?
        .error_for_status()
        .context("Bad status code from device authorization endpoint")?
        .json()
        .await
        .context("Failed to decode device authorization response")?;

    c_println!(
        "Please visit {} and enter code: {}",
        device_auth_response.verification_uri,
        device_auth_response.user_code
    );

    if let Err(_err) = open::that(device_auth_response.verification_uri_complete.clone()) {
        c_println!("Failed to open browser automatically. Please open the above URL manually.")
    }

    let progress = ProgressBar::new_spinner();
    progress.set_style(indicatif::ProgressStyle::with_template("{spinner} {msg}").unwrap());
    progress.enable_steady_tick(std::time::Duration::from_millis(120));
    progress.set_message("Waiting for authentication...");

    let mut interval = std::time::Duration::from_secs(device_auth_response.interval);
    let expires_at =
        std::time::Instant::now() + std::time::Duration::from_secs(device_auth_response.expires_in);

    loop {
        if std::time::Instant::now() > expires_at {
            progress.finish_and_clear();
            return Err(anyhow!("Device authorization expired. Please try again."));
        }

        tokio::time::sleep(interval).await;

        let token_result: Result<WorkOSAuthenticateResponse, _> = client
            .post("https://api.workos.com/user_management/authenticate")
            .form(&[
                ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                ("device_code", &device_auth_response.device_code),
                ("client_id", client_id),
            ])
            .send()
            .await
            .context("Failed to poll for authentication")?
            .json()
            .await;

        match token_result {
            Ok(response) if response.access_token.is_some() => {
                progress.finish_and_clear();
                return Ok(WorkOSAuthTokens {
                    access_token: response.access_token.unwrap(),
                    refresh_token: response.refresh_token.filter(|t| !t.is_empty()),
                });
            }
            Ok(response) if response.error.as_deref() == Some("authorization_pending") => {
                continue;
            }
            Ok(response) if response.error.as_deref() == Some("slow_down") => {
                interval += std::time::Duration::from_secs(1);
                continue;
            }
            Ok(response) if response.error.is_some() => {
                progress.finish_and_clear();
                return Err(anyhow!(
                    "Authentication failed: {}",
                    response.error.unwrap_or_else(|| "unknown error".into())
                ));
            }
            Ok(_) => {
                progress.finish_and_clear();
                return Err(anyhow!("Unexpected response from authentication endpoint"));
            }
            Err(err) => {
                progress.finish_and_clear();
                return Err(err.into());
            }
        }
    }
}

#[derive(Deserialize)]
struct DeviceAuthorizationResponse {
    device_code: String,
    user_code: String,
    verification_uri: String,
    verification_uri_complete: String,
    expires_in: u64,
    interval: u64,
}

#[derive(Deserialize)]
struct WorkOSAuthenticateResponse {
    access_token: Option<String>,
    refresh_token: Option<String>,
    error: Option<String>,
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    use std::time::Duration;

    use axum::{Json, Router, extract::Path, http::StatusCode, routing::post};
    use serde_json::{Value, json};
    use tokio::sync::Notify;
    use url::Url;

    use restate_cli_util::OsEnv;

    use super::*;
    use crate::app::GlobalOpts;
    use crate::cli_env::{CLI_CONFIG_HOME_ENV, CONFIG_FILENAME};

    struct ConcurrencyGate {
        expected: usize,
        active: AtomicUsize,
        peak: AtomicUsize,
        opened: AtomicBool,
        notify: Notify,
    }

    impl ConcurrencyGate {
        fn new(expected: usize) -> Self {
            Self {
                expected,
                active: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
                opened: AtomicBool::new(false),
                notify: Notify::new(),
            }
        }

        async fn enter_and_wait(&self) {
            let cur = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(cur, Ordering::SeqCst);
            if cur >= self.expected {
                self.opened.store(true, Ordering::Release);
                self.notify.notify_waiters();
            } else {
                loop {
                    let notified = self.notify.notified();
                    if self.opened.load(Ordering::Acquire) {
                        break;
                    }
                    notified.await;
                }
            }
            self.active.fetch_sub(1, Ordering::SeqCst);
        }
    }

    fn cloud_test_env(api_base_url: &str) -> CliEnv {
        let home = restate_test_util::tempdir().unwrap();
        std::fs::write(
            home.path().join(CONFIG_FILENAME),
            format!(
                "[prof]\nenvironment_type = \"cloud\"\ncloud = {{ api_base_url = \"{api_base_url}\" }}\n"
            ),
        )
        .unwrap();
        let mut os_env = OsEnv::default();
        os_env.insert(CLI_CONFIG_HOME_ENV, home.path().display().to_string());
        CliEnv::load_from_env(
            &os_env,
            &GlobalOpts {
                profile: Some(figment::Profile::new("prof")),
            },
        )
        .unwrap()
    }

    #[tokio::test]
    async fn fetch_environments_runs_concurrently_within_limit_and_preserves_order() {
        let list_gate = Arc::new(ConcurrencyGate::new(4));
        let describe_gate = Arc::new(ConcurrencyGate::new(MAX_DISCOVERY_CONCURRENCY));
        let fail_env = Arc::new(AtomicBool::new(false));

        let router = Router::new()
            .route(
                "/cloud/ListAccounts",
                post(|| async {
                    let accounts: Vec<_> = (0..4)
                        .map(|a| json!({ "accountId": format!("acc_{a}"), "name": format!("Account {a}") }))
                        .collect();
                    (StatusCode::OK, axum::response::Json(json!({ "accounts": accounts })))
                }),
            )
            .route(
                "/cloud/{account_id}/ListEnvironments",
                post({
                    let list_gate = Arc::clone(&list_gate);
                    move |Path(account_id): Path<String>| async move {
                        list_gate.enter_and_wait().await;
                        let a = account_id.trim_start_matches("acc_");
                        let environments: Vec<_> = (0..3)
                            .map(|e| json!({ "environmentId": format!("env_{a}_{e}"), "name": format!("env-{a}-{e}") }))
                            .collect();
                        (StatusCode::OK, axum::response::Json(json!({ "environments": environments })))
                    }
                }),
            )
            .route(
                "/cloud/{account_id}/DescribeEnvironment",
                post({
                    let describe_gate = Arc::clone(&describe_gate);
                    let fail_env = Arc::clone(&fail_env);
                    move |Path(account_id): Path<String>, axum::Json(body): axum::Json<serde_json::Value>| async move {
                        let env_id = body["environmentId"].as_str().unwrap().to_owned();
                        if fail_env.load(Ordering::Relaxed) && env_id == "env_1_1" {
                            return (
                                StatusCode::INTERNAL_SERVER_ERROR,
                                axum::response::Json(json!({ "message": "boom" })),
                            );
                        }
                        describe_gate.enter_and_wait().await;
                        let a = account_id.trim_start_matches("acc_");
                        (
                            StatusCode::OK,
                            axum::response::Json(json!({
                                "environmentId": env_id,
                                "region": "us-east-2",
                                "name": format!("env-{a}-{}", env_id.rsplit('_').next().unwrap()),
                                "ingressBaseUrl": format!("https://{env_id}.ingress.example"),
                                "adminBaseUrl": format!("https://{env_id}.admin.example"),
                                "proxyBaseUrl": format!("https://{env_id}.proxy.example"),
                                "tunnelSrv": "_restate._tcp.example",
                                "signingPublicKey": "pk_test",
                            })),
                        )
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let env = cloud_test_env(&format!("http://{addr}"));
        let client = CloudClient::with_token(&env, "tok".to_owned()).unwrap();

        let envs = tokio::time::timeout(Duration::from_secs(5), fetch_environments(&client))
            .await
            .expect("concurrent discovery should not deadlock")
            .unwrap();

        let expected: Vec<_> = (0..4)
            .flat_map(|a| (0..3).map(move |e| (format!("acc_{a}"), format!("env_{a}_{e}"))))
            .collect();
        let actual: Vec<_> = envs
            .into_iter()
            .map(|e| (e.account_id, e.environment.environment_id))
            .collect();
        assert_eq!(actual, expected);
        assert_eq!(list_gate.peak.load(Ordering::SeqCst), 4);
        assert_eq!(
            describe_gate.peak.load(Ordering::SeqCst),
            MAX_DISCOVERY_CONCURRENCY
        );

        fail_env.store(true, Ordering::Relaxed);
        let err = tokio::time::timeout(Duration::from_secs(5), fetch_environments(&client))
            .await
            .unwrap()
            .err()
            .expect("500 from DescribeEnvironment should propagate");
        assert!(
            err.to_string()
                .contains("Failed to describe environment env-1-1"),
            "{err:#}"
        );

        server.abort();
    }

    #[test]
    fn resolve_login_cloud_config_handles_custom_and_default_overrides() {
        let dev_url = url::Url::parse("https://api.dev.restate.cloud").unwrap();
        let prod_url = url::Url::parse(DEFAULT_API_BASE_URL).unwrap();
        let current = CloudConfig {
            api_base_url: Some(dev_url.clone()),
            client_id: Some("client_dev".to_owned()),
            ..Default::default()
        };

        let unchanged = resolve_login_cloud_config(&current, None);
        assert_eq!(unchanged.api_base_url.as_ref(), Some(&dev_url));
        assert_eq!(unchanged.client_id.as_deref(), Some("client_dev"));

        let custom = url::Url::parse("https://api.staging.restate.cloud").unwrap();
        let overridden = resolve_login_cloud_config(&current, Some(&custom));
        assert_eq!(overridden.api_base_url.as_ref(), Some(&custom));
        assert_eq!(overridden.client_id, None);

        let cleared_to_prod = resolve_login_cloud_config(&current, Some(&prod_url));
        assert_eq!(cleared_to_prod.api_base_url, None);
        assert_eq!(cleared_to_prod.client_id, None);
    }

    async fn spawn_mock_cloud_api(router: Router) -> (Url, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        (Url::parse(&format!("http://{addr}")).unwrap(), handle)
    }

    fn test_cloud_client(base_url: Url) -> CloudClient {
        let home = restate_test_util::tempdir().unwrap();
        let mut os_env = OsEnv::default();
        os_env.insert(CLI_CONFIG_HOME_ENV, home.path().display().to_string());
        let mut env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        env.config.cloud.api_base_url = Some(base_url);
        CloudClient::with_token(&env, "tok_test".to_owned()).unwrap()
    }

    fn describe_env_payload(id: &str, name: &str) -> Value {
        json!({
            "environmentId": id,
            "region": "us-east-2",
            "name": name,
            "ingressBaseUrl": format!("https://{id}.env.restate.cloud:8080"),
            "adminBaseUrl": format!("https://{id}.env.restate.cloud:9070"),
            "proxyBaseUrl": format!("https://proxy.restate.cloud/{id}"),
            "tunnelSrv": "tunnel.restate.cloud",
            "signingPublicKey": "publickeyv1_test",
        })
    }

    #[tokio::test]
    async fn fetch_environments_skips_forbidden_and_not_found_accounts_and_environments() {
        let router = Router::new()
            .route(
                "/cloud/ListAccounts",
                post(|| async {
                    Json(json!({
                        "accounts": [
                            { "accountId": "acc_ok", "name": "ok-account" },
                            { "accountId": "acc_forbidden", "name": "forbidden-account" },
                            { "accountId": "acc_gone", "name": "gone-account" }
                        ]
                    }))
                }),
            )
            .route(
                "/cloud/{account_id}/ListEnvironments",
                post(|Path(account_id): Path<String>| async move {
                    match account_id.as_str() {
                        "acc_ok" => (
                            StatusCode::OK,
                            Json(json!({
                                "environments": [
                                    { "environmentId": "env_good", "name": "good" },
                                    { "environmentId": "env_gone", "name": "gcp4" },
                                    { "environmentId": "env_denied", "name": "secret" }
                                ]
                            })),
                        ),
                        "acc_forbidden" => (
                            StatusCode::FORBIDDEN,
                            Json(json!({ "message": "Forbidden" })),
                        ),
                        _ => (
                            StatusCode::NOT_FOUND,
                            Json(json!({ "message": "Not found" })),
                        ),
                    }
                }),
            )
            .route(
                "/cloud/{account_id}/DescribeEnvironment",
                post(
                    |Path(_account_id): Path<String>, Json(body): Json<Value>| async move {
                        match body["environmentId"].as_str() {
                            Some("env_good") => (
                                StatusCode::OK,
                                Json(describe_env_payload("env_good", "good")),
                            ),
                            Some("env_denied") => (
                                StatusCode::FORBIDDEN,
                                Json(json!({ "message": "Forbidden" })),
                            ),
                            _ => (
                                StatusCode::NOT_FOUND,
                                Json(json!({ "message": "Not found" })),
                            ),
                        }
                    },
                ),
            );

        let (base_url, server) = spawn_mock_cloud_api(router).await;
        let client = test_cloud_client(base_url);

        let envs = fetch_environments(&client).await.unwrap();
        server.abort();

        assert_eq!(envs.len(), 1);
        assert_eq!(envs[0].account_id, "acc_ok");
        assert_eq!(envs[0].environment.environment_id, "env_good");
        assert_eq!(envs[0].environment.name, "good");
    }

    #[tokio::test]
    async fn fetch_environments_propagates_server_and_auth_errors() {
        for status in [StatusCode::INTERNAL_SERVER_ERROR, StatusCode::UNAUTHORIZED] {
            let router = Router::new()
                .route(
                    "/cloud/ListAccounts",
                    post(|| async {
                        Json(json!({
                            "accounts": [{ "accountId": "acc_ok", "name": "ok-account" }]
                        }))
                    }),
                )
                .route(
                    "/cloud/{account_id}/ListEnvironments",
                    post(|| async {
                        Json(json!({
                            "environments": [{ "environmentId": "env_boom", "name": "broken-env" }]
                        }))
                    }),
                )
                .route(
                    "/cloud/{account_id}/DescribeEnvironment",
                    post(move || async move { (status, Json(json!({ "message": "boom" }))) }),
                );

            let (base_url, server) = spawn_mock_cloud_api(router).await;
            let client = test_cloud_client(base_url);

            let err = fetch_environments(&client)
                .await
                .err()
                .expect("expected non-403/404 status to fail")
                .to_string();
            server.abort();
            assert!(err.contains("broken-env"), "status={status}: {err}");
        }
    }
}
