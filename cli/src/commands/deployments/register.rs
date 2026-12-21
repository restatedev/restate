// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::str::FromStr;

use anyhow::{Context, Result, bail};
use cling::prelude::*;
use http::{HeaderName, HeaderValue, StatusCode, Uri};
use indicatif::ProgressBar;
use serde_json::Value;

use restate_admin_rest_model::deployments::{
    DetailedDeploymentResponse, GoogleIdTokenAuth, HttpAuth, RegisterDeploymentRequest,
    RegisterDeploymentResponse,
};
use restate_admin_rest_model::version::AdminApiVersion;
use restate_cli_util::CliContext;
use restate_cli_util::ui::console::Styled;
use restate_cli_util::ui::stylesheet::Style;
use restate_cli_util::{c_eprintln, c_error, c_indent_table, c_indentln};
use restate_types::identifiers::{DeploymentId, LambdaARN};
use restate_types::schema::deployment::{
    DEPLOYMENT_ID_PREFIX, MAX_DEPLOYMENT_VERSION_ID_LEN, is_valid_deployment_version_id,
};
use restate_types::schema::service::ServiceMetadata;

use crate::cli_env::CliEnv;
use crate::clients::{AdminClient, AdminClientInterface, Deployment};
use crate::console::c_println;
use crate::error::RestateCliError;
use crate::ui::deployments::render_deployment_url;
use crate::ui::fmt::{
    DryRun, Field, Formatter, IfEmpty, IncludeFormatting, Outcome, OutputFormatter,
};
use crate::ui::service_handlers::{
    create_service_handlers_table, create_service_handlers_table_diff, service_type_label,
    service_type_machine,
};

/// Register a deployment, making its services callable
///
/// Restate contacts the endpoint (discovery) to learn which services and handlers it serves,
/// then registers them as a new deployment: new invocations go to it, while in-flight ones
/// stay on the deployment they started on. Registering an endpoint that is already registered
/// changes nothing, since Restate can't tell whether the code behind it changed: deploy each
/// new version at a new URL (or Lambda version), or during development use --force.
#[derive(Run, Parser, Collect, Clone)]
#[clap(visible_alias = "discover", visible_alias = "add")]
#[cling(run = "run_register")]
#[command(after_help = after_help!(
    examples: [
        "restate deployments register http://localhost:9080 --yes",
        "restate deployments register arn:aws:lambda:eu-central-1:123456789012:function:greeter:3 --dry-run",
        "restate deployments register http://localhost:9080 --force --yes   # overwrite, during development",
        "restate deployments register connect://greeter-v1                  # a service connected to Restate Cloud with connect()",
        "restate deployments register http://greeter-v2:9080 --version-id greeter-v2 --no-latest   # try it before promoting it",
    ],
    learn_more: "https://docs.restate.dev/services/versioning",
))]
pub struct Register {
    /// Accept breaking changes to the services, e.g. a service whose type changed (from service
    /// to virtual object, ...). Without it, registration fails when discovery detects one
    #[clap(long)]
    breaking: bool,

    /// Replace the deployment already registered at this endpoint in place (implies
    /// --breaking): it keeps its id, and its services are updated to the ones discovered now
    /// (services it no longer has are removed). No old deployment is left to drain: its
    /// in-flight invocations continue on the new code, and may fail if the code changed.
    /// Meant for development. Without it, re-registering the same endpoint is a no-op.
    #[clap(long)]
    force: bool,

    /// Version id of the deployment, e.g. `greeter-1.2.3`: unique across deployments, it can
    /// be used instead of the deployment id in other commands, and in the
    /// `x-restate-deployment-version` header to send requests to this deployment
    #[clap(long, value_name = "VERSION_ID", value_parser = parse_version_id)]
    version_id: Option<String>,

    /// Don't make the deployment the latest for its services: new invocations keep going to
    /// the current latest deployment, unless they're sent with the
    /// `x-restate-deployment-version` header. Make it the latest later with
    /// `restate deployments promote`
    #[clap(long)]
    no_latest: bool,

    #[clap(long, help_heading = "AWS Lambda")]
    /// IAM role that the Restate server assumes to invoke this Lambda function
    assume_role_arn: Option<String>,

    /// Enable Google OIDC ID-token authentication for this HTTP deployment.
    /// Restate will mint a Google-signed ID token for each request and
    /// attach it as `X-Serverless-Authorization: Bearer <token>`. Implied by
    /// --gcp-impersonate-service-account and --gcp-audience.
    /// Note: Workload Identity Federation (external_account) and gcloud
    /// user credentials (authorized_user) cannot mint ID tokens directly
    /// and must be paired with --gcp-impersonate-service-account.
    #[clap(long, help_heading = "GCP authentication")]
    gcp_id_token: bool,

    /// Service account email to impersonate when minting the Google ID token,
    /// via the IAM Credentials generateIdToken API. Requires the caller to
    /// hold roles/iam.serviceAccountOpenIdTokenCreator on the target SA.
    /// Implies --gcp-id-token.
    #[clap(long, help_heading = "GCP authentication")]
    gcp_impersonate_service_account: Option<String>,

    /// Explicit OIDC `aud` claim for minted Google ID tokens. Defaults to the
    /// deployment URL origin (scheme://host[:port]). Set this for Cloud Run
    /// services behind a custom domain or load balancer. Implies
    /// --gcp-id-token.
    #[clap(long, help_heading = "GCP authentication")]
    gcp_audience: Option<String>,

    /// Full resource name of a GCP workload identity federation provider, e.g.
    /// `//iam.googleapis.com/projects/N/locations/global/workloadIdentityPools/P/providers/R`.
    /// Use AWS-to-GCP workload identity federation instead of the server's ambient Application
    /// Default Credentials. The server must enable the experimental
    /// `gcp_workload_identity_federation` feature and have
    /// `[worker.invoker.gcp-federation]` configured. Requires
    /// --gcp-impersonate-service-account and implies --gcp-id-token.
    #[clap(
        long,
        requires = "gcp_impersonate_service_account",
        help_heading = "GCP authentication"
    )]
    gcp_workload_identity_provider: Option<String>,

    /// Allow minting Google ID tokens for a deployment URL that is neither
    /// https nor a loopback/private IP address, e.g. a plain-http endpoint
    /// reached through Google Private Service Connect. Tokens are then sent
    /// in cleartext. Implies --gcp-id-token.
    #[clap(long, help_heading = "GCP authentication")]
    gcp_allow_insecure_transport: bool,

    /// Additional header that will be sent to the endpoint during the discovery request.
    ///
    /// Use `--extra-header name=value` format and repeat --extra-header for each additional header.
    #[clap(long="extra-header", value_parser = parse_header, action = clap::ArgAction::Append)]
    extra_headers: Option<Vec<HeaderKeyValue>>,

    /// Metadata registered together with the discovery request.
    ///
    /// Use `--metadata name=value` format and repeat --metadata for each metadata.
    #[clap(long="metadata", value_parser = parse_metadata, action = clap::ArgAction::Append)]
    metadata: Option<Vec<Metadata>>,

    /// Use HTTP/1.1 for discovery instead of HTTP/2. Needed for endpoints that don't speak
    /// HTTP/2, e.g. local dev servers like `wrangler dev`: discovery then fails with `META0014`.
    #[clap(long = "use-http1.1")]
    use_http_11: bool,

    /// Endpoint of the deployment: an HTTP URL, an AWS Lambda function ARN, or
    /// `connect://<name>` for a service connected to a Restate Cloud environment
    ///
    /// The URL must be reachable from the Restate server (`localhost` is the server's host),
    /// and defaults to `http://` without a scheme. The Lambda ARN must include the function
    /// version, e.g. `arn:aws:lambda:eu-central-1:123456789012:function:greeter:3`.
    /// `connect://<name>` is what a service started with the SDK's `connect()` prints: it
    /// needs the current profile to be the Cloud environment the service connected to (see
    /// `restate cloud login`).
    #[clap(value_parser = parse_deployment)]
    deployment: DeploymentEndpoint,

    /// Name of the Restate Cloud tunnel (`restate cloud tunnel --name`) to reach
    /// the endpoint through
    #[clap(long = "tunnel-name", alias = "deployment-name", value_name = "NAME")]
    tunnel_name: Option<String>,

    #[clap(flatten)]
    dry_run: DryRun,
}

#[derive(Clone)]
struct HeaderKeyValue {
    key: HeaderName,
    value: HeaderValue,
}

#[derive(Clone)]
struct Metadata {
    key: String,
    value: String,
}

#[derive(Clone, Debug)]
enum DeploymentEndpoint {
    Uri(Uri),
    Lambda(LambdaARN),
    /// A service connected to the current Restate Cloud environment, by name.
    Connect(String),
}

impl DeploymentEndpoint {
    fn cli_parameter_display(&self) -> String {
        match self {
            DeploymentEndpoint::Uri(uri) => uri.to_string(),
            DeploymentEndpoint::Lambda(arn) => arn.to_string(),
            DeploymentEndpoint::Connect(name) => format!("connect://{name}"),
        }
    }
}

impl Display for DeploymentEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DeploymentEndpoint::Uri(uri) => write!(f, "URL {uri}"),
            DeploymentEndpoint::Lambda(arn) => write!(f, "AWS Lambda ARN {arn}"),
            DeploymentEndpoint::Connect(name) => write!(f, "connected service {name}"),
        }
    }
}

fn parse_header(
    raw: &str,
) -> Result<HeaderKeyValue, Box<dyn std::error::Error + Send + Sync + 'static>> {
    // key=value
    let pos = raw
        .find('=')
        .ok_or_else(|| format!("invalid name=value: no `=` found in `{raw}`"))?;
    let key = &raw[..pos];
    let value = &raw[pos + 1..];

    Ok(HeaderKeyValue {
        key: HeaderName::from_str(key)?,
        value: HeaderValue::from_str(value)?,
    })
}

fn parse_metadata(
    raw: &str,
) -> Result<Metadata, Box<dyn std::error::Error + Send + Sync + 'static>> {
    // key=value
    let pos = raw
        .find('=')
        .ok_or_else(|| format!("invalid name=value: no `=` found in `{raw}`"))?;
    let key = &raw[..pos];
    let value = &raw[pos + 1..];

    Ok(Metadata {
        key: key.to_string(),
        value: value.to_string(),
    })
}

// Needed as a function to allow clap to parse to [`Deployment`]
fn parse_deployment(
    raw: &str,
) -> Result<DeploymentEndpoint, Box<dyn std::error::Error + Send + Sync + 'static>> {
    let deployment = if raw.starts_with("arn:") {
        DeploymentEndpoint::Lambda(LambdaARN::from_str(raw)?)
    } else if let Some(name) = raw.strip_prefix("connect://") {
        let name = name.trim_end_matches('/');
        if name.is_empty()
            || !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        {
            return Err(format!(
                "invalid deployment name in `{raw}`: use letters, digits, `.`, `_` and `-`"
            )
            .into());
        }
        DeploymentEndpoint::Connect(name.to_owned())
    } else {
        let mut uri = Uri::from_str(raw).map_err(|e| format!("invalid URL({e})"))?;
        let mut parts = uri.into_parts();
        if parts.scheme.is_none() {
            parts.scheme = Some(http::uri::Scheme::HTTP);
        }
        if parts.path_and_query.is_none() {
            parts.path_and_query = Some(http::uri::PathAndQuery::from_str("/")?);
        }
        uri = Uri::from_parts(parts)?;
        DeploymentEndpoint::Uri(uri)
    };
    Ok(deployment)
}

/// Google ID-token auth is HTTP-only; Lambda deployments authenticate via `--assume-role-arn`
/// instead. Rejected before any discovery or registration request is made.
///
/// `--gcp-workload-identity-provider` also requires `--gcp-impersonate-service-account`, but Clap
/// enforces that at parse time.
fn validate_gcp_auth_flags(id_token_auth_requested: bool, is_lambda_target: bool) -> Result<()> {
    if id_token_auth_requested && is_lambda_target {
        bail!(
            "--gcp-id-token, --gcp-impersonate-service-account, --gcp-audience, \
             --gcp-workload-identity-provider, and --gcp-allow-insecure-transport are HTTP-only \
             flags. Lambda deployments use --assume-role-arn instead."
        );
    }
    Ok(())
}

fn validate_gcp_federation_support(
    provider_requested: bool,
    admin_api_version: AdminApiVersion,
    feature_enabled: bool,
) -> Result<()> {
    if provider_requested && admin_api_version < AdminApiVersion::V5 {
        bail!(
            "--gcp-workload-identity-provider requires a Restate server that supports Admin API v5; upgrade the server before registering this deployment"
        );
    }
    if provider_requested && !feature_enabled {
        bail!(
            "--gcp-workload-identity-provider requires the server's experimental-enable-gcp-workload-identity-federation option"
        );
    }
    Ok(())
}

fn parse_version_id(version_id: &str) -> Result<String, String> {
    if is_valid_deployment_version_id(version_id) {
        Ok(version_id.to_owned())
    } else {
        Err(format!(
            "must be 1 to {MAX_DEPLOYMENT_VERSION_ID_LEN} letters, digits, '.', '_' or '-', with at \
             least one letter or digit, and must not start with '{DEPLOYMENT_ID_PREFIX}'"
        ))
    }
}

fn validate_deployment_versions_support(
    version_id_requested: bool,
    no_latest: bool,
    admin_api_version: AdminApiVersion,
) -> Result<()> {
    if (version_id_requested || no_latest) && admin_api_version < AdminApiVersion::V6 {
        return Err(RestateCliError::bad_input(
            "--version-id and --no-latest require a Restate server that supports Admin API v6; upgrade the server before using them",
        )
        .into());
    }
    Ok(())
}

// NOTE: Without parsing the proto descriptor, we can't detect the details of the
// schema changes. We can only mention additions or removals of services or functions
// and that's probably good enough for now!
pub async fn run_register(State(env): State<CliEnv>, discover_opts: &Register) -> Result<()> {
    let headers = discover_opts.extra_headers.as_ref().map(|headers| {
        HashMap::from_iter(headers.iter().map(|kv| (kv.key.clone(), kv.value.clone())))
    });
    let mut metadata: HashMap<_, _> = discover_opts
        .metadata
        .clone()
        .unwrap_or_default()
        .into_iter()
        .map(|m| (m.key, m.value))
        .collect();

    // Preparing the discovery request
    let client = AdminClient::new(&env).await?;

    validate_gcp_federation_support(
        discover_opts.gcp_workload_identity_provider.is_some(),
        client.admin_api_version,
        client.is_experimental_feature_enabled("gcp_workload_identity_federation"),
    )?;

    validate_deployment_versions_support(
        discover_opts.version_id.is_some(),
        discover_opts.no_latest,
        client.admin_api_version,
    )?;

    if client.admin_api_version < AdminApiVersion::V3 {
        bail!(
            "Registering deployments with this CLI requires Restate server >= 1.6 (admin API \
             v3); the server at {} is older. Upgrade the server, or use an older `restate` CLI",
            client.base_url
        );
    }
    infer_deployment_metadata_from_environment(&mut metadata);

    let id_token_auth = discover_opts.gcp_id_token
        || discover_opts.gcp_impersonate_service_account.is_some()
        || discover_opts.gcp_audience.is_some()
        || discover_opts.gcp_workload_identity_provider.is_some()
        || discover_opts.gcp_allow_insecure_transport;
    validate_gcp_auth_flags(
        id_token_auth,
        matches!(discover_opts.deployment, DeploymentEndpoint::Lambda(_)),
    )?;

    let id_token_auth = id_token_auth.then(|| {
        HttpAuth::GoogleIdToken(GoogleIdTokenAuth {
            impersonate_service_account: discover_opts
                .gcp_impersonate_service_account
                .clone()
                .map(Into::into),
            audience: discover_opts.gcp_audience.clone().map(Into::into),
            workload_identity_provider: discover_opts
                .gcp_workload_identity_provider
                .clone()
                .map(Into::into),
            allow_insecure_transport: discover_opts.gcp_allow_insecure_transport,
        })
    });

    let deployment = match &discover_opts.deployment {
        DeploymentEndpoint::Uri(uri) if discover_opts.tunnel_name.is_some() => {
            let tunnel_name = discover_opts.tunnel_name.as_ref().unwrap();
            let (environment_id, proxy_base_url) = cloud_environment(&env).await?;
            DeploymentEndpoint::Uri(tunnel_uri(
                &proxy_base_url,
                &environment_id,
                tunnel_name,
                uri,
            )?)
        }
        DeploymentEndpoint::Connect(name) => {
            if discover_opts.tunnel_name.is_some() {
                return Err(RestateCliError::bad_input(
                    "--tunnel-name is for an HTTP endpoint behind `restate cloud tunnel`; `connect://<name>` names a connected service by itself",
                )
                .into());
            }
            let (environment_id, proxy_base_url) = cloud_environment(&env).await?;
            DeploymentEndpoint::Uri(connect_uri(&proxy_base_url, &environment_id, name)?)
        }
        DeploymentEndpoint::Uri(uri) if uri.scheme_str() == Some("tunnel") => {
            return Err(RestateCliError::bad_input(
                "tunnel:// URLs are no longer supported; instead use the destination URL and --tunnel-name",
            )
            .into());
        }
        _ if discover_opts.tunnel_name.is_some() => {
            return Err(RestateCliError::bad_input(
                "--tunnel-name is only valid for HTTP endpoints",
            )
            .into());
        }
        other => other.clone(),
    };

    let mk_request_body = |breaking, force, dry_run| match &deployment {
        DeploymentEndpoint::Uri(uri) => RegisterDeploymentRequest::Http {
            uri: uri.clone(),
            additional_headers: headers.clone().map(Into::into),
            metadata: metadata.clone(),
            use_http_11: discover_opts.use_http_11,
            breaking,
            force: Some(force),
            dry_run,
            auth: id_token_auth.clone(),
            version_id: discover_opts.version_id.clone(),
            latest: discover_opts.no_latest.then_some(false),
        },
        DeploymentEndpoint::Lambda(arn) => RegisterDeploymentRequest::Lambda {
            arn: arn.to_string(),
            assume_role_arn: discover_opts.assume_role_arn.clone(),
            additional_headers: headers.clone().map(Into::into),
            metadata: metadata.clone(),
            breaking,
            force: Some(force),
            dry_run,
            version_id: discover_opts.version_id.clone(),
            latest: discover_opts.no_latest.then_some(false),
        },
        DeploymentEndpoint::Connect(_) => unreachable!("resolved to a URL above"),
    };

    register(discover_opts, client, mk_request_body).await
}

/// The current Cloud environment's id and proxy base URL, for connected services and
/// tunneled endpoints.
async fn cloud_environment(env: &CliEnv) -> Result<(String, url::Url)> {
    use crate::clients::cloud::{CloudClient, CloudClientInterface};

    let (crate::cli_env::EnvironmentType::Cloud, Some(environment_info)) = (
        &env.config.environment_type,
        &env.config.cloud.environment_info,
    ) else {
        return Err(RestateCliError::bad_input(format!(
            "The current profile \"{}\" is not a Restate Cloud environment, which `connect://` and --tunnel-name endpoints need",
            env.profile
        ))
        .with_unformatted_next_step("restate cloud login", "select the Cloud environment")
        .into());
    };

    let proxy_base_url = CloudClient::new(env)
        .await?
        .describe_environment(
            &environment_info.account_id,
            &environment_info.environment_id,
        )
        .await?
        .into_body()
        .await?
        .proxy_base_url;
    let proxy_base_url = url::Url::from_str(&proxy_base_url)
        .context("invalid proxy_base_url in describe environment response")?;
    Ok((environment_info.environment_id.clone(), proxy_base_url))
}

/// `<proxy base URL>:9080/<environment id without env_>/<name>/http/in-process/9080/`:
/// the URL of a service connected to the environment with the SDK's `connect()`. The port
/// is always 9080, whatever `proxy_base_url` says.
fn connect_uri(proxy_base_url: &url::Url, environment_id: &str, name: &str) -> Result<Uri> {
    let (scheme, host) = proxy_scheme_and_host(proxy_base_url)?;
    Ok(Uri::builder()
        .scheme(scheme)
        .authority(format!("{host}:9080"))
        .path_and_query(format!(
            "/{}/{name}/http/in-process/9080/",
            bare_environment_id(environment_id)?
        ))
        .build()?)
}

/// The URL of `destination` behind the `restate cloud tunnel` named `tunnel_name`.
fn tunnel_uri(
    proxy_base_url: &url::Url,
    environment_id: &str,
    tunnel_name: &str,
    destination: &Uri,
) -> Result<Uri> {
    let (scheme, host) = proxy_scheme_and_host(proxy_base_url)?;
    // proxy base url doesn't currently have a port but may in future
    let proxy_port = proxy_base_url.port().unwrap_or(9080);

    let destination_scheme = destination
        .scheme_str()
        .context("tunneled URLs must have a scheme")?;
    let destination_host = destination
        .host()
        .context("tunneled URLs must have a host")?;
    let destination_port = match destination.port_u16() {
        Some(port) => port,
        None => match destination_scheme {
            "http" => 80,
            "https" => 443,
            _ => bail!("tunneled URLs must have scheme http or https"),
        },
    };
    let destination_path = destination.path();

    Ok(Uri::builder()
        .scheme(scheme)
        .authority(format!("{host}:{proxy_port}"))
        .path_and_query(format!(
            "/{}/{tunnel_name}/{destination_scheme}/{destination_host}/{destination_port}{destination_path}",
            bare_environment_id(environment_id)?
        ))
        .build()?)
}

fn proxy_scheme_and_host(proxy_base_url: &url::Url) -> Result<(&str, &str)> {
    let host = proxy_base_url
        .host_str()
        .context("proxy_base_url must have a host")?;
    Ok((proxy_base_url.scheme(), host))
}

fn bare_environment_id(environment_id: &str) -> Result<&str> {
    environment_id
        .strip_prefix("env_")
        .with_context(|| format!("Unexpected environment ID format: {environment_id}"))
}

async fn register(
    discover_opts: &Register,
    client: AdminClient,
    mk_request_body: impl Fn(bool, bool, bool) -> RegisterDeploymentRequest,
) -> Result<()> {
    let progress = ProgressBar::new_spinner();
    progress
        .set_style(indicatif::ProgressStyle::with_template("{spinner} [{elapsed}] {msg}").unwrap());
    progress.enable_steady_tick(std::time::Duration::from_millis(120));

    progress.set_message(format!(
        "Asking restate server at {} for a dry-run discovery of {}",
        client.base_url, discover_opts.deployment
    ));

    // This fails if the endpoint exists and --force is not set.
    let dry_run_result = client
        // We use force in the dry-run to make sure we get the result of the discovery
        // even if there is it's an existing endpoint
        .discover_deployment(mk_request_body(
            discover_opts.breaking,
            discover_opts.force, /* dry_run = */
            true,
        ))
        .await?;

    if dry_run_result.status_code() == StatusCode::CONFLICT {
        progress.finish_and_clear();
        let api_error = dry_run_result.into_api_error().await?;
        if api_error.body.restate_code.as_deref() == Some(VERSION_ID_CONFLICT_CODE) {
            return Err(RestateCliError::from(api_error)
                .with_context(vec!["Deployment version id conflict".to_owned()])
                .into());
        }
        return Err(RestateCliError::from(api_error)
            .with_context(vec!["Breaking changes detected".to_owned()])
            .with_next_step(
                format!(
                    "restate deployments register {} --breaking",
                    discover_opts.deployment.cli_parameter_display()
                ),
                "register it, breaking changes included",
            )
            .into());
    }
    if dry_run_result.status_code() == StatusCode::OK && !discover_opts.force {
        progress.finish_and_clear();
        // Admin API V3 returns OK if the deployment already exists and force = false.
        let dry_run_result = dry_run_result.into_body().await?;
        let mut f = Formatter::new();
        f.detail(
            "deployment",
            [(
                "deployment_id",
                Field::styled(dry_run_result.id.to_string(), Style::Info),
            )],
        );
        f.nothing_to_do(ALREADY_REGISTERED_NOTE);
        f.next_step(
            &format!("restate deployments describe {}", dry_run_result.id),
            "see the existing deployment",
            IncludeFormatting::Yes,
        );
        // Not read-only, but overwriting in place is the usual loop during development.
        f.next_step(
            &format!(
                "restate deployments register {} --force",
                discover_opts.deployment.cli_parameter_display()
            ),
            "overwrite this deployment during development",
            IncludeFormatting::Yes,
        );
        return f.finish();
    }
    // At this point, if the deployment exists, StatusCode == OK and force = true
    let deployment_exists = dry_run_result.status_code() == StatusCode::OK;

    let dry_run_response = dry_run_result
        .into_body()
        .await
        .with_context(|| discovery_failed(&discover_opts.deployment))?;

    progress.finish_and_clear();

    let existing_deployment = if deployment_exists {
        Some(
            client
                .get_deployment(&dry_run_response.id.to_string())
                .await?
                .into_body()
                .await
                .with_context(|| format!("Failed to get deployment {}", dry_run_response.id))?,
        )
    } else {
        None
    };

    let kept_latest = if discover_opts.no_latest {
        services_keeping_latest(
            &client,
            &dry_run_response,
            existing_deployment.as_ref().map(|existing| existing.id()),
        )
        .await?
    } else {
        Vec::new()
    };

    let mut f = Formatter::new();
    if let Some(ref existing_deployment) = existing_deployment {
        f.warning(&format!(
            "This deployment is already known to the server under the ID \"{}\". \
            Confirming this operation will overwrite services defined by the existing \
            deployment. In-flight invocations to this deployment might move to an unrecoverable \
            failure state afterwards!\
            \n\nThis is a DANGEROUS operation!\n\
            In production, we recommend creating a new deployment with a unique endpoint while \
            keeping the old one active until the old deployment is drained.",
            existing_deployment.id()
        ));
    }
    print_registration_changes(
        &mut f,
        &client,
        dry_run_response,
        existing_deployment,
        &kept_latest,
    )
    .await?;
    f.confirm(
        &discover_opts.dry_run,
        "Are you sure you want to apply those changes?",
    )?;

    let progress = ProgressBar::new_spinner();
    progress
        .set_style(indicatif::ProgressStyle::with_template("{spinner} [{elapsed}] {msg}").unwrap());
    progress.enable_steady_tick(std::time::Duration::from_millis(120));

    progress.set_message(format!(
        "Asking restate server {} to confirm this deployment (at {})",
        client.base_url, discover_opts.deployment
    ));

    let registration_result = client
        .discover_deployment(mk_request_body(
            discover_opts.breaking,
            discover_opts.force,
            /* dry_run = */ false,
        ))
        .await?
        .into_body()
        .await?;

    progress.finish_and_clear();
    print_registration_result(f, registration_result, &kept_latest)
}

/// With `--no-latest`, the services of the deployment that keep their current latest deployment:
/// those another deployment is the latest for. The deployment becomes the latest for the others,
/// as only it serves them. `overwritten` is the deployment that `--force` overwrites, if any.
async fn services_keeping_latest(
    client: &AdminClient,
    dry_run_response: &RegisterDeploymentResponse,
    overwritten: Option<DeploymentId>,
) -> Result<Vec<String>> {
    let services = client
        .get_services()
        .await?
        .into_body()
        .await
        .context("Failed to get the latest deployment of the services")?
        .services;
    let mut kept_latest: Vec<String> = services
        .into_iter()
        .filter(|latest| {
            Some(latest.deployment_id) != overwritten
                && dry_run_response
                    .services
                    .iter()
                    .any(|service| service.name == latest.name)
        })
        .map(|latest| latest.name)
        .collect();
    kept_latest.sort_unstable();
    Ok(kept_latest)
}

/// Print the outcome of a successful registration, pointing at read-only follow-ups.
fn print_registration_result(
    mut f: Formatter,
    result: RegisterDeploymentResponse,
    kept_latest: &[String],
) -> Result<()> {
    f.detail(
        "deployment",
        [
            (
                "deployment_id",
                Field::styled(result.id.to_string(), Style::Info),
            ),
            (
                "version_id",
                result
                    .version_id
                    .clone()
                    .map_or(Field::new(Value::Null), |version_id| {
                        Field::styled(version_id, Style::Info)
                    }),
            ),
            ("latest", latest_field(kept_latest)),
        ],
    );
    let rows: Vec<Vec<Field>> = result
        .services
        .into_iter()
        .map(|svc| vec![Field::new(svc.name), Field::new(svc.revision)])
        .collect();
    f.table(
        "services",
        &["service", "revision"],
        &rows,
        IfEmpty::Nothing,
    );
    f.outcome(
        "result",
        Field::with_display(
            "registered",
            format!("Deployment {} registered successfully", result.id),
        ),
        Outcome::Success,
    );
    f.next_step(
        &format!("restate deployments describe {}", result.id),
        "see the registered deployment's details",
        IncludeFormatting::Yes,
    );
    if !kept_latest.is_empty() {
        f.next_step(
            &format!(
                "restate deployments promote {}",
                result
                    .version_id
                    .as_deref()
                    .unwrap_or(&result.id.to_string())
            ),
            "make it the latest deployment of its services",
            IncludeFormatting::Yes,
        );
    }
    f.next_step(
        "restate services list",
        "see all registered services",
        IncludeFormatting::Yes,
    );
    f.finish()
}

/// Whether the deployment is, or becomes, the latest deployment of all its services. Human output
/// only mentions it when it doesn't, as that's the exception.
fn latest_field(kept_latest: &[String]) -> Field {
    if kept_latest.is_empty() {
        Field::json_only(true)
    } else {
        Field::with_display(
            false,
            format!(
                "not for {}: new invocations keep going to the current latest deployment",
                kept_latest.join(", ")
            ),
        )
    }
}

/// Code of the errors about deployment version ids that conflict with other deployments.
const VERSION_ID_CONFLICT_CODE: &str = "META0019";

/// Columns of the `changes` plan table (one row per affected service).
const CHANGE_HEADERS: [&str; 6] = [
    "service",
    "change",
    "revision",
    "service_type",
    "handlers",
    "latest",
];

/// Why re-registering an already registered endpoint changes nothing.
const ALREADY_REGISTERED_NOTE: &str = "This endpoint is already registered and registration is \
    idempotent, so nothing was changed.";

/// Context for a failed discovery: the most common cause is an endpoint the server
/// can't reach.
fn discovery_failed(deployment: &DeploymentEndpoint) -> String {
    format!(
        "Discovery of {deployment} failed. Make sure the service is running and reachable \
         from the Restate server: addresses like `localhost` are resolved on the server's \
         host, not on this machine"
    )
}

/// Show the services a registration will add, update, or remove. Human output renders
/// detailed per-handler diffs; JSON gets the `deployment` and `changes` plan sections.
async fn print_registration_changes(
    f: &mut Formatter,
    client: &AdminClient,
    dry_run_result: RegisterDeploymentResponse,
    existing_deployment: Option<DetailedDeploymentResponse>,
    kept_latest: &[String],
) -> Result<()> {
    let discovered_service_names = dry_run_result
        .services
        .iter()
        .map(|service| service.name.clone())
        .collect::<HashSet<_>>();

    let mut deployment_rows = Vec::with_capacity(3);
    // A new deployment's id is only assigned on apply (the dry-run one is throwaway), so the
    // plan names a deployment only when it overwrites one.
    if let Some(existing) = &existing_deployment {
        deployment_rows.push((
            "overwrites_deployment_id",
            Field::json_only(existing.id().to_string()),
        ));
    }
    deployment_rows.push((
        "version_id",
        dry_run_result
            .version_id
            .clone()
            .map_or(Field::new(Value::Null), |version_id| {
                Field::styled(version_id, Style::Info)
            }),
    ));
    deployment_rows.push(("latest", latest_field(kept_latest)));
    // Human output has nothing to show for a plain registration.
    if CliContext::get().json_output()
        || dry_run_result.version_id.is_some()
        || !kept_latest.is_empty()
    {
        f.detail("deployment", &deployment_rows);
    }

    if CliContext::get().json_output() {
        let mut rows: Vec<Vec<Field>> = dry_run_result
            .services
            .iter()
            .map(|svc| {
                let change = if svc.revision == 1 { "add" } else { "update" };
                let mut handlers: Vec<&str> =
                    svc.handlers.values().map(|h| h.name.as_str()).collect();
                handlers.sort_unstable();
                vec![
                    Field::new(svc.name.clone()),
                    Field::new(change),
                    Field::new(svc.revision),
                    Field::new(service_type_machine(&svc.ty)),
                    Field::new(handlers),
                    Field::new(!kept_latest.contains(&svc.name)),
                ]
            })
            .collect();
        if let Some(existing) = existing_deployment {
            let (_, _, services) = Deployment::from_detailed_deployment_response(existing);
            rows.extend(
                services
                    .into_iter()
                    .filter(|svc| !discovered_service_names.contains(&svc.name))
                    .map(|svc| {
                        vec![
                            Field::new(svc.name),
                            Field::new("remove"),
                            Field::new(Value::Null),
                            Field::new(Value::Null),
                            Field::new(Value::Null),
                            Field::new(Value::Null),
                        ]
                    }),
            );
        }
        f.table("changes", &CHANGE_HEADERS, &rows, IfEmpty::Nothing);
        return Ok(());
    }

    // Services found in this discovery
    let (added, updated): (Vec<_>, Vec<_>) = dry_run_result
        .services
        .iter()
        .partition(|svc| svc.revision == 1);

    // The following services will be added:
    if !added.is_empty() {
        c_println!();
        c_println!(
            "❯ SERVICES THAT WILL BE {}:",
            Styled(Style::Success, "ADDED")
        );
        for service in added {
            c_indentln!(1, "- {}", Styled(Style::Success, &service.name),);
            c_indentln!(2, "Type: {}", service_type_label(&service.ty));

            c_indent_table!(2, create_service_handlers_table(service.handlers.values()));
            c_println!();
        }
        c_println!();
    }

    // The following services will be updated:
    if !updated.is_empty() {
        c_println!();
        // used to resolving old deployments.
        let mut deployment_cache: HashMap<String, Deployment> = HashMap::new();
        // A single spinner spans all requests.
        let progress = ProgressBar::new_spinner();
        progress.set_style(
            indicatif::ProgressStyle::with_template("{spinner} [{elapsed}] {msg}").unwrap(),
        );
        progress.enable_steady_tick(std::time::Duration::from_millis(120));

        let mut existing_services: HashMap<String, ServiceMetadata> = HashMap::new();
        for service in &updated {
            // Get the current service information by querying the server.
            progress.set_message(format!(
                "Fetching information about service '{}'",
                service.name,
            ));
            match client.get_service(&service.name).await?.into_body().await {
                Ok(service_metadata) => {
                    existing_services.insert(service.name.clone(), service_metadata);
                }
                Err(e) => {
                    // Let the spinner pause to print the error.
                    progress.suspend(|| {
                        c_eprintln!(
                        "Warning: Couldn't fetch information about service {} from Restate server. \
                         We will not be able to show the detailed changes for this service.",
                        service.name,
                    );
                        c_error!("{}", RestateCliError::from(e).message());
                    });
                }
            };
        }
        progress.finish_and_clear();

        c_println!(
            "❯ SERVICES THAT WILL BE {}:",
            Styled(Style::Warn, "UPDATED")
        );
        for svc in updated {
            c_indentln!(1, "- {}", Styled(Style::Info, &svc.name),);
            c_indentln!(2, "Type: {}", service_type_label(&svc.ty));

            if let Some(existing_svc) = existing_services.get(&svc.name) {
                c_indentln!(
                    2,
                    "Revision: {} -> {}",
                    &existing_svc.revision,
                    Styled(Style::Success, &svc.revision),
                );
                if existing_svc.deployment_id != dry_run_result.id {
                    let maybe_old_deployment = resolve_deployment(
                        client,
                        &mut deployment_cache,
                        &existing_svc.deployment_id.to_string(),
                    )
                    .await;
                    let old_deployment_message = maybe_old_deployment
                        .map(|old_endpoint| render_deployment_url(&old_endpoint));
                    c_indentln!(
                        2,
                        "Old Deployment: {} (at {})",
                        old_deployment_message.as_deref().unwrap_or("<UNKNOWN>"),
                        &existing_svc.deployment_id,
                    );
                }

                let tt = create_service_handlers_table_diff(
                    existing_svc.handlers.values(),
                    svc.handlers.values(),
                );
                c_indent_table!(2, tt);
            } else {
                c_indentln!(
                    2,
                    "{}",
                    create_service_handlers_table(svc.handlers.values())
                );
            }
            c_println!();
        }
        c_println!();
    }

    // The following services will be removed/forgotten:
    if let Some(existing_deployment) = existing_deployment {
        let (_, _, services) = Deployment::from_detailed_deployment_response(existing_deployment);

        // The following services will be removed/forgotten:
        let services_removed = services
            .iter()
            .filter(|service| !discovered_service_names.contains(&service.name))
            .collect::<Vec<_>>();
        if !services_removed.is_empty() {
            c_println!();
            c_println!(
                "❯ SERVICES THAT WILL BE {}:",
                Styled(Style::Danger, "REMOVED")
            );
            for svc in services_removed {
                c_indentln!(2, "- {}", Styled(Style::Danger, &svc.name));
            }
            c_println!();
        }
    }
    Ok(())
}

async fn resolve_deployment(
    client: &AdminClient,
    cache: &mut HashMap<String, Deployment>,
    deployment_id: &str,
) -> Option<Deployment> {
    if cache.contains_key(deployment_id) {
        return cache.get(deployment_id).cloned();
    }

    let progress = ProgressBar::new_spinner();
    progress
        .set_style(indicatif::ProgressStyle::with_template("{spinner} [{elapsed}] {msg}").unwrap());
    progress.enable_steady_tick(std::time::Duration::from_millis(120));

    progress.set_message(format!(
        "Fetching information about existing deployments at {deployment_id}",
    ));

    let deployment = client
        .get_deployment(deployment_id)
        .await
        .ok()?
        .into_body()
        .await
        .ok()
        .map(|endpoint| {
            let (_, deployment, _) = Deployment::from_detailed_deployment_response(endpoint);
            cache.insert(deployment_id.to_string(), deployment.clone());
            Some(deployment)
        })?;
    progress.finish_and_clear();

    deployment
}

fn infer_deployment_metadata_from_environment(metadata: &mut HashMap<String, String>) {
    use restate_types::deployment::metadata::*;

    macro_rules! add_envs {
        ($($env_name:literal => $metadata:expr),* $(,)?) => {
            $({
                if let Ok(env_value) = std::env::var($env_name) && !env_value.is_empty() {
                    // Write it only if missing.
                    // This lets users overwrite these values if they want to.
                    metadata.entry($metadata.key().to_string()).or_insert(env_value);
                }
            })*
        };
    }

    add_envs!(
        "GITHUB_REPOSITORY" => GITHUB_REPOSITORY,
        "GITHUB_RUN_ID" => GITHUB_ACTIONS_RUN_ID,
        "GITHUB_SHA" => GIT_COMMIT,
    );
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use restate_admin_rest_model::version::AdminApiVersion;

    use super::*;

    const PROVIDER: &str =
        "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/r";

    #[derive(Parser)]
    struct RegisterCommand {
        #[clap(flatten)]
        register: Register,
    }

    #[test]
    fn connect_endpoints_build_the_cloud_proxy_url() {
        // Shared contract: `<proxyBaseUrl>:9080/<environment id without env_>/<name>/http/in-process/9080/`.
        let proxy = url::Url::parse("https://tunnel.eu.restate.cloud").unwrap();
        let env_id = "env_201k0yd4rz8yftmd4awh1bajg4v";
        assert_eq!(
            connect_uri(&proxy, env_id, "greeter-v1")
                .unwrap()
                .to_string(),
            "https://tunnel.eu.restate.cloud:9080/201k0yd4rz8yftmd4awh1bajg4v/greeter-v1/http/in-process/9080/"
        );
        // The port-forward form keeps the destination.
        let destination: Uri = "http://localhost:9080/".parse().unwrap();
        assert_eq!(
            tunnel_uri(&proxy, env_id, "greeter", &destination)
                .unwrap()
                .to_string(),
            "https://tunnel.eu.restate.cloud:9080/201k0yd4rz8yftmd4awh1bajg4v/greeter/http/localhost/9080/"
        );
        assert!(connect_uri(&proxy, "201k", "greeter").is_err());
    }

    #[test]
    fn connect_endpoints_parse_by_name() {
        let parsed =
            RegisterCommand::try_parse_from(["register", "connect://greeter-v1/"]).unwrap();
        assert!(
            matches!(&parsed.register.deployment, DeploymentEndpoint::Connect(name) if name == "greeter-v1")
        );
        assert_eq!(
            parsed.register.deployment.cli_parameter_display(),
            "connect://greeter-v1"
        );
        assert!(RegisterCommand::try_parse_from(["register", "connect://bad name"]).is_err());
        assert!(RegisterCommand::try_parse_from(["register", "connect://"]).is_err());
        // `tunnel://` stays a URL, rejected with guidance at run time as before.
        let parsed = RegisterCommand::try_parse_from(["register", "tunnel://greeter"]).unwrap();
        assert!(
            matches!(&parsed.register.deployment, DeploymentEndpoint::Uri(uri) if uri.scheme_str() == Some("tunnel"))
        );
    }

    #[test]
    fn google_id_token_auth_is_http_only() {
        validate_gcp_auth_flags(true, true).expect_err("Google ID-token auth flags are HTTP-only");
        validate_gcp_auth_flags(true, false).expect("Google ID-token auth is valid over HTTP");
        validate_gcp_auth_flags(false, true).expect("no auth flags is valid for Lambda");
    }

    #[test]
    fn provider_requires_impersonation_at_parse_time() {
        let without_impersonation = RegisterCommand::try_parse_from([
            "register",
            "https://svc.example.com",
            "--gcp-workload-identity-provider",
            PROVIDER,
        ]);
        assert!(
            without_impersonation.is_err(),
            "a provider without --gcp-impersonate-service-account must be rejected"
        );

        let with_impersonation = RegisterCommand::try_parse_from([
            "register",
            "https://svc.example.com",
            "--gcp-workload-identity-provider",
            PROVIDER,
            "--gcp-impersonate-service-account",
            "sa@proj.iam.gserviceaccount.com",
        ]);
        assert!(
            with_impersonation.is_ok(),
            "a provider with impersonation must parse"
        );
    }

    #[test]
    fn provider_requires_admin_api_v5() {
        validate_gcp_federation_support(true, AdminApiVersion::V4, true)
            .expect_err("an older server must be rejected before registration");
        validate_gcp_federation_support(true, AdminApiVersion::Unknown, true)
            .expect_err("an unverified server must be rejected before registration");
        validate_gcp_federation_support(true, AdminApiVersion::V5, true)
            .expect("Admin API v5 supports the provider field");
        validate_gcp_federation_support(false, AdminApiVersion::V4, false)
            .expect("existing registration options remain compatible with v4");
    }

    #[test]
    fn version_id_and_no_latest_parse() {
        let parsed = RegisterCommand::try_parse_from([
            "register",
            "http://greeter-v2:9080",
            "--version-id",
            "greeter-v2",
            "--no-latest",
        ])
        .unwrap();
        assert_eq!(
            (
                parsed.register.version_id.as_deref(),
                parsed.register.no_latest
            ),
            (Some("greeter-v2"), true)
        );
    }

    #[test]
    fn version_id_with_deployment_id_prefix_is_rejected() {
        let parsed = RegisterCommand::try_parse_from([
            "register",
            "http://greeter-v2:9080",
            "--version-id",
            "dp_greeter",
        ]);
        assert!(parsed.is_err());
    }

    #[test]
    fn deployment_versions_require_admin_api_v6() {
        validate_deployment_versions_support(false, true, AdminApiVersion::V5)
            .expect_err("an older server would make the deployment the latest");
    }

    #[test]
    fn provider_requires_the_experimental_server_feature() {
        validate_gcp_federation_support(true, AdminApiVersion::V5, false)
            .expect_err("a server without the experimental feature must be rejected");
        validate_gcp_federation_support(true, AdminApiVersion::V5, true)
            .expect("an enabled server supports federation registration");
        validate_gcp_federation_support(false, AdminApiVersion::V5, false)
            .expect("non-federated registration does not require the feature");
    }
}
