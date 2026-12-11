// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use anyhow::Result;
use cling::prelude::*;
use serde_json::json;

use restate_admin_rest_model::version::AdminApiVersion;
use restate_cli_util::ui::stylesheet::Style;
use restate_types::identifiers::DeploymentId;
use restate_types::schema::deployment::validate_deployment_tag;

use crate::cli_env::CliEnv;
use crate::clients::{AdminClient, AdminClientInterface};
use crate::error::RestateCliError;
use crate::ui::fmt::{DryRun, Field, Formatter, IncludeFormatting, Outcome, OutputFormatter};

/// Tag a deployment, routing the invocations with the tag to it
///
/// The requests to the ingress with the header `x-restate-deployment-tag: <TAG>`, and the calls
/// and sends they make, start their invocations on this deployment, for all its services. The
/// requests without the header keep going where they went, and invocations that already started
/// stay on their deployment. Needs a server with the `experimental-enable-deployment-tags` option.
#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_tag")]
#[command(after_help = after_help!(
    examples: [
        "restate deployments tag dp_14LsPzBd7Uuvbx8wA3wtKoD canary",
    ],
    learn_more: "https://docs.restate.dev/services/versioning",
))]
pub struct Tag {
    /// Deployment id (`dp_...`)
    deployment_id: DeploymentId,
    /// Deployment tag: up to 63 ASCII letters, digits, `.`, `_` and `-`
    tag: String,
    #[clap(flatten)]
    dry_run: DryRun,
}

/// Untag a deployment, no longer routing the invocations with the tag to it
///
/// A deployment that nothing routes new invocations to afterwards is drained: its invocations in
/// flight keep running on it, and it can be removed once they completed.
#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_untag")]
#[command(after_help = after_help!(
    examples: [
        "restate deployments untag dp_14LsPzBd7Uuvbx8wA3wtKoD canary",
    ],
    learn_more: "https://docs.restate.dev/services/versioning",
))]
pub struct Untag {
    /// Deployment id (`dp_...`)
    deployment_id: DeploymentId,
    /// Deployment tag
    tag: String,
    #[clap(flatten)]
    dry_run: DryRun,
}

/// Promote a deployment, routing the invocations without a tag to it
///
/// The requests to the ingress without the `x-restate-deployment-tag` header, and the calls and
/// sends they make, start their invocations on this deployment, for all its services. The tags
/// that route to it keep doing so, so a deployment tried out with a tag takes over without a gap.
/// Use it to roll back to an older deployment too. Needs a server with the
/// `experimental-enable-deployment-tags` option.
#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_promote")]
#[command(after_help = after_help!(
    examples: [
        "restate deployments promote dp_14LsPzBd7Uuvbx8wA3wtKoD",
    ],
    learn_more: "https://docs.restate.dev/services/versioning",
))]
pub struct Promote {
    /// Deployment id (`dp_...`)
    deployment_id: DeploymentId,
    #[clap(flatten)]
    dry_run: DryRun,
}

/// Drain a deployment, routing no new invocations to it
///
/// No new invocations start on the deployment anymore, with or without a tag. Its invocations in
/// flight keep running on it: once they completed, `restate deployments remove` removes it. The
/// services that the invocations without a tag ran on this deployment for have no deployment for
/// them anymore, until another one is promoted or registered.
#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_drain")]
#[command(after_help = after_help!(
    examples: [
        "restate deployments drain dp_14LsPzBd7Uuvbx8wA3wtKoD",
    ],
    learn_more: "https://docs.restate.dev/services/versioning",
))]
pub struct Drain {
    /// Deployment id (`dp_...`)
    deployment_id: DeploymentId,
    #[clap(flatten)]
    dry_run: DryRun,
}

#[derive(Clone, Copy)]
enum Change<'a> {
    Tag(&'a str),
    Untag(&'a str),
    Promote,
    Drain,
}

impl Change<'_> {
    /// The change, as JSON names it.
    fn name(self) -> &'static str {
        match self {
            Self::Tag(_) => "tag",
            Self::Untag(_) => "untag",
            Self::Promote => "promote",
            Self::Drain => "drain",
        }
    }

    fn description(self, deployment_id: DeploymentId) -> String {
        match self {
            Self::Tag(tag) => format!(
                "The deployment tag '{tag}' will route new invocations of the services of \
                 {deployment_id} to it."
            ),
            Self::Untag(tag) => format!(
                "The deployment tag '{tag}' will no longer route new invocations to \
                 {deployment_id}."
            ),
            Self::Promote => format!(
                "New invocations without a deployment tag of the services of {deployment_id} \
                 will start on it."
            ),
            Self::Drain => format!(
                "No new invocations will start on {deployment_id}, with or without a deployment \
                 tag. Its invocations in flight keep running on it."
            ),
        }
    }
}

pub async fn run_tag(State(env): State<CliEnv>, opts: &Tag) -> Result<()> {
    change_routes(
        &env,
        opts.deployment_id,
        Change::Tag(&opts.tag),
        &opts.dry_run,
    )
    .await
}

pub async fn run_untag(State(env): State<CliEnv>, opts: &Untag) -> Result<()> {
    change_routes(
        &env,
        opts.deployment_id,
        Change::Untag(&opts.tag),
        &opts.dry_run,
    )
    .await
}

pub async fn run_promote(State(env): State<CliEnv>, opts: &Promote) -> Result<()> {
    change_routes(&env, opts.deployment_id, Change::Promote, &opts.dry_run).await
}

pub async fn run_drain(State(env): State<CliEnv>, opts: &Drain) -> Result<()> {
    change_routes(&env, opts.deployment_id, Change::Drain, &opts.dry_run).await
}

async fn change_routes(
    env: &CliEnv,
    deployment_id: DeploymentId,
    change: Change<'_>,
    dry_run: &DryRun,
) -> Result<()> {
    if let Change::Tag(tag) | Change::Untag(tag) = change {
        validate_deployment_tag(tag)
            .map_err(|err| RestateCliError::bad_input(format!("Invalid tag: {err}")))?;
    }
    let client = AdminClient::new(env).await?;
    if client.admin_api_version < AdminApiVersion::V6 {
        return Err(RestateCliError::bad_input(
            "Deployment tags, promoting and draining deployments require a Restate server that \
             supports Admin API v6 (Restate v1.8.2 or newer)",
        )
        .into());
    }

    // Fails early on an unknown deployment.
    let id = deployment_id.to_string();
    let deployment = client.get_deployment(&id).await?.into_body().await?;

    let mut f = Formatter::new();
    f.detail(
        "deployment",
        [
            (
                "deployment_id",
                Field::styled(deployment_id.to_string(), Style::Info),
            ),
            (
                "tags",
                Field::with_display(deployment.tags().to_vec(), deployment.tags().join(", ")),
            ),
        ],
    );
    let tag = match change {
        Change::Tag(tag) | Change::Untag(tag) => Some(tag),
        Change::Promote | Change::Drain => None,
    };
    f.value(
        "changes",
        Field::with_display(
            json!([{"deployment_id": deployment_id, "change": change.name(), "tag": tag}]),
            change.description(deployment_id),
        ),
    );
    f.confirm(
        dry_run,
        &format!(
            "Are you sure you want to {} deployment {deployment_id}?",
            change.name()
        ),
    )?;

    let deployment = match change {
        Change::Tag(tag) => client.tag_deployment(&id, tag).await,
        Change::Untag(tag) => client.untag_deployment(&id, tag).await,
        Change::Promote => client.promote_deployment(&id).await,
        Change::Drain => client.drain_deployment(&id).await,
    }?
    .into_body()
    .await?;

    let tags = deployment.tags();
    let routes = if tags.is_empty() {
        "no deployment tags route to it".to_owned()
    } else {
        format!("the deployment tags [{}] route to it", tags.join(", "))
    };
    let draining = if deployment.draining() {
        ", and it is draining"
    } else {
        ""
    };
    f.outcome(
        "result",
        Field::with_display(
            "changed",
            format!("Deployment {deployment_id} changed: {routes}{draining}"),
        ),
        Outcome::Success,
    );
    f.next_step(
        &format!("restate deployments describe {deployment_id} --extra"),
        "see the deployment's tags, status and invocations in flight",
        IncludeFormatting::Yes,
    );
    f.finish()
}
