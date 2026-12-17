// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;

use anyhow::Result;
use cling::prelude::*;

use restate_admin_rest_model::version::AdminApiVersion;
use restate_cli_util::ui::stylesheet::Style;
use restate_types::schema::service::ServiceMetadata;

use crate::cli_env::CliEnv;
use crate::clients::{AdminClient, AdminClientInterface, Deployment};
use crate::error::RestateCliError;
use crate::ui::fmt::{
    DryRun, Field, Formatter, IfEmpty, IncludeFormatting, Outcome, OutputFormatter,
};

/// Make a deployment the latest for all the services it serves
///
/// New invocations of those services run on it, while in-flight ones stay on the deployment
/// they started on. Use it to make a deployment registered with --no-latest the latest, or
/// promote an older deployment to roll back.
#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_promote")]
#[command(after_help = after_help!(
    examples: [
        "restate deployments promote greeter-v2 --dry-run",
        "restate deployments promote greeter-v1 --yes   # roll back to an older version id",
        "restate deployments promote dp_14LsPzBd7Uuvbx8wA3wtKoD",
    ],
    learn_more: "https://docs.restate.dev/services/versioning",
))]
pub struct Promote {
    /// Deployment id (`dp_...`) or deployment version id
    deployment: String,

    #[clap(flatten)]
    dry_run: DryRun,
}

/// Columns of the `changes` plan table (one row per service whose latest deployment changes).
const CHANGE_HEADERS: [&str; 3] = ["service", "revision", "current_latest_deployment_id"];

pub async fn run_promote(State(env): State<CliEnv>, opts: &Promote) -> Result<()> {
    let client = AdminClient::new(&env).await?;
    if client.admin_api_version < AdminApiVersion::V6 {
        return Err(RestateCliError::bad_input(
            "Promoting deployments requires a Restate server that supports Admin API v6; upgrade the server first",
        )
        .into());
    }

    // The server's dry run checks that the deployment can be promoted, and returns it.
    let deployment = client
        .promote_deployment(&opts.deployment, true)
        .await?
        .into_body()
        .await?;
    let (deployment_id, deployment, services) =
        Deployment::from_detailed_deployment_response(deployment);
    let latest_services: HashMap<String, ServiceMetadata> = client
        .get_services()
        .await?
        .into_body()
        .await?
        .services
        .into_iter()
        .map(|service| (service.name.clone(), service))
        .collect();

    let mut f = Formatter::new();
    f.detail(
        "deployment",
        [
            (
                "deployment_id",
                Field::styled(deployment_id.to_string(), Style::Info),
            ),
            ("version_id", Field::new(deployment.version_id())),
        ],
    );

    // The services this deployment isn't the latest for yet.
    let rows: Vec<Vec<Field>> = services
        .iter()
        .filter_map(|service| {
            let latest = latest_services.get(&service.name)?;
            (latest.deployment_id != deployment_id).then(|| {
                vec![
                    Field::new(&service.name),
                    Field::new(service.revision),
                    Field::new(latest.deployment_id.to_string()),
                ]
            })
        })
        .collect();
    if rows.is_empty() {
        f.nothing_to_do("The deployment already is the latest for all the services it serves.");
        return f.finish();
    }
    f.table("changes", &CHANGE_HEADERS, &rows, IfEmpty::Nothing);
    f.confirm(
        &opts.dry_run,
        "Are you sure you want to make this deployment the latest for these services?",
    )?;

    client
        .promote_deployment(&opts.deployment, false)
        .await?
        .into_body()
        .await?;

    f.outcome(
        "result",
        Field::with_display(
            "promoted",
            format!("Deployment {deployment_id} is now the latest for all its services"),
        ),
        Outcome::Success,
    );
    f.next_step(
        &format!("restate deployments describe {deployment_id}"),
        "see the promoted deployment's services",
        IncludeFormatting::Yes,
    );
    f.finish()
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Parser)]
    struct PromoteCommand {
        #[clap(flatten)]
        promote: Promote,
    }

    #[test]
    fn promote_accepts_a_version_id() {
        let parsed = PromoteCommand::try_parse_from(["promote", "greeter-v2"]).unwrap();
        assert_eq!(parsed.promote.deployment, "greeter-v2");
    }
}
