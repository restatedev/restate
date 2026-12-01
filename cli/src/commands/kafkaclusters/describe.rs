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

use restate_cli_util::ui::watcher::Watch;

use crate::cli_env::CliEnv;
use crate::clients::{AdminClient, AdminClientInterface};
use crate::ui::datetime::DateTimeExt;
use crate::ui::fmt::{Field, Formatter, IfEmpty, OutputFormatter};

use super::utils::brokers_property;

#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_describe")]
#[clap(visible_alias = "get")]
pub struct Describe {
    /// Kafka cluster name
    name: String,

    #[clap(flatten)]
    watch: Watch,
}

pub async fn run_describe(State(env): State<CliEnv>, opts: &Describe) -> Result<()> {
    opts.watch.run(|| describe(&env, opts)).await
}

async fn describe(env: &CliEnv, opts: &Describe) -> Result<()> {
    let client = AdminClient::new(env).await?;
    let cluster = client
        .get_kafka_cluster(&opts.name, true)
        .await?
        .into_body()
        .await?;

    let mut f = Formatter::new();
    f.detail(
        "cluster",
        [
            ("name", Field::new(cluster.name.clone())),
            (
                "brokers",
                Field::new(brokers_property(&cluster.properties).unwrap_or("-")),
            ),
            ("properties_count", Field::new(cluster.properties.len())),
            ("subscriptions_count", Field::new(cluster.subscriptions.len())),
            (
                "created_at",
                Field::with_display(cluster.created_at.iso(), cluster.created_at.display()),
            ),
        ],
    );

    let property_rows: Vec<Vec<Field>> = cluster
        .properties
        .iter()
        .map(|(k, v)| vec![Field::new(k.clone()), Field::new(v.clone())])
        .collect();
    f.table("properties", &["key", "value"], &property_rows, IfEmpty::Nothing);

    if !cluster.subscriptions.is_empty() {
        let sub_rows = cluster.subscriptions.iter().map(|sub| {
            vec![
                Field::new(sub.id.to_string()),
                Field::new(sub.source.clone()),
                Field::new(sub.sink.clone()),
            ]
        });
        f.table(
            "subscriptions",
            &["subscription_id", "source", "sink"],
            sub_rows,
            IfEmpty::Nothing,
        );
    }

    f.finish()
}
