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
use serde::Serialize;

use restate_cli_util::ui::watcher::Watch;

use crate::cli_env::CliEnv;
use crate::clients::{AdminClient, AdminClientInterface};
use crate::ui::datetime::DateTimeExt;
use crate::ui::fmt::{Field, Formatter, IfEmpty, ListItem, OutputFormatter};

use super::utils::brokers_property;

#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_list")]
#[clap(visible_alias = "ls")]
pub struct List {
    #[clap(flatten)]
    watch: Watch,
}

pub async fn run_list(State(env): State<CliEnv>, opts: &List) -> Result<()> {
    opts.watch.run(|| list(&env)).await
}

async fn list(env: &CliEnv) -> Result<()> {
    let client = AdminClient::new(env).await?;
    let mut clusters = client
        .list_kafka_clusters()
        .await?
        .into_body()
        .await?
        .clusters;

    clusters.sort_by(|a, b| a.name.as_str().cmp(b.name.as_str()));

    let items: Vec<ClusterListItem> = clusters
        .into_iter()
        .map(|cluster| ClusterListItem {
            name: cluster.name,
            brokers: brokers_property(&cluster.properties)
                .map(|s| s.to_string())
                .unwrap_or_else(|| "-".to_string()),
            properties_count: cluster.properties.len(),
            created_at: cluster.created_at.iso(),
            #[cfg(not(test))]
            created_at_display: cluster.created_at.display(),
        })
        .collect();

    let mut f = Formatter::new();
    f.list(
        "kafka_clusters",
        &items,
        IfEmpty::Say("No Kafka clusters registered."),
    )?;
    f.finish()
}

#[derive(Serialize)]
struct ClusterListItem {
    name: String,
    brokers: String,
    properties_count: usize,
    created_at: String,
    #[serde(skip)]
    #[cfg(not(test))]
    created_at_display: String,
}

impl ListItem for ClusterListItem {
    const HEADERS: &'static [&'static str] = &["name", "brokers", "properties", "created_at"];

    fn columns(&self) -> Vec<Field> {
        vec![
            Field::new(self.name.as_str()),
            Field::new(self.brokers.as_str()),
            Field::new(self.properties_count),
            #[cfg(not(test))]
            Field::with_display(self.created_at.clone(), self.created_at_display.clone()),
            #[cfg(test)]
            Field::new(self.created_at.as_str()),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_headers_are_json_keys() {
        crate::ui::fmt::assert_headers_are_json_keys(&ClusterListItem {
            name: "my-cluster".to_owned(),
            brokers: "localhost:9092".to_owned(),
            properties_count: 2,
            created_at: "2025-01-01T00:00:00Z".to_owned(),
        });
    }
}
