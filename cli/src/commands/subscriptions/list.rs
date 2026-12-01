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
use crate::ui::fmt::{Field, Formatter, IfEmpty, ListItem, OutputFormatter};

#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_list")]
#[clap(visible_alias = "ls")]
pub struct List {
    /// Filter by exact source URI (e.g. `kafka://my-cluster/orders`)
    #[clap(long)]
    source: Option<String>,

    /// Filter by exact sink URI (e.g. `service://Counter/count`)
    #[clap(long)]
    sink: Option<String>,

    #[clap(flatten)]
    watch: Watch,
}

pub async fn run_list(State(env): State<CliEnv>, opts: &List) -> Result<()> {
    opts.watch.run(|| list(&env, opts)).await
}

async fn list(env: &CliEnv, opts: &List) -> Result<()> {
    let client = AdminClient::new(env).await?;
    let mut subs = client
        .list_subscriptions(opts.sink.as_deref(), opts.source.as_deref())
        .await?
        .into_body()
        .await?
        .subscriptions;

    subs.sort_by_key(|a| a.id.to_string());

    let items: Vec<SubscriptionListItem> = subs
        .into_iter()
        .map(|sub| SubscriptionListItem {
            id: sub.id.to_string(),
            source: sub.source,
            sink: sub.sink,
            options_count: sub.options.len(),
        })
        .collect();

    let mut f = Formatter::new();
    f.list(
        "subscriptions",
        &items,
        IfEmpty::Say("No subscriptions registered."),
    )?;
    f.finish()
}

#[derive(Serialize)]
struct SubscriptionListItem {
    id: String,
    source: String,
    sink: String,
    options_count: usize,
}

impl ListItem for SubscriptionListItem {
    const HEADERS: &'static [&'static str] = &["id", "source", "sink", "options"];

    fn columns(&self) -> Vec<Field> {
        vec![
            Field::new(self.id.as_str()),
            Field::new(self.source.as_str()),
            Field::new(self.sink.as_str()),
            Field::new(self.options_count),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_headers_are_json_keys() {
        crate::ui::fmt::assert_headers_are_json_keys(&SubscriptionListItem {
            id: "sub_1".to_owned(),
            source: "kafka://my-cluster/orders".to_owned(),
            sink: "service://Counter/count".to_owned(),
            options_count: 3,
        });
    }
}
