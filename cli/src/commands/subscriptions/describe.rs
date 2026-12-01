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
use tracing::debug;

use restate_cli_util::ui::watcher::Watch;

use crate::cli_env::CliEnv;
use crate::clients::{AdminClient, AdminClientInterface};
use crate::commands::kafkaclusters::utils as kc_shared;
use crate::commands::subscriptions::kafka_cluster_from_source;
use crate::ui::fmt::{Field, Formatter, IfEmpty, OutputFormatter};

#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_describe")]
#[clap(visible_alias = "get")]
pub struct Describe {
    /// Subscription ID
    id: String,

    #[clap(flatten)]
    watch: Watch,
}

pub async fn run_describe(State(env): State<CliEnv>, opts: &Describe) -> Result<()> {
    opts.watch.run(|| describe(&env, opts)).await
}

async fn describe(env: &CliEnv, opts: &Describe) -> Result<()> {
    let client = AdminClient::new(env).await?;
    let sub = client.get_subscription(&opts.id).await?.into_body().await?;

    let mut brokers = None;
    // Best-effort cluster resolution. Failures are logged at debug only — we
    // never want describe to fail because the cluster lookup tripped.
    if let Some(cluster_name) = kafka_cluster_from_source(&sub.source) {
        match client
            .get_kafka_cluster(&cluster_name, false)
            .await
            .map_err(anyhow::Error::from)
        {
            Ok(envelope) => match envelope.into_body().await {
                Ok(cluster) => {
                    if let Some(b) = kc_shared::brokers_property(&cluster.properties) {
                        brokers = Some(b.to_string());
                    }
                }
                Err(e) => debug!("could not load Kafka cluster {cluster_name}: {e}"),
            },
            Err(e) => debug!("could not request Kafka cluster {cluster_name}: {e}"),
        }
    }

    let mut f = Formatter::new();
    let mut detail_rows = vec![
        ("id", Field::new(sub.id.to_string())),
        ("source", Field::new(sub.source.clone())),
        ("sink", Field::new(sub.sink.clone())),
    ];
    if let Some(brokers) = brokers {
        detail_rows.push(("brokers", Field::new(brokers)));
    }
    f.detail("subscription", detail_rows);

    if !sub.options.is_empty() {
        let option_rows: Vec<Vec<Field>> = sub
            .options
            .iter()
            .map(|(k, v)| vec![Field::new(k.clone()), Field::new(v.clone())])
            .collect();
        f.table("options", &["key", "value"], &option_rows, IfEmpty::Nothing);
    }

    f.finish()
}
