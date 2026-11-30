// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, bail};
use cling::prelude::*;
use itertools::Itertools;
use serde::Deserialize;

use restate_cli_util::_comfy_table::{Cell, Color, Table};
use restate_cli_util::ui::console::StyledTable;
use restate_cli_util::{CliContext, c_println, c_success, c_warn};
use restate_core::protobuf::cluster_ctrl_svc::new_cluster_ctrl_client;
use restate_types::nodes_config::Role;
use restate_types::partitions::PartitionFeatureChange;

use crate::commands::sql::{QueryOrigin, query_request};
use crate::connection::ConnectionInfo;
use crate::observe::sql::read_rows;

/// The partition features of each partition's latest snapshot, as each worker node last saw it.
const QUERY: &str = "SELECT partition_id, snapshot_lsn, feature FROM partition_features \
    WHERE source = 'snapshot' AND kind = 'partition'";

/// A partition feature of a partition's latest snapshot (`partition_features` table).
#[derive(Deserialize)]
struct SnapshotFeatureRow {
    partition_id: u32,
    snapshot_lsn: u64,
    feature: String,
}

#[derive(Run, Parser, Collect, Clone, Debug)]
#[cling(run = "check_features")]
#[command(
    after_long_help = "Checks that the latest snapshot of every partition has the given partition \
    features, as the worker nodes running the partition report it. A release that requires a \
    feature restores a partition that lacks it from its latest snapshot with the feature, so \
    every partition needs such a snapshot before upgrading to that release. The release notes \
    name the features to check. Needs a snapshot repository (`worker.snapshots.destination`). \
    Fails if a partition's latest snapshot lacks one of the features, or if no worker node \
    reports a latest snapshot of the partition: because it has none, its latest snapshot was \
    taken by a server older than v1.8.2, or its worker nodes don't answer. Create snapshots with \
    `restatectl snapshots create`."
)]
pub struct CheckFeaturesOpts {
    /// Names of the partition features to check for, e.g. "journal_v1_retired"
    #[arg(required = true, value_name = "FEATURE")]
    features: Vec<String>,
}

async fn check_features(
    connection: &ConnectionInfo,
    opts: &CheckFeaturesOpts,
) -> anyhow::Result<()> {
    let unknown = opts
        .features
        .iter()
        .filter(|name| PartitionFeatureChange::from_enabled_name(name).is_none())
        .join(", ");
    if !unknown.is_empty() {
        c_warn!(
            "This restatectl doesn't know the partition features: {unknown}. Check their names, \
            or use the restatectl of the release that the release notes name them in."
        );
    }

    let partition_table = connection.get_partition_table().await?;

    let response = connection
        .try_each(Some(Role::Admin), |channel| async {
            new_cluster_ctrl_client(channel, &CliContext::get().network)
                .query(query_request(QUERY.to_owned(), QueryOrigin::BuiltIn))
                .await
        })
        .await?
        .into_inner();
    let (rows, node_warnings) = read_rows(response).await.context(
        "Failed to read the partition_features table; it needs servers on v1.8.2 or newer",
    )?;
    for warning in node_warnings {
        c_warn!(
            "Node {} didn't report its partitions: {}",
            warning.node_id,
            warning.message
        );
    }
    let rows = rows
        .into_iter()
        .map(SnapshotFeatureRow::deserialize)
        .collect::<Result<Vec<_>, _>>()?;
    if rows.is_empty() {
        bail!(
            "No worker node reports a latest snapshot that records its partition features. The \
            check needs a snapshot repository (`worker.snapshots.destination`) and a snapshot of \
            each partition taken by v1.8.2 or newer; create them with `restatectl snapshots create`."
        );
    }
    let snapshots = latest_snapshot_features(rows);

    let mut table = Table::new_styled();
    table.set_styled_header(vec!["PARTITION", "LATEST SNAPSHOT LACKS"]);
    let mut failed = 0;
    for partition_id in partition_table.iter_ids().map(|id| u32::from(*id)) {
        let lacking = match snapshots.get(&partition_id) {
            Some(features) => {
                let missing = missing_features(&opts.features, features);
                if missing.is_empty() {
                    continue;
                }
                Cell::new(missing.join(", ")).fg(Color::Red)
            }
            None => Cell::new("unknown: no worker node reports its latest snapshot").fg(Color::Red),
        };
        failed += 1;
        table.add_row(vec![Cell::new(partition_id), lacking]);
    }

    let total = partition_table.len();
    let features = opts.features.join(", ");
    if failed == 0 {
        c_success!("The latest snapshots of all {total} partitions have: {features}");
        return Ok(());
    }
    c_println!("{table}");
    bail!("The latest snapshots of {failed} of {total} partitions lack some of: {features}");
}

/// The partition features of each partition's latest snapshot. Nodes can report different latest
/// snapshots of a partition for a while: the one with the highest LSN is the newest.
fn latest_snapshot_features(rows: Vec<SnapshotFeatureRow>) -> BTreeMap<u32, BTreeSet<String>> {
    let mut latest: BTreeMap<u32, (u64, BTreeSet<String>)> = BTreeMap::new();
    for row in rows {
        let (lsn, features) = latest
            .entry(row.partition_id)
            .or_insert_with(|| (row.snapshot_lsn, BTreeSet::new()));
        if row.snapshot_lsn > *lsn {
            *lsn = row.snapshot_lsn;
            features.clear();
        }
        if row.snapshot_lsn == *lsn {
            features.insert(row.feature);
        }
    }
    latest
        .into_iter()
        .map(|(partition_id, (_, features))| (partition_id, features))
        .collect()
}

/// The `features` that a snapshot with the partition features `has` lacks.
fn missing_features<'a>(features: &'a [String], has: &BTreeSet<String>) -> Vec<&'a str> {
    features
        .iter()
        .filter(|feature| !has.contains(*feature))
        .map(String::as_str)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_newest_snapshot_decides() {
        let row = |partition_id, snapshot_lsn, feature: &str| SnapshotFeatureRow {
            partition_id,
            snapshot_lsn,
            feature: feature.to_owned(),
        };
        // Partition 1: one node still reports the older snapshot, which lacks the feature.
        // Partition 2: only the older snapshot has the feature; the newest doesn't.
        let snapshots = latest_snapshot_features(vec![
            row(1, 10, "journal_v2"),
            row(1, 20, "journal_v2"),
            row(1, 20, "journal_v1_retired"),
            row(2, 10, "journal_v1_retired"),
            row(2, 20, "journal_v2"),
        ]);
        let features = vec!["journal_v1_retired".to_owned(), "journal_v2".to_owned()];
        assert_eq!(
            missing_features(&features, &snapshots[&1]),
            Vec::<&str>::new()
        );
        assert_eq!(
            missing_features(&features, &snapshots[&2]),
            vec!["journal_v1_retired"]
        );
        assert!(!snapshots.contains_key(&3));
    }
}
