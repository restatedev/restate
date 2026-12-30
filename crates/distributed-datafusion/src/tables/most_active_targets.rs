// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use datafusion::catalog::TableProvider;

use restate_storage_query_api::LogicalSchema;
use restate_storage_query_api::tables::most_active_targets::{
    MostActiveTargets, MostActiveTargetsBatchBuilder,
};
use restate_worker_api::{MostActiveTargetEntry, PartitionCaptureRequirements};

use crate::context::SelectPartitions;
use crate::live_scanners::LivePartitionScanner;
use crate::source_registry::SourceRegistry;
use crate::statistics::{RowEstimate, TableStatisticsBuilder};
use crate::table_providers::{PartitionedTableProvider, ScanPartition};

crate::tables::table_adapter!(pub(crate) SysMostActiveTargetsTable, MostActiveTargets);

impl crate::sharding::PartitionSource for SysMostActiveTargetsTable {
    // The leader keeps the top partition keys of the last window sorted by partition key.
    const ORDERS: &'static [restate_storage_query_api::ordering::NativeOrder] =
        &[&[restate_storage_query_api::ordering::OrderTerm::Column(
            "partition_key",
        )]];
}

impl SysMostActiveTargetsTable {
    pub(crate) fn create_provider(
        partitions: impl SelectPartitions,
        sources: &SourceRegistry,
    ) -> Arc<dyn TableProvider> {
        Arc::new(
            PartitionedTableProvider::declared::<Self>(partitions, sources).with_statistics(
                TableStatisticsBuilder::<MostActiveTargets>::new()
                    .with_num_rows_estimate(RowEstimate::Small)
                    .build(),
            ),
        )
    }

    pub(crate) fn create_local_scanner() -> impl ScanPartition {
        LivePartitionScanner::<MostActiveTargets, _>::new(
            PartitionCaptureRequirements {
                most_active_targets: true,
                ..Default::default()
            },
            MostActiveTargets::candidate_shard_keys,
            |captured| captured.most_active_targets.as_ref(),
            |entry: &MostActiveTargetEntry| entry.partition_key,
            append_row,
        )
    }
}

fn append_row(builder: &mut MostActiveTargetsBatchBuilder, entry: &MostActiveTargetEntry) {
    let mut row = builder.row();
    row.partition_key(entry.partition_key);
    row.partition_id(u32::from(entry.partition_id));
    if let Some(scope) = &entry.scope {
        row.scope(scope);
    }
    row.service_name(&entry.service_name);
    if let Some(service_key) = &entry.service_key {
        row.service_key(service_key);
    }
    row.num_actions(entry.num_actions);
    row.partition_action_share(entry.partition_action_share());
    if let Some(share) = entry.scope_action_share() {
        row.scope_action_share(share);
    }
    row.window_start(entry.window_start.as_u64() as i64);
    row.window_end(entry.window_end.as_u64() as i64);
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::SchemaRef;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::common::DFSchema;
    use datafusion::prelude::{Expr, SessionContext, col, lit};
    use futures::TryStreamExt;

    use restate_storage_query_api::tables::most_active_partition_keys::MostActivePartitionKeys;
    use restate_types::Scope;
    use restate_types::identifiers::PartitionId;
    use restate_types::invocation::InvocationTarget;
    use restate_types::time::MillisSinceEpoch;
    use restate_util_string::ReString;
    use restate_worker_api::{CapturedPartitionRead, CapturedPartitionState};

    use crate::access::PrimaryRead;
    use crate::table_providers::{PartitionReadContext, ReadMetrics};
    use crate::tables::most_active_partition_keys::SysMostActivePartitionKeysTable;

    use super::*;

    #[restate_core::test]
    async fn captured_most_active_targets_route_and_materialize_by_partition_key() {
        let scope = Scope::try_non_interned("tenant").unwrap();
        // The leader sorts the rows by partition key, then by descending actions.
        let entries: Vec<_> = [
            (
                7,
                InvocationTarget::scoped_service("Greeter", "greet", scope.clone()),
                400,
            ),
            (
                7,
                InvocationTarget::scoped_service("Mailer", "send", scope),
                200,
            ),
            (42, InvocationTarget::mock_virtual_object(), 600),
        ]
        .into_iter()
        .map(
            |(partition_key, target, num_actions)| MostActiveTargetEntry {
                partition_id: PartitionId::MIN,
                partition_key,
                partition_key_actions: 600,
                partition_actions: 1_000,
                scope: target.scope().map(|scope| ReString::new(scope.as_str())),
                service_name: ReString::new(target.service_name()),
                service_key: target.key().map(ReString::new),
                num_actions,
                scope_actions: target.scope().map(|_| 600),
                window_start: MillisSinceEpoch::new(1_000),
                window_end: MillisSinceEpoch::new(61_000),
            },
        )
        .collect();
        let context = PartitionReadContext::from_capture(CapturedPartitionRead {
            partition: PartitionId::MIN,
            storage: None,
            live: CapturedPartitionState {
                most_active_targets: Some(entries.into()),
                ..Default::default()
            },
            timing: restate_worker_api::CaptureTiming::admitted_at(tokio::time::Instant::now()),
        });
        let session = SessionContext::new();
        let read = async |scanner: Arc<dyn ScanPartition>,
                          schema: SchemaRef,
                          expr: Option<Expr>,
                          limit| {
            let df_schema = DFSchema::try_from(schema.as_ref().clone()).unwrap();
            let predicate =
                expr.map(|expr| session.create_physical_expr(expr, &df_schema).unwrap());
            let prepared = scanner
                .prepare_read(PrimaryRead::Scan, schema, predicate, limit)
                .unwrap();
            assert_eq!(
                prepared.capture_requirements(),
                PartitionCaptureRequirements {
                    most_active_targets: true,
                    ..Default::default()
                }
            );
            prepared
                .execute(context.clone(), 1, ReadMetrics::default())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        };

        let targets: Arc<dyn ScanPartition> =
            Arc::new(SysMostActiveTargetsTable::create_local_scanner());
        for (expr, expected) in [
            (
                col("num_actions").gt_eq(lit(200u64)),
                vec!["share 0.6666", "7", "share 0.3333", "7", "42"],
            ),
            (
                col("partition_key").eq(lit(7u64)),
                vec!["share 0.6666", "7", "share 0.3333", "7"],
            ),
            (col("partition_key").eq(lit(43u64)), vec![]),
        ] {
            let batches = read(
                targets.clone(),
                MostActiveTargets::arrow_schema(),
                Some(expr),
                None,
            )
            .await;
            let mut partition_keys = Vec::new();
            for batch in &batches {
                let column = |name| batch.column_by_name(name).unwrap();
                for row in 0..batch.num_rows() {
                    let partition_key =
                        array_value_to_string(column("partition_key"), row).unwrap();
                    // Only the scoped services have a scope and a share of its actions, and only
                    // the object a key.
                    let scoped = partition_key == "7";
                    assert_eq!(column("scope").is_null(row), !scoped);
                    if scoped {
                        partition_keys.push(format!(
                            "share {}",
                            array_value_to_string(column("scope_action_share"), row).unwrap()
                        ));
                    } else {
                        assert!(column("scope_action_share").is_null(row));
                    }
                    assert_eq!(column("service_key").is_null(row), scoped);
                    assert!(!column("service_name").is_null(row));
                    assert_eq!(
                        array_value_to_string(column("window_end"), row).unwrap(),
                        "1970-01-01T00:01:01Z"
                    );
                    partition_keys.push(partition_key);
                }
            }
            assert_eq!(partition_keys, expected);
        }

        // The partition keys table keeps one row per partition key, and the limit counts those
        // rows: a limit of two still reaches the second partition key.
        let partition_keys: Arc<dyn ScanPartition> =
            Arc::new(SysMostActivePartitionKeysTable::create_local_scanner());
        for (expr, limit, expected) in [
            (None, Some(2), vec!["7: 600", "42: 600"]),
            (
                Some(col("partition_key").eq(lit(7u64))),
                None,
                vec!["7: 600"],
            ),
        ] {
            let batches = read(
                partition_keys.clone(),
                MostActivePartitionKeys::arrow_schema(),
                expr,
                limit,
            )
            .await;
            let mut rows = Vec::new();
            for batch in &batches {
                let column = |name| batch.column_by_name(name).unwrap();
                for row in 0..batch.num_rows() {
                    rows.push(format!(
                        "{}: {}",
                        array_value_to_string(column("partition_key"), row).unwrap(),
                        array_value_to_string(column("num_actions"), row).unwrap(),
                    ));
                }
            }
            assert_eq!(rows, expected);
        }
    }
}
