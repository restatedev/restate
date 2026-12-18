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
use restate_storage_query_api::tables::most_active_partition_keys::{
    MostActivePartitionKeys, MostActivePartitionKeysBatchBuilder,
};
use restate_worker_api::{MostActiveTargetEntry, PartitionCaptureRequirements};

use crate::context::SelectPartitions;
use crate::live_scanners::LivePartitionScanner;
use crate::source_registry::SourceRegistry;
use crate::statistics::{RowEstimate, TableStatisticsBuilder};
use crate::table_providers::{PartitionedTableProvider, ScanPartition};

crate::tables::table_adapter!(pub(crate) SysMostActivePartitionKeysTable, MostActivePartitionKeys);

impl crate::sharding::PartitionSource for SysMostActivePartitionKeysTable {
    // The leader keeps the targets of the last window's top partition keys sorted by partition
    // key.
    const ORDERS: &'static [restate_storage_query_api::ordering::NativeOrder] =
        &[&[restate_storage_query_api::ordering::OrderTerm::Column(
            "partition_key",
        )]];
}

impl SysMostActivePartitionKeysTable {
    pub(crate) fn create_provider(
        partitions: impl SelectPartitions,
        sources: &SourceRegistry,
    ) -> Arc<dyn TableProvider> {
        Arc::new(
            PartitionedTableProvider::declared::<Self>(partitions, sources).with_statistics(
                TableStatisticsBuilder::<MostActivePartitionKeys>::new()
                    .with_num_rows_estimate(RowEstimate::Small)
                    .build(),
            ),
        )
    }

    /// Reads the most active targets, keeping the first of each partition key: the leader sorts
    /// them by partition key, and every row of a partition key has its counts.
    pub(crate) fn create_local_scanner() -> impl ScanPartition {
        LivePartitionScanner::<MostActivePartitionKeys, _>::new(
            PartitionCaptureRequirements {
                most_active_targets: true,
                ..Default::default()
            },
            MostActivePartitionKeys::candidate_shard_keys,
            |captured| captured.most_active_targets.as_ref(),
            |entry: &MostActiveTargetEntry| entry.partition_key,
            append_row,
        )
        .dedup_by(|a, b| a.partition_key == b.partition_key)
    }
}

fn append_row(builder: &mut MostActivePartitionKeysBatchBuilder, entry: &MostActiveTargetEntry) {
    let mut row = builder.row();
    row.partition_key(entry.partition_key);
    row.partition_id(u32::from(entry.partition_id));
    row.num_actions(entry.partition_key_actions);
    row.partition_action_share(entry.partition_key_action_share());
    row.window_start(entry.window_start.as_u64() as i64);
    row.window_end(entry.window_end.as_u64() as i64);
}
