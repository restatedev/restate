// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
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
use futures::{StreamExt, TryStreamExt, future};

use restate_worker_api::{MostActiveTargetEntry, PartitionQueryAccess, PartitionQueryStream};

use crate::context::SelectPartitions;
use crate::filter::FirstMatchingPartitionKeyExtractor;
use crate::live_scanners::LivePartitionScanner;
use crate::most_active_partition_keys::row::append_most_active_partition_key_row;
use crate::most_active_partition_keys::schema::{
    SysMostActivePartitionKeysBuilder, SysMostActivePartitionKeysTable,
    sys_most_active_partition_keys_sort_order,
};
use crate::remote_query_scanner_manager::RemoteScannerManager;
use crate::statistics::{RowEstimate, TableStatisticsBuilder};
use crate::table_providers::{PartitionedTableProvider, ScanPartition};

impl SysMostActivePartitionKeysTable {
    pub(crate) fn create_provider(
        partition_selector: impl SelectPartitions,
        remote_scanner_manager: &RemoteScannerManager,
    ) -> Arc<dyn TableProvider> {
        let schema = SysMostActivePartitionKeysBuilder::schema();
        let statistics = TableStatisticsBuilder::new(schema.clone())
            .with_num_rows_estimate(RowEstimate::Small)
            .with_partition_key();
        let table = PartitionedTableProvider::new(
            partition_selector,
            schema,
            sys_most_active_partition_keys_sort_order(),
            remote_scanner_manager.create_distributed_scanner::<Self>(),
            FirstMatchingPartitionKeyExtractor::default(),
        )
        .with_statistics(statistics.build());
        Arc::new(table)
    }

    pub(crate) fn create_local_scanner(
        access: Arc<dyn PartitionQueryAccess>,
    ) -> impl ScanPartition {
        LivePartitionScanner::new(
            access,
            |access, partition, keys| {
                first_per_partition_key(access.scan_most_active_targets(partition, keys))
            },
            |builder, row| append_most_active_partition_key_row(builder, &row),
        )
    }
}

/// Keeps the first of the most active targets of each partition key: they come sorted by partition
/// key, and every row of a partition key has its counts.
fn first_per_partition_key(
    targets: PartitionQueryStream<MostActiveTargetEntry>,
) -> PartitionQueryStream<MostActiveTargetEntry> {
    let mut last = None;
    targets
        .try_filter(move |entry| {
            let first = last != Some(entry.partition_key);
            last = Some(entry.partition_key);
            future::ready(first)
        })
        .boxed()
}
