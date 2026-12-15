// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Debug;
use std::sync::Arc;

use datafusion::catalog::TableProvider;

use restate_partition_store::explicit_recovery_table::ErObjectStateTable;
use restate_partition_store::keys::selection::KeySelection;
use restate_partition_store::{PartitionStoreManager, QueryIoExecutor, ReadSnapshot};
use restate_storage_api::scan::ScanOutcome;
use restate_types::sharding::KeyRange;

use crate::context::SelectPartitions;
use crate::filter::FirstMatchingPartitionKeyExtractor;
use crate::object_state::row::append_object_state_row;
use crate::object_state::schema::{
    SysObjectStateBuilder, SysObjectStateTable, sys_object_state_sort_order,
};
use crate::partition_store_scanner::{LocalPartitionsScanner, Rows, ScanLocalPartition};
use crate::remote_query_scanner_manager::RemoteScannerManager;
use crate::table_providers::{PartitionedTableProvider, ScanPartition};

impl SysObjectStateTable {
    pub(crate) fn create_provider(
        partition_selector: impl SelectPartitions,
        remote_scanner_manager: &RemoteScannerManager,
    ) -> Arc<dyn TableProvider> {
        Arc::new(PartitionedTableProvider::new(
            partition_selector,
            SysObjectStateBuilder::schema(),
            sys_object_state_sort_order(),
            remote_scanner_manager.create_distributed_scanner::<Self>(),
            // Keyed like the `state` table.
            FirstMatchingPartitionKeyExtractor::default()
                .with_scope_or_service_key("scope", "service_key"),
        ))
    }

    pub(crate) fn create_local_scanner(
        partition_store_manager: Arc<PartitionStoreManager>,
        io_executor: QueryIoExecutor,
    ) -> impl ScanPartition {
        LocalPartitionsScanner::<ObjectStateScanner>::new(partition_store_manager, io_executor)
    }
}

#[derive(Debug, Clone)]
struct ObjectStateScanner;

impl ScanLocalPartition for ObjectStateScanner {
    type Builder = SysObjectStateBuilder;
    type Filter = KeyRange;

    async fn scan(
        snapshot: &ReadSnapshot,
        executor: &QueryIoExecutor,
        range: KeyRange,
        rows: Rows<Self::Builder>,
    ) -> restate_storage_api::Result<ScanOutcome<Rows<Self::Builder>>> {
        rows.read::<ErObjectStateTable>(
            snapshot,
            executor,
            "df-object-system-state",
            Arc::new(KeySelection::all().restrict_scope(range)),
            |builder, (key, value)| {
                append_object_state_row(builder, key.decode_all()?, value);
                Ok(())
            },
        )
        .await
    }
}
