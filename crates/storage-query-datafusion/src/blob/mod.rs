// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! `sys_blob`, read through the partition-store blob binding with the columns
//! V2 shows, strings as `LargeUtf8`.

use std::ops::{ControlFlow, RangeBounds};
use std::sync::Arc;

use datafusion::catalog::TableProvider;
use datafusion::physical_plan::PhysicalExpr;

use restate_partition_store::blob_table::{BlobBinding, BlobTable};
use restate_partition_store::{PartitionStoreManager, QueryIoExecutor, ReadSnapshot};
use restate_storage_api::scan::ScanOutcome;
use restate_storage_query_api::selection::compile;
use restate_storage_query_api::tables::blob::{Blob, BlobView};
use restate_storage_query_api::{LogicalSchema, QueryEngineTable, RowBuilder, SchemaBinding};
use restate_types::blob::BlobId;
use restate_types::identifiers::WithPartitionKey;
use restate_types::sharding::KeyRange;
use restate_util_string::ReString;

use crate::context::SelectPartitions;
use crate::filter::FirstMatchingPartitionKeyExtractor;
use crate::partition_store_scanner::{
    LocalPartitionsScanner, Rows, ScanLocalPartition, ScanLocalPartitionFilter,
};
use crate::remote_query_scanner_manager::RemoteScannerManager;
use crate::table_providers::{PartitionedTableProvider, ScanPartition};
use crate::table_util::{SchemaBuilder, legacy_schema};

#[derive(Debug, Clone)]
pub(crate) struct SysBlobTable;

impl QueryEngineTable for SysBlobTable {
    fn identity() -> ReString {
        Blob::NAME.into()
    }
}

impl SysBlobTable {
    pub(crate) fn create_provider(
        partition_selector: impl SelectPartitions,
        manager: &RemoteScannerManager,
    ) -> Arc<dyn TableProvider> {
        Arc::new(PartitionedTableProvider::new(
            partition_selector,
            legacy_schema::<Blob>(),
            Vec::new(),
            manager.create_distributed_scanner::<Self>(),
            // A scan reads every blob of its partition whatever its key range,
            // so the IDs of one partition share one scan.
            FirstMatchingPartitionKeyExtractor::default()
                .with_grouped_partitioned_resource_id::<BlobId>("id"),
        ))
    }

    pub(crate) fn create_local_scanner(
        manager: Arc<PartitionStoreManager>,
        executor: QueryIoExecutor,
    ) -> impl ScanPartition {
        LocalPartitionsScanner::<BlobScanner>::new(manager, executor)
    }
}

#[derive(Debug)]
struct BlobScanner;

/// What a [`BlobScanner`] reads: the blobs of `range`, a part of the
/// partition's keys, with the query's filter as it was when the scan started.
struct BlobFilter {
    range: KeyRange,
    initial: Option<Arc<dyn PhysicalExpr>>,
}

impl ScanLocalPartitionFilter for BlobFilter {
    fn new(range: KeyRange, initial: Option<Arc<dyn PhysicalExpr>>) -> Self {
        Self { range, initial }
    }
}

impl ScanLocalPartition for BlobScanner {
    type Builder = SchemaBuilder<Blob>;
    type Filter = BlobFilter;

    async fn scan(
        snapshot: &ReadSnapshot,
        executor: &QueryIoExecutor,
        BlobFilter { range, initial }: BlobFilter,
        rows: Rows<Self::Builder>,
    ) -> restate_storage_api::Result<ScanOutcome<Rows<Self::Builder>>> {
        let prepared = BlobBinding::prepare(&compile(initial.as_ref()))?;
        rows.read::<BlobTable>(
            snapshot,
            executor,
            "df-blob",
            Arc::clone(prepared.request()),
            move |builder, record| {
                // A read covers every blob of the partition: blob keys start
                // with the creation time, not the partition key. V1 can scan
                // one partition once per key range, for example once per value
                // of `WHERE partition_key IN (...)`, so each scan keeps only
                // its range's blobs, or the others' would be duplicated.
                let emitted = BlobBinding::materialize(record, &mut |blob: BlobView<'_>| {
                    if range.contains(&blob.id.partition_key()) {
                        RowBuilder::append(&mut builder.0, blob);
                    }
                    ControlFlow::Continue(())
                });
                match emitted {
                    ControlFlow::Continue(()) => Ok(()),
                    ControlFlow::Break(result) => result,
                }
            },
        )
        .await
    }
}
