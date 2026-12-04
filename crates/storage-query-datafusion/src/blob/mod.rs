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

use std::num::NonZeroUsize;
use std::ops::{ControlFlow, RangeBounds};
use std::sync::Arc;

use datafusion::catalog::TableProvider;
use datafusion::physical_plan::PhysicalExpr;

use restate_partition_store::blob_table::{BlobBinding, BlobTable};
use restate_partition_store::lookup::{LookupBinding, LookupCandidates};
use restate_partition_store::{PartitionStoreManager, QueryIoExecutor, ReadSnapshot};
use restate_storage_api::scan::ScanOutcome;
use restate_storage_query_api::selection::compile;
use restate_storage_query_api::selection::domain::Domain;
use restate_storage_query_api::tables::blob::{Blob, BlobView};
use restate_storage_query_api::{
    LogicalSchema, QueryEngineTable, RowBuilder, SchemaBinding, SelectionSchema,
};
use restate_types::blob::BlobId;
use restate_types::identifiers::WithPartitionKey;
use restate_util_string::ReString;

use crate::context::SelectPartitions;
use crate::filter::FirstMatchingPartitionKeyExtractor;
use crate::partition_store_scanner::{
    LocalPartitionsScanner, Rows, ScanFilter, ScanLocalPartition,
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
            // so the partition keys and IDs of one partition share one scan.
            FirstMatchingPartitionKeyExtractor::grouping_partition_keys()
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

impl ScanLocalPartition for BlobScanner {
    type Builder = SchemaBuilder<Blob>;
    type Filter = ScanFilter;

    async fn scan(
        snapshot: &ReadSnapshot,
        executor: &QueryIoExecutor,
        ScanFilter { range, initial }: ScanFilter,
        rows: Rows<Self::Builder>,
    ) -> restate_storage_api::Result<ScanOutcome<Rows<Self::Builder>>> {
        // Blobs the query names by ID are looked up by key, not found among all
        // of the partition's blobs.
        if let Some(ids) = initial.as_ref().map(named_ids).transpose()?.flatten() {
            let Some(keys) = ids.keys_within(range) else {
                return Ok(ScanOutcome::Exhausted(rows));
            };
            return BlobBinding::read_records(snapshot, executor, Arc::new(keys), rows)?.await;
        }
        let prepared = BlobBinding::prepare(&compile(initial.as_ref()))?;
        rows.read::<BlobTable>(
            snapshot,
            executor,
            "df-blob",
            Arc::clone(prepared.request()),
            move |builder, record| {
                // A read covers every blob of the partition, as blob keys
                // don't start with the partition key: keep only the blobs of
                // the scan's key range, the keys the query selected.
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

/// The keys of the blobs `filter` names, if it names finitely many by ID.
fn named_ids(
    filter: &Arc<dyn PhysicalExpr>,
) -> anyhow::Result<Option<LookupCandidates<BlobTable>>> {
    let ids = Blob::analyze(&[Arc::clone(filter)], NonZeroUsize::new(16).unwrap())?
        .iter()
        .map(BlobBinding::lookup_ids)
        .fold(Domain::empty(), Domain::union)
        .into_values();
    Ok(ids.and_then(|ids| LookupCandidates::prepare(&ids)))
}

#[cfg(test)]
mod tests {
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Literal, col, in_list};
    use datafusion::scalar::ScalarValue;

    use restate_clock::RoughTimestamp;
    use restate_types::blob::BlobKind;
    use restate_types::sharding::KeyRange;

    use super::*;

    /// A filter that names finitely many blob IDs has them looked up, each scan
    /// the ones of its key range; any other filter scans.
    #[test]
    fn named_ids_are_looked_up() {
        let schema = legacy_schema::<Blob>();
        let column = |name| col(name, &schema).unwrap();
        let text = |value: String| -> Arc<dyn PhysicalExpr> {
            Arc::new(Literal::new(ScalarValue::LargeUtf8(Some(value))))
        };
        let id = |partition_key| {
            text(
                BlobId::new(
                    BlobKind::Generic,
                    RoughTimestamp::new(1),
                    partition_key,
                    [0; 14],
                )
                .to_string(),
            )
        };
        let binary = |left, op, right| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(left, op, right))
        };
        let listed = in_list(column("id"), vec![id(1), id(2), id(5)], &false, &schema).unwrap();
        let ids = named_ids(&listed)
            .unwrap()
            .expect("listed_ids_are_looked_up");
        let within = |start, end| {
            ids.keys_within(KeyRange::new(start, end))
                .map(|keys| keys.count())
        };
        assert_eq!(
            (within(0, 2), within(3, 4), within(5, 9)),
            (Some(2), None, Some(1))
        );

        let journal = binary(column("kind"), Operator::Eq, text("journal".into()));
        let either = binary(
            binary(column("id"), Operator::Eq, id(1)),
            Operator::Or,
            journal.clone(),
        );
        for filter in [journal, either] {
            assert!(named_ids(&filter).unwrap().is_none(), "scans: {filter}");
        }
    }
}
