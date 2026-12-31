// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::NonZeroUsize;
use std::ops::{ControlFlow, RangeBounds};
use std::sync::Arc;

use bilrost::{Message, OwnedMessage};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::TableProvider;
use datafusion::physical_plan::stream::RecordBatchReceiverStream;
use datafusion::physical_plan::{PhysicalExpr, SendableRecordBatchStream};

use restate_partition_store::invocation_status_table::{
    EntryIndexExecution, EntryIndexPath, EntryIndexRead, InvocationEntry, InvocationKeyRecord,
    InvocationKeyRecords, InvocationKeyRow, InvocationKeyScan, InvocationStatusEntryRecords,
    InvocationStatusKey, InvocationStatusKeys, InvocationStatusRecords, InvocationStatusScan,
    ScanReason,
};
use restate_partition_store::keys::selection::KeySelection;
use restate_storage_api::protobuf_types::v1::lazy::InvocationStatusV2Lazy;
use restate_storage_api::vqueue_table::Stage;
use restate_storage_query_api::ordering::NativeOrder;
use restate_storage_query_api::schema::index::index_restriction;
use restate_storage_query_api::selection::Selection;
use restate_storage_query_api::selection::domain::Domain;
use restate_storage_query_api::tables::index::{
    EntryByCreated, EntryByStatusCreated, EntryByStatusTransitioned,
};
use restate_storage_query_api::tables::invocation_status::{
    InvocationStatus, InvocationStatusColumn,
};
use restate_storage_query_api::{LogicalSchema, RowSink, SelectionSchema};
use restate_types::identifiers::{InvocationId, InvocationUuid, PartitionKey, WithPartitionKey};
use restate_types::sharding::KeyRange;
use restate_worker_api::PartitionCaptureRequirements;

use crate::access::{
    CompleteIndex, IndexAccess, PrimaryKeys, PrimaryRead, PrimarySelection, ViewReader,
    check_reader, covers,
};
use crate::batches::{BatchSink, Batches, scan_rows_into};
use crate::context::SelectPartitions;
use crate::schema_scan::compile_selection;
use crate::sharding::PartitionSource;
use crate::source_registry::SourceRegistry;
use crate::statistics::{
    DEPLOYMENT_ROW_ESTIMATE, RowEstimate, SERVICE_ROW_ESTIMATE, TableStatisticsBuilder,
};
use crate::table_providers::{
    InOrder, PartitionReadContext, PartitionedTableProvider, PreparedPartitionRead, ReadMetrics,
    ScanPartition,
};

mod row;
#[cfg(test)]
mod tests;

crate::tables::table_adapter!(pub(crate) SysInvocationStatusTable, InvocationStatus);

impl PartitionSource for SysInvocationStatusTable {
    const ORDERS: &'static [NativeOrder] =
        <InvocationStatusRecords as restate_storage_query_api::Table>::NATIVE_ORDERS;
    const ID_COLUMN: Option<InvocationStatusColumn> = Some(InvocationStatusColumn::Id);
    const PRIMARY_ACCESS: Option<crate::access::SelectPrimary> = Some(select_primary);
    /// A status's key starts with its invocation's partition key, so one scope's
    /// or one unscoped object's statuses are read alone.
    const PINNED_KEYS: Option<crate::access::PinnedKeys> =
        Some(crate::access::pins_partition_keys::<InvocationStatus>);
    // In this order (see `crate::access`): a query whose stages or statuses
    // narrow the status indexes' lanes reads one of them, the one whose order
    // it asks for, creation or transition time; any other, the creation index,
    // which checks them on each entry it reads. None states a preference.
    const INDEXES: &'static [IndexAccess<InvocationStatus>] = &[
        IndexAccess::of::<StatusIndex>(),
        IndexAccess::of::<TransitionIndex>(),
        IndexAccess::of::<EntryIndex>(),
    ];
}

/// The invocations through `entry_by_created/1`, the newest or oldest first, of
/// all services or a few, such as the UI's
///
/// ```sql
/// SELECT id FROM sys_invocation_status
/// [WHERE target_service_name = 'Promises' AND target_service_key IS NOT NULL]
/// ORDER BY created_at DESC [NULLS FIRST | NULLS LAST]
/// LIMIT 51
/// ```
///
/// It holds every invocation once its partition has fully migrated to vqueues
/// and the index is Complete; until then, each partition's read scans instead,
/// before returning anything.
pub(crate) struct EntryIndex;

impl CompleteIndex for EntryIndex {
    type Index = EntryByCreated;
    type Reader = EntryIndexRead;

    /// Since a time, such as the last hour's invocations with their
    /// `modified_at`, its read fetches the statuses of the invocations created
    /// since then, which a scan would read among all of them. Each partition's
    /// read scans instead where RocksDB estimates that they take much of the
    /// index ([`EntryIndexRead::scan_wide_ranges`]).
    const FETCHES_SINCE_A_TIME: bool = true;
}

/// The invocations of some stages, statuses or outcomes through
/// `entry_by_status_created/1`, such as
///
/// ```sql
/// SELECT id FROM sys_invocation_status
/// WHERE status = 'scheduled' [AND target_service_name IN ('Counter')]
/// ORDER BY created_at DESC NULLS LAST
/// LIMIT 250
/// ```
///
/// The `stage`, `effective_status`, `completed`, public `status` and
/// `completion_result` select the stages and stored statuses their entries can
/// be in, the index's **lanes**: an effective status the pairs that make it
/// (`failed` is Finished's `failed`), a stage all of its pairs, `completed`
/// all of Finished's, and each public status the pairs whose effective status
/// tells it (`invoked` is the inbox's `ready`, `yielded` and `backing-off` and
/// all of Running), failed invocations Finished in any stored status but
/// Succeeded (see `EntryByStatusCreatedKey::lanes`).
pub(crate) struct StatusIndex;

impl CompleteIndex for StatusIndex {
    type Index = EntryByStatusCreated;
    type Reader = EntryIndexRead;
}

/// The invocations of some stages, statuses or outcomes through
/// `entry_by_status_transitioned/1`, in the order they entered their stage,
/// such as the newest finished ones:
///
/// ```sql
/// SELECT id FROM sys_invocation_status
/// WHERE completed [AND target_service_name IN ('Counter')]
/// ORDER BY transitioned_at DESC NULLS LAST
/// LIMIT 50
/// ```
///
/// Its lanes are [`StatusIndex`]'s.
pub(crate) struct TransitionIndex;

impl CompleteIndex for TransitionIndex {
    type Index = EntryByStatusTransitioned;
    type Reader = EntryIndexRead;

    /// A finished entry's transition is its invocation's completion: with the
    /// refined vqueue lifecycle, which every partition holding this index has
    /// (both require v1.8.2), the entry enters Finished at exactly the
    /// `completed_at` its status records (`vqueue_finished_at` in the worker's
    /// state machine). So a query of finished invocations only, such as
    /// `completed`, `stage = 'finished'` or `effective_status = 'failed'`, reads
    /// the index for `ORDER BY completed_at` too.
    ///
    /// An entry that finished before its partition turned the refined lifecycle
    /// on keeps the time of the record that completed it, which a node whose
    /// clock is behind can put before `completed_at`. The index places such an
    /// entry by that earlier time: off by the clock skew, so a page may misplace
    /// it among invocations that completed within that much of it. Its
    /// `completed_at` is still the status's. Likewise, a status from before
    /// completion times were recorded shows a NULL `completed_at`, but its
    /// entry is placed by its own time, not where the query puts NULLs.
    const ORDER_ALIAS: Option<(&'static str, Stage)> = Some(("completed_at", Stage::Finished));
}

/// The invocations' reader of `entry_by_created/1` merges each creation hour's
/// runs into creation order, and writes a covered query's rows from the keys
/// alone (`StatusAccess::EntryIndex` with `keys_only`): the invocation's ID and
/// partition key, its service, handler and scope, and when it was created. It
/// skips the state mutations the index also holds, which name no invocation.
///
/// A keys-only read fetches no status, so it doesn't check each entry against
/// its invocation's status, as a fetching read does: an invocation and its
/// entry are created and deleted by the same command, with the same creation
/// time, record and target, and it reads only a Complete index of a fully
/// migrated partition, as the entries' keys-only reads do.
impl ViewReader<EntryByCreated> for EntryIndexRead {
    const MERGES: bool = true;
    const KEYS_ONLY: bool = true;
    const DROPS_ROWS: bool = true;
}
const _: () = check_reader::<EntryByCreated, EntryIndexRead>();

/// The same reader of `entry_by_status_created/1`, which also merges the lanes
/// it opens, and writes the lane columns of a covered query's rows from each
/// lane's images, as a fetched row shows them for every pair that makes an
/// effective status ([`row::append_key_row`]). In the lanes of the `unknown`
/// sentinel, a pair no code path writes, it shows NULL in the deprecated
/// `status` and `completion_result`, where a fetched row shows the stored
/// ones, as it shows NULL in `effective_status`: such a row exists only
/// outside supported operation, so no read falls back to fetching it.
impl ViewReader<EntryByStatusCreated> for EntryIndexRead {
    const MERGES: bool = true;
    const KEYS_ONLY: bool = true;
    const DROPS_ROWS: bool = true;
    const SENTINEL_AS_NULL: bool = true;
}
const _: () = check_reader::<EntryByStatusCreated, EntryIndexRead>();

/// The same reader of `entry_by_status_transitioned/1`, as of
/// `entry_by_status_created/1`. Each key holds when its entry entered its stage
/// rather than when it was created: a covered query's rows show the entry's
/// `transitioned_at`, and a fetching read checks each entry against its
/// invocation's status by its creation record alone.
impl ViewReader<EntryByStatusTransitioned> for EntryIndexRead {
    const MERGES: bool = true;
    const KEYS_ONLY: bool = true;
    const DROPS_ROWS: bool = true;
    const SENTINEL_AS_NULL: bool = true;
}
const _: () = check_reader::<EntryByStatusTransitioned, EntryIndexRead>();

impl SysInvocationStatusTable {
    pub(crate) fn create_provider(
        partitions: impl SelectPartitions,
        sources: &SourceRegistry,
    ) -> Arc<dyn TableProvider> {
        let statistics = TableStatisticsBuilder::<InvocationStatus>::new()
            .with_num_rows_estimate(RowEstimate::Large)
            .with_partition_key(InvocationStatusColumn::PartitionKey)
            .with_primary_key(InvocationStatusColumn::Id)
            .with_foreign_key(
                InvocationStatusColumn::PinnedDeploymentId,
                DEPLOYMENT_ROW_ESTIMATE,
            )
            .with_foreign_key(
                InvocationStatusColumn::TargetServiceName,
                SERVICE_ROW_ESTIMATE,
            );
        Arc::new(
            PartitionedTableProvider::declared::<Self>(partitions, sources)
                .with_statistics(statistics.build()),
        )
    }

    pub(crate) fn create_local_scanner() -> impl ScanPartition {
        StatusScanner
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, bilrost::Message)]
struct InvocationKey {
    #[bilrost(1)]
    partition_key: PartitionKey,
    #[bilrost(tag(2), encoding(plainbytes))]
    uuid: [u8; 16],
}

#[derive(bilrost::Message)]
struct InvocationKeys {
    #[bilrost(1)]
    keys: Vec<InvocationKey>,
}

#[derive(Debug)]
struct InvocationSelection(Vec<InvocationId>);

fn select_primary(
    filters: &[Arc<dyn PhysicalExpr>],
) -> anyhow::Result<Option<Box<dyn PrimarySelection>>> {
    let keys = InvocationStatus::analyze(filters, NonZeroUsize::new(16).unwrap())?
        .into_iter()
        .map(|domains| domains.id)
        .fold(Domain::empty(), Domain::union)
        .into_values();
    Ok(keys.map(|keys| Box::new(InvocationSelection(keys)) as Box<dyn PrimarySelection>))
}

impl PrimarySelection for InvocationSelection {
    fn within(&self, ownership: KeyRange) -> Option<PrimaryKeys> {
        let first = self
            .0
            .partition_point(|id| id.partition_key() < ownership.start());
        let end = self
            .0
            .partition_point(|id| id.partition_key() <= ownership.end());
        (first < end).then(|| PrimaryKeys {
            count: (end - first) as u64,
            encoded: InvocationKeys {
                keys: self.0[first..end]
                    .iter()
                    .map(|id| InvocationKey {
                        partition_key: id.partition_key(),
                        uuid: id.invocation_uuid().to_bytes(),
                    })
                    .collect(),
            }
            .encode_to_vec(),
        })
    }
}

#[derive(Debug)]
struct StatusScanner;

impl ScanPartition for StatusScanner {
    fn supports_primary_lookup(&self) -> bool {
        true
    }

    fn supports_index(&self, index: &str) -> bool {
        SysInvocationStatusTable::declares_index(index)
    }

    fn prepare_read(
        self: Arc<Self>,
        access: PrimaryRead,
        projection: SchemaRef,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        limit: Option<usize>,
    ) -> anyhow::Result<Arc<dyn PreparedPartitionRead>> {
        self.prepare(access, projection, predicate, limit, &[])
    }

    fn prepare_read_within(
        self: Arc<Self>,
        access: PrimaryRead,
        projection: SchemaRef,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        limit: Option<usize>,
        keys: &[KeyRange],
    ) -> anyhow::Result<Arc<dyn PreparedPartitionRead>> {
        self.prepare(access, projection, predicate, limit, keys)
    }
}

impl StatusScanner {
    fn prepare(
        &self,
        access: PrimaryRead,
        projection: SchemaRef,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        limit: Option<usize>,
        keys: &[KeyRange],
    ) -> anyhow::Result<Arc<dyn PreparedPartitionRead>> {
        // What the read selects: the predicate's rows, of the partition keys a
        // JOIN admits.
        let predicate = crate::selection::with_partition_keys(predicate.as_ref(), keys)?;
        // The partition keys it allows, such as one virtual object's.
        let partition_keys = InvocationStatus::candidate_shard_keys(predicate.as_slice())?;
        let scan = || -> anyhow::Result<_> {
            Ok(Arc::new(InvocationStatusKeys::prepare(
                &compile_selection::<InvocationStatus>(predicate.as_ref())?,
                &partition_keys,
            )?))
        };
        let access = match access {
            PrimaryRead::Scan => StatusAccess::Scan(scan()?),
            PrimaryRead::Index(read) => {
                anyhow::ensure!(
                    self.supports_index(read.name()),
                    "unsupported index '{}'",
                    read.name()
                );
                let fallback = scan()?;
                // The planner's choice is fixed, its order too; the restriction is
                // derived again from the shipped predicate, and the predicate stays
                // residual.
                // The status index's lanes are those of the predicate's
                // alternatives, which the coordinator counted; a JOIN's keys
                // narrow each alternative and add none.
                // The coordinator and the worker read the same projection, so
                // they agree on a keys-only read.
                let (index, keys_only) = if read.name() == EntryByStatusCreated::NAME {
                    let restriction =
                        index_restriction::<EntryByStatusCreated>(predicate.as_slice())?
                            .unwrap_or_else(|| Selection::Empty.into());
                    (
                        EntryIndexRead::prepare_by_status(
                            &restriction,
                            read.direction::<StatusIndex>()?,
                        )?,
                        covers::<StatusIndex>(&projection),
                    )
                } else if read.name() == EntryByStatusTransitioned::NAME {
                    let restriction =
                        index_restriction::<EntryByStatusTransitioned>(predicate.as_slice())?
                            .unwrap_or_else(|| Selection::Empty.into());
                    (
                        EntryIndexRead::prepare_by_status_transitioned(
                            &restriction,
                            read.direction::<TransitionIndex>()?,
                        )?,
                        covers::<TransitionIndex>(&projection),
                    )
                } else {
                    let restriction = index_restriction::<EntryByCreated>(predicate.as_slice())?
                        .unwrap_or_else(|| Selection::Empty.into());
                    let index = EntryIndexRead::prepare(
                        restriction.union(),
                        read.direction::<EntryIndex>()?,
                    )?;
                    let keys_only = covers::<EntryIndex>(&projection);
                    // A read that fetches every status in its range, with no order
                    // or LIMIT to stop it early, scans instead where that's much
                    // of the index (rule G7), and may fetch them sorted by their
                    // keys, as the planning node says.
                    // Where the planning node found that the query pins one
                    // key, it scans that key's statuses instead where they're
                    // denser than the index keys it would walk (rule G0).
                    if !keys_only && read.is_unordered() && limit.is_none() {
                        let mut index = index.scan_wide_ranges(read.max_share());
                        if read.scans_dense_key() {
                            index = index.scan_dense_key(Arc::clone(&fallback));
                        }
                        match read.sorted_fetch() {
                            Some(keys) => (index.fetch_sorted(keys), keys_only),
                            None => (index, keys_only),
                        }
                    } else {
                        (index, keys_only)
                    }
                };
                // An entry of another partition key is skipped before its status
                // is fetched.
                let index = index
                    .with_partition_keys(crate::selection::partition_key_filter(&partition_keys));
                StatusAccess::EntryIndex {
                    index: Arc::new(index),
                    fallback,
                    keys_only,
                }
            }
            PrimaryRead::MultiGet(keys) => {
                keys.validate()?;
                let decoded = InvocationKeys::decode(keys.encoded.as_slice())?;
                anyhow::ensure!(
                    decoded.keys.len() == keys.len()
                        && decoded.keys.windows(2).all(|pair| pair[0] < pair[1]),
                    "invalid invocation primary key set"
                );
                StatusAccess::Keys(
                    decoded
                        .keys
                        .into_iter()
                        .map(|key| {
                            InvocationId::from_parts(
                                key.partition_key,
                                InvocationUuid::from_bytes(key.uuid),
                            )
                        })
                        .collect(),
                )
            }
        };
        Ok(Arc::new(StatusRead {
            access,
            projection,
            limit,
        }))
    }
}

#[derive(derive_more::Debug, Clone)]
enum StatusAccess {
    Scan(#[debug(skip)] Arc<KeySelection<InvocationStatusKey>>),
    Keys(Arc<[InvocationId]>),
    EntryIndex {
        #[debug(skip)]
        index: Arc<EntryIndexRead>,
        #[debug(skip)]
        fallback: Arc<KeySelection<InvocationStatusKey>>,
        /// Whether the query reads only columns the index's keys hold: then
        /// the read writes them from the keys alone, fetching no status.
        keys_only: bool,
    },
}

#[derive(Debug)]
struct StatusRead {
    access: StatusAccess,
    projection: SchemaRef,
    limit: Option<usize>,
}

impl PreparedPartitionRead for StatusRead {
    /// An entry-index read that scans instead loses its creation order. The read
    /// tells which path it took as it opens, before its first row.
    fn execute_in_order(
        &self,
        context: PartitionReadContext,
        batch_size: usize,
        metrics: ReadMetrics,
    ) -> anyhow::Result<(SendableRecordBatchStream, InOrder)> {
        if !matches!(self.access, StatusAccess::EntryIndex { .. }) {
            let rows = self.read(context, batch_size, metrics, None)?;
            return Ok((rows, Box::pin(std::future::ready(true))));
        }
        let (chosen, path) = tokio::sync::oneshot::channel();
        let rows = self.read(context, batch_size, metrics, Some(chosen))?;
        // No answer means the read failed, or stopped before opening, so it
        // returns no rows to order.
        Ok((
            rows,
            Box::pin(async move {
                match path.await {
                    Ok(path) => matches!(path, EntryIndexPath::Index { .. }),
                    Err(_) => true,
                }
            }),
        ))
    }

    fn capture_requirements(&self) -> PartitionCaptureRequirements {
        PartitionCaptureRequirements {
            storage: true,
            ..Default::default()
        }
    }

    fn execute(
        &self,
        context: PartitionReadContext,
        batch_size: usize,
        metrics: ReadMetrics,
    ) -> anyhow::Result<SendableRecordBatchStream> {
        self.read(context, batch_size, metrics, None)
    }

    /// An entry-index read can't where the index isn't Complete on the
    /// snapshot, or the partition hasn't migrated to vqueues.
    fn usable(&self, context: &PartitionReadContext) -> anyhow::Result<bool> {
        Ok(match &self.access {
            StatusAccess::EntryIndex { index, .. } => index.unusable(context.storage()?)?.is_none(),
            _ => true,
        })
    }
}

impl StatusRead {
    /// An entry-index read tells `chosen` which path it takes.
    fn read(
        &self,
        context: PartitionReadContext,
        batch_size: usize,
        metrics: ReadMetrics,
        chosen: Option<tokio::sync::oneshot::Sender<EntryIndexPath>>,
    ) -> anyhow::Result<SendableRecordBatchStream> {
        anyhow::ensure!(batch_size > 0, "batch size must be positive");
        let memory = context.retained_memory("entry index read of sys_invocation_status");
        // Which path each partition's entry-index read took, and how many
        // statuses the index read fetched, for EXPLAIN ANALYZE.
        let (index_reads, index_scans, index_statuses) = (
            metrics.counter("entry_index_reads"),
            metrics.counter("entry_index_scans"),
            metrics.counter("entry_index_statuses"),
        );
        let (store, executor) = context.storage_read()?;
        let (store, executor) = (store.clone(), executor.clone());
        let projection = Arc::clone(&self.projection);
        let access = self.access.clone();
        let limit = self.limit;
        let mut stream = RecordBatchReceiverStream::builder(Arc::clone(&projection), 1);
        let tx = stream.tx();
        stream.spawn(async move {
            if limit == Some(0) {
                return Ok(());
            }
            let filter = match access {
                // The cursor intersects the selection with the snapshot's ownership.
                StatusAccess::Scan(request) => InvocationStatusScan::Keys(request),
                StatusAccess::Keys(keys) => {
                    let ownership = store.partition_key_range();
                    if keys
                        .iter()
                        .any(|id| !ownership.contains(&id.partition_key()))
                    {
                        return datafusion::common::exec_err!(
                            "primary keys are outside their partition"
                        );
                    }
                    InvocationStatusScan::Ids(keys.iter().copied().collect())
                }
                StatusAccess::EntryIndex {
                    index,
                    fallback,
                    keys_only,
                } => {
                    // Why a read scanned, and how much of the index a read
                    // examined: the runs it merged and the keys it went through.
                    let (not_migrated, not_complete, too_many_runs, wide_range, dense_key) = (
                        metrics.counter("entry_index_scans_not_migrated"),
                        metrics.counter("entry_index_scans_not_complete"),
                        metrics.counter("entry_index_scans_too_many_runs"),
                        metrics.counter("entry_index_scans_wide_range"),
                        metrics.counter("entry_index_scans_dense_key"),
                    );
                    // RocksDB's estimates of the index's bytes a read spans,
                    // and of all of them, where the read checked them.
                    let estimates = [
                        metrics.counter("entry_index_range_bytes_memtables"),
                        metrics.counter("entry_index_range_bytes_files"),
                        metrics.counter("entry_index_bytes_memtables"),
                        metrics.counter("entry_index_bytes_files"),
                    ];
                    // A read that compares a pinned key's statuses reports its
                    // estimates too, each only where it took it: a missing one
                    // isn't zero.
                    let compared = metrics.clone();
                    let runs = metrics.counter("entry_index_runs");
                    let examined = metrics.counter("entry_index_keys_examined");
                    let execution = EntryIndexExecution::new(
                        memory,
                        move |path| {
                            match path {
                                EntryIndexPath::Index { runs: merged } => {
                                    index_reads.add(1);
                                    runs.add(merged);
                                }
                                EntryIndexPath::Scan(reason) => {
                                    index_scans.add(1);
                                    match reason {
                                        ScanReason::NotMigrated => not_migrated.add(1),
                                        ScanReason::NotComplete => not_complete.add(1),
                                        ScanReason::TooManyRuns => too_many_runs.add(1),
                                        ScanReason::WideRange => wide_range.add(1),
                                        ScanReason::DenseKey => dense_key.add(1),
                                    }
                                }
                            }
                            if let Some(chosen) = chosen {
                                let _ = chosen.send(path);
                            }
                        },
                        move |statuses, keys| {
                            index_statuses.add(statuses);
                            examined.add(usize::try_from(keys).unwrap_or(usize::MAX));
                        },
                    )
                    .with_estimated(move |estimate| {
                        let bytes = [
                            estimate.range.memtables,
                            estimate.range.files,
                            estimate.whole.memtables,
                            estimate.whole.files,
                        ];
                        for (counter, bytes) in estimates.iter().zip(bytes) {
                            counter.add(usize::try_from(bytes).unwrap_or(usize::MAX));
                        }
                    })
                    .with_estimates(move |estimates| {
                        let add = |name, bytes: u64| {
                            compared
                                .counter(name)
                                .add(usize::try_from(bytes).unwrap_or(usize::MAX))
                        };
                        let Some(pinned) = estimates.pinned else {
                            return;
                        };
                        add("entry_index_pinned_bytes_memtables", pinned.range.memtables);
                        add("entry_index_pinned_bytes_files", pinned.range.files);
                        add(
                            "entry_index_statuses_bytes_memtables",
                            pinned.whole.memtables,
                        );
                        add("entry_index_statuses_bytes_files", pinned.whole.files);
                        if let Some(runs) = estimates.runs {
                            add("entry_index_runs_bytes_memtables", runs.memtables);
                            add("entry_index_runs_bytes_files", runs.files);
                        }
                        add(
                            "entry_index_estimate_micros",
                            u64::try_from(estimates.elapsed.as_micros()).unwrap_or(u64::MAX),
                        );
                    });
                    let execution = Arc::new(execution);
                    if keys_only {
                        // The keys alone, or the fallback's statuses with the
                        // entries the projection reads.
                        let entries = row::reads_entries(&projection);
                        return scan_rows_into::<InvocationKeyRecords, InvocationStatus, _>(
                            store,
                            &executor,
                            Arc::new(InvocationKeyScan {
                                index,
                                fallback,
                                execution,
                                entries,
                            }),
                            BatchSink::new(
                                Batches::<InvocationStatus>::new(
                                    projection,
                                    batch_size,
                                    limit,
                                    metrics.elapsed_compute,
                                ),
                                tx.clone(),
                            ),
                            |record, batches: &mut Batches<InvocationStatus>| match record {
                                InvocationKeyRecord::Key(key) => append_key(batches, &key),
                                InvocationKeyRecord::Status(id, status, entry) => {
                                    append_status(batches, id, &status, entry)
                                }
                            },
                        )
                        .await;
                    }
                    InvocationStatusScan::EntryIndex {
                        index,
                        fallback,
                        execution,
                        transitions: row::reads_transitions(&projection),
                    }
                }
            };
            let entries = row::reads_entries(&projection);
            let sink = BatchSink::new(
                Batches::<InvocationStatus>::new(
                    projection,
                    batch_size,
                    limit,
                    metrics.elapsed_compute,
                ),
                tx.clone(),
            );
            // Only a read that shows or filters on an entry's column reads the
            // entries, in step with the statuses.
            if entries {
                scan_rows_into::<InvocationStatusEntryRecords, InvocationStatus, _>(
                    store,
                    &executor,
                    Arc::new(filter),
                    sink,
                    |(id, status, entry), batches: &mut Batches<InvocationStatus>| {
                        append_status(batches, id, &status, entry)
                    },
                )
                .await
            } else {
                scan_rows_into::<InvocationStatusRecords, InvocationStatus, _>(
                    store,
                    &executor,
                    Arc::new(filter),
                    sink,
                    |(id, status), batches: &mut Batches<InvocationStatus>| {
                        append_status(batches, id, &status, None)
                    },
                )
                .await
            }
        });
        Ok(stream.build())
    }
}

fn append_key(
    batches: &mut Batches<InvocationStatus>,
    key: &InvocationKeyRow<'_>,
) -> restate_storage_api::Result<()> {
    batches.set_record(&key.id);
    if let ControlFlow::Break(result) = batches.append_with(|builder| {
        row::append_key_row(builder, key);
        Ok(())
    }) {
        result?;
    }
    Ok(())
}

fn append_status(
    batches: &mut Batches<InvocationStatus>,
    id: InvocationId,
    status: &InvocationStatusV2Lazy<'_>,
    entry: Option<InvocationEntry>,
) -> restate_storage_api::Result<()> {
    batches.set_record(&id);
    if let ControlFlow::Break(result) = batches.append_with(|builder| {
        row::append_row(builder, id, status, entry)
            .map_err(|error| restate_storage_api::StorageError::Conversion(error.into()))
    }) {
        result?;
    }
    Ok(())
}
