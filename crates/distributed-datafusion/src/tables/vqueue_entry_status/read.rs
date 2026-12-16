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
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::metrics::Count;
use datafusion::physical_plan::stream::RecordBatchReceiverStream;

use restate_partition_store::ReadSnapshot;
use restate_partition_store::invocation_status_table::{
    EntryIndexExecution, EntryIndexPath, ScanReason,
};
use restate_partition_store::keys::selection::KeySelection;
use restate_partition_store::vqueue_table::{
    CreatedRead, EntryKeyRecords, EntryKeyScan, EntryStatusCursor, EntryStatusKey, EntryStatusKeys,
    EntryStatusScan, EntryTarget, StagePrefilter, StageReads, StageRowRecords, StageRowScan,
    StageRowsCursor, StatusCreatedRead, StatusTransitionedRead, TargetFields,
};
use restate_storage_api::vqueue_table::RawStatusHeaderRef;
use restate_storage_api::vqueue_table::filters::ScanEntryIdFilter;
use restate_storage_query_api::scan::{CursorScan, CursorStep, ReadCursor, Table};
use restate_storage_query_api::schema::index::index_restriction;
use restate_storage_query_api::selection::domain::Domain;
use restate_storage_query_api::selection::{Selection, ValuePredicate};
use restate_storage_query_api::tables::index::{
    EntryByQueue, EntryStatusByCreated, EntryStatusByStatusCreated, EntryStatusByStatusTransitioned,
};
use restate_storage_query_api::tables::vqueue_entry_status::{
    VqueueEntryStatus, VqueueEntryStatusClause, VqueueEntryStatusColumn,
};
use restate_storage_query_api::{LogicalSchema, RowSink, SelectionSchema};
use restate_types::identifiers::{BaseEntryId, PartitionKey};
use restate_types::sharding::KeyRange;
use restate_types::vqueues::{EntryId, EntryKind};
use restate_util_string::ReString;

use crate::access::{
    PrimaryKeys, PrimaryRead, PrimarySelection, ViewReader, check_reader, covered_columns, covers,
};
use crate::batches::{BatchSink, Batches, scan_rows_into};
use crate::distributed::emission::prefilter;
use crate::schema_scan::compile_selection;
use crate::sharding::PartitionSource;
use crate::table_providers::{
    InOrder, PartitionReadContext, PreparedPartitionRead, ReadMetrics, ScanPartition,
};

use super::row::{
    EntryPlace, EntryState, append_entry_row, append_index_key_row, append_vqueue_entry_status_row,
    covered_row, target_fields,
};
use super::schema::{
    CreatedIndex, StageIndex, StatusCreatedIndex, StatusTransitionedIndex,
    SysVqueueEntryStatusTable,
};

/// Complete physical locators, independently of the SQL string representation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, bilrost::Message)]
struct EntryKey {
    #[bilrost(1)]
    partition_key: PartitionKey,
    #[bilrost(2)]
    kind: EntryKind,
    #[bilrost(tag(3), encoding(plainbytes))]
    remainder: [u8; 16],
}

#[derive(bilrost::Message)]
struct EntryKeys {
    #[bilrost(1)]
    keys: Vec<EntryKey>,
}

#[derive(Debug)]
pub(crate) struct EntrySelection(pub(crate) Vec<BaseEntryId>);

/// Of the columns the stage tables cover, those of the stage key: a covered
/// read of only these decodes no stage value.
const STAGE_KEY_COLUMNS: &[VqueueEntryStatusColumn] = &[
    VqueueEntryStatusColumn::PartitionKey,
    VqueueEntryStatusColumn::EntryId,
    VqueueEntryStatusColumn::VqueueId,
    VqueueEntryStatusColumn::Stage,
    VqueueEntryStatusColumn::HasLock,
    VqueueEntryStatusColumn::NextAt,
    VqueueEntryStatusColumn::SequenceNumber,
    VqueueEntryStatusColumn::EntryKind,
    VqueueEntryStatusColumn::CanonicalId,
];

/// The query's conditions on columns a stage record holds exactly (those the
/// stage tables cover, [`covered_columns`]), as a check of the record before
/// its status is fetched: its [`prefilter`]. The stage key's columns are
/// navigated: navigation applies most conditions on the key (queue, stage,
/// lock, run time, sequence, IDs), so a check of only those would decode every
/// value to reject little more. One navigation doesn't apply, such as on the
/// entry kind, is then left to the fetched statuses.
pub(super) fn covered_prefilter(
    predicate: Option<&Arc<dyn PhysicalExpr>>,
    schema: &Schema,
) -> anyhow::Result<Option<StagePrefilter>> {
    let covered = covered_columns::<StageIndex>();
    let Some(selection) =
        prefilter::<VqueueEntryStatus>(predicate, schema, &covered, STAGE_KEY_COLUMNS)?
    else {
        return Ok(None);
    };
    Ok(Some(Arc::new(move |id, row| {
        // Prefiltered reads always decode the value.
        let Some(value) = &row.value else {
            return true;
        };
        let place = EntryPlace {
            qid: &row.qid,
            stage: row.stage,
            has_lock: row.has_lock,
            next_run_at: row.run_at,
            seq: row.seq,
        };
        let state = EntryState {
            status: value.status,
            metadata: &value.metadata,
            stats: &value.stats,
        };
        covered_row(id, &place, &state).matches(&selection)
    })))
}

pub(crate) fn select_primary(
    filters: &[Arc<dyn PhysicalExpr>],
) -> anyhow::Result<Option<Box<dyn PrimarySelection>>> {
    let branches = VqueueEntryStatus::analyze(filters, NonZeroUsize::new(16).unwrap())?;
    // Derive lookup keys inside each Boolean alternative before unioning. The
    // original canonical-ID predicate remains residual to check the incarnation;
    // non-point domains (including exclusions) cannot narrow base-key lookups.
    let keys = branches
        .into_iter()
        .map(|domains| {
            domains
                .entry_id
                .intersect(domains.canonical_id.map_values(|id| id.to_base_entry_id()))
        })
        .fold(Domain::empty(), Domain::union)
        .into_values();
    Ok(keys.map(|keys| Box::new(EntrySelection(keys)) as Box<dyn PrimarySelection>))
}

impl PrimarySelection for EntrySelection {
    fn within(&self, ownership: KeyRange) -> Option<PrimaryKeys> {
        let first = self
            .0
            .partition_point(|id| id.partition_key() < ownership.start());
        let end = self
            .0
            .partition_point(|id| id.partition_key() <= ownership.end());
        (first < end).then(|| encode_keys(&self.0[first..end]))
    }
}

pub(crate) fn encode_keys(ids: &[BaseEntryId]) -> PrimaryKeys {
    let keys = ids
        .iter()
        .map(|id| EntryKey {
            partition_key: id.partition_key(),
            kind: id.kind(),
            remainder: *id.as_entry_id().remainder_bytes(),
        })
        .collect();
    PrimaryKeys {
        count: ids.len() as u64,
        encoded: EntryKeys { keys }.encode_to_vec(),
    }
}

pub(crate) fn decode_keys(keys: &PrimaryKeys) -> anyhow::Result<Vec<BaseEntryId>> {
    keys.validate()?;
    let decoded = EntryKeys::decode(keys.encoded.as_slice())?;
    anyhow::ensure!(
        decoded.keys.len() == keys.len()
            && decoded.keys.windows(2).all(|pair| pair[0] < pair[1])
            && decoded
                .keys
                .iter()
                .all(|key| matches!(key.kind, EntryKind::Invocation | EntryKind::StateMutation)),
        "invalid entry primary key set"
    );
    Ok(decoded
        .keys
        .into_iter()
        .map(|key| BaseEntryId::new(key.partition_key, EntryId::new(key.kind, key.remainder)))
        .collect())
}

/// `entry_by_created/1`'s reader merges each creation hour's runs, one per
/// service, into creation order, and writes a covered query's rows from the keys
/// alone (`Keys::Created`). It skips no entry of its own.
impl ViewReader<EntryStatusByCreated> for CreatedRead {
    const MERGES: bool = true;
    const KEYS_ONLY: bool = true;
    const DROPS_ROWS: bool = false;
}
const _: () = check_reader::<EntryStatusByCreated, CreatedRead>();

/// `entry_by_status_created/1`'s reader merges the lanes it opens, and each
/// lane's hours and runs, into creation order, and writes a covered query's
/// rows from the keys alone (`Keys::StatusCreated`). It skips no entry of its
/// own.
impl ViewReader<EntryStatusByStatusCreated> for StatusCreatedRead {
    const MERGES: bool = true;
    const KEYS_ONLY: bool = true;
    const DROPS_ROWS: bool = false;
}
const _: () = check_reader::<EntryStatusByStatusCreated, StatusCreatedRead>();

/// `entry_by_status_transitioned/1`'s reader, as the creation-time one, by
/// transition time (`Keys::StatusTransitioned`).
impl ViewReader<EntryStatusByStatusTransitioned> for StatusTransitionedRead {
    const MERGES: bool = true;
    const KEYS_ONLY: bool = true;
    const DROPS_ROWS: bool = false;
}
const _: () = check_reader::<EntryStatusByStatusTransitioned, StatusTransitionedRead>();

/// The stage tables' reader takes each stage in key order and merges nothing:
/// the tables deliver no order. A covered query reads the stage records alone
/// (`EntryStatusAccess::Covered`), of exact copies only: the view declares no
/// metadata stored. It skips no entry of its own.
impl ViewReader<EntryByQueue> for StageReads {
    const MERGES: bool = false;
    const KEYS_ONLY: bool = true;
    const DROPS_ROWS: bool = false;
}
const _: () = check_reader::<EntryByQueue, StageReads>();

#[derive(derive_more::Debug)]
pub(crate) struct EntryStatusScanner;

impl ScanPartition for EntryStatusScanner {
    fn supports_primary_lookup(&self) -> bool {
        true
    }

    fn supports_index(&self, index: &str) -> bool {
        SysVqueueEntryStatusTable::declares_index(index)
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

impl EntryStatusScanner {
    fn prepare(
        &self,
        access: PrimaryRead,
        projection: SchemaRef,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        limit: Option<usize>,
        keys: &[KeyRange],
    ) -> anyhow::Result<Arc<dyn PreparedPartitionRead>> {
        // What the read selects: the predicate's rows, of the partition keys a
        // JOIN admits. Rows are checked against the predicate alone.
        let selecting = crate::selection::with_partition_keys(predicate.as_ref(), keys)?;
        // The partition keys it allows, such as those of the entry or queue IDs
        // the predicate names.
        let partition_keys = VqueueEntryStatus::candidate_shard_keys(selecting.as_slice())?;
        // The predicate's static conditions, column by column.
        let static_selection = || compile_selection::<VqueueEntryStatus>(selecting.as_ref());
        // The scan of the selection's keys: a scan's access, and an index
        // read's fallback, which reads the same rows.
        let scan = |selection: &Selection<VqueueEntryStatus>| -> anyhow::Result<_> {
            Ok(Arc::new(EntryStatusKeys::prepare(
                selection,
                &partition_keys,
            )?))
        };
        let access = match access {
            PrimaryRead::Scan => EntryStatusAccess::Scan(scan(&static_selection()?)?),
            PrimaryRead::Index(index) if index.name() == EntryStatusByStatusCreated::NAME => {
                // The planner's choice is fixed; the restriction is derived again
                // from the shipped predicate, and the predicate stays residual. A
                // partition that can't read the index scans with the same one.
                // The lanes are those of its alternatives, which the coordinator
                // counted.
                let restriction =
                    index_restriction::<EntryStatusByStatusCreated>(selecting.as_slice())?
                        .unwrap_or_else(|| Selection::Empty.into());
                let selection = static_selection()?;
                // An index key of another partition key is skipped before its
                // entry status is fetched.
                let read = Arc::new(
                    StatusCreatedRead::prepare(
                        &restriction,
                        index.direction::<StatusCreatedIndex>()?,
                    )?
                    .with_partition_keys(crate::selection::partition_key_filter(&partition_keys))
                    .with_deployment(pinned_deployment(&selection)),
                );
                let fallback = scan(&selection)?;
                // The coordinator and the worker read the same projection, so
                // they agree on a keys-only read.
                if covers::<StatusCreatedIndex>(&projection) {
                    EntryStatusAccess::Keys(Keys::StatusCreated { read, fallback })
                } else {
                    EntryStatusAccess::StatusCreated { read, fallback }
                }
            }
            PrimaryRead::Index(index) if index.name() == EntryStatusByStatusTransitioned::NAME => {
                // As for the creation index.
                let restriction =
                    index_restriction::<EntryStatusByStatusTransitioned>(selecting.as_slice())?
                        .unwrap_or_else(|| Selection::Empty.into());
                let selection = static_selection()?;
                // An index key of another partition key is skipped before its
                // entry status is fetched.
                let read = Arc::new(
                    StatusTransitionedRead::prepare(
                        &restriction,
                        index.direction::<StatusTransitionedIndex>()?,
                    )?
                    .with_partition_keys(crate::selection::partition_key_filter(&partition_keys))
                    .with_deployment(pinned_deployment(&selection)),
                );
                let fallback = scan(&selection)?;
                if covers::<StatusTransitionedIndex>(&projection) {
                    EntryStatusAccess::Keys(Keys::StatusTransitioned { read, fallback })
                } else {
                    EntryStatusAccess::StatusTransitioned { read, fallback }
                }
            }
            PrimaryRead::Index(index) if index.name() == EntryStatusByCreated::NAME => {
                // As for the status indexes, without lanes.
                let restriction = index_restriction::<EntryStatusByCreated>(selecting.as_slice())?
                    .unwrap_or_else(|| Selection::Empty.into());
                let read = Arc::new(
                    CreatedRead::prepare(restriction.union(), index.direction::<CreatedIndex>()?)?
                        .with_partition_keys(crate::selection::partition_key_filter(
                            &partition_keys,
                        )),
                );
                let fallback = scan(&static_selection()?)?;
                if covers::<CreatedIndex>(&projection) {
                    EntryStatusAccess::Keys(Keys::Created { read, fallback })
                } else {
                    EntryStatusAccess::Created { read, fallback }
                }
            }
            PrimaryRead::Index(index) => {
                anyhow::ensure!(
                    self.supports_index(index.name()),
                    "unsupported index '{}'",
                    index.name()
                );
                // The planner's choice is fixed; the restriction is derived again
                // from the shipped predicate, and the predicate stays residual.
                // The lane, the stage, is the only lane column: the union's
                // stages are those its alternatives admit.
                let restriction = index_restriction::<EntryByQueue>(selecting.as_slice())?
                    .unwrap_or_else(|| Selection::Empty.into());
                let reads = StageReads::prepare(restriction.union())?;
                if covers::<StageIndex>(&projection) {
                    // The stage records alone, values only for columns beyond
                    // their keys.
                    let values = projection.fields().iter().any(|field| {
                        !STAGE_KEY_COLUMNS.iter().any(|&column| {
                            VqueueEntryStatus::sql_name(column) == Some(field.name())
                        })
                    });
                    EntryStatusAccess::Covered(StageRowScan {
                        reads: Arc::new(reads),
                        values,
                    })
                } else {
                    // Fetched, after a check of the conditions the records
                    // answer themselves.
                    let reads = match covered_prefilter(predicate.as_ref(), &projection)? {
                        Some(prefilter) => reads.with_prefilter(prefilter),
                        None => reads,
                    };
                    EntryStatusAccess::Stages(Arc::new(reads))
                }
            }
            PrimaryRead::MultiGet(keys) => EntryStatusAccess::MultiGet(decode_keys(&keys)?.into()),
        };
        Ok(Arc::new(EntryStatusRead {
            projection,
            access,
            limit,
        }))
    }
}

/// The deployment every row of `selection` is pinned to, where one of its
/// conditions allows just one, such as `deployment = 'dp_…'` or a one-value
/// `IN` (also `IN ('dp_…', NULL)`, whose NULL matches nothing), which an
/// unpinned entry's NULL never matches: a status index read then opens only the
/// lanes that hold some of its entries. A list of several, or `OR deployment IS
/// NULL`, isn't checked: each deployment would cost the read its own counts'
/// keys, and unpinned entries have none.
fn pinned_deployment(selection: &Selection<VqueueEntryStatus>) -> Option<ReString> {
    let Selection::Predicates(predicates) = selection else {
        return None;
    };
    predicates
        .for_column(VqueueEntryStatusColumn::Deployment)
        .iter()
        .find_map(|clause| match clause {
            VqueueEntryStatusClause::Deployment(ValuePredicate::Equal(Some(deployment))) => {
                Some(deployment.clone())
            }
            VqueueEntryStatusClause::Deployment(ValuePredicate::In(deployments)) => {
                match deployments.as_slice() {
                    [Some(deployment), others @ ..]
                        if others
                            .iter()
                            .all(|other| other.as_ref() == Some(deployment)) =>
                    {
                        Some(deployment.clone())
                    }
                    _ => None,
                }
            }
            _ => None,
        })
}

#[derive(derive_more::Debug)]
struct EntryStatusRead {
    projection: SchemaRef,
    access: EntryStatusAccess,
    limit: Option<usize>,
}

#[derive(derive_more::Debug, Clone)]
enum EntryStatusAccess {
    Scan(#[debug(skip)] Arc<KeySelection<EntryStatusKey>>),
    MultiGet(Arc<[BaseEntryId]>),
    /// Statuses referenced by the stage tables, fetched.
    Stages(#[debug(skip)] Arc<StageReads>),
    /// The stage tables alone, for a query they cover ([`covers`]).
    Covered(#[debug(skip)] StageRowScan),
    /// Entries of some stages and statuses through `entry_by_status_created/1`,
    /// or the fallback scan.
    StatusCreated {
        #[debug(skip)]
        read: Arc<StatusCreatedRead>,
        #[debug(skip)]
        fallback: Arc<KeySelection<EntryStatusKey>>,
    },
    /// Entries of some stages and statuses through
    /// `entry_by_status_transitioned/1`, or the fallback scan.
    StatusTransitioned {
        #[debug(skip)]
        read: Arc<StatusTransitionedRead>,
        #[debug(skip)]
        fallback: Arc<KeySelection<EntryStatusKey>>,
    },
    /// Entries of every stage through `entry_by_created/1`, or the fallback
    /// scan.
    Created {
        #[debug(skip)]
        read: Arc<CreatedRead>,
        #[debug(skip)]
        fallback: Arc<KeySelection<EntryStatusKey>>,
    },
    /// An entry index's keys alone, for a query they cover, or the fallback
    /// scan.
    Keys(Keys),
}

/// A keys-only read of one of the entry indexes.
#[derive(derive_more::Debug, Clone)]
enum Keys {
    StatusCreated {
        #[debug(skip)]
        read: Arc<StatusCreatedRead>,
        #[debug(skip)]
        fallback: Arc<KeySelection<EntryStatusKey>>,
    },
    StatusTransitioned {
        #[debug(skip)]
        read: Arc<StatusTransitionedRead>,
        #[debug(skip)]
        fallback: Arc<KeySelection<EntryStatusKey>>,
    },
    Created {
        #[debug(skip)]
        read: Arc<CreatedRead>,
        #[debug(skip)]
        fallback: Arc<KeySelection<EntryStatusKey>>,
    },
}

impl Keys {
    /// The read of the keys, with the `targets` fields of each entry's target
    /// and, if `created_at`, its creation time, which the transition index's
    /// values hold and the others' keys.
    fn scan(
        self,
        execution: Arc<EntryIndexExecution>,
        targets: TargetFields,
        created_at: bool,
    ) -> EntryKeyScan {
        match self {
            Self::StatusCreated { read, fallback } => EntryKeyScan::StatusCreated {
                read,
                fallback,
                execution,
                targets,
            },
            Self::StatusTransitioned { read, fallback } => EntryKeyScan::StatusTransitioned {
                read,
                fallback,
                execution,
                targets,
                created_at,
            },
            Self::Created { read, fallback } => EntryKeyScan::Created {
                read,
                fallback,
                execution,
                targets,
            },
        }
    }
}

impl EntryStatusAccess {
    /// An entry index read in index order, which a partition may scan instead.
    fn ordered(&self) -> bool {
        matches!(
            self,
            Self::StatusCreated { .. }
                | Self::StatusTransitioned { .. }
                | Self::Created { .. }
                | Self::Keys(_)
        )
    }
}

impl PreparedPartitionRead for EntryStatusRead {
    fn capture_requirements(&self) -> restate_worker_api::PartitionCaptureRequirements {
        restate_worker_api::PartitionCaptureRequirements {
            storage: true,
            ..Default::default()
        }
    }

    /// An entry index read that scans instead loses its order. The read tells
    /// which path it took as it opens, before its first row.
    fn execute_in_order(
        &self,
        context: PartitionReadContext,
        batch_size: usize,
        metrics: ReadMetrics,
    ) -> anyhow::Result<(SendableRecordBatchStream, InOrder)> {
        if !self.access.ordered() {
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

    fn execute(
        &self,
        context: PartitionReadContext,
        batch_size: usize,
        metrics: ReadMetrics,
    ) -> anyhow::Result<SendableRecordBatchStream> {
        self.read(context, batch_size, metrics, None)
    }

    /// An entry index read can't where the index isn't Complete on the
    /// snapshot. The stage tables are always there.
    fn usable(&self, context: &PartitionReadContext) -> anyhow::Result<bool> {
        let unusable = match &self.access {
            EntryStatusAccess::StatusCreated { read, .. }
            | EntryStatusAccess::Keys(Keys::StatusCreated { read, .. }) => {
                read.unusable(context.storage()?)?
            }
            EntryStatusAccess::StatusTransitioned { read, .. }
            | EntryStatusAccess::Keys(Keys::StatusTransitioned { read, .. }) => {
                read.unusable(context.storage()?)?
            }
            EntryStatusAccess::Created { read, .. }
            | EntryStatusAccess::Keys(Keys::Created { read, .. }) => {
                read.unusable(context.storage()?)?
            }
            EntryStatusAccess::Scan(_)
            | EntryStatusAccess::MultiGet(_)
            | EntryStatusAccess::Stages(_)
            | EntryStatusAccess::Covered(_) => None,
        };
        Ok(unusable.is_none())
    }
}

impl EntryStatusRead {
    /// An entry index read tells `chosen` which path it takes.
    fn read(
        &self,
        context: PartitionReadContext,
        batch_size: usize,
        metrics: ReadMetrics,
        chosen: Option<tokio::sync::oneshot::Sender<EntryIndexPath>>,
    ) -> anyhow::Result<SendableRecordBatchStream> {
        // Each multi-get fetches at most one batch of rows' statuses, the batch
        // already lowered to a LIMIT the read is given: a bound per call, not
        // on all the read fetches.
        let Some(window) = NonZeroUsize::new(batch_size) else {
            anyhow::bail!("batch size must be positive");
        };
        let index_metrics = match &self.access {
            EntryStatusAccess::Stages(reads) if reads.prefiltered() => {
                Some(IndexMetrics::new(&metrics).with_rejections(&metrics))
            }
            EntryStatusAccess::Stages(_) => Some(IndexMetrics::new(&metrics)),
            _ => None,
        };
        let stage_metrics = matches!(self.access, EntryStatusAccess::Covered(_))
            .then(|| StageRowMetrics::new(&metrics));
        // What an entry index read did: its path and why, the runs it merged,
        // the index keys it went through, the statuses it fetched and the stale
        // references it skipped.
        let ordered = self.access.ordered().then(|| {
            let memory = context.retained_memory("entry index read");
            let reads = metrics.counter("entry_index_reads");
            let scans = metrics.counter("entry_index_scans");
            let not_complete = metrics.counter("entry_index_scans_not_complete");
            let too_many_runs = metrics.counter("entry_index_scans_too_many_runs");
            let runs = metrics.counter("entry_index_runs");
            let examined = metrics.counter("entry_index_keys_examined");
            let statuses = metrics.counter("entry_index_statuses");
            let skipped = metrics.counter("entry_index_skipped");
            let checks = metrics.counter("entry_index_deployment_checks");
            let gave_up = metrics.counter("entry_index_deployment_checks_gave_up");
            let count_keys = metrics.counter("entry_index_count_keys");
            let ruled_out = metrics.counter("entry_index_lanes_ruled_out");
            Arc::new(
                EntryIndexExecution::new(
                    memory,
                    move |path| {
                        match path {
                            EntryIndexPath::Index { runs: merged } => {
                                reads.add(1);
                                runs.add(merged);
                            }
                            EntryIndexPath::Scan(reason) => {
                                scans.add(1);
                                match reason {
                                    ScanReason::NotComplete | ScanReason::NotMigrated => {
                                        not_complete.add(1)
                                    }
                                    ScanReason::TooManyRuns => too_many_runs.add(1),
                                    // Only invocation-status reads check their
                                    // range, or compare a pinned key's statuses.
                                    ScanReason::WideRange | ScanReason::DenseKey => {}
                                }
                            }
                        }
                        if let Some(chosen) = chosen {
                            let _ = chosen.send(path);
                        }
                    },
                    move |fetched, keys| {
                        statuses.add(fetched);
                        examined.add(usize::try_from(keys).unwrap_or(usize::MAX));
                    },
                )
                .with_skipped(move |references| {
                    skipped.add(usize::try_from(references).unwrap_or(usize::MAX))
                })
                .with_deployment_check(move |check| {
                    checks.add(1);
                    gave_up.add(usize::from(check.gave_up));
                    count_keys.add(usize::try_from(check.count_keys).unwrap_or(usize::MAX));
                    ruled_out.add(check.lanes_ruled_out);
                }),
            )
        });
        let (store, executor) = context.storage_read()?;
        let (store, executor) = (store.clone(), executor.clone());
        let projection = Arc::clone(&self.projection);
        // Only a read that shows or filters on a target resolves the entries'.
        let targets = target_fields(&projection);
        // Nor does one decode a creation time it doesn't show or filter on.
        let created_at = VqueueEntryStatus::sql_name(VqueueEntryStatusColumn::CreatedAt)
            .is_some_and(|name| projection.column_with_name(name).is_some());
        let access = self.access.clone();
        let limit = self.limit;
        let mut stream = RecordBatchReceiverStream::builder(Arc::clone(&projection), 1);
        let tx = stream.tx();
        stream.spawn(async move {
            if limit == Some(0) {
                return Ok(());
            }
            let filter = match access {
                EntryStatusAccess::Keys(keys) => {
                    let Some(execution) = ordered else {
                        return datafusion::common::internal_err!(
                            "an entry index read has no execution"
                        );
                    };
                    return scan_rows_into::<EntryKeyRecords, VqueueEntryStatus, _>(
                        store,
                        &executor,
                        Arc::new(keys.scan(execution, targets, created_at)),
                        BatchSink::new(
                            Batches::<VqueueEntryStatus>::new(
                                projection,
                                batch_size,
                                limit,
                                metrics.elapsed_compute,
                            ),
                            tx.clone(),
                        ),
                        move |row, batches: &mut Batches<VqueueEntryStatus>| {
                            if let ControlFlow::Break(result) = batches.append_with(|builder| {
                                append_index_key_row(builder, &row);
                                Ok(())
                            }) {
                                result?;
                            }
                            Ok(())
                        },
                    )
                    .await;
                }
                EntryStatusAccess::Covered(scan) => {
                    let Some(counters) = stage_metrics else {
                        return datafusion::common::internal_err!("a covered read has no metrics");
                    };
                    return scan_rows_into::<CountedStageRowRecords, VqueueEntryStatus, _>(
                        store,
                        &executor,
                        Arc::new(CountedStageRowScan {
                            scan,
                            metrics: counters,
                        }),
                        BatchSink::new(
                            Batches::<VqueueEntryStatus>::new(
                                projection,
                                batch_size,
                                limit,
                                metrics.elapsed_compute,
                            ),
                            tx.clone(),
                        ),
                        move |(id, row), batches: &mut Batches<VqueueEntryStatus>| {
                            let state = row.value.as_ref().map(|value| EntryState {
                                status: value.status,
                                metadata: &value.metadata,
                                stats: &value.stats,
                            });
                            let place = EntryPlace {
                                qid: &row.qid,
                                stage: row.stage,
                                has_lock: row.has_lock,
                                next_run_at: row.run_at,
                                seq: row.seq,
                            };
                            if let ControlFlow::Break(result) = batches.append_with(|builder| {
                                append_entry_row(builder, &id, &place, state.as_ref(), None);
                                Ok(())
                            }) {
                                result?;
                            }
                            Ok(())
                        },
                    )
                    .await;
                }
                EntryStatusAccess::MultiGet(keys) => {
                    let ownership = store.partition_key_range();
                    if keys
                        .iter()
                        .any(|id| !ownership.contains(&id.partition_key()))
                    {
                        return datafusion::common::exec_err!(
                            "primary keys are outside their partition"
                        );
                    }
                    EntryStatusScan::Filter(ScanEntryIdFilter::EntryIdSet(
                        keys.iter().copied().collect(),
                    ))
                }
                // The cursor intersects the selection with the snapshot's ownership.
                EntryStatusAccess::Scan(request) => EntryStatusScan::Keys(request),
                EntryStatusAccess::Stages(reads) => EntryStatusScan::Stages(reads),
                EntryStatusAccess::StatusCreated { read, fallback } => {
                    let Some(execution) = ordered else {
                        return datafusion::common::internal_err!(
                            "an entry index read has no execution"
                        );
                    };
                    EntryStatusScan::StatusCreated {
                        read,
                        fallback,
                        execution,
                    }
                }
                EntryStatusAccess::StatusTransitioned { read, fallback } => {
                    let Some(execution) = ordered else {
                        return datafusion::common::internal_err!(
                            "an entry index read has no execution"
                        );
                    };
                    EntryStatusScan::StatusTransitioned {
                        read,
                        fallback,
                        execution,
                    }
                }
                EntryStatusAccess::Created { read, fallback } => {
                    let Some(execution) = ordered else {
                        return datafusion::common::internal_err!(
                            "an entry index read has no execution"
                        );
                    };
                    EntryStatusScan::Created {
                        read,
                        fallback,
                        execution,
                    }
                }
            };
            scan_rows_into::<CountedEntryStatusRecords, VqueueEntryStatus, _>(
                store,
                &executor,
                Arc::new(CountedEntryStatusScan {
                    scan: filter,
                    metrics: index_metrics,
                    window,
                    targets,
                }),
                BatchSink::new(
                    Batches::<VqueueEntryStatus>::new(
                        projection,
                        batch_size,
                        limit,
                        metrics.elapsed_compute,
                    ),
                    tx.clone(),
                ),
                move |(id, header, target), batches: &mut Batches<VqueueEntryStatus>| {
                    batches.set_record(&id);
                    if let ControlFlow::Break(result) = batches.append_with(|builder| {
                        append_vqueue_entry_status_row(builder, &id, &header, target);
                        Ok(())
                    }) {
                        result?;
                    }
                    Ok(())
                },
            )
            .await
        });
        Ok(stream.build())
    }
}

/// Leaf metrics of an index read. Rows produced are the leaf's `output_rows`.
#[derive(Clone)]
pub(crate) struct IndexMetrics {
    /// Index keys evaluated by navigation, including rejected keys.
    keys_visited: Count,
    /// Index keys accepted by navigation: references to primary records.
    references: Count,
    /// Distinct primary keys requested by lookups.
    primary_fetched: Count,
    /// References without a primary record.
    primary_missing: Count,
    /// References whose primary record names another tuple or incarnation.
    primary_mismatched: Count,
    /// Index keys a prefilter rejected before their primary records were
    /// fetched, for reads with one.
    rejected: Option<Count>,
}

impl IndexMetrics {
    fn new(metrics: &ReadMetrics) -> Self {
        Self {
            keys_visited: metrics.counter("index_keys_visited"),
            references: metrics.counter("index_references"),
            primary_fetched: metrics.counter("primary_keys_fetched"),
            primary_missing: metrics.counter("primary_missing"),
            primary_mismatched: metrics.counter("primary_mismatched"),
            rejected: None,
        }
    }

    /// Also counts the keys a prefilter rejects.
    fn with_rejections(self, metrics: &ReadMetrics) -> Self {
        Self {
            rejected: Some(metrics.counter("index_keys_rejected")),
            ..self
        }
    }
}

/// Records an index read's work when the cursor is dropped, which also covers
/// reads stopped early by a limit, a closed consumer or cancellation.
pub(crate) struct CountedCursor {
    cursor: EntryStatusCursor,
    metrics: Option<IndexMetrics>,
}

impl Drop for CountedCursor {
    fn drop(&mut self) {
        if let (Some(metrics), Some(counters)) = (&self.metrics, self.cursor.stage_counters()) {
            metrics.keys_visited.add(counters.visited as usize);
            metrics.references.add(counters.references as usize);
            metrics.primary_fetched.add(counters.fetched as usize);
            metrics.primary_missing.add(counters.missing as usize);
            metrics.primary_mismatched.add(counters.mismatched as usize);
            if let Some(rejected) = &metrics.rejected {
                rejected.add(counters.rejected as usize);
            }
        }
    }
}

impl ReadCursor<CountedEntryStatusRecords> for CountedCursor {
    fn advance(&mut self) -> restate_storage_api::Result<CursorStep> {
        self.cursor.advance()
    }

    fn current(
        &self,
    ) -> restate_storage_api::Result<(BaseEntryId, RawStatusHeaderRef<'_>, Option<&EntryTarget>)>
    {
        let (id, header) = self.cursor.current()?;
        Ok((id, header, self.cursor.target()))
    }
}

/// Entry statuses read through a [`CountedCursor`], so that the query IO pool's
/// worker, which opens and drives the cursor, still records an index read's
/// counters when it drops it. Each with its target, if the read resolves them.
pub(crate) struct CountedEntryStatusRecords;

impl Table for CountedEntryStatusRecords {
    type Record<'a> = (BaseEntryId, RawStatusHeaderRef<'a>, Option<&'a EntryTarget>);
    type Scan = CountedEntryStatusScan;
}

/// An entry-status request, with the metrics its cursor records.
#[derive(Clone)]
pub(crate) struct CountedEntryStatusScan {
    scan: EntryStatusScan,
    metrics: Option<IndexMetrics>,
    /// The most statuses one multi-get fetches: the query's row batch size.
    window: NonZeroUsize,
    /// Whether the read resolves each entry's target.
    targets: TargetFields,
}

impl CursorScan<CountedEntryStatusRecords> for ReadSnapshot {
    type Cursor = CountedCursor;

    fn scan_cursor(
        &self,
        request: Arc<CountedEntryStatusScan>,
    ) -> restate_storage_api::Result<CountedCursor> {
        let CountedEntryStatusScan {
            scan,
            metrics,
            window,
            targets,
        } = Arc::unwrap_or_clone(request);
        let cursor = if targets.any() {
            self.entry_status_cursor_with_targets(scan, window, targets)?
        } else {
            self.entry_status_cursor_with_window(scan, window)?
        };
        Ok(CountedCursor { cursor, metrics })
    }
}

/// Leaf metrics of a covered read of the stage tables. Rows produced are the
/// leaf's `output_rows`.
#[derive(Clone)]
pub(crate) struct StageRowMetrics {
    /// Stage keys evaluated by navigation, including rejected keys.
    keys_visited: Count,
    /// Stage values decoded.
    values_decoded: Count,
}

impl StageRowMetrics {
    fn new(metrics: &ReadMetrics) -> Self {
        Self {
            keys_visited: metrics.counter("stage_keys_visited"),
            values_decoded: metrics.counter("stage_values_decoded"),
        }
    }
}

/// Records a covered read's work when the cursor is dropped, which also covers
/// reads stopped early by a limit, a closed consumer or cancellation.
pub(crate) struct CountedStageRows {
    cursor: StageRowsCursor,
    metrics: StageRowMetrics,
}

impl Drop for CountedStageRows {
    fn drop(&mut self) {
        let counters = self.cursor.counters();
        let count = |value: u64| usize::try_from(value).unwrap_or(usize::MAX);
        self.metrics.keys_visited.add(count(counters.visited));
        self.metrics.values_decoded.add(count(counters.values));
    }
}

impl ReadCursor<CountedStageRowRecords> for CountedStageRows {
    fn advance(&mut self) -> restate_storage_api::Result<CursorStep> {
        self.cursor.advance()
    }

    fn current(&self) -> restate_storage_api::Result<<StageRowRecords as Table>::Record<'_>> {
        self.cursor.current()
    }
}

/// Stage records read through [`CountedStageRows`], so that the query IO pool's
/// worker, which opens and drives the cursor, records the read's counters when
/// it drops it.
pub(crate) struct CountedStageRowRecords;

impl Table for CountedStageRowRecords {
    type Record<'a> = <StageRowRecords as Table>::Record<'a>;
    type Scan = CountedStageRowScan;
}

/// A covered stage-record request, with the metrics its cursor records.
pub(crate) struct CountedStageRowScan {
    scan: StageRowScan,
    metrics: StageRowMetrics,
}

impl CursorScan<CountedStageRowRecords> for ReadSnapshot {
    type Cursor = CountedStageRows;

    fn scan_cursor(
        &self,
        request: Arc<CountedStageRowScan>,
    ) -> restate_storage_api::Result<CountedStageRows> {
        Ok(CountedStageRows {
            cursor: <Self as CursorScan<StageRowRecords>>::scan_cursor(
                self,
                Arc::new(request.scan.clone()),
            )?,
            metrics: request.metrics.clone(),
        })
    }
}
