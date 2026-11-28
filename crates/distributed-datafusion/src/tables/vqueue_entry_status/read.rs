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
use std::ops::{Bound, ControlFlow, RangeBounds};
use std::sync::Arc;

use bilrost::{Message, OwnedMessage};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_expr::conjunction_opt;
use datafusion::physical_expr::utils::{collect_columns, split_conjunction};
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::metrics::Count;
use datafusion::physical_plan::stream::RecordBatchReceiverStream;

use restate_partition_store::ReadSnapshot;
use restate_partition_store::index::RegisteredIndex;
use restate_partition_store::invocation_status_table::{
    EntryIndexExecution, EntryIndexPath, ScanReason,
};
use restate_partition_store::keys::selection::KeySelection;
use restate_partition_store::vqueue_table::{
    CreatedRead, EntryByCreated as StoredCreated, EntryByStatusCreated as StoredStatusCreated,
    EntryByStatusCreatedKey, EntryByStatusTransitioned as StoredStatusTransitioned,
    EntryByStatusTransitionedKey, EntryKeyRecords, EntryKeyScan, EntryStatusCursor, EntryStatusKey,
    EntryStatusKeys, EntryStatusRecords, EntryStatusScan, StagePrefilter, StageReads,
    StageRowRecords, StageRowScan, StageRowsCursor, StatusCreatedRead, StatusTransitionedRead,
};
use restate_storage_api::vqueue_table::Stage;
use restate_storage_api::vqueue_table::filters::ScanEntryIdFilter;
use restate_storage_query_api::scan::{CursorScan, CursorStep, ReadCursor, Table};
use restate_storage_query_api::schema::index::index_restriction;
use restate_storage_query_api::selection::domain::Domain;
use restate_storage_query_api::selection::{Selection, ValuePredicate};
use restate_storage_query_api::tables::index::{
    EntryByQueue, EntryByQueueDomains, EntryStatusByCreated, EntryStatusByCreatedDomains,
    EntryStatusByStatusCreated, EntryStatusByStatusCreatedDomains, EntryStatusByStatusTransitioned,
    EntryStatusByStatusTransitionedDomains,
};
use restate_storage_query_api::tables::vqueue_entry_status::{
    VqueueEntryStatus, VqueueEntryStatusColumn,
};
use restate_storage_query_api::{LogicalSchema, RowSink, SelectionSchema};
use restate_types::SemanticRestateVersion;
use restate_types::config::Configuration;
use restate_types::identifiers::{BaseEntryId, PartitionKey};
use restate_types::sharding::KeyRange;
use restate_types::vqueues::{EntryId, EntryKind};

use crate::access::{
    CompleteIndex, IndexOrder, PrimaryKeys, PrimaryRead, PrimarySelection, ViewReader,
    check_reader, covers,
};
use crate::batches::{BatchSink, Batches, scan_rows_into};
use crate::distributed::emission::emission_filter;
use crate::schema_scan::compile_selection;
use crate::table_providers::{
    InOrder, PartitionReadContext, PreparedPartitionRead, ReadMetrics, ScanPartition,
};

use super::row::{
    EntryPlace, EntryState, append_entry_row, append_index_key_row, append_vqueue_entry_status_row,
    covered_row,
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

/// The columns a stage record holds exactly as its entry status does: its
/// key's, and its value's status and statistics, which the scheduler writes
/// with every stage change. Not the metadata (deployment, needed memory, retry
/// counts): the scheduler doesn't rewrite the record when only that changes.
const STAGE_COVERS: &[VqueueEntryStatusColumn] = &[
    VqueueEntryStatusColumn::PartitionKey,
    VqueueEntryStatusColumn::EntryId,
    VqueueEntryStatusColumn::VqueueId,
    VqueueEntryStatusColumn::Stage,
    VqueueEntryStatusColumn::Status,
    VqueueEntryStatusColumn::HasLock,
    VqueueEntryStatusColumn::NextAt,
    VqueueEntryStatusColumn::SequenceNumber,
    VqueueEntryStatusColumn::EntryKind,
    VqueueEntryStatusColumn::CreatedAt,
    VqueueEntryStatusColumn::TransitionedAt,
    VqueueEntryStatusColumn::NumAttempts,
    VqueueEntryStatusColumn::NumErrors,
    VqueueEntryStatusColumn::NumPauses,
    VqueueEntryStatusColumn::NumSuspensions,
    VqueueEntryStatusColumn::NumYields,
    VqueueEntryStatusColumn::FirstAttemptAt,
    VqueueEntryStatusColumn::LatestAttemptAt,
    VqueueEntryStatusColumn::FirstRunnableAt,
    VqueueEntryStatusColumn::LatestAttemptBlockedOnInvokerConcurrency,
    VqueueEntryStatusColumn::LatestAttemptBlockedOnThrottlingRules,
    VqueueEntryStatusColumn::LatestAttemptBlockedOnInvokerThrottling,
    VqueueEntryStatusColumn::LatestAttemptBlockedOnInvokerMemory,
    VqueueEntryStatusColumn::LatestAttemptBlockedOnConcurrencyRules,
    VqueueEntryStatusColumn::LatestAttemptBlockedOnLock,
    VqueueEntryStatusColumn::LatestAttemptBlockedOnDeploymentConcurrency,
    VqueueEntryStatusColumn::TotalBlockedOnInvokerConcurrency,
    VqueueEntryStatusColumn::TotalBlockedOnThrottlingRules,
    VqueueEntryStatusColumn::TotalBlockedOnInvokerThrottling,
    VqueueEntryStatusColumn::TotalBlockedOnInvokerMemory,
    VqueueEntryStatusColumn::TotalBlockedOnConcurrencyRules,
    VqueueEntryStatusColumn::TotalBlockedOnLock,
    VqueueEntryStatusColumn::TotalBlockedOnDeploymentConcurrency,
    VqueueEntryStatusColumn::CanonicalId,
];

/// Of [`STAGE_COVERS`], the columns of the stage key: a covered read of only
/// these decodes no stage value.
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

/// The query's conditions on columns a stage record holds exactly
/// ([`STAGE_COVERS`]), as a check of the record before its status is fetched:
/// only the conjuncts that read no other column are checked, which every row
/// the query keeps passes. `None` without such conditions, or if any part of
/// the predicate, over `schema`, could fail: a rejected record must still reach
/// a failing condition, as it does when every status is fetched (see
/// [`emission`](crate::distributed::emission)). `None` too if none of them
/// reads the record's value: navigation applies most conditions on the key
/// (queue, stage, lock, run time, sequence, IDs), so such a check would decode
/// every value to reject little more. One navigation doesn't apply, such as on
/// the entry kind, is then left to the fetched statuses.
pub(super) fn covered_prefilter(
    predicate: Option<&Arc<dyn PhysicalExpr>>,
    schema: &Schema,
) -> anyhow::Result<Option<StagePrefilter>> {
    let Some(predicate) =
        predicate.filter(|predicate| emission_filter(predicate, schema).is_some())
    else {
        return Ok(None);
    };
    let names = |columns: &[VqueueEntryStatusColumn]| -> Vec<&str> {
        columns
            .iter()
            .filter_map(|&column| VqueueEntryStatus::sql_name(column))
            .collect()
    };
    let (covered, keys) = (names(STAGE_COVERS), names(STAGE_KEY_COLUMNS));
    let conjuncts: Vec<_> = split_conjunction(predicate)
        .into_iter()
        .filter(|conjunct| {
            collect_columns(conjunct)
                .iter()
                .all(|column| covered.contains(&column.name()))
        })
        .cloned()
        .collect();
    let reads_values = conjuncts.iter().any(|conjunct| {
        collect_columns(conjunct)
            .iter()
            .any(|column| !keys.contains(&column.name()))
    });
    let Some(conjuncts) = conjunction_opt(conjuncts).filter(|_| reads_values) else {
        return Ok(None);
    };
    let selection = compile_selection::<VqueueEntryStatus>(Some(&conjuncts))?;
    if matches!(selection, Selection::All) {
        return Ok(None);
    }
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

/// The scheduler's stage tables, read as `vqueue_stages` for a finite set
/// of queues. They hold exactly one key per current entry status, maintained
/// unconditionally by the scheduler. A conservative policy: a queue's entries
/// are taken to be few, which is not a measurement.
pub(crate) struct QueueIndex;

impl CompleteIndex for QueueIndex {
    type Index = EntryByQueue;
    /// The stage tables are always maintained; V2 reads them as an index from
    /// v1.8.2, its first release.
    const INTRODUCED: SemanticRestateVersion = SemanticRestateVersion::new(1, 8, 2);

    const COVERS: &'static [VqueueEntryStatusColumn] = STAGE_COVERS;

    fn useful(restriction: &EntryByQueueDomains) -> bool {
        matches!(
            restriction.vqueue_id.to_predicate(),
            Some(ValuePredicate::In(_))
        )
    }
}

/// The stage tables again, for a finite set of stages, when no other index fits
/// ([`StatusCreatedIndex`] reads stages in creation order). A read that fetches
/// statuses avoids `finished`, which retains most entries and would be fetched
/// by random lookups; a covered read fetches none, so it reads any stages. A
/// query without a stage or queue restriction doesn't read them: the stage
/// tables hold the same entries, but only under the scheduler's stage/status
/// correspondence, which every stage-table read relies on.
pub(crate) struct StageIndex;

impl CompleteIndex for StageIndex {
    type Index = EntryByQueue;
    const INTRODUCED: SemanticRestateVersion = QueueIndex::INTRODUCED;

    const COVERS: &'static [VqueueEntryStatusColumn] = STAGE_COVERS;

    fn useful(restriction: &EntryByQueueDomains) -> bool {
        matches!(
            restriction.stage.to_predicate(),
            Some(ValuePredicate::In(stages)) if !stages.is_empty() && !stages.contains(&Stage::Finished)
        )
    }

    fn useful_covered(restriction: &EntryByQueueDomains) -> bool {
        // An unrestricted stage is every value the column can take.
        matches!(
            restriction.stage.to_predicate(),
            Some(ValuePredicate::In(stages))
                if !stages.is_empty() && stages.len() < Stage::VALUES.len()
        )
    }
}

/// Entries of some stages and statuses, newest created first, through
/// `entry_by_status_created/1`, as the UI's invocation list asks:
///
/// ```sql
/// SELECT v.entry_id AS id FROM sys_vqueues v
/// WHERE v.stage = 'finished' AND v.status IN ('succeeded', 'failed', 'cancelled', 'killed')
/// ORDER BY v.created_at DESC NULLS LAST LIMIT 250
/// ```
///
/// Each stage and status is a lane, read newest created first and merged with
/// the others, so the read stops after the page's entries instead of reading
/// every entry of the stage. Ascending, the index is read backwards.
pub(crate) struct StatusCreatedIndex;

impl CompleteIndex for StatusCreatedIndex {
    type Index = EntryStatusByStatusCreated;
    const INTRODUCED: SemanticRestateVersion = <StoredStatusCreated as RegisteredIndex>::INTRODUCED;
    /// The lanes merge by creation time, newest first. The index keeps the
    /// full timestamp, whose millisecond is the entry's `created_at`: the read
    /// checks that for every row.
    ///
    /// `created_at` is never NULL: every entry has a creation time, and the row
    /// writer always sets it (`row.rs`).
    const ORDERING: &'static [IndexOrder<VqueueEntryStatusColumn>] = &[IndexOrder {
        column: VqueueEntryStatusColumn::CreatedAt,
        options: SortOptions {
            descending: true,
            nulls_first: false,
        },
        never_null: true,
    }];

    /// Only where this coordinator reads indexes, and only if the stage and
    /// status leave fewer lanes than all of them.
    fn useful(restriction: &EntryStatusByStatusCreatedDomains) -> bool {
        index_reads()
            && EntryByStatusCreatedKey::entry_lanes(&restriction.to_selection()).count()
                < EntryByStatusCreatedKey::entry_lanes(&Selection::All).count()
    }

    /// The columns of the index's keys: a query that needs no other reads the
    /// keys alone, fetching no status.
    const COVERS: &'static [VqueueEntryStatusColumn] =
        &status_covers(VqueueEntryStatusColumn::CreatedAt);

    /// For a query that reads the keys alone without a supported demand, only
    /// where the query restricts the creation time to points or from below, a
    /// window since some time: the read visits only the hours since then. An
    /// upper bound alone keeps the existing access selection, as do other such
    /// queries. A selection policy, not a cost estimate; an ordered demand the
    /// index serves stays eligible whatever the time restriction.
    fn useful_covered(restriction: &EntryStatusByStatusCreatedDomains) -> bool {
        index_reads() && since(restriction.created_at.to_predicate())
    }

    const NEEDS_ORDERED_DEMAND: bool = true;

    /// A LIMIT without an ORDER BY, such as the UI's failed entries of a
    /// deployment, reads the lanes its stages and statuses leave and stops at
    /// the LIMIT, as [`Self::useful`] requires fewer lanes than all of them:
    ///
    /// ```sql
    /// SELECT v.entry_id AS id FROM sys_vqueues v
    /// WHERE v.stage = 'finished' AND v.status IN ('failed')
    ///   AND v.deployment IN ('dp_…') LIMIT 250
    /// ```
    fn useful_unordered(restriction: &EntryStatusByStatusCreatedDomains) -> bool {
        Self::useful(restriction)
    }
}

/// Entries of some stages and statuses, newest transitioned first, through
/// `entry_by_status_transitioned/1`: as [`StatusCreatedIndex`], by the time
/// each entry entered its stage, and for a window of those times, only the
/// hours that may hold it. Finished entries newest finished first read their
/// stage's lanes:
///
/// ```sql
/// SELECT … FROM sys_vqueue_entry_status
/// WHERE stage = 'finished' [AND status IN ('failed', 'killed')]
/// ORDER BY transitioned_at DESC
/// LIMIT 50
/// ```
pub(crate) struct StatusTransitionedIndex;

impl CompleteIndex for StatusTransitionedIndex {
    type Index = EntryStatusByStatusTransitioned;
    const INTRODUCED: SemanticRestateVersion =
        <StoredStatusTransitioned as RegisteredIndex>::INTRODUCED;
    /// The lanes merge by the time each entry entered its stage, newest first.
    /// The index keeps the full timestamp, whose millisecond is the entry's
    /// `transitioned_at`: the read checks that for every row.
    ///
    /// `transitioned_at` is never NULL: every entry has a transition time from
    /// its creation on, and the row writer always sets it (`row.rs`).
    const ORDERING: &'static [IndexOrder<VqueueEntryStatusColumn>] = &[IndexOrder {
        column: VqueueEntryStatusColumn::TransitionedAt,
        options: SortOptions {
            descending: true,
            nulls_first: false,
        },
        never_null: true,
    }];

    /// As [`StatusCreatedIndex::useful`].
    fn useful(restriction: &EntryStatusByStatusTransitionedDomains) -> bool {
        index_reads()
            && EntryByStatusTransitionedKey::entry_lanes(&restriction.to_selection()).count()
                < EntryByStatusTransitionedKey::entry_lanes(&Selection::All).count()
    }

    /// As [`StatusCreatedIndex::COVERS`].
    const COVERS: &'static [VqueueEntryStatusColumn] =
        &status_covers(VqueueEntryStatusColumn::TransitionedAt);

    /// As [`StatusCreatedIndex::useful_covered`], by transition time.
    fn useful_covered(restriction: &EntryStatusByStatusTransitionedDomains) -> bool {
        index_reads() && since(restriction.transitioned_at.to_predicate())
    }

    const NEEDS_ORDERED_DEMAND: bool = true;
}

/// Entries of every stage, newest created first, through `entry_by_created/1`,
/// which holds a key for every entry, as the UI's entry list asks:
///
/// ```sql
/// SELECT v.entry_id AS id FROM sys_vqueues v
/// ORDER BY v.created_at DESC NULLS LAST LIMIT 250
/// ```
///
/// Each partition merges one creation hour's runs at a time, a run per
/// service, so the read stops after the page's entries instead of reading
/// every entry status. Ascending, the index is read backwards. The same rule
/// as for invocations (`sys_invocation_status`'s creation index): read for any
/// query that asks for this order, its other conditions checked on each entry
/// read. A stage or status condition reads a status index first, whose lanes
/// hold only the entries it may match.
pub(crate) struct CreatedIndex;

impl CompleteIndex for CreatedIndex {
    type Index = EntryStatusByCreated;
    const INTRODUCED: SemanticRestateVersion = <StoredCreated as RegisteredIndex>::INTRODUCED;
    /// As [`StatusCreatedIndex::ORDERING`]: the runs merge by creation time.
    const ORDERING: &'static [IndexOrder<VqueueEntryStatusColumn>] = StatusCreatedIndex::ORDERING;

    /// Wherever this coordinator reads indexes: the index holds every entry.
    fn useful(_restriction: &EntryStatusByCreatedDomains) -> bool {
        index_reads()
    }

    /// The columns of the index's keys, each entry's ID and creation time: a
    /// query that needs no other reads the keys alone, fetching no status.
    const COVERS: &'static [VqueueEntryStatusColumn] = &[
        VqueueEntryStatusColumn::PartitionKey,
        VqueueEntryStatusColumn::EntryId,
        VqueueEntryStatusColumn::CanonicalId,
        VqueueEntryStatusColumn::SequenceNumber,
        VqueueEntryStatusColumn::EntryKind,
        VqueueEntryStatusColumn::CreatedAt,
    ];

    const NEEDS_ORDERED_DEMAND: bool = true;

    /// A LIMIT without an ORDER BY reads the newest matches and stops, where
    /// the query restricts the creation time: the read visits only the hours
    /// that may hold it. Without one, the scan, which stops at the LIMIT too,
    /// reads instead.
    fn useful_unordered(restriction: &EntryStatusByCreatedDomains) -> bool {
        restriction.created_at.to_predicate().is_some() && Self::useful(restriction)
    }
}

/// The columns a status index's keys hold, `time` being the index's: written
/// from them as from an entry status ([`append_index_key_row`]).
const fn status_covers(time: VqueueEntryStatusColumn) -> [VqueueEntryStatusColumn; 8] {
    [
        VqueueEntryStatusColumn::PartitionKey,
        VqueueEntryStatusColumn::EntryId,
        VqueueEntryStatusColumn::CanonicalId,
        VqueueEntryStatusColumn::SequenceNumber,
        VqueueEntryStatusColumn::EntryKind,
        VqueueEntryStatusColumn::Stage,
        VqueueEntryStatusColumn::Status,
        time,
    ]
}

/// Whether a time predicate bounds the times from below: points, or a range
/// with a lower end.
fn since<V>(predicate: Option<ValuePredicate<V>>) -> bool {
    match predicate {
        Some(ValuePredicate::Equal(_) | ValuePredicate::In(_)) => true,
        Some(ValuePredicate::Range { lower, .. }) => !matches!(lower, Bound::Unbounded),
        None => false,
    }
}

/// Whether this coordinator reads indexes: `experimental-enable-indexes`, and
/// not `admin.query-engine.disable-index-reads`.
fn index_reads() -> bool {
    Configuration::pinned().index_reads_enabled()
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
impl ViewReader for CreatedRead {
    type View = EntryStatusByCreated;
    const MERGES: bool = true;
    const KEYS_ONLY: bool = true;
    const DROPS_ROWS: bool = false;
}
const _: () = check_reader::<CreatedRead>();

/// The stage tables' reader takes each stage in key order and merges nothing:
/// the tables deliver no order. A covered query reads the stage records alone
/// (`EntryStatusAccess::Covered`). It skips no entry of its own.
impl ViewReader for StageReads {
    type View = EntryByQueue;
    const MERGES: bool = false;
    const KEYS_ONLY: bool = true;
    const DROPS_ROWS: bool = false;
}
const _: () = check_reader::<StageReads>();

#[derive(derive_more::Debug)]
pub(crate) struct EntryStatusScanner;

impl ScanPartition for EntryStatusScanner {
    fn supports_primary_lookup(&self) -> bool {
        true
    }

    fn supports_index(&self, index: &str) -> bool {
        index == EntryByQueue::NAME
            || index == EntryStatusByStatusCreated::NAME
            || index == EntryStatusByStatusTransitioned::NAME
            || index == EntryStatusByCreated::NAME
    }

    fn prepare_read(
        self: Arc<Self>,
        access: PrimaryRead,
        projection: SchemaRef,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        limit: Option<usize>,
    ) -> anyhow::Result<Arc<dyn PreparedPartitionRead>> {
        // The partition keys the predicate allows, such as those of the entry or
        // queue IDs it names.
        let partition_keys = VqueueEntryStatus::candidate_shard_keys(predicate.as_slice())?;
        // The scan of the predicate's keys: a scan's access, and an index read's
        // fallback, which reads the same rows.
        let scan = || -> anyhow::Result<_> {
            Ok(Arc::new(EntryStatusKeys::prepare(
                &compile_selection::<VqueueEntryStatus>(predicate.as_ref())?,
                &partition_keys,
            )?))
        };
        let access = match access {
            PrimaryRead::Scan => EntryStatusAccess::Scan(scan()?),
            PrimaryRead::Index(index) if index.name() == EntryStatusByStatusCreated::NAME => {
                // The planner's choice is fixed; the restriction is derived again
                // from the shipped predicate, and the predicate stays residual. A
                // partition that can't read the index scans with the same one.
                let selection =
                    index_restriction::<EntryStatusByStatusCreated>(predicate.as_slice())?
                        .map_or(Selection::Empty, |domains| domains.to_selection());
                // An index key of another partition key is skipped before its
                // entry status is fetched.
                let read = Arc::new(
                    StatusCreatedRead::prepare(
                        &selection,
                        index.direction::<StatusCreatedIndex>()?,
                    )?
                    .with_partition_keys(crate::selection::partition_key_filter(&partition_keys)),
                );
                let fallback = scan()?;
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
                let selection =
                    index_restriction::<EntryStatusByStatusTransitioned>(predicate.as_slice())?
                        .map_or(Selection::Empty, |domains| domains.to_selection());
                // An index key of another partition key is skipped before its
                // entry status is fetched.
                let read = Arc::new(
                    StatusTransitionedRead::prepare(
                        &selection,
                        index.direction::<StatusTransitionedIndex>()?,
                    )?
                    .with_partition_keys(crate::selection::partition_key_filter(&partition_keys)),
                );
                let fallback = scan()?;
                if covers::<StatusTransitionedIndex>(&projection) {
                    EntryStatusAccess::Keys(Keys::StatusTransitioned { read, fallback })
                } else {
                    EntryStatusAccess::StatusTransitioned { read, fallback }
                }
            }
            PrimaryRead::Index(index) if index.name() == EntryStatusByCreated::NAME => {
                // As for the status indexes.
                let selection = index_restriction::<EntryStatusByCreated>(predicate.as_slice())?
                    .map_or(Selection::Empty, |domains| domains.to_selection());
                let read = Arc::new(
                    CreatedRead::prepare(&selection, index.direction::<CreatedIndex>()?)?
                        .with_partition_keys(crate::selection::partition_key_filter(
                            &partition_keys,
                        )),
                );
                let fallback = scan()?;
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
                let selection = index_restriction::<EntryByQueue>(predicate.as_slice())?
                    .map_or(Selection::Empty, |domains| domains.to_selection());
                let reads = StageReads::prepare(&selection)?;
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
    /// The stage tables alone, for a query they cover ([`StageIndex::COVERS`]).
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
    fn scan(self, execution: Arc<EntryIndexExecution>) -> EntryKeyScan {
        match self {
            Self::StatusCreated { read, fallback } => EntryKeyScan::StatusCreated {
                read,
                fallback,
                execution,
            },
            Self::StatusTransitioned { read, fallback } => EntryKeyScan::StatusTransitioned {
                read,
                fallback,
                execution,
            },
            Self::Created { read, fallback } => EntryKeyScan::Created {
                read,
                fallback,
                execution,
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
                }),
            )
        });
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
                EntryStatusAccess::Keys(keys) => {
                    let Some(execution) = ordered else {
                        return datafusion::common::internal_err!(
                            "an entry index read has no execution"
                        );
                    };
                    return scan_rows_into::<EntryKeyRecords, VqueueEntryStatus, _>(
                        store,
                        &executor,
                        Arc::new(keys.scan(execution)),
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
                                append_entry_row(builder, &id, &place, state.as_ref());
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
                move |(id, header), batches: &mut Batches<VqueueEntryStatus>| {
                    batches.set_record(&id);
                    if let ControlFlow::Break(result) = batches.append_with(|builder| {
                        append_vqueue_entry_status_row(builder, &id, &header);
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

    fn current(&self) -> restate_storage_api::Result<<EntryStatusRecords as Table>::Record<'_>> {
        self.cursor.current()
    }
}

/// Entry statuses read through a [`CountedCursor`], so that the query IO pool's
/// worker, which opens and drives the cursor, still records an index read's
/// counters when it drops it.
pub(crate) struct CountedEntryStatusRecords;

impl Table for CountedEntryStatusRecords {
    type Record<'a> = <EntryStatusRecords as Table>::Record<'a>;
    type Scan = CountedEntryStatusScan;
}

/// An entry-status request, with the metrics its cursor records.
#[derive(Clone)]
pub(crate) struct CountedEntryStatusScan {
    scan: EntryStatusScan,
    metrics: Option<IndexMetrics>,
    /// The most statuses one multi-get fetches: the query's row batch size.
    window: NonZeroUsize,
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
        } = Arc::unwrap_or_clone(request);
        Ok(CountedCursor {
            cursor: self.entry_status_cursor_with_window(scan, window)?,
            metrics,
        })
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
