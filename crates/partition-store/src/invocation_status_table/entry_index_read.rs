// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Invocations found through an entry index, newest created first or,
//! backwards ([`ReadDirection::Backward`]), oldest first.
//!
//! The entry index `entry_by_created/1` holds one key per vqueue entry, sorted
//! by creation hour, newest first, then service and creation time, newest
//! first; the handler is in the key's value. A query reads one hour at a time:
//! the hour's runs, one per service it names (or every service with an
//! invocation in that hour), merged into creation order, and fetches the
//! invocation of each entry, instead of reading every invocation status of the
//! partition. The query's conditions on what each key's value holds are checked
//! there: the handler and the scope, and, in `entry_by_created/1`, the service
//! key, the caller's service and the limit key. The partition keys it names are
//! checked on each entry's ID. So an entry of another handler, scope or caller,
//! or of another virtual object, is never fetched; every condition is checked
//! again on the fetched status. For a query on `target_handler_name = 'run'`:
//!
//! ```text
//! entry index runs: time, handler     invocation statuses, 25 per multi-get
//! hour h9: (h9, A): t9 run, t7 run  ─┐
//!          (h9, B): t8 run, t6 get  ─┴─▶  t9 t8 t7, each checked; t6 not fetched
//! hour h8: (h8, A): t5 run, t4 run  ─┬─▶  t5 t4 …
//! ```
//!
//! A query on invocation statuses or outcomes reads `entry_by_status_created/1`
//! instead, which leads with each entry's stored stage and status. Each stage
//! and status, a **lane**, is read like `entry_by_created/1`, its keys' values
//! holding the handler too, and the lanes are merged into creation order
//! again:
//!
//! ```text
//! lane (Finished, Failed):    t8 t3    ─┐
//! lane (Finished, Killed):    t9       ─┼─▶  t9 t8 t5 t3 …
//! lane (Finished, Cancelled): t5       ─┘
//! ```
//!
//! A query names the invocations' `stage`, `effective_status`, `completed`,
//! public `status` or `completion_result`, which select the lanes their entries
//! can be in ([`EntryByStatusCreatedKey::lanes`]). One probe of the index finds
//! which of them have keys, and only those are read. The probe and the lanes'
//! discovery share the limits of one read; past them the read scans instead,
//! before it returns anything. Later, each step advances one lane, and every
//! lane has its next key at hand before the read hands out the earliest.
//!
//! A query in the order invocations entered their stage, such as the newest
//! finished ones, reads `entry_by_status_transitioned/1` the same way: the same
//! lanes, each newest transitioned first. Its keys hold when each entry entered
//! its stage instead of when it was created.
//!
//! An index finds every invocation only once the partition has fully migrated
//! to vqueues and the index is Complete ([`EntryIndexRead::unusable`]). Both are
//! read through the query's own snapshot when the read opens. If either doesn't
//! hold, or finding the runs takes more than one read allows, the read scans the
//! invocation statuses instead, before it returns anything: the result is
//! complete either way. It reports which it did and why ([`EntryIndexPath`]), so
//! that a caller relying on creation order sorts a scan.
//!
//! Everything the index read holds is charged to the caller's memory
//! ([`EntryIndexExecution`]): the merge of the runs (see [`OrderedRuns`]), the
//! caller's selection, the window with its keys, and the fetched statuses.
//! RocksDB pins the statuses while one multi-get reads them, before they can be
//! measured; the read charges them before it keeps them in its state, and drops
//! them at once if the charge is refused. A read that fails, or ends, releases
//! everything it holds right away, its snapshot included, without waiting to be
//! dropped.
//!
//! State mutations in the index are skipped. Every invocation entry must have
//! its invocation's status, of the same incarnation (created by the same
//! record) and, where the key holds it, created at the same millisecond:
//! anything else fails the read instead of returning a wrong row.
//!
//! A **keys-only** read ([`EntryIndexCursor::open_keys`]) hands out each
//! invocation as its key holds it ([`InvocationKeyRow`]): its ID, service,
//! handler, scope and creation time; through `entry_by_created/1`, how it was
//! invoked, its object's key or workflow's ID, its caller's service and its
//! limit key; in a status lane its entry's stage and stored status; through
//! `entry_by_status_transitioned/1`, when its entry entered its stage instead
//! of when it was created. It fetches no status, so it doesn't check the entry
//! against one either. That relies on the invariant the check guards: an
//! invocation and its entry are created and deleted by the same command, with
//! the same creation time, record, target and origin, and a Complete index has
//! exactly one key per entry, maintained with it. A
//! keys-only read, like any other, reads only a Complete index of a fully
//! migrated partition.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::ops::{Bound, RangeBounds};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use restate_rocksdb::reads::{OwnedPinnedBatch, ReadSnapshot as RocksReadSnapshot};
use restate_storage_api::StorageError;
use restate_storage_query_api::SelectionSchema;
use restate_storage_query_api::scan::{CursorStep, ReadDirection};
use restate_storage_query_api::schema::index::IndexRestriction;
use restate_storage_query_api::selection::{Selection, ValuePredicate};
use restate_storage_query_api::tables::index::{
    EntryByCreated as EntryIndex, EntryByCreatedClause as EntryIndexClause,
    EntryByCreatedColumn as EntryIndexColumn, EntryByStatusCreated as StatusIndex,
    EntryByStatusCreatedClause as StatusIndexClause,
    EntryByStatusCreatedColumn as StatusIndexColumn, EntryByStatusTransitioned as TransitionIndex,
    EntryByStatusTransitionedClause as TransitionIndexClause,
    EntryByStatusTransitionedColumn as TransitionIndexColumn,
};
use restate_types::ServiceName;
use restate_types::identifiers::{InvocationId, WithPartitionKey};
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::{CanonicalEntryId, Seq};
use restate_util_string::ReString;

use crate::index::{IndexValueRef, PartitionKeyFilter, RegisteredIndex};
use crate::keys::selection::{KeySelection, PrepareKeySelection};
use crate::keys::{EncodeTableKey, KeyKind};
use crate::ordered_runs::{OrderedRuns, OrderedRunsDiscovery, OrderedRunsLimits, RetainedMemory};
use crate::partition_db::PhysicalPartition;
use crate::registry::IndexKind;
use crate::status_lanes::{Lanes, StatusLanes};
use crate::vqueue_table::{
    EntryByCreated, EntryByCreatedKey, EntryByCreatedValueRef, EntryByStatusCreated,
    EntryByStatusCreatedKey, EntryByStatusTransitioned, EntryByStatusTransitionedKey,
    EntryByStatusTransitionedValueRef, EntryStatusKey, EntryTargetValueRef,
};
use crate::{ApproximateBytes, RangeEstimate, ReadSnapshot, Result, Share};

use super::read_cursor::{
    InvocationEntry, InvocationKeyRow, InvocationOrigin, InvocationStatusKeys, decode_entry,
};
use super::{
    INVOCATION_STATUS_MULTI_GET_BATCH_SIZE, InvocationStatusKey, create_invocation_status_key,
};

/// A run is the entries of one creation hour and service
/// (`entry_by_created/1`).
const RUN_FIELDS: usize = 2;

/// Not measured. The read merges one hour's runs at a time, one per service
/// with an invocation created in that hour. If the first hour it reads has more
/// than `max_runs`, it scans instead, before returning anything; a later hour
/// merges all of its runs, however many services were active in it.
const LIMITS: OrderedRunsLimits = OrderedRunsLimits {
    max_runs: 256,
    max_discovery_keys: 4096,
    buffer: NonZeroUsize::new(8).unwrap(),
    step_budget: NonZeroUsize::new(256).unwrap(),
    // Runs of an hour and a service, merged one hour at a time.
    bucket_fields: 1,
};

/// Statuses fetched per multi-get, and the window that holds their invocations.
const WINDOW: usize = INVOCATION_STATUS_MULTI_GET_BATCH_SIZE.get();
const KEY_LEN: usize = InvocationStatusKey::serialized_length_fixed();

/// A condition on a column whose value an index key's value holds.
#[derive(Clone)]
enum ValueCondition<V> {
    /// A comparison, a list or a NULL check.
    Is(ValuePredicate<V>),
    /// A literal prefix of a `#[starts_with]` column, such as `LIKE 'p%'`,
    /// which NULL never meets.
    StartsWith(ReString),
}

/// The conditions of `selection` on `column`: those `take` takes out of their
/// clauses, and the column's prefixes.
fn conditions<'a, T: SelectionSchema, V: Clone + 'a>(
    selection: &'a Selection<T>,
    column: T::Column,
    take: impl Fn(&'a T::Clause) -> Option<&'a ValuePredicate<V>>,
) -> Box<[ValueCondition<V>]> {
    match selection {
        Selection::Predicates(predicates) => predicates
            .for_column(column)
            .iter()
            .filter_map(|clause| match take(clause) {
                Some(predicate) => Some(ValueCondition::Is(predicate.clone())),
                None => T::starts_with_prefix(clause)
                    .map(|prefix| ValueCondition::StartsWith(prefix.into())),
            })
            .collect(),
        Selection::All | Selection::Empty => Box::default(),
    }
}

/// The conditions of `$selection` on the column of the clause variant `$clause`.
macro_rules! conditions_on {
    ($selection:expr, $column:expr, $clause:path) => {
        conditions($selection, $column, |clause| match clause {
            $clause(predicate) => Some(predicate),
            _ => None,
        })
    };
}

/// How a read of the entry index went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryIndexPath {
    /// Through the index, merging `runs` runs: the invocations come in creation
    /// order, newest first or, read backwards, oldest first.
    Index { runs: usize },
    /// A scan of the invocation statuses, in key order.
    Scan(ScanReason),
}

/// Why an entry-index read scans instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanReason {
    /// The partition hasn't fully migrated to vqueues: an invocation may have no
    /// entry.
    NotMigrated,
    /// The index isn't Complete on the read's snapshot.
    NotComplete,
    /// Finding the runs takes more than one read allows.
    TooManyRuns,
    /// The read spans more of the index than a read that fetches every status
    /// in it should, by RocksDB's estimate ([`EntryIndexRead::scan_wide_ranges`]).
    WideRange,
    /// The runs the read found aren't sufficiently sparser in the index than
    /// the one partition key the query pins is in the statuses, by RocksDB's
    /// estimates, or the estimates can't tell: the key's statuses are read
    /// alone ([`EntryIndexRead::scan_dense_key`]).
    DenseKey,
}

/// What one execution of an entry-index read charges and reports. The read takes
/// it when it opens.
pub struct EntryIndexExecution(Mutex<Option<Execution>>);

pub(crate) struct Execution {
    pub(crate) memory: Box<dyn RetainedMemory>,
    pub(crate) chosen: Box<dyn FnOnce(EntryIndexPath) + Send>,
    pub(crate) fetched: Box<dyn Fn(usize, u64) + Send>,
    /// Learns how many references the read skipped: missing or stale.
    pub(crate) skipped: Box<dyn Fn(u64) + Send>,
    /// Learns RocksDB's estimate of the index's keys the read spans, if it
    /// checked one ([`EntryIndexRead::scan_wide_ranges`]).
    pub(crate) estimated: Box<dyn FnOnce(RangeEstimate) + Send>,
    /// Learns every estimate the read took, if it checked one.
    pub(crate) estimates: Box<dyn FnOnce(EntryIndexEstimates) + Send>,
    /// Learns what a read of a deployment's entries did with its counts, if
    /// it checked them.
    pub(crate) deployment_check: Box<dyn FnOnce(DeploymentCheck) + Send>,
}

/// What a status index read of the entries pinned to a deployment learned from
/// the partition's counts of them as it opened.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeploymentCheck {
    /// The counts' keys read, those of a check that failed or gave up
    /// included.
    pub count_keys: u64,
    /// Whether the check gave up: the deployment had more keys than a read
    /// checks, so every lane opened.
    pub gave_up: bool,
    /// Lanes with keys that hold none of the entries, left closed.
    pub lanes_ruled_out: usize,
}

/// What a read that checks how much of the index it spans
/// ([`EntryIndexRead::scan_wide_ranges`]) estimated before it returned
/// anything. `None` where it didn't estimate, which isn't zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EntryIndexEstimates {
    /// The index's keys the read spans, and all of them.
    pub range: Option<RangeEstimate>,
    /// For a read that compares them with a pinned key's statuses
    /// ([`EntryIndexRead::scan_dense_key`]): the pinned key's statuses, and
    /// all of them, and the index's keys of the runs the read found.
    pub pinned: Option<RangeEstimate>,
    pub runs: Option<ApproximateBytes>,
    /// How long these estimates took, without finding the runs.
    pub elapsed: Duration,
}

/// How many times sparser the index keys a read walks must be than the pinned
/// key's statuses for it to read the index instead of scanning them
/// ([`EntryIndexRead::scan_dense_key`]). A conservative margin, not a measured
/// cost: each key the read examines and each status it fetches costs more
/// than a status the scan reads in order, by how much depends on how many of
/// the keys it rejects before fetching. On mk02, a key's 144K invocations of
/// one hour took 297 ms through the index and 250 ms scanned, at a ratio of
/// shares of 0.191; at 4, the read would have taken the index.
pub const DENSE_KEY_MARGIN: u64 = 8;

impl EntryIndexEstimates {
    /// The index's, the statuses' and the pinned key's bytes, where they make
    /// shares to compare: not without an estimate, and not where the index,
    /// the statuses or the key estimate none, which is no share at all.
    fn comparable(&self) -> Option<(u64, u64, u64)> {
        let (range, pinned) = (self.range?, self.pinned?);
        let bytes = (
            range.whole.total(),
            pinned.whole.total(),
            pinned.range.total(),
        );
        (bytes.0 > 0 && bytes.1 > 0 && bytes.2 > 0).then_some(bytes)
    }

    /// Whether the runs take less of the index than a [`DENSE_KEY_MARGIN`]th
    /// of the pinned key's share of the statuses ([`Self::comparable`]). A
    /// zero for the runs isn't proof that they're empty.
    fn index_is_sparser(&self) -> bool {
        let (Some((index, statuses, key)), Some(runs)) = (self.comparable(), self.runs) else {
            return false;
        };
        // runs / index * margin < key / statuses: each product of two `u64`s
        // fits, and a saturated one isn't less.
        (u128::from(runs.total()) * u128::from(statuses))
            .saturating_mul(u128::from(DENSE_KEY_MARGIN))
            < u128::from(key) * u128::from(index)
    }
}

impl EntryIndexExecution {
    /// `memory` is charged for what the index read holds. `chosen` learns which
    /// path the read takes before it returns any row. `fetched` learns how many
    /// statuses each multi-get requests, once it returns: the window's slots,
    /// before any is inspected or charged; and how many index keys the read
    /// examined since it last learned, the rest of them once the read ends or is
    /// dropped.
    pub fn new(
        memory: Box<dyn RetainedMemory>,
        chosen: impl FnOnce(EntryIndexPath) + Send + 'static,
        fetched: impl Fn(usize, u64) + Send + 'static,
    ) -> Self {
        Self(Mutex::new(Some(Execution {
            memory,
            chosen: Box::new(chosen),
            fetched: Box::new(fetched),
            skipped: Box::new(|_| {}),
            estimated: Box::new(|_| {}),
            estimates: Box::new(|_| {}),
            deployment_check: Box::new(|_| {}),
        })))
    }

    /// Also tells `checked` what a read of a deployment's entries did with
    /// its counts, for a read that checks them ([`DeploymentCheck`]).
    pub fn with_deployment_check(
        self,
        checked: impl FnOnce(DeploymentCheck) + Send + 'static,
    ) -> Self {
        if let Some(execution) = self.0.lock().expect("not poisoned").as_mut() {
            execution.deployment_check = Box::new(checked);
        }
        self
    }

    /// Also tells `estimates` every estimate the read took before it opened,
    /// for a read that checks them ([`EntryIndexEstimates`]).
    pub fn with_estimates(
        self,
        estimates: impl FnOnce(EntryIndexEstimates) + Send + 'static,
    ) -> Self {
        if let Some(execution) = self.0.lock().expect("not poisoned").as_mut() {
            execution.estimates = Box::new(estimates);
        }
        self
    }

    /// Also tells `estimated` RocksDB's estimate of the index's keys the read
    /// spans, for a read that checks it before it opens
    /// ([`EntryIndexRead::scan_wide_ranges`]).
    pub fn with_estimated(self, estimated: impl FnOnce(RangeEstimate) + Send + 'static) -> Self {
        if let Some(execution) = self.0.lock().expect("not poisoned").as_mut() {
            execution.estimated = Box::new(estimated);
        }
        self
    }

    /// Also tells `skipped` how many references the read skips, for a read that
    /// skips stale ones rather than failing on them.
    pub fn with_skipped(self, skipped: impl Fn(u64) + Send + 'static) -> Self {
        if let Some(execution) = self.0.lock().expect("not poisoned").as_mut() {
            execution.skipped = Box::new(skipped);
        }
        self
    }

    /// What the read charges and reports; a read takes it once, as it opens.
    pub(crate) fn take(&self) -> Result<Execution> {
        self.0
            .lock()
            .expect("not poisoned")
            .take()
            .ok_or_else(|| StorageError::Generic(anyhow::anyhow!("an index read opens once")))
    }
}

/// One charge shared by the merge of the runs and the cursor's own state.
#[derive(Clone)]
pub(crate) struct SharedMemory(pub(crate) Arc<Mutex<Box<dyn RetainedMemory>>>);

impl RetainedMemory for SharedMemory {
    fn grow(&mut self, bytes: usize) -> Result<()> {
        self.0.lock().expect("not poisoned").grow(bytes)
    }

    fn shrink(&mut self, bytes: usize) {
        self.0.lock().expect("not poisoned").shrink(bytes)
    }
}

/// What the cursor itself holds, released when it is dropped.
pub(crate) struct Held {
    pub(crate) memory: SharedMemory,
    pub(crate) bytes: usize,
}

impl Held {
    pub(crate) fn grow(&mut self, bytes: usize) -> Result<()> {
        self.memory.grow(bytes)?;
        self.bytes += bytes;
        Ok(())
    }

    pub(crate) fn shrink(&mut self, bytes: usize) {
        self.memory.shrink(bytes);
        self.bytes -= bytes;
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.memory.shrink(self.bytes);
    }
}

/// A read of invocations through an entry index, restricted by the index's
/// columns, newest created first or, backwards, oldest first. The restriction
/// may admit more entries than the query matches: the caller keeps its
/// predicate.
pub struct EntryIndexRead {
    index: IndexRead,
    conditions: Arc<EntryConditions>,
    direction: ReadDirection,
}

enum IndexRead {
    /// `entry_by_created/1`, and the share of it past which the read scans
    /// instead ([`EntryIndexRead::scan_wide_ranges`]).
    Created {
        selection: Arc<KeySelection<EntryByCreatedKey>>,
        scan_wide: Option<Share>,
        /// The statuses of the one partition key the query pins, which the
        /// read scans instead where they're denser
        /// ([`EntryIndexRead::scan_dense_key`]).
        pinned: Option<Arc<KeySelection<InvocationStatusKey>>>,
        /// How many admitted keys to collect and sort by their statuses' keys
        /// before fetching them ([`EntryIndexRead::fetch_sorted`]).
        sorted: Option<NonZeroUsize>,
    },
    /// `entry_by_status_created/1`, a lane per stage and status.
    Status(StatusLanes<EntryByStatusCreatedKey>),
    /// `entry_by_status_transitioned/1`, a lane per stage and status.
    Transitioned(StatusLanes<EntryByStatusTransitionedKey>),
}

impl EntryIndexRead {
    /// A read of `entry_by_created/1`.
    pub fn prepare(selection: &Selection<EntryIndex>, direction: ReadDirection) -> Result<Self> {
        Ok(Self {
            index: IndexRead::Created {
                selection: Arc::new(EntryByCreatedKey::prepare_candidates(selection)?),
                scan_wide: None,
                pinned: None,
                sorted: None,
            },
            conditions: Arc::new(EntryConditions::created(selection)),
            direction,
        })
    }

    /// A read of `entry_by_status_created/1`, of the lanes the invocations of
    /// one of `restriction`'s alternatives can be in, each restricted by their
    /// union.
    pub fn prepare_by_status(
        restriction: &IndexRestriction<StatusIndex>,
        direction: ReadDirection,
    ) -> Result<Self> {
        let selection = restriction.union();
        let lanes = StatusLanes::new(
            EntryByStatusCreatedKey::lanes(restriction.alternatives()),
            |stages, statuses| EntryByStatusCreatedKey::prepare_lanes(selection, stages, statuses),
        )?;
        Ok(Self {
            index: IndexRead::Status(lanes),
            conditions: Arc::new(EntryConditions::of_target(
                conditions_on!(
                    selection,
                    StatusIndexColumn::TargetHandlerName,
                    StatusIndexClause::TargetHandlerName
                ),
                conditions_on!(
                    selection,
                    StatusIndexColumn::Scope,
                    StatusIndexClause::Scope
                ),
            )),
            direction,
        })
    }

    /// A read of `entry_by_status_transitioned/1`, of the lanes the invocations
    /// of one of `restriction`'s alternatives can be in, each restricted by
    /// their union: newest transitioned first or, backwards, oldest first.
    pub fn prepare_by_status_transitioned(
        restriction: &IndexRestriction<TransitionIndex>,
        direction: ReadDirection,
    ) -> Result<Self> {
        let selection = restriction.union();
        let lanes = StatusLanes::new(
            EntryByStatusTransitionedKey::lanes(restriction.alternatives()),
            |stages, statuses| {
                EntryByStatusTransitionedKey::prepare_lanes(selection, stages, statuses)
            },
        )?;
        Ok(Self {
            index: IndexRead::Transitioned(lanes),
            conditions: Arc::new(EntryConditions::of_target(
                conditions_on!(
                    selection,
                    TransitionIndexColumn::TargetHandlerName,
                    TransitionIndexClause::TargetHandlerName
                ),
                conditions_on!(
                    selection,
                    TransitionIndexColumn::Scope,
                    TransitionIndexClause::Scope
                ),
            )),
            direction,
        })
    }

    /// Makes a read of `entry_by_created/1` scan the statuses instead, before
    /// it returns anything, on a partition where RocksDB estimates that its
    /// keys take more than `max` of the index's, such as the invocations of the
    /// last month. For a read that fetches every status in its range, with no
    /// LIMIT to stop it early. A read of another index ignores this.
    ///
    /// Each status the read fetches costs about one block read and
    /// decompression once the statuses it touches don't fit in the block
    /// cache: a time's statuses are spread over all of the table's blocks,
    /// about 50 to a block, and a fetch of 25 of them rarely finds two in one
    /// block. On a cluster of 112M invocations in 24 partitions, where a scan
    /// read every status block once in 23 s, three days' 7.5M statuses (10% of
    /// the index's bytes, by the estimate) missed the block cache 4M times and
    /// took 28 s.
    ///
    /// The estimate measures the keys the read spans, not the statuses it
    /// fetches: a condition on what the keys' values hold, such as
    /// `invoked_by_service_name = 'Edge'`, skips keys without shrinking it. So
    /// a week of a rare caller's invocations scans, although the index would
    /// walk its keys and fetch few statuses.
    pub fn scan_wide_ranges(mut self, max: Share) -> Self {
        if let IndexRead::Created { scan_wide, .. } = &mut self.index {
            *scan_wide = Some(max);
        }
        self
    }

    /// Makes a read of `entry_by_created/1` that scans wide ranges
    /// ([`Self::scan_wide_ranges`]) read `pinned`, the statuses of the one
    /// partition key the query pins, instead, before it returns anything,
    /// where they're denser than the index keys the read would walk. A read
    /// of another index, or one that doesn't scan wide ranges, ignores this.
    ///
    /// Once it has found the runs of its first hour, the read compares two
    /// shares, by RocksDB's estimates: the index's keys of those runs, each
    /// from its first match to the end of what the query may match in it, and
    /// of its later hours ([`OrderedRuns::approximate_runs`]), of all of the
    /// index; and `pinned`'s statuses of all statuses. The index holds a key
    /// per invocation, so both are about shares of the partition's
    /// invocations: the keys the read examines, and the statuses a scan reads.
    /// It reads the index only where the first is less than a
    /// [`DENSE_KEY_MARGIN`]th of the second, as each key it examines and each
    /// status it fetches cost more than a status the scan reads in order.
    ///
    /// A key's invocations of the last 250 ms take about none of the index,
    /// and the read fetches 11 of 371K statuses. The same key's invocations of
    /// the whole hour take the hour's runs, and the read would fetch 144K of
    /// them, one at a time, slower than the scan reads all 371K. A key of 5
    /// invocations takes about none of the statuses, so the read scans them.
    /// Without an estimate, or with none of the index, the statuses or the
    /// key's, it scans before finding the runs.
    pub fn scan_dense_key(mut self, pinned: Arc<KeySelection<InvocationStatusKey>>) -> Self {
        if let IndexRead::Created {
            pinned: compared, ..
        } = &mut self.index
        {
            *compared = Some(pinned);
        }
        self
    }

    /// Makes a read of `entry_by_created/1` that fetches statuses collect up to
    /// `keys` of its admitted index keys, sort them by their statuses' keys and
    /// fetch them in that order, instead of the index's. A time's statuses are
    /// spread over all of the table's blocks, about 50 to a block: fetched in
    /// creation order, 25 at a time, each costs a block read once they don't
    /// fit in the block cache ([`Self::scan_wide_ranges`]); sorted, the statuses of one
    /// block are fetched together, so the batch reads each block once. The
    /// statuses then come out in no order, so this is for a read in no order.
    /// The batch holds [`SORTED_FETCH_KEY_BYTES`] per key it collects, charged
    /// as it grows, until it is fetched; a read with fewer keys than `keys`
    /// holds only those. A read of another index ignores this.
    ///
    /// On a cluster of 112M invocations in 24 partitions, with batches of
    /// 400K keys: three days' 7M statuses took 9.5 s sorted, 33 s in creation
    /// order, and 0.9M block-cache misses instead of 3.8M; a scan took 23 s.
    /// Past the batch, each batch rereads the blocks the previous one read:
    /// seven days' 18M statuses took 35 s sorted, 126 s in creation order.
    pub fn fetch_sorted(mut self, keys: NonZeroUsize) -> Self {
        if let IndexRead::Created { sorted, .. } = &mut self.index {
            *sorted = Some(keys);
        }
        self
    }

    /// The batch of a read that fetches sorted ([`Self::fetch_sorted`]).
    fn sorted_batch(&self) -> Option<NonZeroUsize> {
        match &self.index {
            IndexRead::Created { sorted, .. } => *sorted,
            IndexRead::Status(_) | IndexRead::Transitioned(_) => None,
        }
    }

    /// Restricts the read to invocations under the partition keys `keys`
    /// admits, such as the one key of a virtual object's invocations. An entry
    /// of another key is skipped before its status is fetched, so a page of one
    /// object reads the index keys of its service but fetches only the object's
    /// statuses. The caller's predicate still checks every fetched status.
    pub fn with_partition_keys(mut self, keys: PartitionKeyFilter) -> Self {
        Arc::make_mut(&mut self.conditions).partition_keys = keys;
        self
    }

    /// Why a read on `snapshot` can't go through the index, if it can't. It can,
    /// and so return the invocations in creation order, once the partition
    /// has fully migrated to vqueues, so every invocation has its entry, and the
    /// index is Complete.
    pub fn unusable(&self, snapshot: &ReadSnapshot) -> Result<Option<ScanReason>> {
        let definition = match self.index {
            IndexRead::Created { .. } => EntryByCreated::DEFINITION,
            IndexRead::Status(_) => EntryByStatusCreated::DEFINITION,
            IndexRead::Transitioned(_) => EntryByStatusTransitioned::DEFINITION,
        };
        Ok(if !snapshot.fully_migrated_to_vqueues()? {
            Some(ScanReason::NotMigrated)
        } else if snapshot
            .complete_index(definition, IndexKind::Secondary)
            .is_err()
        {
            Some(ScanReason::NotComplete)
        } else {
            None
        })
    }

    /// The bytes its selections hold, its handler conditions included.
    fn retained_bytes(&self) -> usize {
        self.conditions.retained_bytes()
            + match &self.index {
                IndexRead::Created { selection, .. } => selection.shared_retained_bytes(),
                IndexRead::Status(lanes) => lanes.retained_bytes(),
                IndexRead::Transitioned(lanes) => lanes.retained_bytes(),
            }
    }
}

/// What an entry must meet before its status is fetched: the selection's
/// conditions on the columns each key's value holds, and the partition keys
/// the read is restricted to ([`EntryIndexRead::with_partition_keys`]), which
/// each entry's ID tells. Every index's values hold the handler and the scope;
/// `entry_by_created/1`'s also the service key, the caller's service and the
/// limit key. An entry that fails one is skipped without fetching its status,
/// so a page of one caller's invocations, or of a range of scopes, fetches
/// only theirs. The caller's predicate still checks every fetched status.
///
/// For example, `invoked_by_service_name = 'Edge'` skips an entry whose value
/// holds the caller `Billing`, or no caller, and fetches one whose value holds
/// `Edge`.
#[derive(Clone)]
struct EntryConditions {
    handlers: Box<[ValueCondition<ReString>]>,
    scopes: Box<[ValueCondition<Option<ReString>>]>,
    service_keys: Box<[ValueCondition<Option<ReString>>]>,
    callers: Box<[ValueCondition<Option<ReString>>]>,
    limit_keys: Box<[ValueCondition<Option<ReString>>]>,
    partition_keys: PartitionKeyFilter,
}

impl EntryConditions {
    /// The conditions of a read of `entry_by_created/1`, on every column its
    /// values hold.
    fn created(selection: &Selection<EntryIndex>) -> Self {
        use EntryIndexClause as Clause;
        use EntryIndexColumn as Column;
        Self {
            handlers: conditions_on!(
                selection,
                Column::TargetHandlerName,
                Clause::TargetHandlerName
            ),
            scopes: conditions_on!(selection, Column::Scope, Clause::Scope),
            service_keys: conditions_on!(
                selection,
                Column::TargetServiceKey,
                Clause::TargetServiceKey
            ),
            callers: conditions_on!(
                selection,
                Column::InvokedByServiceName,
                Clause::InvokedByServiceName
            ),
            limit_keys: conditions_on!(selection, Column::LimitKey, Clause::LimitKey),
            partition_keys: PartitionKeyFilter::ALL,
        }
    }

    /// The conditions of a read of a status index, on the handler and the
    /// scope, which its values hold.
    fn of_target(
        handlers: Box<[ValueCondition<ReString>]>,
        scopes: Box<[ValueCondition<Option<ReString>>]>,
    ) -> Self {
        Self {
            handlers,
            scopes,
            service_keys: Box::default(),
            callers: Box::default(),
            limit_keys: Box::default(),
            partition_keys: PartitionKeyFilter::ALL,
        }
    }

    /// Whether the entry of invocation `id`, whose key holds `value`, meets every
    /// condition. An invocation's entry always holds its handler.
    fn admit(&self, id: &InvocationId, value: KeyValue<'_>) -> Result<bool> {
        if !self.partition_keys.admits(id.partition_key()) {
            return Ok(false);
        }
        if self.handlers.is_empty()
            && self.scopes.is_empty()
            && self.service_keys.is_empty()
            && self.callers.is_empty()
            && self.limit_keys.is_empty()
        {
            return Ok(true);
        }
        let target = value.decode()?;
        if !self.handlers.is_empty() {
            let handler = target.handler.ok_or(StorageError::DataIntegrityError)?;
            if !self
                .handlers
                .iter()
                .all(|condition| holds(condition, handler))
            {
                return Ok(false);
            }
        }
        let all = |conditions: &[ValueCondition<Option<ReString>>], value: Option<&str>| {
            conditions
                .iter()
                .all(|condition| holds_nullable(condition, value))
        };
        if !all(&self.scopes, target.scope) {
            return Ok(false);
        }
        // Only `entry_by_created/1`'s values hold how the invocation was
        // invoked, and only its reads have conditions on it.
        let Some(origin) = target.origin else {
            return Ok(true);
        };
        Ok(all(&self.service_keys, origin.target_service_key)
            && all(&self.callers, origin.invoked_by_service_name)
            && all(&self.limit_keys, origin.limit_key))
    }

    /// Everything the shared conditions hold, the two reference counts of
    /// their `Arc` included.
    fn retained_bytes(&self) -> usize {
        let nullable = |value: &Option<ReString>| value.as_ref().map_or(0, |value| value.len());
        let nullable_heap = |conditions: &[ValueCondition<Option<ReString>>]| {
            std::mem::size_of_val(conditions)
                + conditions
                    .iter()
                    .map(|condition| condition_heap(condition, nullable))
                    .sum::<usize>()
        };
        std::mem::size_of::<Self>()
            + 2 * std::mem::size_of::<usize>()
            + std::mem::size_of_val(&*self.handlers)
            + self
                .handlers
                .iter()
                .map(|condition| condition_heap(condition, |value: &ReString| value.len()))
                .sum::<usize>()
            + nullable_heap(&self.scopes)
            + nullable_heap(&self.service_keys)
            + nullable_heap(&self.callers)
            + nullable_heap(&self.limit_keys)
            + self.partition_keys.heap_bytes()
    }
}

/// Whether `value` meets `condition`.
fn holds(condition: &ValueCondition<ReString>, value: &str) -> bool {
    let predicate = match condition {
        ValueCondition::Is(predicate) => predicate,
        ValueCondition::StartsWith(prefix) => return value.starts_with(prefix.as_str()),
    };
    match predicate {
        ValuePredicate::Equal(expected) => expected.as_str() == value,
        ValuePredicate::In(values) => values.iter().any(|expected| expected.as_str() == value),
        ValuePredicate::Range { lower, upper } => RangeBounds::<str>::contains(
            &(
                lower.as_ref().map(ReString::as_str),
                upper.as_ref().map(ReString::as_str),
            ),
            value,
        ),
    }
}

/// Whether `value`, `None` for NULL, meets `condition` on a nullable column. A
/// condition orders NULL before every string, as `Option` does
/// ([`ValuePredicate::matches`]): `scope IS NULL` is `Equal(None)`, and
/// `scope >= 'a'` excludes NULL, as a prefix does.
fn holds_nullable(condition: &ValueCondition<Option<ReString>>, value: Option<&str>) -> bool {
    fn text(expected: &Option<ReString>) -> Option<&str> {
        expected.as_deref()
    }
    let predicate = match condition {
        ValueCondition::Is(predicate) => predicate,
        ValueCondition::StartsWith(prefix) => {
            return value.is_some_and(|value| value.starts_with(prefix.as_str()));
        }
    };
    match predicate {
        ValuePredicate::Equal(expected) => text(expected) == value,
        ValuePredicate::In(values) => values.iter().any(|expected| text(expected) == value),
        ValuePredicate::Range { lower, upper } => RangeBounds::<Option<&str>>::contains(
            &(lower.as_ref().map(text), upper.as_ref().map(text)),
            &value,
        ),
    }
}

/// The heap bytes of `condition`, whose values each hold `bytes`.
fn condition_heap<V>(condition: &ValueCondition<V>, bytes: impl Fn(&V) -> usize) -> usize {
    let predicate = match condition {
        ValueCondition::Is(predicate) => predicate,
        ValueCondition::StartsWith(prefix) => return prefix.len(),
    };
    match predicate {
        ValuePredicate::Equal(value) => bytes(value),
        ValuePredicate::In(values) => {
            values.capacity() * std::mem::size_of::<V>() + values.iter().map(&bytes).sum::<usize>()
        }
        ValuePredicate::Range { lower, upper } => [lower, upper]
            .into_iter()
            .map(|bound| match bound {
                Bound::Included(value) | Bound::Excluded(value) => bytes(value),
                Bound::Unbounded => 0,
            })
            .sum(),
    }
}

/// A key a read that fetches sorted collected: its invocation, its entry's
/// creation record, its creation time where the key holds it, and its entry
/// where the read hands it out and the key tells it.
type Collected = (
    InvocationId,
    Seq,
    Option<MillisSinceEpoch>,
    Option<InvocationEntry>,
);

/// What a read that fetches sorted holds per key it collects
/// ([`EntryIndexRead::fetch_sorted`]).
pub const SORTED_FETCH_KEY_BYTES: usize = std::mem::size_of::<Collected>();

/// The keys a read that fetches sorted collected ([`EntryIndexRead::fetch_sorted`]).
struct SortedBatch {
    /// How many it collects before it sorts them. The keys' room grows as they
    /// come, charged as it grows, up to this.
    capacity: usize,
    /// In index order while collecting; once sorted, windows take them from
    /// the front.
    keys: VecDeque<Collected>,
    /// Whether collection ended and the keys are sorted.
    sorted: bool,
}

/// What one key of an entry index holds of its entry: its canonical ID, when
/// it was created (but in `entry_by_status_transitioned/1`), its service, the
/// key's value (its handler and scope, and more in some indexes) and, for a
/// status lane, its stage and stored status, which the lane's keys lead with,
/// and in `entry_by_status_transitioned/1` when it entered its stage.
struct IndexKey<'a> {
    canonical_id: CanonicalEntryId,
    created_at: Option<MillisSinceEpoch>,
    service: ServiceName,
    value: KeyValue<'a>,
    entry: Option<InvocationEntry>,
}

/// A key's stored value, of the index that stores it: each index stores its
/// own value type.
#[derive(Clone, Copy)]
enum KeyValue<'a> {
    Created(&'a [u8]),
    Status(&'a [u8]),
    Transitioned(&'a [u8]),
}

/// What a key's value holds of its invocation's target: the handler and the
/// scope, and its origin, which only `entry_by_created/1`'s value holds.
struct ValueTarget<'a> {
    handler: Option<&'a str>,
    scope: Option<&'a str>,
    origin: Option<InvocationOrigin<'a>>,
}

impl<'a> KeyValue<'a> {
    fn decode(self) -> Result<ValueTarget<'a>> {
        Ok(match self {
            Self::Created(value) => {
                let value = EntryByCreatedValueRef::decode(value)?;
                ValueTarget {
                    handler: value.handler,
                    scope: value.scope,
                    origin: Some(InvocationOrigin {
                        target_service_key: value.service_key,
                        invoked_by_service_name: value.invoked_by_service,
                        limit_key: value.limit_key,
                    }),
                }
            }
            Self::Status(value) => {
                let value = EntryTargetValueRef::decode(value)?;
                ValueTarget {
                    handler: value.handler,
                    scope: value.scope,
                    origin: None,
                }
            }
            Self::Transitioned(value) => {
                let value = EntryByStatusTransitionedValueRef::decode(value)?;
                ValueTarget {
                    handler: value.handler,
                    scope: value.scope,
                    origin: None,
                }
            }
        })
    }
}

/// What a keys-only read keeps of the key it is on, besides the key's value,
/// which the merge still holds.
struct KeptKey {
    id: InvocationId,
    created_at: Option<MillisSinceEpoch>,
    service: ServiceName,
    entry: Option<InvocationEntry>,
}

/// What a read hands out for each invocation it finds.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Hands {
    /// Its status, fetched with its window's.
    Status,
    /// Its status and its entry: a status lane's from its keys, unless the
    /// read hands out the entries' transition times, which the keys don't
    /// hold; any other's fetched with the statuses.
    StatusAndEntry { transitions: bool },
    /// Its key alone, fetching nothing ([`EntryIndexCursor::current_key`]).
    Key,
}

/// The index read the cursor merges.
enum Source {
    Created(OrderedRuns<EntryByCreated>),
    Lanes(Lanes<EntryByStatusCreated>),
    Transitioned(Lanes<EntryByStatusTransitioned>),
}

impl Source {
    fn advance(&mut self) -> Result<CursorStep> {
        match self {
            Self::Created(runs) => runs.advance(),
            Self::Lanes(lanes) => lanes.advance(),
            Self::Transitioned(lanes) => lanes.advance(),
        }
    }

    /// The entry of the key the last step produced.
    fn current(&self) -> Result<IndexKey<'_>> {
        Ok(match self {
            Self::Created(runs) => {
                let (key, value) = runs.current()?;
                let key = key.decode_all()?;
                IndexKey {
                    canonical_id: key.canonical_id,
                    created_at: Some(key.created_at.0.to_unix_millis()),
                    service: key.target_service_name,
                    value: KeyValue::Created(value),
                    entry: None,
                }
            }
            Self::Lanes(lanes) => {
                let (key, value) = lanes.current()?;
                let key = key.decode_all()?;
                IndexKey {
                    canonical_id: key.canonical_id,
                    created_at: Some(key.created_at.0.to_unix_millis()),
                    service: key.target_service_name,
                    value: KeyValue::Status(value),
                    entry: Some(InvocationEntry {
                        stage: key.stage,
                        status: key.status,
                        transitioned_at: None,
                    }),
                }
            }
            Self::Transitioned(lanes) => {
                let (key, value) = lanes.current()?;
                let key = key.decode_all()?;
                IndexKey {
                    canonical_id: key.canonical_id,
                    created_at: None,
                    service: key.target_service_name,
                    value: KeyValue::Transitioned(value),
                    entry: Some(InvocationEntry {
                        stage: key.stage,
                        status: key.status,
                        transitioned_at: Some(key.transitioned_at.0.to_unix_millis()),
                    }),
                }
            }
        })
    }

    /// The value of the key the last step produced.
    fn value(&self) -> Result<KeyValue<'_>> {
        Ok(match self {
            Self::Created(runs) => KeyValue::Created(runs.current()?.1),
            Self::Lanes(lanes) => KeyValue::Status(lanes.current()?.1),
            Self::Transitioned(lanes) => KeyValue::Transitioned(lanes.current()?.1),
        })
    }

    /// Keys examined so far.
    fn examined(&self) -> u64 {
        match self {
            Self::Created(runs) => runs.examined(),
            Self::Lanes(lanes) => lanes.examined(),
            Self::Transitioned(lanes) => lanes.examined(),
        }
    }

    /// Runs merged now.
    fn runs(&self) -> usize {
        match self {
            Self::Created(runs) => runs.runs(),
            Self::Lanes(lanes) => lanes.runs(),
            Self::Transitioned(lanes) => lanes.runs(),
        }
    }

    #[cfg(test)]
    fn retained_bytes(&self) -> usize {
        match self {
            Self::Created(runs) => runs.retained_bytes(),
            Self::Lanes(lanes) => lanes.retained_bytes(),
            Self::Transitioned(lanes) => lanes.retained_bytes(),
        }
    }
}

/// Merges the index runs one step at a time, collecting invocations into a
/// window, then fetches the window's statuses with one multi-get and hands them
/// out in index order.
pub(super) struct EntryIndexCursor {
    /// `None` once the read failed: it holds nothing then.
    source: Option<Source>,
    runs_done: bool,
    conditions: Arc<EntryConditions>,
    /// The window's invocations in index order, with their entries' creation
    /// records and, where their keys hold them, creation times.
    window: Vec<(InvocationId, Seq, Option<MillisSinceEpoch>)>,
    /// Next window position to hand out, once the window is fetched.
    next: Option<usize>,
    /// The window's entries, if the read asked for them: a status lane's from
    /// its keys, any other's fetched with the statuses.
    entries: Option<Vec<Option<InvocationEntry>>>,
    /// The keys a read that fetches sorted collected, which windows take once
    /// they're sorted ([`EntryIndexRead::fetch_sorted`]).
    sorted: Option<SortedBatch>,
    /// Whether the read hands out the entries' transition times, which only
    /// the entries hold: it fetches them even where a lane's keys tell the rest.
    transitions: bool,
    key_buf: Vec<u8>,
    results: Option<OwnedPinnedBatch<RocksReadSnapshot<PhysicalPartition>>>,
    /// The bytes of the fetched statuses, charged while they're held.
    results_bytes: usize,
    /// Window position the cursor is on.
    current: Option<usize>,
    /// Whether the read hands out its keys alone, fetching no status.
    keys_only: bool,
    /// The key a keys-only read is on.
    key: Option<KeptKey>,
    held: Held,
    /// Learns how many statuses each multi-get requests, and how many index
    /// keys the read examined.
    fetched: Box<dyn Fn(usize, u64) + Send>,
    /// Index keys examined that `fetched` has learned of.
    reported: u64,
    /// How the read ended, once it holds nothing.
    ended: Option<Ended>,
    /// Last: the runs and the fetched window are dropped before the snapshot.
    /// `None` once the read ended.
    snapshot: Option<ReadSnapshot>,
}

impl Drop for EntryIndexCursor {
    /// A read dropped part-way, say past a query's LIMIT, still tells what it
    /// examined.
    fn drop(&mut self) {
        self.report(0);
    }
}

/// How opening went: the runs to merge and what the read holds, or the scan's
/// reason and the index keys examined before it was chosen.
enum Opened {
    Index(Source, Held),
    Scan(ScanReason, u64),
}

/// How a read that holds nothing ended.
#[derive(Clone, Copy)]
enum Ended {
    Done,
    Failed,
}

impl EntryIndexCursor {
    /// The cursor, or `None` if the read scans instead: the index can't stand in
    /// for a scan on this snapshot ([`EntryIndexRead::unusable`]), or finding its
    /// runs takes more than one read allows. Nothing is held then. Either way,
    /// `execution` learns the path before this returns.
    #[cfg(test)]
    pub(super) fn open(
        snapshot: &ReadSnapshot,
        read: &EntryIndexRead,
        execution: &EntryIndexExecution,
    ) -> Result<Option<Self>> {
        Self::open_with(snapshot, read, execution, None)
    }

    /// [`Self::open`], also reading each invocation's entry if `entries` is
    /// `Some(transitions)` ([`Self::entry`]), with its transition time if
    /// `transitions`.
    pub(super) fn open_with(
        snapshot: &ReadSnapshot,
        read: &EntryIndexRead,
        execution: &EntryIndexExecution,
        entries: Option<bool>,
    ) -> Result<Option<Self>> {
        let hands = match entries {
            Some(transitions) => Hands::StatusAndEntry { transitions },
            None => Hands::Status,
        };
        Self::open_as(snapshot, read, execution, hands)
    }

    /// [`Self::open`] for a keys-only read: it hands out each invocation's key
    /// alone ([`Self::current_key`]) and fetches nothing.
    pub(super) fn open_keys(
        snapshot: &ReadSnapshot,
        read: &EntryIndexRead,
        execution: &EntryIndexExecution,
    ) -> Result<Option<Self>> {
        Self::open_as(snapshot, read, execution, Hands::Key)
    }

    fn open_as(
        snapshot: &ReadSnapshot,
        read: &EntryIndexRead,
        execution: &EntryIndexExecution,
        hands: Hands,
    ) -> Result<Option<Self>> {
        let Execution {
            memory,
            chosen,
            fetched,
            estimated,
            estimates: report,
            ..
        } = execution.take()?;
        let memory = SharedMemory(Arc::new(Mutex::new(memory)));
        // Discovery's work counts even if it fails: the error stays the read's.
        let mut discovered = 0;
        let mut estimates = EntryIndexEstimates::default();
        let opened = Self::try_open(
            snapshot,
            read,
            memory,
            hands,
            &mut discovered,
            &mut estimates,
        );
        if let Some(estimate) = estimates.range {
            estimated(estimate);
            report(estimates);
        }
        let opened = match opened {
            Ok(opened) => opened,
            Err(error) => {
                if discovered > 0 {
                    fetched(0, discovered);
                }
                return Err(error);
            }
        };
        let cursor = match opened {
            Opened::Index(source, held) => Ok(Self::new(
                snapshot,
                source,
                Arc::clone(&read.conditions),
                held,
                fetched,
                hands,
                read.sorted_batch(),
            )),
            Opened::Scan(reason, examined) => {
                // What discovery examined before it gave up is work done too.
                if examined > 0 {
                    fetched(0, examined);
                }
                Err(reason)
            }
        };
        chosen(match &cursor {
            Ok(cursor) => EntryIndexPath::Index {
                runs: cursor.source.as_ref().map_or(0, Source::runs),
            },
            Err(reason) => EntryIndexPath::Scan(*reason),
        });
        Ok(cursor.ok())
    }

    fn try_open(
        snapshot: &ReadSnapshot,
        read: &EntryIndexRead,
        memory: SharedMemory,
        hands: Hands,
        discovered: &mut u64,
        estimates: &mut EntryIndexEstimates,
    ) -> Result<Opened> {
        if let Some(reason) = read.unusable(snapshot)? {
            return Ok(Opened::Scan(reason, 0));
        }
        // A read that compares the pinned key's statuses with the runs it
        // finds, where it reads the index at all.
        let mut dense_key = false;
        if let IndexRead::Created {
            selection,
            scan_wide: Some(max),
            pinned,
            ..
        } = &read.index
        {
            let started = Instant::now();
            estimates.range = snapshot.approximate_range::<EntryByCreated>(selection)?;
            let wide = estimates
                .range
                .is_some_and(|estimate| estimate.exceeds(*max));
            if let Some(pinned) = pinned.as_ref().filter(|_| !wide) {
                estimates.pinned = snapshot.approximate_range::<InvocationStatusKeys>(pinned)?;
                dense_key = true;
            }
            estimates.elapsed += started.elapsed();
            if wide {
                return Ok(Opened::Scan(ScanReason::WideRange, 0));
            }
            // Without shares to compare, it scans before finding the runs.
            if dense_key && estimates.comparable().is_none() {
                return Ok(Opened::Scan(ScanReason::DenseKey, 0));
            }
        }
        // The caller's selections, their handler conditions included, and the
        // window with its keys, before the window is allocated. A keys-only
        // read has no window.
        let mut held = Held {
            memory: memory.clone(),
            bytes: 0,
        };
        let window = WINDOW * std::mem::size_of::<(InvocationId, Seq, Option<MillisSinceEpoch>)>()
            + WINDOW * KEY_LEN;
        held.grow(
            read.retained_bytes()
                + match hands {
                    Hands::Status => window,
                    Hands::StatusAndEntry { .. } => {
                        window + WINDOW * std::mem::size_of::<Option<InvocationEntry>>()
                    }
                    Hands::Key => 0,
                },
        )?;
        let lanes = match &read.index {
            IndexRead::Created { selection, .. } => {
                let discovery = snapshot.ordered_runs_counted::<EntryByCreated>(
                    Arc::clone(selection),
                    RUN_FIELDS,
                    read.direction,
                    LIMITS,
                    Box::new(memory),
                    discovered,
                )?;
                return Ok(match discovery {
                    OrderedRunsDiscovery::Ready(mut runs) => {
                        if dense_key {
                            let started = Instant::now();
                            estimates.runs = runs.approximate_runs(snapshot)?;
                            estimates.elapsed += started.elapsed();
                            if !estimates.index_is_sparser() {
                                // What discovery examined is work done too.
                                return Ok(Opened::Scan(ScanReason::DenseKey, runs.examined()));
                            }
                        }
                        Opened::Index(Source::Created(runs), held)
                    }
                    OrderedRunsDiscovery::TooManyRuns { examined } => {
                        Opened::Scan(ScanReason::TooManyRuns, examined)
                    }
                });
            }
            IndexRead::Status(lanes) => Lanes::open(
                snapshot,
                lanes,
                None,
                read.direction,
                LIMITS,
                (&memory, &mut held),
                discovered,
            )?
            .map(Source::Lanes),
            IndexRead::Transitioned(lanes) => Lanes::open(
                snapshot,
                lanes,
                None,
                read.direction,
                LIMITS,
                (&memory, &mut held),
                discovered,
            )?
            .map(Source::Transitioned),
        };
        Ok(match lanes {
            Some(source) => Opened::Index(source, held),
            None => Opened::Scan(ScanReason::TooManyRuns, *discovered),
        })
    }

    fn new(
        snapshot: &ReadSnapshot,
        source: Source,
        conditions: Arc<EntryConditions>,
        held: Held,
        fetched: Box<dyn Fn(usize, u64) + Send>,
        hands: Hands,
        sorted: Option<NonZeroUsize>,
    ) -> Self {
        let window = if hands == Hands::Key { 0 } else { WINDOW };
        let sorted = sorted
            .filter(|_| hands != Hands::Key)
            .map(|keys| SortedBatch {
                capacity: keys.get(),
                keys: VecDeque::new(),
                sorted: false,
            });
        Self {
            source: Some(source),
            runs_done: false,
            conditions,
            window: Vec::with_capacity(window),
            next: None,
            entries: matches!(hands, Hands::StatusAndEntry { .. })
                .then(|| Vec::with_capacity(WINDOW)),
            sorted,
            transitions: hands == Hands::StatusAndEntry { transitions: true },
            key_buf: Vec::with_capacity(window * KEY_LEN),
            results: None,
            results_bytes: 0,
            current: None,
            keys_only: hands == Hands::Key,
            key: None,
            held,
            fetched,
            reported: 0,
            ended: None,
            snapshot: Some(snapshot.clone()),
        }
    }

    /// Tells `fetched` of a multi-get of `statuses`, if any, and of the index
    /// keys examined since it last learned.
    fn report(&mut self, statuses: usize) {
        let examined = self.source.as_ref().map_or(self.reported, Source::examined);
        let new = examined.saturating_sub(self.reported);
        if statuses > 0 || new > 0 {
            (self.fetched)(statuses, new);
        }
        self.reported = examined;
    }

    /// The next step. A step that fails, or finds the read done, releases
    /// everything the read holds, its snapshot included.
    pub(super) fn advance(&mut self) -> Result<CursorStep> {
        let step = self.step();
        match step {
            Err(_) => self.release(Ended::Failed),
            Ok(CursorStep::Done) => self.release(Ended::Done),
            Ok(_) => {}
        }
        step
    }

    /// Drops what the read holds and its charge: the merge of the runs, the
    /// window with its keys, the fetched statuses and the snapshot.
    fn release(&mut self, ended: Ended) {
        self.report(0);
        self.source = None;
        self.results = None;
        self.results_bytes = 0;
        self.window = Vec::new();
        self.entries = self.entries.as_ref().map(|_| Vec::new());
        self.sorted = None;
        self.key_buf = Vec::new();
        self.next = None;
        self.current = None;
        self.key = None;
        let held = self.held.bytes;
        self.held.shrink(held);
        self.snapshot = None;
        self.ended = Some(ended);
    }

    fn step(&mut self) -> Result<CursorStep> {
        match self.ended {
            Some(Ended::Done) => return Ok(CursorStep::Done),
            Some(Ended::Failed) => {
                return Err(StorageError::Generic(anyhow::anyhow!(
                    "the entry-index read failed earlier"
                )));
            }
            None => {}
        }
        let (Some(source), Some(snapshot)) = (&mut self.source, &self.snapshot) else {
            return Err(StorageError::DataIntegrityError);
        };
        snapshot.check_active()?;
        self.current = None;
        if self.keys_only {
            // Each admitted key is a row: there is no status to fetch.
            self.key = None;
            if self.runs_done {
                return Ok(CursorStep::Done);
            }
            return Ok(match source.advance()? {
                CursorStep::Done => {
                    self.runs_done = true;
                    CursorStep::Done
                }
                CursorStep::Skipped => CursorStep::Skipped,
                CursorStep::Record => {
                    let key = source.current()?;
                    match key.canonical_id.to_base_entry_id().to_invocation_id() {
                        Some(id) if self.conditions.admit(&id, key.value)? => {
                            self.key = Some(KeptKey {
                                id,
                                created_at: key.created_at,
                                service: key.service,
                                entry: key.entry,
                            });
                            CursorStep::Record
                        }
                        _ => CursorStep::Skipped,
                    }
                }
            });
        }
        if let Some(next) = self.next {
            if next < self.window.len() {
                self.next = Some(next + 1);
                return self.check(next);
            }
            self.next = None;
            self.window.clear();
            if let Some(entries) = &mut self.entries {
                entries.clear();
            }
            self.results = None;
            self.held.shrink(std::mem::take(&mut self.results_bytes));
        }
        if let Some(batch) = &mut self.sorted {
            if !batch.sorted {
                if batch.keys.len() < batch.capacity && !self.runs_done {
                    match source.advance()? {
                        CursorStep::Done => self.runs_done = true,
                        CursorStep::Skipped => {}
                        CursorStep::Record => {
                            let key = source.current()?;
                            if let Some(id) = key.canonical_id.to_base_entry_id().to_invocation_id()
                                && self.conditions.admit(&id, key.value)?
                            {
                                let entry = key.entry.filter(|entry| {
                                    !self.transitions || entry.transitioned_at.is_some()
                                });
                                // Room for more, charged before it's allocated:
                                // a short read holds only what it collects.
                                if batch.keys.len() == batch.keys.capacity() {
                                    let more = batch
                                        .keys
                                        .capacity()
                                        .max(1024)
                                        .min(batch.capacity - batch.keys.len());
                                    self.held.grow(more * SORTED_FETCH_KEY_BYTES)?;
                                    batch.keys.reserve_exact(more);
                                }
                                batch.keys.push_back((
                                    id,
                                    key.canonical_id.seq(),
                                    key.created_at,
                                    entry,
                                ));
                            }
                        }
                    }
                    return Ok(CursorStep::Skipped);
                }
                // By ID: by partition key, then UUID, as the status keys'
                // big-endian bytes order them, without encoding any.
                batch
                    .keys
                    .make_contiguous()
                    .sort_unstable_by_key(|(id, ..)| *id);
                batch.sorted = true;
            }
            if batch.keys.is_empty() {
                batch.sorted = false;
                return Ok(if self.runs_done {
                    CursorStep::Done
                } else {
                    CursorStep::Skipped
                });
            }
            let take = WINDOW.min(batch.keys.len());
            for (id, seq, created_at, entry) in batch.keys.drain(..take) {
                self.window.push((id, seq, created_at));
                if let Some(entries) = &mut self.entries {
                    entries.push(entry);
                }
            }
        }
        if self.window.len() == WINDOW
            || ((self.runs_done || self.sorted.is_some()) && !self.window.is_empty())
        {
            self.fetch()?;
            self.next = Some(0);
            return Ok(CursorStep::Skipped);
        }
        if self.runs_done {
            return Ok(CursorStep::Done);
        }
        match source.advance()? {
            CursorStep::Done => self.runs_done = true,
            CursorStep::Skipped => {}
            CursorStep::Record => {
                let key = source.current()?;
                if let Some(id) = key.canonical_id.to_base_entry_id().to_invocation_id()
                    && self.conditions.admit(&id, key.value)?
                {
                    self.window
                        .push((id, key.canonical_id.seq(), key.created_at));
                    if let Some(entries) = &mut self.entries {
                        // A lane's key of `entry_by_status_created/1` doesn't tell
                        // the entry's transition time: `fetch_entries` reads the
                        // entry if the read hands it out.
                        entries.push(
                            key.entry.filter(|entry| {
                                !self.transitions || entry.transitioned_at.is_some()
                            }),
                        );
                    }
                }
            }
        }
        Ok(CursorStep::Skipped)
    }

    /// Requests the window's statuses with one multi-get, in index order, and
    /// charges them before the read keeps them. If the charge is refused, they
    /// are dropped here.
    fn fetch(&mut self) -> Result<()> {
        self.key_buf.clear();
        for (id, ..) in &self.window {
            create_invocation_status_key(id).serialize_to(&mut self.key_buf);
        }
        let (keys, remainder) = self.key_buf.as_chunks::<KEY_LEN>();
        debug_assert!(remainder.is_empty());
        let snapshot = self
            .snapshot
            .as_ref()
            .ok_or(StorageError::DataIntegrityError)?;
        let reader = snapshot.storage_snapshot().reader();
        let fetched = reader
            .multi_get_pinned(KeyKind::InvocationStatus, keys, false)
            .map_err(|error| StorageError::Generic(error.into()))?
            .into_owned();
        self.report(self.window.len());
        let mut bytes = 0;
        for slot in 0..self.window.len() {
            let value = fetched
                .get(slot)
                .map_err(|error| StorageError::Generic(error.into()))?;
            bytes += value.map_or(0, <[u8]>::len);
        }
        self.held.grow(bytes)?;
        self.results = Some(fetched);
        self.results_bytes = bytes;
        self.fetch_entries()
    }

    /// Fetches the window's entries with one multi-get, if the read asked for
    /// them and its index keys didn't tell them: `entry_by_created/1`'s don't,
    /// and a lane's don't tell their transition times.
    fn fetch_entries(&mut self) -> Result<()> {
        const ENTRY_KEY_LEN: usize = EntryStatusKey::serialized_length_fixed();
        let Some(entries) = &mut self.entries else {
            return Ok(());
        };
        if entries.iter().all(Option::is_some) {
            return Ok(());
        }
        self.key_buf.clear();
        for (id, ..) in &self.window {
            EntryStatusKey::from(*id).serialize_to(&mut self.key_buf);
        }
        let (keys, remainder) = self.key_buf.as_chunks::<ENTRY_KEY_LEN>();
        debug_assert!(remainder.is_empty());
        let snapshot = self
            .snapshot
            .as_ref()
            .ok_or(StorageError::DataIntegrityError)?;
        let reader = snapshot.storage_snapshot().reader();
        let values = reader
            .multi_get_pinned(KeyKind::VQueueEntryStatus, keys, false)
            .map_err(|error| StorageError::Generic(error.into()))?;
        for (slot, entry) in entries.iter_mut().enumerate() {
            let value = values
                .get(slot)
                .map_err(|error| StorageError::Generic(error.into()))?;
            *entry = value.map(decode_entry).transpose()?;
        }
        Ok(())
    }

    /// Positions the read on `slot` once its status corresponds to its entry,
    /// within the step, so that a mismatch fails the step.
    fn check(&mut self, slot: usize) -> Result<CursorStep> {
        let (id, seq, created_at) = self.window[slot];
        let Some(value) = self.value(slot)? else {
            return Err(StorageError::Generic(anyhow::anyhow!(
                "invocation {id} has a vqueue entry but no status, although its partition \
                 has fully migrated to vqueues"
            )));
        };
        let status = super::decode_invocation_status_lazy(value)?;
        // The entry names one incarnation: an invocation with the same ID, created
        // by another record, isn't the entry's. An invocation created before
        // statuses recorded their creation record has none, and is the entry's:
        // the migration doesn't revisit it, and it gets one only on its next
        // transition. Its creation time is still checked below.
        if status
            .inner
            .creation_seq
            .is_some_and(|creation_seq| creation_seq != seq.as_u64())
        {
            return Err(StorageError::Generic(anyhow::anyhow!(
                "invocation {id} was created by record {:?} but its vqueue entry by record {}",
                status.inner.creation_seq,
                seq.as_u64()
            )));
        }
        // The creation index order is the creation order of SQL's `created_at`
        // only if each entry was created with its invocation.
        if let Some(created_at) = created_at
            && status.inner.creation_time != created_at.as_u64()
        {
            return Err(StorageError::Generic(anyhow::anyhow!(
                "invocation {id} was created at {} ms but its vqueue entry at {} ms",
                status.inner.creation_time,
                created_at.as_u64()
            )));
        }
        self.current = Some(slot);
        Ok(CursorStep::Record)
    }

    fn value(&self, slot: usize) -> Result<Option<&[u8]>> {
        self.results
            .as_ref()
            .ok_or(StorageError::DataIntegrityError)?
            .get(slot)
            .map_err(|error| StorageError::Generic(error.into()))
    }

    /// The status the step positioned on, already checked against its entry.
    #[cfg(test)]
    pub(super) fn current(
        &self,
    ) -> Result<(
        InvocationId,
        restate_storage_api::protobuf_types::v1::lazy::InvocationStatusV2Lazy<'_>,
    )> {
        let (id, value) = self.current_raw()?;
        Ok((id, super::decode_invocation_status_lazy(value)?))
    }

    /// [`Self::current`], with the status's stored bytes.
    pub(super) fn current_raw(&self) -> Result<(InvocationId, &[u8])> {
        self.snapshot
            .as_ref()
            .ok_or(StorageError::DataIntegrityError)?
            .check_active()?;
        let slot = self.current.ok_or(StorageError::DataIntegrityError)?;
        let (id, ..) = self.window[slot];
        let value = self.value(slot)?.ok_or(StorageError::DataIntegrityError)?;
        Ok((id, value))
    }

    /// The invocation a keys-only read's step positioned on, as its key holds
    /// it: an invocation's key always holds its handler.
    pub(super) fn current_key(&self) -> Result<InvocationKeyRow<'_>> {
        self.snapshot
            .as_ref()
            .ok_or(StorageError::DataIntegrityError)?
            .check_active()?;
        let (Some(key), Some(source)) = (&self.key, &self.source) else {
            return Err(StorageError::DataIntegrityError);
        };
        let value = source.value()?.decode()?;
        Ok(InvocationKeyRow {
            id: key.id,
            created_at: key.created_at,
            target_service_name: key.service.as_str(),
            target_handler_name: value.handler.ok_or(StorageError::DataIntegrityError)?,
            scope: value.scope,
            origin: value.origin,
            entry: key.entry,
        })
    }

    /// The entry of the invocation the step positioned on, if the read asked
    /// for entries.
    pub(super) fn entry(&self) -> Result<Option<InvocationEntry>> {
        let slot = self.current.ok_or(StorageError::DataIntegrityError)?;
        Ok(self
            .entries
            .as_ref()
            .and_then(|entries| entries.get(slot).copied().flatten()))
    }
}

/// A charge for the entry-index reads' tests.
#[cfg(test)]
pub(crate) mod counting {
    use std::sync::{Arc, Mutex};

    use restate_storage_api::StorageError;

    use crate::Result;
    use crate::ordered_runs::RetainedMemory;

    /// Counts what a read charges. It refuses a charge that would pass
    /// `limit`, or one of exactly `refuse` bytes, and records the refusal.
    #[derive(Clone, Default)]
    pub(crate) struct Counting(Arc<Mutex<Charge>>);

    #[derive(Default)]
    pub(crate) struct Charge {
        pub(crate) now: usize,
        pub(crate) peak: usize,
        pub(crate) limit: Option<usize>,
        pub(crate) refuse: Option<usize>,
        pub(crate) refused: Option<usize>,
    }

    impl Counting {
        pub(crate) fn with(charge: Charge) -> Self {
            Self(Arc::new(Mutex::new(charge)))
        }

        pub(crate) fn now(&self) -> usize {
            self.0.lock().unwrap().now
        }

        pub(crate) fn refused(&self) -> Option<usize> {
            self.0.lock().unwrap().refused
        }

        pub(crate) fn peak(&self) -> usize {
            self.0.lock().unwrap().peak
        }
    }

    impl RetainedMemory for Counting {
        fn grow(&mut self, bytes: usize) -> Result<()> {
            let mut charge = self.0.lock().unwrap();
            if charge.limit.is_some_and(|limit| charge.now + bytes > limit)
                || charge.refuse == Some(bytes)
            {
                charge.refused = Some(bytes);
                return Err(StorageError::Generic(anyhow::anyhow!("refused")));
            }
            charge.now += bytes;
            charge.peak = charge.peak.max(charge.now);
            Ok(())
        }

        fn shrink(&mut self, bytes: usize) {
            self.0.lock().unwrap().now -= bytes;
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use restate_clock::UniqueTimestamp;
    use restate_rocksdb::RocksDbManager;
    use restate_storage_api::Transaction;
    use restate_storage_api::fsm_table::WriteFsmTable;
    use restate_storage_api::invocation_status_table::{
        CompletedInvocation, InvocationStatus, StatusTimestamps, WriteInvocationStatusTable,
    };
    use restate_storage_api::vqueue_table::stats::EntryStatistics;
    use restate_storage_api::vqueue_table::{
        EntryContext, EntryKey, EntryMetadata, EntryStateRef, Stage, Status, WriteVQueueTable,
    };
    use restate_storage_query_api::selection::ValuePredicate;
    use restate_storage_query_api::tables::index::EntryByCreatedClause;
    use restate_types::config::Configuration;
    use restate_types::identifiers::{InvocationUuid, PartitionId, WithPartitionKey};
    use restate_types::invocation::InvocationTarget;
    use restate_types::partitions::Partition;
    use restate_types::partitions::features::PersistedFeatures;
    use restate_types::sharding::KeyRange;
    use restate_types::vqueues::{EntryId, EntryTargetExt, VQueueId};
    use tokio_util::sync::CancellationToken;

    use crate::{PartitionStore, PartitionStoreManager};

    use super::counting::{Charge, Counting};
    use super::*;

    /// An execution charging `memory`, the path it takes, and the index keys it
    /// examines.
    fn execution(
        memory: &Counting,
    ) -> (
        EntryIndexExecution,
        std::sync::mpsc::Receiver<EntryIndexPath>,
        Arc<std::sync::atomic::AtomicU64>,
    ) {
        let (chosen, path) = std::sync::mpsc::channel();
        let examined = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let execution = EntryIndexExecution::new(
            Box::new(memory.clone()),
            move |taken| {
                let _ = chosen.send(taken);
            },
            {
                let examined = Arc::clone(&examined);
                move |_, keys| {
                    examined.fetch_add(keys, std::sync::atomic::Ordering::Relaxed);
                }
            },
        );
        (execution, path, examined)
    }

    /// Between steps, an entry-index read charges exactly what it holds: the
    /// merge of the runs, the caller's selection, the window with its keys and
    /// the fetched statuses, measured separately. It releases everything when
    /// it's done or dropped, a refused charge fails it, and it reports its path
    /// as it opens: the index, or a scan where the partition hasn't migrated.
    #[restate_core::test]
    async fn entry_index_reads_charge_what_they_hold_and_report_their_path() {
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        let mut store = manager
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap();
        let mut config = Configuration::default();
        config.common.experimental.set_indexes(true);
        store.mark_fully_migrated_to_vqueues().await;
        store
            .verify_and_run_migrations(CancellationToken::new(), &config)
            .await
            .unwrap();
        // Two windows of statuses.
        const BASE: u64 = 1_744_010_000_000;
        let target = InvocationTarget::service("S", "h");
        let mut tx = store.transaction();
        for index in 0..30u64 {
            let id = InvocationId::from_parts(index * 997, InvocationUuid::from_u128(index.into()));
            let created = MillisSinceEpoch::new(BASE + index);
            let mut completed = CompletedInvocation::mock_neo();
            completed.invocation_target = target.clone();
            completed.timestamps = StatusTimestamps::init(created);
            completed.creation_seq = Some(Seq::new(index));
            tx.put_invocation_status(&id, &InvocationStatus::Completed(completed))
                .unwrap();
            let created = UniqueTimestamp::from_unix_millis_unchecked(created);
            let key = EntryKey::new(false, created.to_unix_millis(), index, EntryId::from(id));
            tx.create_vqueue_entry_status(
                &EntryContext {
                    qid: &VQueueId::custom(id.partition_key(), "q"),
                    target: &target.entry_target_ref(),
                    origin: Default::default(),
                },
                EntryStateRef {
                    stage: Stage::Finished,
                    status: Status::Succeeded,
                    entry_key: &key,
                    metadata: &EntryMetadata::default(),
                    stats: &EntryStatistics::new(created, key.run_at()),
                },
            );
        }
        tx.put_state_machine_features(&PersistedFeatures {
            vqueues: true,
            ..Default::default()
        })
        .unwrap();
        tx.commit().await.unwrap();
        drop(tx);

        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
        let service = || {
            Selection::All.and(EntryByCreatedClause::TargetServiceName(
                ValuePredicate::Equal("S".into()),
            ))
        };
        let read = EntryIndexRead::prepare(&service(), ReadDirection::Forward).unwrap();
        let fixed = read.retained_bytes()
            + WINDOW * std::mem::size_of::<(InvocationId, Seq, MillisSinceEpoch)>()
            + WINDOW * KEY_LEN;
        assert!(read.retained_bytes() > 0);

        // Newest first, and backwards, oldest first.
        let backward = EntryIndexRead::prepare(&service(), ReadDirection::Backward).unwrap();
        let mut all = 0;
        for read in [&read, &backward] {
            let memory = Counting::default();
            let (opening, path, examined) = execution(&memory);
            let mut cursor = EntryIndexCursor::open(&snapshot, read, &opening)
                .unwrap()
                .unwrap();
            // One service, one handler: one run.
            assert_eq!(path.try_recv(), Ok(EntryIndexPath::Index { runs: 1 }));
            let (mut created, mut fetched) = (Vec::new(), 0);
            loop {
                let statuses = (0..cursor.window.len())
                    .filter_map(|slot| cursor.results.as_ref().map(|_| slot))
                    .map(|slot| cursor.value(slot).unwrap().map_or(0, <[u8]>::len))
                    .sum::<usize>();
                assert_eq!(cursor.results_bytes, statuses);
                assert_eq!(
                    memory.now(),
                    fixed + statuses + cursor.source.as_ref().unwrap().retained_bytes(),
                    "the charge is what the read holds"
                );
                fetched = fetched.max(statuses);
                match cursor.advance().unwrap() {
                    CursorStep::Record => {
                        created.push(cursor.current().unwrap().1.inner.creation_time)
                    }
                    CursorStep::Skipped => {}
                    CursorStep::Done => break,
                }
            }
            assert!(fetched > 0);
            assert_eq!(created.len(), 30);
            // Every entry's key, at least, once the read is done.
            all = examined.load(std::sync::atomic::Ordering::Relaxed);
            assert!(all >= 30, "{all}");
            if read.direction == ReadDirection::Forward {
                assert!(created.is_sorted_by(|newer, older| newer > older));
            } else {
                assert!(created.is_sorted_by(|older, newer| older < newer));
            }
            assert_eq!(memory.now(), 0, "everything is released at the end");
            assert!(cursor.snapshot.is_none() && cursor.advance().unwrap() == CursorStep::Done);
        }
        let memory = Counting::default();

        // Dropped part-way through a window, it releases everything too, and
        // tells what it examined until then.
        let (opening, _, examined) = execution(&memory);
        let mut cursor = EntryIndexCursor::open(&snapshot, &read, &opening)
            .unwrap()
            .unwrap();
        while cursor.advance().unwrap() != CursorStep::Record {}
        assert!(memory.now() > fixed);
        drop(cursor);
        // Here the merge read ahead every key before handing out a record.
        let part = examined.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(part, all);
        assert_eq!(memory.now(), 0);

        // A refused charge fails the read. Refused at the open, nothing opens.
        let refusing = Counting::with(Charge {
            limit: Some(fixed - 1),
            ..Default::default()
        });
        let (opening, _, _) = execution(&refusing);
        assert!(EntryIndexCursor::open(&snapshot, &read, &opening).is_err());
        assert_eq!((refusing.refused(), refusing.now()), (Some(fixed), 0));
        // Refused at discovery's largest charge, once it examined keys: the read
        // fails with the refusal, still tells those keys exactly once, and holds
        // nothing.
        let measuring = Counting::default();
        let (opening, _, _) = execution(&measuring);
        drop(EntryIndexCursor::open(&snapshot, &read, &opening).unwrap());
        let peak = measuring.peak();
        let refusing = Counting::with(Charge {
            limit: Some(peak - 1),
            ..Default::default()
        });
        let (chosen, path) = std::sync::mpsc::channel();
        let reports = Arc::new(Mutex::new(Vec::new()));
        let opening = EntryIndexExecution::new(
            Box::new(refusing.clone()),
            move |taken| {
                let _ = chosen.send(taken);
            },
            {
                let reports = Arc::clone(&reports);
                move |statuses, keys| reports.lock().unwrap().push((statuses, keys))
            },
        );
        let failed = EntryIndexCursor::open(&snapshot, &read, &opening)
            .err()
            .unwrap();
        assert!(failed.to_string().contains("refused"), "{failed}");
        let reports = reports.lock().unwrap().clone();
        assert!(
            matches!(reports.as_slice(), [(0, keys)] if *keys > 0),
            "{reports:?}"
        );
        assert!(path.try_recv().is_err(), "a failed open chooses no path");
        assert_eq!(refusing.now(), 0);
        // Refused for the first window of statuses, the newest 25, measured
        // directly: the cursor, still held, holds nothing and fails again.
        let status_len = |index: u64| {
            let id = InvocationId::from_parts(index * 997, InvocationUuid::from_u128(index.into()));
            let mut key = Vec::new();
            create_invocation_status_key(&id).serialize_to(&mut key);
            let reader = snapshot.storage_snapshot().reader();
            reader
                .get(KeyKind::InvocationStatus, &key)
                .unwrap()
                .unwrap()
                .len()
        };
        let window = (5..30).map(status_len).sum::<usize>();
        let refusing = Counting::with(Charge {
            refuse: Some(window),
            ..Default::default()
        });
        let (opening, path, _) = execution(&refusing);
        let (own, closed) = store.query_read(CancellationToken::new()).unwrap();
        let mut closed = std::pin::pin!(closed);
        let mut cursor = EntryIndexCursor::open(&own, &read, &opening)
            .unwrap()
            .unwrap();
        drop(own);
        assert_eq!(path.try_recv(), Ok(EntryIndexPath::Index { runs: 1 }));
        let failed = loop {
            match cursor.advance() {
                Ok(CursorStep::Done) => panic!("the read completes"),
                Ok(_) => {}
                Err(error) => break error,
            }
        };
        assert_eq!(refusing.refused(), Some(window), "{failed}");
        assert_eq!(refusing.now(), 0, "a failed read holds nothing");
        assert!(cursor.source.is_none() && cursor.results.is_none());
        assert_eq!(cursor.window.capacity() + cursor.key_buf.capacity(), 0);
        assert!(
            closed.as_mut().now_or_never().is_some(),
            "a failed read releases its snapshot"
        );
        assert!(cursor.advance().is_err());
        drop(cursor);

        // The newest invocation, with its creation record set as given.
        let id = InvocationId::from_parts(29 * 997, InvocationUuid::from_u128(29));
        let newest = async |store: &mut PartitionStore, creation_seq: Option<Seq>| {
            let mut completed = CompletedInvocation::mock_neo();
            completed.invocation_target = target.clone();
            completed.timestamps = StatusTimestamps::init(MillisSinceEpoch::new(BASE + 29));
            completed.creation_seq = creation_seq;
            let mut tx = store.transaction();
            tx.put_invocation_status(&id, &InvocationStatus::Completed(completed))
                .unwrap();
            tx.commit().await.unwrap();
        };

        // A status from before statuses recorded their creation record has none:
        // it is its entry's, and the read returns every invocation.
        newest(&mut store, None).await;
        let (own, _closed) = store.query_read(CancellationToken::new()).unwrap();
        let (opening, _, _) = execution(&memory);
        let mut cursor = EntryIndexCursor::open(&own, &read, &opening)
            .unwrap()
            .unwrap();
        let mut records = 0;
        while cursor.advance().unwrap() != CursorStep::Done {
            records += usize::from(cursor.current.is_some());
        }
        assert_eq!(records, 30, "a status without a creation record is read");
        drop(cursor);

        // A status of another incarnation than its entry fails the step that
        // reaches it, which releases everything too.
        newest(&mut store, Some(Seq::new(1_000))).await;
        let (own, closed) = store.query_read(CancellationToken::new()).unwrap();
        let mut closed = std::pin::pin!(closed);
        let (opening, _, _) = execution(&memory);
        let mut cursor = EntryIndexCursor::open(&own, &read, &opening)
            .unwrap()
            .unwrap();
        drop(own);
        let failed = loop {
            match cursor.advance() {
                Ok(CursorStep::Record) => panic!("the newest status is of another incarnation"),
                Ok(_) => {}
                Err(error) => break error,
            }
        };
        assert!(failed.to_string().contains("created by record"), "{failed}");
        assert_eq!(memory.now(), 0);
        assert!(cursor.source.is_none() && cursor.results.is_none());
        assert!(
            closed.as_mut().now_or_never().is_some(),
            "a failed read releases its snapshot"
        );
        drop(cursor);

        // A run longer than the merge reads ahead: dropped while it navigates
        // past what it last reported, the read still tells those keys.
        let big = InvocationTarget::service("Big", "h");
        let mut tx = store.transaction();
        for index in 0..400u64 {
            let n = 1_000 + index;
            let id = InvocationId::from_parts(n * 997, InvocationUuid::from_u128(n.into()));
            let created = MillisSinceEpoch::new(BASE + n);
            let mut completed = CompletedInvocation::mock_neo();
            completed.invocation_target = big.clone();
            completed.timestamps = StatusTimestamps::init(created);
            completed.creation_seq = Some(Seq::new(n));
            tx.put_invocation_status(&id, &InvocationStatus::Completed(completed))
                .unwrap();
            let created = UniqueTimestamp::from_unix_millis_unchecked(created);
            let key = EntryKey::new(false, created.to_unix_millis(), n, EntryId::from(id));
            tx.create_vqueue_entry_status(
                &EntryContext {
                    qid: &VQueueId::custom(id.partition_key(), "q"),
                    target: &big.entry_target_ref(),
                    origin: Default::default(),
                },
                EntryStateRef {
                    stage: Stage::Finished,
                    status: Status::Succeeded,
                    entry_key: &key,
                    metadata: &EntryMetadata::default(),
                    stats: &EntryStatistics::new(created, key.run_at()),
                },
            );
        }
        tx.commit().await.unwrap();
        drop(tx);
        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
        let read_big = EntryIndexRead::prepare(
            &Selection::All.and(EntryByCreatedClause::TargetServiceName(
                ValuePredicate::Equal("Big".into()),
            )),
            ReadDirection::Forward,
        )
        .unwrap();
        let (opening, _, examined) = execution(&memory);
        let mut cursor = EntryIndexCursor::open(&snapshot, &read_big, &opening)
            .unwrap()
            .unwrap();
        let unreported = loop {
            assert_ne!(cursor.advance().unwrap(), CursorStep::Done);
            let navigated = cursor.source.as_ref().map_or(0, Source::examined);
            if navigated > cursor.reported && cursor.reported > 0 {
                break navigated - cursor.reported;
            }
        };
        let before = examined.load(std::sync::atomic::Ordering::Relaxed);
        drop(cursor);
        assert_eq!(
            examined.load(std::sync::atomic::Ordering::Relaxed),
            before + unreported
        );
        drop(snapshot);

        // Not Complete: a migrated partition that doesn't maintain the index scans.
        let mut plain = manager
            .open(&Partition::new(PartitionId::from(1), KeyRange::FULL), None)
            .await
            .unwrap();
        let mut tx = plain.transaction();
        tx.put_state_machine_features(&PersistedFeatures {
            vqueues: true,
            ..Default::default()
        })
        .unwrap();
        tx.commit().await.unwrap();
        drop(tx);
        let (snapshot, _completed) = plain.query_read(CancellationToken::new()).unwrap();
        let (opening, path, _) = execution(&memory);
        assert!(
            EntryIndexCursor::open(&snapshot, &read, &opening)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            path.try_recv(),
            Ok(EntryIndexPath::Scan(ScanReason::NotComplete))
        );
        drop(snapshot);

        // Not migrated: the read scans, and holds nothing of the index.
        let mut tx = store.transaction();
        tx.put_state_machine_features(&PersistedFeatures::default())
            .unwrap();
        tx.commit().await.unwrap();
        drop(tx);
        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
        let (opening, path, _) = execution(&memory);
        assert!(
            EntryIndexCursor::open(&snapshot, &read, &opening)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            path.try_recv(),
            Ok(EntryIndexPath::Scan(ScanReason::NotMigrated))
        );
        assert_eq!(memory.now(), 0);
    }

    /// A read of invocation statuses or outcomes reads only the lanes their
    /// entries can be in, merged into creation order both ways: failed
    /// invocations skip every Succeeded key, and other stages every Finished
    /// one, and an entry of another handler is skipped on its key's value.
    /// The lanes' opening shares one read's limits, so lanes that each
    /// fit but together don't scan instead, before returning anything; later
    /// hours merge all of their runs, however many.
    #[restate_core::test]
    async fn status_lanes_merge_into_creation_order_within_shared_limits() {
        use restate_storage_query_api::tables::index::EntryByStatusCreatedClause;

        const HOUR: u64 = 3_600_000;
        const BASE: u64 = 1_744_009_200_000; // the start of an hour
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        let mut config = Configuration::default();
        config.common.experimental.set_indexes(true);
        let mut next = 0u64;
        // Stores an invocation of `service` and its entry in `stage` and `status`.
        let mut put = |tx: &mut crate::PartitionStoreTransaction<'_>,
                       service: &str,
                       stage: Stage,
                       status: Status,
                       created: u64| {
            next += 1;
            let id = InvocationId::from_parts(next * 7919, InvocationUuid::from_u128(next.into()));
            let target = InvocationTarget::service(service, "h");
            let created = MillisSinceEpoch::new(created);
            let mut completed = CompletedInvocation::mock_neo();
            completed.invocation_target = target.clone();
            completed.timestamps = StatusTimestamps::init(created);
            completed.creation_seq = Some(Seq::new(next));
            tx.put_invocation_status(&id, &InvocationStatus::Completed(completed))
                .unwrap();
            let created = UniqueTimestamp::from_unix_millis_unchecked(created);
            let key = EntryKey::new(false, created.to_unix_millis(), next, EntryId::from(id));
            tx.create_vqueue_entry_status(
                &EntryContext {
                    qid: &VQueueId::custom(id.partition_key(), "q"),
                    target: &target.entry_target_ref(),
                    origin: Default::default(),
                },
                EntryStateRef {
                    stage,
                    status,
                    entry_key: &key,
                    metadata: &EntryMetadata::default(),
                    stats: &EntryStatistics::new(created, key.run_at()),
                },
            );
            (created.to_unix_millis().as_u64(), stage, status)
        };
        let open = async |id: u16| {
            let mut store = manager
                .open(&Partition::new(PartitionId::from(id), KeyRange::FULL), None)
                .await
                .unwrap();
            store.mark_fully_migrated_to_vqueues().await;
            store
                .verify_and_run_migrations(CancellationToken::new(), &config)
                .await
                .unwrap();
            store
        };
        let migrated = |tx: &mut crate::PartitionStoreTransaction<'_>| {
            tx.put_state_machine_features(&PersistedFeatures {
                vqueues: true,
                ..Default::default()
            })
            .unwrap()
        };

        // Three hours of two services, in every kind of stage and status: the
        // statuses of each stage interleave in creation time.
        let mut store = open(10).await;
        let mut tx = store.transaction();
        let kinds = [
            (Stage::Finished, Status::Succeeded),
            (Stage::Finished, Status::Failed),
            (Stage::Finished, Status::Killed),
            (Stage::Finished, Status::Succeeded),
            (Stage::Running, Status::Started),
            (Stage::Inbox, Status::New),
            (Stage::Suspended, Status::Started),
            (Stage::Finished, Status::Succeeded),
        ];
        let mut stored = Vec::new();
        for n in 0..96u64 {
            let (stage, status) = kinds[(n % 8) as usize];
            let service = if n % 3 == 0 { "A" } else { "B" };
            stored.push(put(&mut tx, service, stage, status, BASE + n * (HOUR / 32)));
        }
        migrated(&mut tx);
        tx.commit().await.unwrap();
        drop(tx);
        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
        let read = |selection: Selection<StatusIndex>, direction| {
            EntryIndexRead::prepare_by_status(&selection.into(), direction).unwrap()
        };
        let failure = || {
            Selection::All.and(EntryByStatusCreatedClause::CompletionResult(
                ValuePredicate::Equal(Some("failure".into())),
            ))
        };
        let active = || {
            Selection::All.and(EntryByStatusCreatedClause::Status(ValuePredicate::In(
                vec!["invoked".into(), "inboxed".into(), "suspended".into()],
            )))
        };
        let memory = Counting::default();
        // Every record's creation time, and the keys the read examined.
        let records = |read: &EntryIndexRead| {
            let (opening, path, examined) = execution(&memory);
            let mut cursor = EntryIndexCursor::open(&snapshot, read, &opening)
                .unwrap()
                .unwrap();
            let mut created = Vec::new();
            loop {
                match cursor.advance().unwrap() {
                    CursorStep::Record => {
                        created.push(cursor.current().unwrap().1.inner.creation_time)
                    }
                    CursorStep::Skipped => {}
                    CursorStep::Done => break,
                }
            }
            assert_eq!(memory.now(), 0, "everything is released at the end");
            (
                path.try_recv().unwrap(),
                created,
                examined.load(std::sync::atomic::Ordering::Relaxed),
            )
        };
        let expected = |keep: &dyn Fn(Stage, Status) -> bool, backward: bool| {
            let mut times = stored
                .iter()
                .filter(|(_, stage, status)| keep(*stage, *status))
                .map(|(created, ..)| *created)
                .collect::<Vec<_>>();
            times.sort_unstable();
            if !backward {
                times.reverse();
            }
            times
        };
        let failed = |stage, status| stage == Stage::Finished && status != Status::Succeeded;
        let (path, created, examined) = records(&read(failure(), ReadDirection::Forward));
        // Two lanes, Failed and Killed, each with a run per service and hour.
        assert_eq!(path, EntryIndexPath::Index { runs: 4 });
        assert_eq!(created, expected(&failed, false));
        // At most twice the 24 failed keys; the 48 Succeeded ones aren't read.
        assert!(examined <= 2 * 24, "{examined}");
        let (_, created, _) = records(&read(failure(), ReadDirection::Backward));
        assert_eq!(created, expected(&failed, true));
        // The handler is checked on the keys' values: every entry's is "h".
        let handler = |name: &str| {
            failure().and(EntryByStatusCreatedClause::TargetHandlerName(
                ValuePredicate::Equal(name.into()),
            ))
        };
        let (_, created, _) = records(&read(handler("h"), ReadDirection::Forward));
        assert_eq!(created, expected(&failed, false));
        let (_, created, _) = records(&read(handler("other"), ReadDirection::Forward));
        assert!(created.is_empty());
        // Partition keys are checked on each entry's ID: of the failed
        // invocations, only those under the named keys are read. The n-th
        // stored invocation has the partition key (n + 1) * 7919; the 5th is
        // running, so its lane isn't read at all.
        let key = |n: u64| KeyRange::new((n + 1) * 7919, (n + 1) * 7919);
        let (_, created, _) = records(
            &read(failure(), ReadDirection::Forward)
                .with_partition_keys(PartitionKeyFilter::new([key(1), key(2), key(4)])),
        );
        assert_eq!(created, vec![stored[2].0, stored[1].0]);
        // Nothing selected: every lane, each entry once.
        for backward in [false, true] {
            let direction = if backward {
                ReadDirection::Backward
            } else {
                ReadDirection::Forward
            };
            let (_, created, _) = records(&read(Selection::All, direction));
            assert_eq!(created, expected(&|_, _| true, backward));
        }
        let (_, created, examined) = records(&read(active(), ReadDirection::Forward));
        assert_eq!(
            created,
            expected(&|stage, _| stage != Stage::Finished, false)
        );
        // At most twice the 36 active keys, which discovery and reading ahead
        // each visit; none of the 60 Finished keys beyond the probe's seeks.
        assert!(examined <= 2 * 36, "{examined}");
        // A service and a time window narrow every lane.
        let windowed = failure()
            .and(EntryByStatusCreatedClause::TargetServiceName(
                ValuePredicate::Equal("B".into()),
            ))
            .and(EntryByStatusCreatedClause::CreatedAt(
                ValuePredicate::Range {
                    lower: std::ops::Bound::Included(MillisSinceEpoch::new(BASE + HOUR)),
                    upper: std::ops::Bound::Unbounded,
                },
            ));
        let (_, created, _) = records(&read(windowed, ReadDirection::Forward));
        let b = stored
            .iter()
            .enumerate()
            .filter(|(n, (created, stage, status))| {
                n % 3 != 0 && *created >= BASE + HOUR && failed(*stage, *status)
            })
            .map(|(_, (created, ..))| *created)
            .rev()
            .collect::<Vec<_>>();
        assert_eq!(created, b);
        drop(snapshot);

        // Two lanes with 130 services each in their first hour: each lane fits
        // one read's 256 runs, both don't, so the read scans.
        let mut store = open(11).await;
        let mut tx = store.transaction();
        for (n, status) in (0..260u64).zip([Status::Failed, Status::Killed].into_iter().cycle()) {
            put(
                &mut tx,
                &format!("s{}", n / 2),
                Stage::Finished,
                status,
                BASE + n,
            );
        }
        migrated(&mut tx);
        tx.commit().await.unwrap();
        drop(tx);
        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
        let (opening, path, examined) = execution(&memory);
        let wide = read(failure(), ReadDirection::Forward);
        // Counted independently of the read's accounting: the probe and the
        // nine failure lanes' selections, each behind its own `Arc`.
        assert!(
            wide.retained_bytes()
                >= 10
                    * (std::mem::size_of::<KeySelection<EntryByStatusCreatedKey>>()
                        + 2 * std::mem::size_of::<usize>())
        );
        assert!(
            EntryIndexCursor::open(&snapshot, &wide, &opening)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            path.try_recv(),
            Ok(EntryIndexPath::Scan(ScanReason::TooManyRuns))
        );
        assert!(examined.load(std::sync::atomic::Ordering::Relaxed) > 0);
        assert_eq!(memory.now(), 0);
        drop(snapshot);

        // Later hours merge all of their runs, however many: the read has
        // returned rows, so it can't scan instead. Two lanes, each with one run
        // in its newest hour; in the hour before, the Failed lane has 257, more
        // than one read's first hours may have, and the Killed lane 130.
        let mut store = open(12).await;
        let mut tx = store.transaction();
        let mut times = Vec::new();
        for (status, older) in [(Status::Failed, 257u64), (Status::Killed, 130)] {
            let newest = put(
                &mut tx,
                &format!("{status}"),
                Stage::Finished,
                status,
                BASE + HOUR,
            );
            times.push(newest.0);
            for n in 0..older {
                let entry = put(
                    &mut tx,
                    &format!("{status}{n}"),
                    Stage::Finished,
                    status,
                    BASE + n,
                );
                times.push(entry.0);
            }
        }
        migrated(&mut tx);
        tx.commit().await.unwrap();
        drop(tx);
        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
        let (opening, path, _) = execution(&memory);
        let mut cursor = EntryIndexCursor::open(&snapshot, &wide, &opening)
            .unwrap()
            .unwrap();
        assert_eq!(path.try_recv(), Ok(EntryIndexPath::Index { runs: 2 }));
        let mut created = Vec::new();
        while cursor.advance().unwrap() != CursorStep::Done {
            if let Ok((_, status)) = cursor.current() {
                created.push(status.inner.creation_time);
            }
        }
        times.sort_unstable();
        times.reverse();
        assert_eq!(created, times);
        assert_eq!(memory.now(), 0, "a finished read holds nothing");
        drop((cursor, snapshot));

        // Opened, the read charges exactly what it holds: its selections, the
        // window, each lane's slot, place in the priming order and own charge,
        // and none of the probe's prefixes any more. Refused at its largest
        // charge, nothing opens and nothing stays charged.
        let mut store = open(14).await;
        let mut tx = store.transaction();
        for (n, status) in (0..6u64).zip(
            [Status::Failed, Status::Killed, Status::Cancelled]
                .into_iter()
                .cycle(),
        ) {
            put(&mut tx, "s", Stage::Finished, status, BASE + n);
        }
        migrated(&mut tx);
        tx.commit().await.unwrap();
        drop(tx);
        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
        let measuring = Counting::default();
        let (opening, _, _) = execution(&measuring);
        let cursor = EntryIndexCursor::open(&snapshot, &wide, &opening)
            .unwrap()
            .unwrap();
        let Some(Source::Lanes(lanes)) = &cursor.source else {
            panic!("a status read merges lanes");
        };
        assert_eq!(lanes.lanes.len(), 3);
        assert_eq!(lanes.unprimed.capacity(), 3);
        assert_eq!(
            measuring.now(),
            wide.retained_bytes()
                + WINDOW * std::mem::size_of::<(InvocationId, Seq, MillisSinceEpoch)>()
                + WINDOW * KEY_LEN
                + 3 * (std::mem::size_of::<crate::status_lanes::Lane<EntryByStatusCreated>>()
                    + std::mem::size_of::<usize>())
                + cursor.source.as_ref().unwrap().retained_bytes(),
            "the charge is what the opened read holds"
        );
        let peak = measuring.peak();
        drop(cursor);
        assert_eq!(measuring.now(), 0);
        let refusing = Counting::with(Charge {
            limit: Some(peak - 1),
            ..Default::default()
        });
        let (opening, path, _) = execution(&refusing);
        assert!(EntryIndexCursor::open(&snapshot, &wide, &opening).is_err());
        assert!(path.try_recv().is_err(), "a failed open chooses no path");
        assert_eq!(refusing.now(), 0, "a refused open holds nothing");
    }

    /// A read checks every condition on a column the index's values hold before
    /// it fetches a status: the scope, as a point, a prefix or NULL, through
    /// every index, and, through `entry_by_created/1`, the service key, the
    /// caller's service and the limit key. Only the matching entries' statuses
    /// are fetched, and every one of them is returned. A prefix of the service,
    /// which the keys hold, seeks: the read doesn't examine the other services'
    /// keys.
    #[restate_core::test]
    async fn value_conditions_skip_entries_before_their_statuses_are_fetched() {
        use std::collections::BTreeSet;
        use std::ops::Bound::{Excluded, Included};
        use std::sync::atomic::{AtomicU64, Ordering};

        use restate_storage_query_api::tables::index::{
            EntryByStatusCreatedClause, EntryByStatusTransitionedClause,
        };
        use restate_types::Scope;
        use restate_types::invocation::{Source, VirtualObjectHandlerType};

        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        let mut store = manager
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap();
        let mut config = Configuration::default();
        config.common.experimental.set_indexes(true);
        store.mark_fully_migrated_to_vqueues().await;
        store
            .verify_and_run_migrations(CancellationToken::new(), &config)
            .await
            .unwrap();

        // 24 finished invocations of objects Sa, Sb and T, 8 each: by turns
        // unscoped, in scope tenant-a and in tenant-b; every other one called by
        // Edge; limit keys acme/eu, acme, none, none; object keys k0 and k1.
        const BASE: u64 = 1_744_010_000_000;
        let service = |n: u64| ["Sa", "Sb", "T"][(n / 8) as usize];
        let scope = |n: u64| [None, Some("tenant-a"), Some("tenant-b")][(n % 3) as usize];
        let caller = |n: u64| n.is_multiple_of(2).then_some("Edge");
        let limit_key = |n: u64| [Some("acme/eu"), Some("acme"), None, None][(n % 4) as usize];
        let object_key = |n: u64| format!("k{}", n % 2);
        let mut tx = store.transaction();
        for n in 0..24u64 {
            let id = InvocationId::from_parts(n * 997, InvocationUuid::from_u128(n.into()));
            let target = InvocationTarget::virtual_object(
                service(n),
                object_key(n),
                "h",
                VirtualObjectHandlerType::Exclusive,
            )
            .with_scope(scope(n).map(|scope| Scope::try_non_interned(scope).unwrap()));
            let created = MillisSinceEpoch::new(BASE + n);
            let mut completed = CompletedInvocation::mock_neo();
            completed.invocation_target = target.clone();
            completed.timestamps = StatusTimestamps::init(created);
            completed.creation_seq = Some(Seq::new(n));
            if let Some(caller) = caller(n) {
                completed.source = Source::Service(
                    InvocationId::from_parts(1, InvocationUuid::from_u128(999)),
                    InvocationTarget::service(caller, "route"),
                );
            }
            if let Some(limit_key) = limit_key(n) {
                completed.limit_key = limit_key.parse().unwrap();
            }
            let status = InvocationStatus::Completed(completed);
            tx.put_invocation_status(&id, &status).unwrap();
            let created = UniqueTimestamp::from_unix_millis_unchecked(created);
            let key = EntryKey::new(false, created.to_unix_millis(), n, EntryId::from(id));
            tx.create_vqueue_entry_status(
                &EntryContext {
                    qid: &VQueueId::custom(id.partition_key(), "q"),
                    target: &target.entry_target_ref(),
                    origin: status.entry_origin(),
                },
                EntryStateRef {
                    stage: Stage::Finished,
                    status: Status::Succeeded,
                    entry_key: &key,
                    metadata: &EntryMetadata::default(),
                    stats: &EntryStatistics::new(created, key.run_at()),
                },
            );
        }
        tx.put_state_machine_features(&PersistedFeatures {
            vqueues: true,
            ..Default::default()
        })
        .unwrap();
        tx.commit().await.unwrap();
        drop(tx);

        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
        let memory = Counting::default();
        // The invocations a read returns, by their index n, how many statuses
        // it fetched and how many index keys it examined.
        let examined = Arc::new(AtomicU64::new(0));
        let records = |read: EntryIndexRead| {
            let fetched = Arc::new(AtomicU64::new(0));
            examined.store(0, Ordering::Relaxed);
            let execution = EntryIndexExecution::new(Box::new(memory.clone()), |_| {}, {
                let fetched = Arc::clone(&fetched);
                let examined = Arc::clone(&examined);
                move |statuses, keys| {
                    fetched.fetch_add(statuses as u64, Ordering::Relaxed);
                    examined.fetch_add(keys, Ordering::Relaxed);
                }
            });
            let mut cursor = EntryIndexCursor::open(&snapshot, &read, &execution)
                .unwrap()
                .unwrap();
            let mut returned = BTreeSet::new();
            loop {
                match cursor.advance().unwrap() {
                    CursorStep::Record => {
                        let created = cursor.current().unwrap().1.inner.creation_time;
                        returned.insert(created - BASE);
                    }
                    CursorStep::Skipped => {}
                    CursorStep::Done => break,
                }
            }
            drop(cursor);
            (returned, fetched.load(Ordering::Relaxed))
        };
        let expected = |keep: &dyn Fn(u64) -> bool| (0..24).filter(|n| keep(*n)).collect();
        let text = |value: &str| Some(ReString::from(value));
        let created = |clause: EntryIndexClause| {
            EntryIndexRead::prepare(&Selection::All.and(clause), ReadDirection::Forward).unwrap()
        };

        // A condition, its clause, and the invocations it keeps.
        type Case<'a> = (&'a str, EntryIndexClause, &'a dyn Fn(u64) -> bool);
        #[rustfmt::skip]
        let cases: [Case<'_>; 13] = [
            ("scope = 'tenant-a'",
                EntryIndexClause::Scope(ValuePredicate::Equal(text("tenant-a"))),
                &|n| scope(n) == Some("tenant-a")),
            ("scope >= 'tenant-' AND scope < 'tenant.'",
                EntryIndexClause::Scope(ValuePredicate::Range {
                    lower: Included(text("tenant-")),
                    upper: Excluded(text("tenant.")),
                }),
                &|n| scope(n).is_some()),
            ("scope LIKE 'tenant-b%'",
                EntryIndexClause::ScopeStartsWith("tenant-b".into()),
                &|n| scope(n) == Some("tenant-b")),
            // NULL doesn't start with the empty string either.
            ("scope LIKE '%'",
                EntryIndexClause::ScopeStartsWith("".into()),
                &|n| scope(n).is_some()),
            ("scope IS NULL",
                EntryIndexClause::Scope(ValuePredicate::Equal(None)),
                &|n| scope(n).is_none()),
            ("target_service_key = 'k1'",
                EntryIndexClause::TargetServiceKey(ValuePredicate::Equal(text("k1"))),
                &|n| object_key(n) == "k1"),
            ("invoked_by_service_name = 'Edge'",
                EntryIndexClause::InvokedByServiceName(ValuePredicate::Equal(text("Edge"))),
                &|n| caller(n).is_some()),
            ("invoked_by_service_name IS NULL",
                EntryIndexClause::InvokedByServiceName(ValuePredicate::Equal(None)),
                &|n| caller(n).is_none()),
            ("limit_key IN ('acme', 'beta')",
                EntryIndexClause::LimitKey(ValuePredicate::In(vec![text("acme"), text("beta")])),
                &|n| limit_key(n) == Some("acme")),
            ("limit_key LIKE 'acme/%'",
                EntryIndexClause::LimitKeyStartsWith("acme/".into()),
                &|n| limit_key(n) == Some("acme/eu")),
            ("invoked_by_service_name LIKE 'Ed%'",
                EntryIndexClause::InvokedByServiceNameStartsWith("Ed".into()),
                &|n| caller(n).is_some()),
            ("target_service_key LIKE 'k1%'",
                EntryIndexClause::TargetServiceKeyStartsWith("k1".into()),
                &|n| object_key(n) == "k1"),
            ("target_handler_name LIKE 'g%'",
                EntryIndexClause::TargetHandlerNameStartsWith("g".into()),
                &|_| false),
        ];
        // How many keys a read examines.
        let examines = |read: EntryIndexRead| {
            records(read);
            examined.load(Ordering::Relaxed)
        };
        let every_key =
            examines(EntryIndexRead::prepare(&Selection::All, ReadDirection::Forward).unwrap());
        for (condition, clause, keep) in cases {
            let want: BTreeSet<u64> = expected(keep);
            let (returned, fetched) = records(created(clause));
            assert_eq!(returned, want, "{condition}");
            assert_eq!(
                fetched,
                want.len() as u64,
                "{condition}: only matches are fetched"
            );
            assert_eq!(
                examined.load(Ordering::Relaxed),
                every_key,
                "{condition}: the value holds the column"
            );
        }
        // The key holds the service: a prefix of it seeks, as the services it
        // names do, and examines no other service's keys.
        let services = |names: &[&str]| {
            EntryIndexClause::TargetServiceName(ValuePredicate::In(
                names.iter().map(|name| ReString::from(*name)).collect(),
            ))
        };
        for (prefix, names) in [("S", &["Sa", "Sb"][..]), ("T", &["T"]), ("U", &["U"])] {
            let want: BTreeSet<u64> = expected(&|n| names.contains(&service(n)));
            let read = created(EntryIndexClause::TargetServiceNameStartsWith(prefix.into()));
            assert_eq!(
                (records(read), examined.load(Ordering::Relaxed)),
                (
                    (want.clone(), want.len() as u64),
                    examines(created(services(names)))
                ),
                "target_service_name LIKE '{prefix}%'"
            );
        }
        assert!(examines(created(services(&["T"]))) < every_key);
        // Conditions on several columns all apply.
        let (returned, fetched) = records(
            EntryIndexRead::prepare(
                &Selection::All
                    .and(EntryIndexClause::Scope(ValuePredicate::Equal(text(
                        "tenant-a",
                    ))))
                    .and(EntryIndexClause::InvokedByServiceName(
                        ValuePredicate::Equal(text("Edge")),
                    )),
                ReadDirection::Forward,
            )
            .unwrap(),
        );
        let want: BTreeSet<u64> =
            expected(&|n| scope(n) == Some("tenant-a") && caller(n).is_some());
        assert_eq!((returned, fetched), (want.clone(), want.len() as u64));

        // The status indexes' values hold the scope too.
        let want: BTreeSet<u64> = expected(&|n| scope(n) == Some("tenant-b"));
        let by_status = EntryIndexRead::prepare_by_status(
            &Selection::All
                .and(EntryByStatusCreatedClause::Scope(ValuePredicate::Equal(
                    text("tenant-b"),
                )))
                .into(),
            ReadDirection::Forward,
        )
        .unwrap();
        assert_eq!(records(by_status), (want.clone(), want.len() as u64));
        let by_transition = EntryIndexRead::prepare_by_status_transitioned(
            &Selection::All
                .and(EntryByStatusTransitionedClause::Scope(
                    ValuePredicate::Equal(text("tenant-b")),
                ))
                .into(),
            ReadDirection::Forward,
        )
        .unwrap();
        assert_eq!(records(by_transition), (want.clone(), want.len() as u64));
        // So do a prefix of the scope, which they check, and of the service,
        // which they seek.
        let want: BTreeSet<u64> = expected(&|n| scope(n) == Some("tenant-b") && service(n) == "T");
        let by_status = EntryIndexRead::prepare_by_status(
            &Selection::All
                .and(EntryByStatusCreatedClause::ScopeStartsWith(
                    "tenant-b".into(),
                ))
                .and(EntryByStatusCreatedClause::TargetServiceNameStartsWith(
                    "T".into(),
                ))
                .into(),
            ReadDirection::Forward,
        )
        .unwrap();
        assert_eq!(records(by_status), (want.clone(), want.len() as u64));
        let prefixed = examined.load(Ordering::Relaxed);
        let named = EntryIndexRead::prepare_by_status(
            &Selection::All
                .and(EntryByStatusCreatedClause::TargetServiceName(
                    ValuePredicate::Equal("T".into()),
                ))
                .into(),
            ReadDirection::Forward,
        )
        .unwrap();
        assert_eq!(prefixed, examines(named));
        let by_transition = EntryIndexRead::prepare_by_status_transitioned(
            &Selection::All
                .and(EntryByStatusTransitionedClause::ScopeStartsWith(
                    "tenant-b".into(),
                ))
                .and(EntryByStatusTransitionedClause::TargetServiceNameStartsWith("T".into()))
                .into(),
            ReadDirection::Forward,
        )
        .unwrap();
        assert_eq!(records(by_transition), (want.clone(), want.len() as u64));
        let prefixed = examined.load(Ordering::Relaxed);
        let named = EntryIndexRead::prepare_by_status_transitioned(
            &Selection::All
                .and(EntryByStatusTransitionedClause::TargetServiceName(
                    ValuePredicate::Equal("T".into()),
                ))
                .into(),
            ReadDirection::Forward,
        )
        .unwrap();
        assert_eq!(prefixed, examines(named));
        assert_eq!(memory.now(), 0, "everything is released at the end");
    }

    #[restate_core::test]
    async fn reads_since_a_time_scan_wide_ranges_and_fetch_sorted() {
        use std::ops::Bound::{Included, Unbounded};

        use restate_types::invocation::VirtualObjectHandlerType;

        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        let mut store = manager
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap();
        let mut config = Configuration::default();
        config.common.experimental.set_indexes(true);
        store.mark_fully_migrated_to_vqueues().await;
        store
            .verify_and_run_migrations(CancellationToken::new(), &config)
            .await
            .unwrap();

        // 8192 finished invocations, flushed, so that the index's keys span
        // several of the files' blocks. Their partition keys are scattered, so
        // their statuses' key order isn't their creation order.
        const BASE: u64 = 1_744_010_000_000;
        const COUNT: u64 = 8192;
        let mut tx = store.transaction();
        for n in 0..COUNT {
            let id = InvocationId::from_parts(
                n.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 1,
                InvocationUuid::from_u128(n.into()),
            );
            let target = InvocationTarget::virtual_object(
                "S",
                format!("k{n}"),
                "h",
                VirtualObjectHandlerType::Exclusive,
            );
            let created = MillisSinceEpoch::new(BASE + n);
            let mut completed = CompletedInvocation::mock_neo();
            completed.invocation_target = target.clone();
            completed.timestamps = StatusTimestamps::init(created);
            completed.creation_seq = Some(Seq::new(n));
            let status = InvocationStatus::Completed(completed);
            tx.put_invocation_status(&id, &status).unwrap();
            let created = UniqueTimestamp::from_unix_millis_unchecked(created);
            let key = EntryKey::new(false, created.to_unix_millis(), n, EntryId::from(id));
            tx.create_vqueue_entry_status(
                &EntryContext {
                    qid: &VQueueId::custom(id.partition_key(), "q"),
                    target: &target.entry_target_ref(),
                    origin: status.entry_origin(),
                },
                EntryStateRef {
                    stage: Stage::Finished,
                    status: Status::Succeeded,
                    entry_key: &key,
                    metadata: &EntryMetadata::default(),
                    stats: &EntryStatistics::new(created, key.run_at()),
                },
            );
        }
        tx.put_state_machine_features(&PersistedFeatures {
            vqueues: true,
            ..Default::default()
        })
        .unwrap();
        tx.commit().await.unwrap();
        drop(tx);
        store.partition_db().flush_memtables(true).await.unwrap();

        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
        // The path a read takes, and the estimate it learned, if any.
        let open = |read: EntryIndexRead| {
            let path = Arc::new(Mutex::new(None));
            let estimate = Arc::new(Mutex::new(None));
            let execution = EntryIndexExecution::new(
                Box::new(()),
                {
                    let path = Arc::clone(&path);
                    move |chosen| *path.lock().unwrap() = Some(chosen)
                },
                |_, _| {},
            )
            .with_estimated({
                let estimate = Arc::clone(&estimate);
                move |found| *estimate.lock().unwrap() = Some(found)
            });
            drop(EntryIndexCursor::open(&snapshot, &read, &execution).unwrap());
            let path = path.lock().unwrap().take().unwrap();
            let estimate = estimate.lock().unwrap().take();
            (path, estimate)
        };
        let since = |millis: u64| {
            EntryIndexRead::prepare(
                &Selection::All.and(EntryIndexClause::CreatedAt(ValuePredicate::Range {
                    lower: Included(MillisSinceEpoch::new(millis)),
                    upper: Unbounded,
                })),
                ReadDirection::Forward,
            )
            .unwrap()
        };

        // Since before the first invocation, the read spans the whole index.
        let (path, estimate) = open(since(BASE).scan_wide_ranges(Share::of(0.125)));
        assert_eq!(path, EntryIndexPath::Scan(ScanReason::WideRange));
        let estimate = estimate.expect("a read that checks learns the estimate");
        assert_eq!(estimate.range, estimate.whole);
        assert!(estimate.whole.files > 0, "{estimate:?}");
        // Since an hour after the last one, it spans none of it.
        let (path, estimate) =
            open(since(BASE + COUNT + 3_600_000).scan_wide_ranges(Share::of(0.125)));
        assert_eq!(path, EntryIndexPath::Index { runs: 0 });
        let estimate = estimate.unwrap();
        assert_eq!(estimate.range.total(), 0, "{estimate:?}");
        // Allowed all of it, a read that checks reads the index too.
        let (path, estimate) = open(since(BASE).scan_wide_ranges(Share::ALL));
        assert!(matches!(path, EntryIndexPath::Index { .. }), "{path:?}");
        assert!(estimate.is_some());
        // A read that doesn't check reads the index however much it spans.
        let (path, estimate) = open(since(BASE));
        assert!(matches!(path, EntryIndexPath::Index { .. }), "{path:?}");
        assert_eq!(estimate, None);

        // The invocations a read returns, in its order, and the statuses it
        // fetched.
        let read_all = |read: EntryIndexRead| {
            let fetched = Arc::new(Mutex::new(0));
            let execution = EntryIndexExecution::new(Box::new(()), |_| {}, {
                let fetched = Arc::clone(&fetched);
                move |statuses, _| *fetched.lock().unwrap() += statuses
            });
            let mut cursor = EntryIndexCursor::open(&snapshot, &read, &execution)
                .unwrap()
                .unwrap();
            let mut returned = Vec::new();
            while let step = cursor.advance().unwrap()
                && step != CursorStep::Done
            {
                if step == CursorStep::Record {
                    returned.push(cursor.current().unwrap().0);
                }
            }
            drop(cursor);
            let fetched = *fetched.lock().unwrap();
            (returned, fetched)
        };
        // Fetched sorted, 1000 at a time, the same invocations come out, each
        // fetched once: within each batch in their statuses' key order, where
        // the index's order is their creation order.
        let (in_order, fetched) = read_all(since(BASE));
        assert_eq!((in_order.len(), fetched), (COUNT as usize, COUNT as usize));
        let (sorted, fetched) =
            read_all(since(BASE).fetch_sorted(NonZeroUsize::new(1000).unwrap()));
        assert_eq!(fetched, COUNT as usize);
        // Their statuses' keys, as RocksDB orders them.
        let keys = |ids: &[InvocationId]| {
            ids.iter()
                .map(|id| {
                    let mut key = Vec::new();
                    create_invocation_status_key(id).serialize_to(&mut key);
                    key
                })
                .collect::<Vec<_>>()
        };
        assert!(keys(&sorted).chunks(1000).all(|batch| batch.is_sorted()));
        assert!(!keys(&in_order).chunks(1000).all(|batch| batch.is_sorted()));
        let set =
            |ids: Vec<InvocationId>| ids.into_iter().collect::<std::collections::BTreeSet<_>>();
        assert_eq!(set(sorted), set(in_order));

        // A read with fewer keys than its batch holds only those: the last
        // hundred invocations, with room for a million.
        let memory = Counting::default();
        let execution = EntryIndexExecution::new(Box::new(memory.clone()), |_| {}, |_, _| {});
        let read = since(BASE + COUNT - 100).fetch_sorted(NonZeroUsize::new(1_000_000).unwrap());
        let mut cursor = EntryIndexCursor::open(&snapshot, &read, &execution)
            .unwrap()
            .unwrap();
        let mut returned = 0;
        while let step = cursor.advance().unwrap()
            && step != CursorStep::Done
        {
            returned += usize::from(step == CursorStep::Record);
        }
        drop(cursor);
        assert_eq!(returned, 100);
        assert!(memory.peak() < 100_000, "{}", memory.peak());
        assert_eq!(memory.now(), 0);
    }

    /// A read of a pinned key's invocations since a time reads the index where
    /// the runs it finds take less of it than the key's statuses take of
    /// theirs, by the margin, and the key's statuses otherwise, before it
    /// returns anything; a read wider than the default share scans first.
    #[restate_core::test]
    async fn pinned_reads_scan_dense_keys() {
        use std::ops::Bound::{self, Excluded, Included, Unbounded};

        use restate_storage_query_api::scan::ReadCursor;
        use restate_storage_query_api::selection::domain::Domain;
        use restate_types::config::QueryEngineOptions;
        use restate_types::identifiers::PartitionKey;

        use crate::invocation_status_table::{InvocationStatusKeys, InvocationStatusScan};

        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        let mut store = manager
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap();
        let mut config = Configuration::default();
        config.common.experimental.set_indexes(true);
        store.mark_fully_migrated_to_vqueues().await;
        store
            .verify_and_run_migrations(CancellationToken::new(), &config)
            .await
            .unwrap();

        // 21 hours of 1,500 invocations each, of four services, flushed: an
        // hour takes about a 21st of the index, under the default share a read
        // may span, two hours too. HOT holds 1,000 of the newest hour's and
        // 100 of each older one's, 3,000 in all, about a tenth of the
        // statuses; TINY 3 of the newest hour's. Each hour's invocations are
        // spread over it, HOT's among the others.
        const HOUR: u64 = 3_600_000;
        const FIRST: u64 = 1_744_009_200_000;
        const HOURS: u64 = 21;
        const NEWEST: u64 = FIRST + (HOURS - 1) * HOUR;
        const HOT: PartitionKey = 42;
        const TINY: PartitionKey = 77;
        let services = ["A", "B", "C", "D"];
        let mut created_at = Vec::new();
        let mut tx = store.transaction();
        let mut n = 0u64;
        for hour in 0..HOURS {
            let (hot, tiny) = if hour == HOURS - 1 {
                (1_000, 3)
            } else {
                (100, 0)
            };
            for i in 0..1_500 {
                n += 1;
                let key = if i < hot {
                    HOT
                } else if i < hot + tiny {
                    TINY
                } else {
                    n.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 1
                };
                let created = FIRST + hour * HOUR + (i * 7919 % 1_500) * (HOUR / 1_500);
                created_at.push((key, created));
                let id = InvocationId::from_parts(key, InvocationUuid::from_u128(n.into()));
                let target = InvocationTarget::service(services[(n % 4) as usize], "h");
                let created = MillisSinceEpoch::new(created);
                let mut completed = CompletedInvocation::mock_neo();
                completed.invocation_target = target.clone();
                completed.timestamps = StatusTimestamps::init(created);
                completed.creation_seq = Some(Seq::new(n));
                let status = InvocationStatus::Completed(completed);
                tx.put_invocation_status(&id, &status).unwrap();
                let created = UniqueTimestamp::from_unix_millis_unchecked(created);
                let key = EntryKey::new(false, created.to_unix_millis(), n, EntryId::from(id));
                tx.create_vqueue_entry_status(
                    &EntryContext {
                        qid: &VQueueId::custom(id.partition_key(), "q"),
                        target: &target.entry_target_ref(),
                        origin: status.entry_origin(),
                    },
                    EntryStateRef {
                        stage: Stage::Finished,
                        status: Status::Succeeded,
                        entry_key: &key,
                        metadata: &EntryMetadata::default(),
                        stats: &EntryStatistics::new(created, key.run_at()),
                    },
                );
            }
        }
        tx.put_state_machine_features(&PersistedFeatures {
            vqueues: true,
            ..Default::default()
        })
        .unwrap();
        tx.commit().await.unwrap();
        drop(tx);
        store.partition_db().flush_memtables(true).await.unwrap();
        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();

        // A read of `key`'s invocations created within `lower` and `upper`, at
        // the default share, comparing `key`'s statuses if `dense`.
        let max = Share::of(QueryEngineOptions::default().max_index_read_share);
        let read = |key: PartitionKey, (lower, upper): (Bound<u64>, Bound<u64>), dense: bool| {
            let read = EntryIndexRead::prepare(
                &Selection::All.and(EntryIndexClause::CreatedAt(ValuePredicate::Range {
                    lower: lower.map(MillisSinceEpoch::new),
                    upper: upper.map(MillisSinceEpoch::new),
                })),
                ReadDirection::Forward,
            )
            .unwrap()
            .scan_wide_ranges(max)
            .with_partition_keys(PartitionKeyFilter::new([KeyRange::new(key, key)]));
            let statuses = InvocationStatusKeys::prepare(&Selection::All, &Domain::values([key]));
            let statuses = Arc::new(statuses.unwrap());
            (
                if dense {
                    read.scan_dense_key(Arc::clone(&statuses))
                } else {
                    read
                },
                statuses,
            )
        };
        // The path it takes, its estimates, the statuses it returns, those it
        // fetched through the index, and the index keys it examined.
        let run = |(read, statuses): (EntryIndexRead, Arc<KeySelection<_>>)| {
            let path = Arc::new(Mutex::new(None));
            let estimates = Arc::new(Mutex::new(None));
            let work = Arc::new(Mutex::new((0, 0)));
            let execution = EntryIndexExecution::new(
                Box::new(()),
                {
                    let path = Arc::clone(&path);
                    move |chosen| *path.lock().unwrap() = Some(chosen)
                },
                {
                    let work = Arc::clone(&work);
                    move |statuses, keys| {
                        let mut work = work.lock().unwrap();
                        work.0 += statuses;
                        work.1 += keys;
                    }
                },
            )
            .with_estimates({
                let estimates = Arc::clone(&estimates);
                move |found| *estimates.lock().unwrap() = Some(found)
            });
            let mut cursor = snapshot
                .invocation_status_cursor(InvocationStatusScan::EntryIndex {
                    index: Arc::new(read),
                    fallback: statuses,
                    execution: Arc::new(execution),
                    transitions: false,
                })
                .unwrap();
            let mut returned = 0;
            loop {
                match cursor.advance().unwrap() {
                    CursorStep::Record => returned += 1,
                    CursorStep::Skipped => {}
                    CursorStep::Done => break,
                }
            }
            drop(cursor);
            let path = path.lock().unwrap().take().unwrap();
            let estimates = estimates.lock().unwrap().take();
            let (fetched, examined) = *work.lock().unwrap();
            (path, estimates, returned, fetched, examined)
        };
        let created = |key: PartitionKey, range: (Bound<u64>, Bound<u64>)| {
            created_at
                .iter()
                .filter(|(of, created)| *of == key && range.contains(created))
                .count()
        };
        let share = |part: ApproximateBytes, whole: ApproximateBytes| {
            part.total() as f64 / whole.total() as f64
        };

        // HOT's invocations of the last minute: the runs take about none of
        // the index, so the read walks them, and fetches HOT's alone.
        let minute = (Excluded(NEWEST + HOUR - 60_000), Unbounded);
        let (path, estimates, returned, fetched, _) = run(read(HOT, minute, true));
        assert_eq!(path, EntryIndexPath::Index { runs: 4 });
        assert!(returned > 0, "a short window isn't empty");
        assert_eq!(
            (returned, fetched),
            (created(HOT, minute), created(HOT, minute))
        );
        let estimates = estimates.unwrap();
        let (range, pinned) = (estimates.range.unwrap(), estimates.pinned.unwrap());
        assert!(share(range.range, range.whole) > 0.03, "{estimates:?}");
        assert!(
            share(estimates.runs.unwrap(), range.whole) < 0.005,
            "{estimates:?}"
        );
        assert!(share(pinned.range, pinned.whole) > 0.05, "{estimates:?}");

        // The whole newest hour: the runs take all of it, about a 21st of the
        // index, more than an eighth of HOT's tenth of the statuses. The read
        // found the runs, then scanned HOT's statuses, all 3,000 of them,
        // fetching none; forced through the index, it fetches 1,000.
        let hour = (Included(NEWEST), Excluded(NEWEST + HOUR));
        let (path, estimates, returned, fetched, examined) = run(read(HOT, hour, true));
        assert_eq!(path, EntryIndexPath::Scan(ScanReason::DenseKey));
        assert_eq!((returned, fetched), (3_000, 0));
        assert!((1..=8).contains(&examined), "discovery's keys: {examined}");
        let estimates = estimates.unwrap();
        let runs = share(estimates.runs.unwrap(), estimates.range.unwrap().whole);
        assert!(runs > 0.03, "{estimates:?}");
        let (path, _, returned, fetched, examined) = run(read(HOT, hour, false));
        assert_eq!(path, EntryIndexPath::Index { runs: 4 });
        assert_eq!((returned, fetched), (1_000, 1_000));
        assert!(examined >= 1_500, "{examined}");
        // Open-ended since the hour's start, the same.
        let (path, ..) = run(read(HOT, (Included(NEWEST), Unbounded), true));
        assert_eq!(path, EntryIndexPath::Scan(ScanReason::DenseKey));

        // Across two hours: the newest hour's runs from its start, and the
        // older hour from its first key, of which the read's later runs would
        // read only the end. The estimate takes all of that, to about a data
        // block of 64 KiB, here about half an hour's keys, and the read scans;
        // forced, it walks both hours' runs.
        let across = (Included(NEWEST - 600_000), Excluded(NEWEST + 300_000));
        let (path, estimates, ..) = run(read(HOT, across, true));
        assert_eq!(path, EntryIndexPath::Scan(ScanReason::DenseKey));
        let estimates = estimates.unwrap();
        assert!(estimates.runs.unwrap().files > 0, "{estimates:?}");
        let (path, _, returned, fetched, _) = run(read(HOT, across, false));
        assert_eq!(path, EntryIndexPath::Index { runs: 4 });
        assert_eq!(
            (returned, fetched),
            (created(HOT, across), created(HOT, across))
        );

        // TINY's 3 statuses take none of them, within a data block: it scans
        // them before finding any run.
        let (path, estimates, returned, fetched, examined) = run(read(TINY, hour, true));
        assert_eq!(path, EntryIndexPath::Scan(ScanReason::DenseKey));
        assert_eq!((returned, fetched, examined), (3, 0, 0));
        let estimates = estimates.unwrap();
        assert_eq!(estimates.pinned.unwrap().range.total(), 0, "{estimates:?}");
        assert_eq!(estimates.runs, None);

        // Four hours span more than the default share: the read scans before
        // finding any run or estimating HOT's statuses, as without comparing.
        let wide = (Included(NEWEST - 3 * HOUR), Unbounded);
        for dense in [true, false] {
            let (path, estimates, returned, fetched, examined) = run(read(HOT, wide, dense));
            assert_eq!(path, EntryIndexPath::Scan(ScanReason::WideRange));
            assert_eq!((returned, fetched, examined), (3_000, 0, 0));
            let estimates = estimates.unwrap();
            assert_eq!((estimates.pinned, estimates.runs), (None, None));
        }
    }
}
