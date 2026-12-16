// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Entry statuses read for queries: a cursor over the statuses a selection
//! names, on the caller's thread, through one admitted snapshot.
//!
//! A read takes one of three shapes ([`EntryStatusScan`]):
//!
//! - **An ID set**: the statuses of the listed entry IDs, fetched with multi-gets
//!   in bounded batches, in key order.
//! - **A key range**: the entry-status keys of some partition keys, navigated
//!   with seeks ([`EntryStatusKeys`]); an ID restriction positions the iterator
//!   at each requested entry instead of reading every status of the partition key.
//! - **The stage tables**: for a selection on queues or stages, the scheduler's
//!   stage keys are navigated instead, and the statuses they reference are
//!   fetched in windows (see `stage_reads`).
//!
//! The cursor ([`EntryStatusCursor`]) does bounded work per step and hands out
//! the current status's base ID and decoded header, so a query task can
//! interleave the read with other work. A read that shows the entries' targets
//! also resolves each one's as it steps ([`EntryTargets`]), those of a fetched
//! window at once.
//! `ReadSnapshot::for_each_vqueue_entry_status_blocking` runs such a read to the
//! end on the caller's thread.

use std::num::NonZeroUsize;
use std::sync::Arc;

use restate_clock::UniqueTimestamp;
use restate_storage_api::StorageError;
use restate_storage_api::vqueue_table::filters::ScanEntryIdFilter;
use restate_storage_api::vqueue_table::{RawStatusHeaderRef, Stage, Status};
use restate_storage_query_api::ordering::{NativeOrder, OrderFunction, OrderInput, OrderTerm};
use restate_storage_query_api::scan::{CursorScan, CursorStep, ReadCursor, Table};
use restate_storage_query_api::selection::domain::Domain;
use restate_storage_query_api::selection::{Selection, ValuePredicate};
use restate_storage_query_api::tables::vqueue_entry_status::{
    VqueueEntryStatus, VqueueEntryStatusClause, VqueueEntryStatusColumn,
};
use restate_types::identifiers::{BaseEntryId, CanonicalEntryId, PartitionKey};

use crate::invocation_status_table::EntryIndexExecution;
use crate::keys::codecs::EntryIdCodec;
use crate::keys::header::{KeySchema, PartitionKeyHeader, restrict_partition_keys};
use crate::keys::selection::codec::FieldPredicateCodec;
use crate::keys::selection::{KeySelection, OrderedKeyField, OrderedKeySchema};
use crate::keys::{DecodeTableKey, KeyDecode, KeyDecoder, KeyKind};
use crate::query_read::SnapshotCursor;
use crate::scan::{PhysicalScan, TableScan};
use crate::table::{MultiGetCursor, MultiGetTable, PhysicalTable, TableCursor};
use crate::{ReadSnapshot, Result};

use super::entry_targets::{
    EntryRef, EntryTarget, EntryTargets, IndexedTarget, TargetFields, TargetSource,
};
use super::indexed_read::{
    CreatedRead, EntryIndex, IndexedCursor, KeySteps, StatusCreatedRead, StatusTransitionedRead,
};
use super::stage_reads::{StageReadCounters, StageReads, StagesCursor};
use super::{ENTRY_STATUS_MULTI_GET_BATCH_SIZE, EntryStatusKey};

/// Stored entry-status keys: `kind | partition_key | entry_id`, where the base
/// entry ID's bytes after its partition key are the raw entry kind and remainder.
/// That suffix is fixed width, so it is declared as an ordered field: an ID
/// restriction positions the iterator at each requested entry instead of reading
/// every entry that shares its partition key.
pub enum EntryStatusKeys {}

impl Table for EntryStatusKeys {
    type Record<'a> = (KeyDecoder<'a, EntryStatusKey>, &'a [u8]);
    type Scan = KeySelection<EntryStatusKey>;
}

impl PhysicalTable for EntryStatusKeys {
    type Key = EntryStatusKey;
}

impl MultiGetTable for EntryStatusKeys {
    type Id = BaseEntryId;
    const BATCH_SIZE: NonZeroUsize = ENTRY_STATUS_MULTI_GET_BATCH_SIZE;

    fn partition_key(id: &BaseEntryId) -> PartitionKey {
        id.partition_key()
    }

    fn key(id: &BaseEntryId) -> EntryStatusKey {
        EntryStatusKey::from(*id)
    }
}

impl EntryStatusKeys {
    /// Prepares a key iteration over `partition_keys`, which the caller derives
    /// from the selection's sharding rules: a finite set is read key by key,
    /// seeking from one to the next, other sets the range spanning them. Selected
    /// entry IDs, and the base IDs of selected canonical IDs, position the
    /// iterator at each entry under each partition key. Callers retain the ID
    /// filters as residuals: they reject other partition keys' entries with a
    /// requested suffix and check canonical incarnations.
    pub fn prepare(
        selection: &Selection<VqueueEntryStatus>,
        partition_keys: &Domain<PartitionKey>,
    ) -> Result<KeySelection<EntryStatusKey>> {
        let columns = match selection {
            Selection::All => {
                return Ok(restrict_partition_keys(KeySelection::all(), partition_keys));
            }
            Selection::Empty => return Ok(KeySelection::empty()),
            Selection::Predicates(columns) => columns,
        };
        let ids = [
            VqueueEntryStatusColumn::EntryId,
            VqueueEntryStatusColumn::CanonicalId,
        ]
        .into_iter()
        .flat_map(|column| columns.for_column(column))
        .filter_map(|clause| match clause {
            VqueueEntryStatusClause::EntryId(predicate) => Some(Domain::from(predicate)),
            VqueueEntryStatusClause::CanonicalId(predicate) => {
                Some(Domain::from(predicate).map_values(|id| id.to_base_entry_id()))
            }
            _ => None,
        })
        .fold(Domain::all(), Domain::intersect);
        let selection = match ids.into_values() {
            Some(ids) => {
                Selection::All.and(VqueueEntryStatusClause::EntryId(ValuePredicate::In(ids)))
            }
            None => Selection::<VqueueEntryStatus>::All,
        };
        let request = KeySelection::for_key_fields(&selection, |clause, literals| match clause {
            VqueueEntryStatusClause::EntryId(predicate) => {
                EntryIdCodec::try_prepare_value(predicate, literals)
            }
            _ => Ok(None),
        })?;
        Ok(restrict_partition_keys(request, partition_keys))
    }
}

impl KeySchema for EntryStatusKey {
    type Header = PartitionKeyHeader<Self>;

    fn decoder(key: &[u8]) -> Result<KeyDecoder<'_, Self>> {
        // The base entry ID includes the partition key. Retain the full key.
        Ok(KeyDecoder::from_payload(key))
    }
}

impl KeyDecode for EntryStatusKey {
    fn decode(source: &mut &[u8]) -> Result<Self> {
        Self::deserialize_from(source)
    }
}

impl OrderedKeySchema for EntryStatusKey {
    const KEY_KIND: KeyKind = KeyKind::VQueueEntryStatus;
    const FIELDS: &'static [OrderedKeyField] = &[OrderedKeyField::new::<EntryIdCodec>("entry_id")];
}

/// A prepared entry-status read.
#[derive(Clone)]
pub enum EntryStatusScan {
    /// A storage filter: a finite ID set uses multi-get, ranges iterate.
    Filter(ScanEntryIdFilter),
    /// Iteration over stored keys, navigated by the prepared selection.
    Keys(Arc<KeySelection<EntryStatusKey>>),
    /// Statuses referenced by the scheduler's stage tables, navigated by the
    /// prepared stage reads. See [`StageReads`].
    Stages(Arc<StageReads>),
    /// Entries of some stages and statuses through `entry_by_status_created/1`,
    /// newest created first (or oldest first, as the [`StatusCreatedRead`]
    /// says), or the `fallback` iteration if the index can't stand in for it
    /// on the snapshot. `execution` is charged for the index read and learns
    /// which path it took.
    StatusCreated {
        read: Arc<StatusCreatedRead>,
        fallback: Arc<KeySelection<EntryStatusKey>>,
        execution: Arc<EntryIndexExecution>,
    },
    /// As [`Self::StatusCreated`], through `entry_by_status_transitioned/1`,
    /// newest transitioned first.
    StatusTransitioned {
        read: Arc<StatusTransitionedRead>,
        fallback: Arc<KeySelection<EntryStatusKey>>,
        execution: Arc<EntryIndexExecution>,
    },
    /// As [`Self::StatusCreated`], through `entry_by_created/1`: entries of
    /// every stage, newest created first.
    Created {
        read: Arc<CreatedRead>,
        fallback: Arc<KeySelection<EntryStatusKey>>,
        execution: Arc<EntryIndexExecution>,
    },
}

impl From<ScanEntryIdFilter> for EntryStatusScan {
    fn from(filter: ScanEntryIdFilter) -> Self {
        Self::Filter(filter)
    }
}

/// Entry-status records, each with the base entry ID it was looked up by. A
/// caller can step through them with a cursor, or a query can scan them on the
/// query IO pool through [`CursorScan`]. Both read the same keys in the same way.
pub enum EntryStatusRecords {}

impl Table for EntryStatusRecords {
    type Record<'a> = (BaseEntryId, RawStatusHeaderRef<'a>);
    type Scan = EntryStatusScan;
    /// Keys are `partition key | entry kind | remainder`, and an ID set is
    /// fetched in ID order, so both read in partition key order and in base entry
    /// ID order.
    const NATIVE_ORDERS: &'static [NativeOrder] = &[
        &[OrderTerm::Column("partition_key")],
        &[OrderTerm::Function(OrderFunction::BaseEntryId)],
    ];

    fn order_key<R>(
        (id, _): &Self::Record<'_>,
        function: OrderFunction,
        with: impl FnOnce(&[u8]) -> R,
    ) -> Option<R> {
        id.order_key(function, with)
    }
}

/// A resumable scan or finite-key lookup over one admitted snapshot.
pub struct EntryStatusCursor {
    mode: Mode,
    first: bool,
    /// The entries' targets, if the read asks for them ([`Self::target`]).
    targets: Option<Box<Targets>>,
}

/// A read's entry targets, and the windows of statuses it looked them up for.
struct Targets {
    resolver: EntryTargets,
    fetches: u64,
}

impl Targets {
    fn new(snapshot: &ReadSnapshot, fields: TargetFields) -> Box<Self> {
        Box::new(Self {
            resolver: EntryTargets::new(snapshot.clone(), fields),
            fetches: 0,
        })
    }

    /// Resolves the target of the record a step of `mode` produced, after
    /// looking up at once those of a window the step fetched.
    fn step(&mut self, mode: &Mode, step: CursorStep) -> Result<()> {
        let fetches = mode.fetches();
        if fetches != self.fetches {
            self.fetches = fetches;
            if let Mode::Indexed(cursor) = mode {
                self.resolver.prefetch_indexed(cursor.window_targets())?;
            } else {
                let window = mode.fetched()?;
                let mut entries = Vec::with_capacity(window.len());
                for (id, mut value) in window {
                    entries.push(EntryRef::of(
                        &id,
                        &RawStatusHeaderRef::decode_stored(&mut value)?,
                    ));
                }
                self.resolver.prefetch(&entries)?;
            }
        }
        if step != CursorStep::Record {
            return Ok(());
        }
        if let Mode::Indexed(cursor) = mode {
            let target = cursor.target()?.ok_or(StorageError::DataIntegrityError)?;
            self.resolver.resolve(TargetSource::Index(target))?;
        } else {
            let (id, mut value) = mode.current()?;
            let header = RawStatusHeaderRef::decode_stored(&mut value)?;
            self.resolver
                .resolve(TargetSource::Entry(EntryRef::of(&id, &header)))?;
        }
        Ok(())
    }
}

enum Mode {
    Empty,
    Scan(SnapshotCursor),
    Navigate(Box<TableCursor<EntryStatusKeys>>),
    Keys(MultiGetCursor<EntryStatusKeys>),
    Stages(Box<StagesCursor>),
    /// An entry index read: [`IndexedCursor`].
    Indexed(Box<dyn IndexSteps>),
}

impl ReadSnapshot {
    pub fn entry_status_cursor(
        &self,
        scan: impl Into<EntryStatusScan>,
    ) -> Result<EntryStatusCursor> {
        self.entry_status_cursor_with_window(scan, ENTRY_STATUS_MULTI_GET_BATCH_SIZE)
    }

    /// [`Self::entry_status_cursor_with_window`], also resolving `fields` of
    /// each entry's target ([`EntryStatusCursor::target`]).
    pub fn entry_status_cursor_with_targets(
        &self,
        scan: impl Into<EntryStatusScan>,
        window: NonZeroUsize,
        fields: TargetFields,
    ) -> Result<EntryStatusCursor> {
        self.open_entry_status_cursor(scan.into(), window, fields)
    }

    /// [`Self::entry_status_cursor`], fetching at most `window` statuses per
    /// multi-get, and never more than [`ENTRY_STATUS_MULTI_GET_BATCH_SIZE`]. A
    /// query passes its row batch size, which execution already lowers to a
    /// LIMIT the read is given. This bounds each multi-get, not what a read
    /// fetches in all: it refills windows until its consumer stops it, skips
    /// missing statuses, and rows a filter above the read rejects fill its
    /// batches without counting toward the query's result.
    pub fn entry_status_cursor_with_window(
        &self,
        scan: impl Into<EntryStatusScan>,
        window: NonZeroUsize,
    ) -> Result<EntryStatusCursor> {
        self.open_entry_status_cursor(scan.into(), window, TargetFields::None)
    }

    fn open_entry_status_cursor(
        &self,
        scan: EntryStatusScan,
        window: NonZeroUsize,
        fields: TargetFields,
    ) -> Result<EntryStatusCursor> {
        self.check_active()?;
        let window = window.min(ENTRY_STATUS_MULTI_GET_BATCH_SIZE);
        let cursor = |mode| EntryStatusCursor {
            mode,
            first: true,
            targets: fields.any().then(|| Targets::new(self, fields)),
        };
        let filter = match scan {
            EntryStatusScan::Filter(filter) => filter,
            EntryStatusScan::Keys(request) => {
                let keys = <Self as CursorScan<EntryStatusKeys>>::scan_cursor(self, request)?;
                return Ok(cursor(Mode::Navigate(Box::new(keys))));
            }
            EntryStatusScan::Stages(reads) => {
                return Ok(cursor(Mode::Stages(Box::new(StagesCursor::new(
                    self.clone(),
                    reads,
                    window,
                )))));
            }
            EntryStatusScan::StatusCreated {
                read,
                fallback,
                execution,
            } => {
                let indexed =
                    IndexedCursor::status_created(self, &read, &execution, window, false, fields)?;
                return Ok(cursor(self.indexed_or(indexed, fallback)?));
            }
            EntryStatusScan::StatusTransitioned {
                read,
                fallback,
                execution,
            } => {
                let indexed = IndexedCursor::status_transitioned(
                    self, &read, &execution, window, false, fields, false,
                )?;
                return Ok(cursor(self.indexed_or(indexed, fallback)?));
            }
            EntryStatusScan::Created {
                read,
                fallback,
                execution,
            } => {
                let indexed =
                    IndexedCursor::created(self, &read, &execution, window, false, fields)?;
                return Ok(cursor(self.indexed_or(indexed, fallback)?));
            }
        };
        let scan = match filter {
            ScanEntryIdFilter::EntryIdSet(ids) => {
                return Ok(cursor(Mode::Keys(MultiGetCursor::with_batch_size(
                    self.clone(),
                    ids,
                    window,
                ))));
            }
            ScanEntryIdFilter::PartitionKey(range) => {
                TableScan::ScanPartitionKeyRange::<EntryStatusKey>(range)
            }
            ScanEntryIdFilter::EntryIdRange(range) => TableScan::RangeInclusive(
                EntryStatusKey::from(range.start),
                EntryStatusKey::from(range.last),
            ),
        };
        let scan: PhysicalScan<_> = scan.into();
        let owned =
            TableScan::ScanPartitionKeyRange::<EntryStatusKey>(self.partition_key_range()).into();
        let mode = match scan.intersect(&owned) {
            Some(scan) => Mode::Scan(self.physical_cursor(scan)?),
            None => Mode::Empty,
        };
        Ok(cursor(mode))
    }
}

impl ReadSnapshot {
    /// Reads through `cursor`, or `fallback` if the index read scans instead.
    fn indexed_or<I: EntryIndex>(
        &self,
        cursor: Option<IndexedCursor<I>>,
        fallback: Arc<KeySelection<EntryStatusKey>>,
    ) -> Result<Mode> {
        Ok(match cursor {
            Some(cursor) => Mode::Indexed(Box::new(cursor)),
            None => Mode::Navigate(Box::new(
                <Self as CursorScan<EntryStatusKeys>>::scan_cursor(self, fallback)?,
            )),
        })
    }
}

/// The steps of an entry index read, whichever its index.
pub(super) trait IndexSteps: Send {
    fn advance(&mut self) -> Result<CursorStep>;
    fn current(&self) -> Result<(BaseEntryId, &[u8])>;
    fn target(&self) -> Result<Option<&IndexedTarget>>;
    /// Windows of statuses fetched so far.
    fn fetches(&self) -> u64;
    /// The targets of the window fetched last.
    fn window_targets(&self) -> &[IndexedTarget];
}

impl<I: EntryIndex> IndexSteps for IndexedCursor<I> {
    fn advance(&mut self) -> Result<CursorStep> {
        IndexedCursor::advance(self)
    }

    fn current(&self) -> Result<(BaseEntryId, &[u8])> {
        IndexedCursor::current(self)
    }

    fn target(&self) -> Result<Option<&IndexedTarget>> {
        IndexedCursor::target(self)
    }

    fn fetches(&self) -> u64 {
        IndexedCursor::fetches(self)
    }

    fn window_targets(&self) -> &[IndexedTarget] {
        IndexedCursor::window_targets(self)
    }
}

impl Mode {
    /// Multi-gets so far, of a read that fetches statuses in windows: an ID
    /// set's, the stage tables' or an entry index's.
    fn fetches(&self) -> u64 {
        match self {
            Mode::Keys(cursor) => cursor.fetches(),
            Mode::Stages(cursor) => cursor.fetches(),
            Mode::Indexed(cursor) => cursor.fetches(),
            _ => 0,
        }
    }

    /// The statuses the last of those multi-gets fetched, with their base IDs.
    fn fetched(&self) -> Result<Vec<(BaseEntryId, &[u8])>> {
        match self {
            Mode::Keys(cursor) => cursor.fetched().collect(),
            Mode::Stages(cursor) => cursor.fetched().collect(),
            _ => Ok(Vec::new()),
        }
    }

    /// The current status, with its base entry ID.
    fn current(&self) -> Result<(BaseEntryId, &[u8])> {
        Ok(match self {
            Mode::Scan(cursor) => {
                let (mut key, value) = cursor.peek()?.ok_or(StorageError::DataIntegrityError)?;
                let (id,) = EntryStatusKey::deserialize_from(&mut key)?.split();
                (id, value)
            }
            Mode::Navigate(cursor) => {
                let (key, value) = cursor.current()?;
                let (id,) = key.decode_all()?.split();
                (id, value)
            }
            Mode::Keys(cursor) => cursor.current()?,
            Mode::Stages(cursor) => cursor.current()?,
            Mode::Indexed(cursor) => cursor.current()?,
            Mode::Empty => return Err(StorageError::DataIntegrityError),
        })
    }
}

impl CursorScan<EntryStatusRecords> for ReadSnapshot {
    type Cursor = EntryStatusCursor;

    fn scan_cursor(&self, request: Arc<EntryStatusScan>) -> Result<Self::Cursor> {
        // If the caller hands over the last reference to the request, the cursor
        // takes its ID list; otherwise it copies the list. Either way, cursors
        // opened from one request don't affect each other.
        self.entry_status_cursor(Arc::unwrap_or_clone(request))
    }
}

impl EntryStatusCursor {
    /// Work done so far by a stage-table read; `None` for other reads.
    pub fn stage_counters(&self) -> Option<StageReadCounters> {
        match &self.mode {
            Mode::Stages(cursor) => Some(cursor.counters()),
            _ => None,
        }
    }

    /// The target of the current entry, if the read resolves them
    /// ([`ReadSnapshot::entry_status_cursor_with_targets`]).
    pub fn target(&self) -> Option<&EntryTarget> {
        self.targets
            .as_ref()
            .map(|targets| targets.resolver.current())
    }
}

impl ReadCursor<EntryStatusRecords> for EntryStatusCursor {
    fn advance(&mut self) -> Result<CursorStep> {
        let step = match &mut self.mode {
            Mode::Empty => CursorStep::Done,
            Mode::Scan(cursor) => {
                if !self.first {
                    cursor.advance()?;
                }
                if cursor.peek()?.is_some() {
                    CursorStep::Record
                } else {
                    CursorStep::Done
                }
            }
            Mode::Navigate(cursor) => cursor.advance()?,
            Mode::Keys(cursor) => cursor.advance()?,
            Mode::Stages(cursor) => cursor.advance()?,
            Mode::Indexed(cursor) => cursor.advance()?,
        };
        self.first = false;
        if let Some(targets) = &mut self.targets {
            targets.step(&self.mode, step)?;
        }
        // Stage reads keep their counters after exhaustion.
        if step == CursorStep::Done && !matches!(self.mode, Mode::Stages(_)) {
            self.mode = Mode::Empty;
        }
        Ok(step)
    }

    fn current(&self) -> Result<(BaseEntryId, RawStatusHeaderRef<'_>)> {
        let (id, mut value) = self.mode.current()?;
        let header = RawStatusHeaderRef::decode_stored(&mut value)?;
        Ok((id, header))
    }
}

/// Entry statuses, each with its target ([`EntryTargets`]): a read of
/// [`EntryStatusRecords`] that shows the entries' targets or origins.
pub enum EntryStatusTargetRecords {}

/// A read of [`EntryStatusTargetRecords`]: `scan`, resolving `fields` of each
/// entry's target.
#[derive(Clone)]
pub struct EntryStatusTargetScan {
    pub scan: EntryStatusScan,
    pub fields: TargetFields,
}

impl Table for EntryStatusTargetRecords {
    type Record<'a> = (BaseEntryId, RawStatusHeaderRef<'a>, &'a EntryTarget);
    type Scan = EntryStatusTargetScan;
    const NATIVE_ORDERS: &'static [NativeOrder] = EntryStatusRecords::NATIVE_ORDERS;

    fn order_key<R>(
        (id, ..): &Self::Record<'_>,
        function: OrderFunction,
        with: impl FnOnce(&[u8]) -> R,
    ) -> Option<R> {
        id.order_key(function, with)
    }
}

/// An [`EntryStatusCursor`] that resolves each entry's target.
pub struct EntryStatusTargetCursor(EntryStatusCursor);

impl CursorScan<EntryStatusTargetRecords> for ReadSnapshot {
    type Cursor = EntryStatusTargetCursor;

    /// As for [`EntryStatusRecords`].
    fn scan_cursor(&self, request: Arc<EntryStatusTargetScan>) -> Result<Self::Cursor> {
        let EntryStatusTargetScan { scan, fields } = Arc::unwrap_or_clone(request);
        self.entry_status_cursor_with_targets(scan, ENTRY_STATUS_MULTI_GET_BATCH_SIZE, fields)
            .map(EntryStatusTargetCursor)
    }
}

impl ReadCursor<EntryStatusTargetRecords> for EntryStatusTargetCursor {
    fn advance(&mut self) -> Result<CursorStep> {
        ReadCursor::<EntryStatusRecords>::advance(&mut self.0)
    }

    fn current(&self) -> Result<(BaseEntryId, RawStatusHeaderRef<'_>, &EntryTarget)> {
        let (id, header) = ReadCursor::<EntryStatusRecords>::current(&self.0)?;
        let target = self.0.target().ok_or(StorageError::DataIntegrityError)?;
        Ok((id, header, target))
    }
}

/// An entry as an entry index's key holds it, for a query that needs no other
/// column: its incarnation and the index's time and, in a status index, its
/// stage and status; and its target, if the read asks for it, which every key
/// and value hold but for the origin, which only `entry_by_created/1`'s value
/// holds. A read that scans instead has all of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryKeyRow {
    pub id: CanonicalEntryId,
    /// The entry's stage and stored status, a status index's lane. `None`
    /// through `entry_by_created/1`, whose keys don't hold them.
    pub lane: Option<(Stage, Status)>,
    /// `None` through `entry_by_status_transitioned/1` unless the read asks
    /// for it ([`EntryKeyScan::StatusTransitioned`]).
    pub created_at: Option<UniqueTimestamp>,
    pub transitioned_at: Option<UniqueTimestamp>,
    /// `None` unless the read asks for targets ([`EntryKeyScan`]).
    pub target: Option<EntryTarget>,
}

/// A keys-only read of an entry index, in the order of the index's time
/// ([`StatusCreatedRead`], [`StatusTransitionedRead`], [`CreatedRead`]), or the
/// `fallback` iteration of entry statuses if the index can't stand in for it
/// on the snapshot. `execution` is charged for the index read and learns which
/// path it took. With `targets`, each row has those fields of its entry's
/// target ([`EntryKeyRow::target`]).
#[derive(Clone)]
pub enum EntryKeyScan {
    StatusCreated {
        read: Arc<StatusCreatedRead>,
        fallback: Arc<KeySelection<EntryStatusKey>>,
        execution: Arc<EntryIndexExecution>,
        targets: TargetFields,
    },
    StatusTransitioned {
        read: Arc<StatusTransitionedRead>,
        fallback: Arc<KeySelection<EntryStatusKey>>,
        execution: Arc<EntryIndexExecution>,
        targets: TargetFields,
        /// Whether each row has its entry's creation time, which the index's
        /// values hold ([`EntryKeyRow::created_at`]): decoded only if so.
        created_at: bool,
    },
    Created {
        read: Arc<CreatedRead>,
        fallback: Arc<KeySelection<EntryStatusKey>>,
        execution: Arc<EntryIndexExecution>,
        targets: TargetFields,
    },
}

/// Entries read through an entry index's keys alone ([`EntryKeyScan`]).
pub enum EntryKeyRecords {}

impl Table for EntryKeyRecords {
    type Record<'a> = EntryKeyRow;
    type Scan = EntryKeyScan;
}

/// A keys-only read's cursor: the index's keys, or the fallback's statuses.
pub struct EntryKeyCursor {
    mode: KeyMode,
    /// The entries' targets, if the read asks for them.
    targets: Option<Box<EntryTargets>>,
}

enum KeyMode {
    Empty,
    Indexed(Box<dyn KeySteps>),
    Navigate(Box<TableCursor<EntryStatusKeys>>),
}

impl CursorScan<EntryKeyRecords> for ReadSnapshot {
    type Cursor = EntryKeyCursor;

    fn scan_cursor(&self, request: Arc<EntryKeyScan>) -> Result<Self::Cursor> {
        self.check_active()?;
        let window = NonZeroUsize::MIN;
        let (cursor, fallback, targets) = match Arc::unwrap_or_clone(request) {
            EntryKeyScan::StatusCreated {
                read,
                fallback,
                execution,
                targets,
            } => (
                IndexedCursor::status_created(self, &read, &execution, window, true, targets)?
                    .map(|cursor| Box::new(cursor) as Box<dyn KeySteps>),
                fallback,
                targets,
            ),
            EntryKeyScan::StatusTransitioned {
                read,
                fallback,
                execution,
                targets,
                created_at,
            } => (
                IndexedCursor::status_transitioned(
                    self, &read, &execution, window, true, targets, created_at,
                )?
                .map(|cursor| Box::new(cursor) as Box<dyn KeySteps>),
                fallback,
                targets,
            ),
            EntryKeyScan::Created {
                read,
                fallback,
                execution,
                targets,
            } => (
                IndexedCursor::created(self, &read, &execution, window, true, targets)?
                    .map(|cursor| Box::new(cursor) as Box<dyn KeySteps>),
                fallback,
                targets,
            ),
        };
        let mode = match cursor {
            Some(cursor) => KeyMode::Indexed(cursor),
            None => KeyMode::Navigate(Box::new(
                <Self as CursorScan<EntryStatusKeys>>::scan_cursor(self, fallback)?,
            )),
        };
        Ok(EntryKeyCursor {
            mode,
            targets: targets
                .any()
                .then(|| Box::new(EntryTargets::new(self.clone(), targets))),
        })
    }
}

impl ReadCursor<EntryKeyRecords> for EntryKeyCursor {
    fn advance(&mut self) -> Result<CursorStep> {
        let step = match &mut self.mode {
            KeyMode::Empty => CursorStep::Done,
            KeyMode::Indexed(cursor) => cursor.advance()?,
            KeyMode::Navigate(cursor) => cursor.advance()?,
        };
        if step == CursorStep::Done {
            self.mode = KeyMode::Empty;
        }
        if step == CursorStep::Record
            && let Some(targets) = &mut self.targets
        {
            match &self.mode {
                KeyMode::Indexed(cursor) => {
                    let target = cursor.target()?.ok_or(StorageError::DataIntegrityError)?;
                    targets.resolve(TargetSource::Index(target))?;
                }
                KeyMode::Navigate(cursor) => {
                    let (key, mut value) = cursor.current()?;
                    let (id,) = key.decode_all()?.split();
                    let header = RawStatusHeaderRef::decode_stored(&mut value)?;
                    targets.resolve(TargetSource::Entry(EntryRef::of(&id, &header)))?;
                }
                KeyMode::Empty => return Err(StorageError::DataIntegrityError),
            }
        }
        Ok(step)
    }

    fn current(&self) -> Result<EntryKeyRow> {
        let mut row = match &self.mode {
            KeyMode::Indexed(cursor) => cursor.current()?,
            KeyMode::Navigate(cursor) => {
                let (key, mut value) = cursor.current()?;
                let (id,) = key.decode_all()?.split();
                let header = RawStatusHeaderRef::decode_stored(&mut value)?;
                EntryKeyRow {
                    id: id.canonicalize(header.seq),
                    lane: Some((header.stage, header.status)),
                    created_at: Some(header.stats.created_at),
                    transitioned_at: Some(header.stats.transitioned_at),
                    target: None,
                }
            }
            KeyMode::Empty => return Err(StorageError::DataIntegrityError),
        };
        row.target = self
            .targets
            .as_ref()
            .map(|targets| targets.current().clone());
        Ok(row)
    }
}

#[cfg(test)]
mod tests {
    use tokio_util::sync::CancellationToken;

    use restate_clock::{UniqueTimestamp, time::MillisSinceEpoch};
    use restate_rocksdb::RocksDbManager;
    use restate_storage_api::Transaction;
    use restate_storage_api::vqueue_table::stats::EntryStatistics;
    use restate_storage_api::vqueue_table::{
        EntryContext, EntryKey, EntryMetadata, EntryStateRef, Stage, Status, WriteVQueueTable,
    };
    use restate_types::identifiers::{PartitionId, PartitionKey};
    use restate_types::partitions::Partition;
    use restate_types::sharding::KeyRange;
    use restate_types::vqueues::{EntryId, EntryKind, EntryTargetRef, Seq, VQueueId};

    use crate::PartitionStoreManager;

    use super::*;

    /// `order`'s sort key for the record with ID `BaseEntryId` text `id`.
    fn order_key(order: NativeOrder, id: &str) -> Vec<Vec<u8>> {
        order
            .iter()
            .map(|term| match term {
                OrderTerm::Column("partition_key") => id
                    .parse::<BaseEntryId>()
                    .unwrap()
                    .partition_key()
                    .to_be_bytes()
                    .to_vec(),
                OrderTerm::Function(function) => function.encode(id, <[u8]>::to_vec).unwrap(),
                term => panic!("no {term:?} in an ID"),
            })
            .collect()
    }

    #[restate_core::test]
    async fn ids_position_entry_status_scans() {
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        let mut store = manager
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap();
        // 128 entries under each partition key, as for one queue. Equal entry IDs
        // across keys model the candidates a header interval admits.
        let id = |key: PartitionKey, n: u8| {
            EntryId::new(EntryKind::Invocation, [n; EntryId::REMAINDER_LEN]).to_base_id(key)
        };
        let at = UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_010_000_000))
            .unwrap();
        let mut tx = store.transaction();
        for key in [7, 8] {
            let qid = VQueueId::custom(key, "queue");
            for n in 1..=128 {
                let entry_key =
                    EntryKey::new(false, at.to_unix_millis(), 1, *id(key, n).as_entry_id());
                tx.create_vqueue_entry_status(
                    &EntryContext {
                        qid: &qid,
                        target: &EntryTargetRef::Service {
                            scope: None,
                            service: "svc",
                            handler: "run",
                        },
                        origin: Default::default(),
                    },
                    EntryStateRef {
                        stage: Stage::Inbox,
                        status: Status::New,
                        entry_key: &entry_key,
                        metadata: &EntryMetadata::default(),
                        stats: &EntryStatistics::new(at, entry_key.run_at()),
                    },
                );
            }
        }
        tx.commit().await.unwrap();
        drop(tx);
        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
        // Returns the records read and the cursor steps taken to read them.
        let read = |selection: Selection<VqueueEntryStatus>, header: KeyRange| {
            let request = EntryStatusKeys::prepare(
                &selection,
                &Domain::from(ValuePredicate::Range {
                    lower: std::ops::Bound::Included(header.start()),
                    upper: std::ops::Bound::Included(header.end()),
                }),
            )
            .unwrap();
            let mut cursor = <ReadSnapshot as CursorScan<EntryStatusRecords>>::scan_cursor(
                &snapshot,
                Arc::new(EntryStatusScan::Keys(Arc::new(request))),
            )
            .unwrap();
            let (mut ids, mut steps) = (Vec::new(), 0);
            loop {
                match cursor.advance().unwrap() {
                    CursorStep::Done => return (ids, steps),
                    CursorStep::Skipped => steps += 1,
                    CursorStep::Record => {
                        steps += 1;
                        ids.push(cursor.current().unwrap().0);
                    }
                }
            }
        };
        let entry_ids = |ids: &[BaseEntryId]| {
            VqueueEntryStatusClause::EntryId(ValuePredicate::In(ids.to_vec()))
        };
        let canonical = |id: BaseEntryId, seq: u64| id.canonicalize(Seq::new(seq));

        assert_eq!(
            read(
                Selection::All.and(entry_ids(&[id(7, 64)])),
                KeyRange::new(7, 7)
            ),
            (vec![id(7, 64)], 1),
            "an_id_reads_one_of_its_neighbors"
        );
        // Canonical IDs select their base entries; the incarnation stays residual.
        let selection = Selection::All.and(VqueueEntryStatusClause::CanonicalId(
            ValuePredicate::In(vec![canonical(id(7, 5), 1), canonical(id(7, 90), 9)]),
        ));
        assert_eq!(
            read(selection, KeyRange::new(7, 7)),
            (vec![id(7, 5), id(7, 90)], 3),
            "canonical_ids_seek_to_their_base_entries"
        );
        let selection =
            Selection::All
                .and(entry_ids(&[id(7, 5)]))
                .and(VqueueEntryStatusClause::CanonicalId(ValuePredicate::Equal(
                    canonical(id(7, 90), 1),
                )));
        assert_eq!(
            read(selection, KeyRange::new(7, 7)),
            (vec![], 0),
            "conflicting_ids_read_nothing"
        );
        let (found, steps) = read(
            Selection::All.and(entry_ids(&[id(7, 5), id(8, 90)])),
            KeyRange::new(7, 8),
        );
        assert_eq!(found, [id(7, 5), id(7, 90), id(8, 5), id(8, 90)]);
        assert_eq!(steps, 9, "cross_header_ids_seek_within_and_between_headers");
        assert_eq!(
            read(Selection::All, KeyRange::new(7, 7)).1,
            128,
            "header_only_reads_every_neighbor"
        );
    }

    /// A key scan and lookups by ID both read in the table's native order, with
    /// invocations and state mutations sharing partition keys.
    #[restate_core::test]
    async fn key_ordered_reads_deliver_native_orders() {
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        let mut store = manager
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap();
        let at = UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_010_000_000))
            .unwrap();
        let ids: std::collections::BTreeSet<_> = [7, 8, PartitionKey::MAX]
            .into_iter()
            .flat_map(|key| {
                [EntryKind::Invocation, EntryKind::StateMutation]
                    .into_iter()
                    .flat_map(move |kind| {
                        [1u128, 256, 1 << 64, u128::MAX - 1]
                            .map(|n| EntryId::new(kind, n.to_be_bytes()).to_base_id(key))
                    })
            })
            .collect();
        let mut tx = store.transaction();
        for (n, id) in ids.iter().enumerate() {
            let qid = VQueueId::custom(id.partition_key(), "queue");
            let entry_key =
                EntryKey::new(false, at.to_unix_millis(), n as u64 + 1, *id.as_entry_id());
            tx.create_vqueue_entry_status(
                &EntryContext {
                    qid: &qid,
                    target: &EntryTargetRef::Service {
                        scope: None,
                        service: "svc",
                        handler: "run",
                    },
                    origin: Default::default(),
                },
                EntryStateRef {
                    stage: Stage::Inbox,
                    status: Status::New,
                    entry_key: &entry_key,
                    metadata: &EntryMetadata::default(),
                    stats: &EntryStatistics::new(at, entry_key.run_at()),
                },
            );
        }
        tx.commit().await.unwrap();
        drop(tx);
        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
        let read = |request: EntryStatusScan| {
            let mut cursor = <ReadSnapshot as CursorScan<EntryStatusRecords>>::scan_cursor(
                &snapshot,
                Arc::new(request),
            )
            .unwrap();
            let mut found = Vec::new();
            loop {
                match cursor.advance().unwrap() {
                    CursorStep::Record => found.push(cursor.current().unwrap().0.to_string()),
                    CursorStep::Skipped => {}
                    CursorStep::Done => return found,
                }
            }
        };
        let all = EntryStatusKeys::prepare(&Selection::All, &Domain::all()).unwrap();
        let some: std::collections::BTreeSet<_> = ids.iter().copied().step_by(3).collect();
        for (read, expected) in [
            (read(EntryStatusScan::Keys(Arc::new(all))), ids.len()),
            (
                read(EntryStatusScan::Filter(ScanEntryIdFilter::EntryIdSet(
                    ids.clone(),
                ))),
                ids.len(),
            ),
            (
                read(EntryStatusScan::Filter(ScanEntryIdFilter::EntryIdSet(
                    some.clone(),
                ))),
                some.len(),
            ),
        ] {
            assert_eq!(read.len(), expected);
            assert!(!read.is_sorted(), "text_order_differs");
            for order in EntryStatusRecords::NATIVE_ORDERS {
                let values: Vec<_> = read.iter().map(|id| order_key(order, id)).collect();
                assert!(values.is_sorted(), "{order:?}");
            }
        }
    }
}
