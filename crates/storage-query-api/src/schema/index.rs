// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Logical primary/index relationships, independently of physical storage bindings.
//!
//! A **primary schema** is a logical schema whose rows can be looked up by a
//! complete key. An **index schema** is a logical schema whose rows are the entries
//! of a secondary index over one primary schema: some of the primary's columns in
//! a declared key order, ending with a reference to the primary row. The index
//! inherits the primary's sharding. [`index_restriction`] carries a predicate on
//! the primary over to the index's columns, so a reader can navigate the index for
//! the rows that may satisfy it.
//!
//! # What a view states about the index it reads
//!
//! An **index view** is an index schema over one table, read from one stored index.
//! [`IndexView`] says, field by field, what the table sees of the stored key, in the
//! key's byte order, by the field names (tags) storage gives them:
//!
//! - a **column** ([`Shown::Column`]): the field holds a column of the view, in a
//!   direction (`asc` or `desc`, [`Direction`]), so a condition on the column
//!   restricts the field;
//! - a **bucket** of a column ([`Shown::Bucket`]): the field is derived from a
//!   column, such as the hour of a time; a condition on the column restricts the
//!   buckets that may hold its values, and the column stays to be checked. The
//!   view names the column, so storage can check that it buckets the same one;
//! - a **lane** ([`Shown::Lane`]): a leading field with few values, which the
//!   view restricts by what each value shows, never by name;
//! - **hidden** ([`Shown::Hidden`]): no column of this table shows the field;
//!   nothing restricts it;
//! - the **reference** ([`Shown::Reference`]): the last field, the row's identity.
//!
//! Besides the key, a view names the stored value fields that equal columns of
//! its primary ([`IndexView::STORED`]), the primary column its reference is
//! ([`IndexView::REFERENCE`]), and the primary columns that reference gives
//! ([`IndexView::GIVES`]). Together, these are the columns a read rebuilds
//! exactly from the index alone. Storage binds each view to its key and checks
//! the two descriptions against each other (the partition store's
//! `ViewBinding`); nothing here claims an order a read delivers.
//!
//! For example, `entry_by_created/1` stores `created_hour ↓ │ target_service_name
//! │ created_at ↓ │ canonical_id`, with a handler, a scope, a service key, a
//! caller service and a limit key in each value. `sys_vqueue_entry_status`
//! reads it as
//!
//! ```text
//! created_hour         bucket of created_at
//! target_service_name  target_service_name, asc
//! created_at           created_at, desc
//! canonical_id         the reference: gives partition_key, entry_id, …
//! value                handler: target_handler_name; scope: scope;
//!                      service_key: target_service_key;
//!                      invoked_by_service: invoked_by_service_name;
//!                      limit_key: limit_key
//! ```
//!
//! The index form of [`define_schema!`](crate::define_schema) declares all of
//! this in a `key { … }` and a `stored { … }` block and generates [`IndexView`].
//!
//! # Lanes
//!
//! The status indexes lead their keys with a stored stage and status, a **lane**
//! ([`lane::Lane`]): a read opens one lane per pair it needs. A view never
//! restricts a lane field by name, since the same stored status means different
//! things to different tables. Instead it says, for each of its columns a lane
//! restricts, what a row in a lane shows there ([`lane::Shows`]), and a query
//! reads the lanes the **lane rule** keeps for one of its Boolean alternatives
//! ([`LaneView`], [`IndexRestriction`]). The stage tables keep
//! one table per stage, told apart by the key's kind: their lane is the stage,
//! though no field holds it.
//!
//! The view keeps what each lane column shows ([`LaneView::LANE_COLUMNS`]): a
//! column a lane shows one value of, in every lane, is one a read can rebuild
//! from the lane alone, such as an entry's `stage`; one a lane shows any of
//! several values of, such as an invocation's deprecated `status` in the lanes
//! of the `unknown` sentinel, is not, unless the read shows NULL in those lanes
//! ([`LaneColumn::one_per_known_lane`]).
//!
//! # Binding the key's fields
//!
//! The generated view also prepares its columns' conditions for the stored key
//! fields that show them, through two hooks the partition store's binding calls
//! with one field preparer per key field, in key order: `prepare_key_clause`, for
//! a condition on a column a field holds ([`PrepareKeyColumn`]), and
//! `prepare_key_bucket`, for the buckets a field derives from a column
//! ([`PrepareKeyBucket`]). The preparers are the fields' codecs, so a codec of
//! another type than its column's fails to compile.

use std::num::NonZeroUsize;
use std::sync::Arc;

use datafusion::physical_plan::PhysicalExpr;

use super::LogicalSchema;
use crate::SelectionSchema;
use crate::selection::{Selection, ValuePredicate, parse_clause, static_conjuncts};

pub mod lane;

/// A logical schema with a complete key for looking up its current record,
/// declared with `primary_key: column` in [`define_schema!`](crate::define_schema).
pub trait PrimarySchema: LogicalSchema {}

/// A virtual logical schema related to one primary schema.
///
/// Index reads inherit primary sharding and serving requirements. This relationship
/// does not establish completeness: inspection of persisted index records is valid
/// even when the index cannot substitute for a primary-table read.
pub trait IndexSchema:
    LogicalSchema<Sharding = <Self::Primary as LogicalSchema>::Sharding>
{
    type Primary: PrimarySchema;

    /// Carries one alternative's primary-column domains to the corresponding
    /// index columns. Index-only columns admit every value.
    fn from_primary_domains(
        primary: &<Self::Primary as SelectionSchema>::Domains,
    ) -> <Self as SelectionSchema>::Domains;
}

/// A primary column of index view `V`.
pub type PrimaryColumnOf<V> = <<V as IndexSchema>::Primary as SelectionSchema>::Column;

/// What a view sees of a stored index: every stored key field, the stored value
/// fields that equal columns of its primary, and what its reference gives. The
/// module docs explain each kind of field.
///
/// The index form of [`define_schema!`](crate::define_schema) generates it from
/// the view's `key { … }` and `stored { … }` blocks; the partition store's
/// `ViewBinding` checks it against the stored key when that crate builds.
///
/// # Example
///
/// `sys_vqueue_entry_status` reads `entry_by_created/1` as
///
/// ```ignore
/// key {
///     created_hour        => bucket(created_at),
///     target_service_name => asc,
///     created_at          => desc,
///     canonical_id        => ref gives { partition_key, entry_id, canonical_id, … },
/// }
/// stored {
///     handler            => target_handler_name,
///     scope              => scope,
///     service_key        => target_service_key,
///     invoked_by_service => invoked_by_service_name,
///     limit_key          => limit_key,
/// }
/// ```
///
/// which generates
///
/// ```ignore
/// impl IndexView for EntryStatusByCreated {
///     const KEY: &'static [KeyField<Self::Column>] = &[
///         KeyField::bucket("created_hour", CreatedAt, "created_at"),
///         KeyField::column("target_service_name", TargetServiceName, Asc),
///         KeyField::column("created_at", CreatedAt, Desc),
///         KeyField::reference("canonical_id"),
///     ];
///     const STORED: &'static [Stored<VqueueEntryStatusColumn>] = &[
///         Stored::new("handler", &[TargetHandlerName]),
///         Stored::new("scope", &[Scope]),
///         Stored::new("service_key", &[TargetServiceKey]),
///         Stored::new("invoked_by_service", &[InvokedByServiceName]),
///         Stored::new("limit_key", &[LimitKey]),
///     ];
///     const REFERENCE: Reference<VqueueEntryStatusColumn> =
///         Reference::new(CanonicalId, "canonical_id");
///     const GIVES: &'static [VqueueEntryStatusColumn] =
///         &[PartitionKey, EntryId, CanonicalId, SequenceNumber, EntryKind];
/// }
/// ```
pub trait IndexView: IndexSchema {
    /// Every stored key field after the key's header, in byte order, by the tag
    /// storage gives it, with what this view shows of it. A field the table
    /// doesn't show is still listed, as [`Shown::Hidden`].
    const KEY: &'static [KeyField<Self::Column>];

    /// The stored value fields that hold exactly what the primary record holds,
    /// whenever the record changes, each with the primary columns it gives. A
    /// field that can fall behind its record, such as one a change of the record
    /// doesn't rewrite, is not listed.
    const STORED: &'static [Stored<PrimaryColumnOf<Self>>];

    /// The primary column the reference, the row's identity, is: the column of
    /// the `ref` key field's name, or the one `reference:` names when storage
    /// assembles it from other fields. Storage checks that it serves the same
    /// reference.
    const REFERENCE: Reference<PrimaryColumnOf<Self>>;

    /// The primary columns the reference gives, such as the partition key and the
    /// entry ID of a canonical entry ID.
    const GIVES: &'static [PrimaryColumnOf<Self>];
}

/// The primary column a view's reference is, with its name, which storage
/// compares with the reference it serves.
#[derive(Debug, Clone, Copy)]
pub struct Reference<C: 'static> {
    pub column: C,
    pub name: &'static str,
}

impl<C> Reference<C> {
    pub const fn new(column: C, name: &'static str) -> Self {
        Self { column, name }
    }
}

/// One stored key field, by the tag storage gives it, and what a view shows of it.
#[derive(Debug, Clone, Copy)]
pub struct KeyField<C: 'static> {
    pub tag: &'static str,
    pub shows: Shown<C>,
}

impl<C> KeyField<C> {
    /// A field that holds `column`, stored in `direction`.
    pub const fn column(tag: &'static str, column: C, direction: Direction) -> Self {
        Self::new(tag, Shown::Column(column, direction))
    }

    /// A field derived from `column`, named `name`, such as its hour.
    pub const fn bucket(tag: &'static str, column: C, name: &'static str) -> Self {
        Self::new(tag, Shown::Bucket(column, name))
    }

    /// A leading field with few values, restricted by what each value shows.
    pub const fn lane(tag: &'static str) -> Self {
        Self::new(tag, Shown::Lane)
    }

    /// A field no column of this table shows.
    pub const fn hidden(tag: &'static str) -> Self {
        Self::new(tag, Shown::Hidden)
    }

    /// The last field, the row's identity.
    pub const fn reference(tag: &'static str) -> Self {
        Self::new(tag, Shown::Reference)
    }

    const fn new(tag: &'static str, shows: Shown<C>) -> Self {
        Self { tag, shows }
    }
}

/// What a view shows of one stored key field (see the module docs).
#[derive(Debug, Clone, Copy)]
pub enum Shown<C: 'static> {
    /// A leading field with few values; the view restricts it by what each value
    /// shows, never by name.
    Lane,
    /// A field derived from column `C`, such as the hour of a time, with the
    /// column's name, which storage compares with the field it derives the
    /// bucket from.
    Bucket(C, &'static str),
    /// Column `C`, stored in this direction.
    Column(C, Direction),
    /// No column of this table shows the field.
    Hidden,
    /// The last field: the row's identity.
    Reference,
}

/// Which way a field's bytes sort its values: `Asc`, smallest first, or `Desc`,
/// largest first, such as the newest time first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Asc,
    Desc,
}

impl Direction {
    pub const fn is_descending(self) -> bool {
        matches!(self, Self::Desc)
    }
}

/// A stored value field and the primary columns it holds exactly.
#[derive(Debug, Clone, Copy)]
pub struct Stored<C: 'static> {
    /// The value field's name, as the storage binding lists it.
    pub field: &'static str,
    pub shows: &'static [C],
}

impl<C> Stored<C> {
    pub const fn new(field: &'static str, shows: &'static [C]) -> Self {
        Self { field, shows }
    }
}

/// A view of an index whose key leads with lanes ([`lane::Lane`]), or that
/// keeps a table per stage: what a row in each lane shows in the view's
/// columns, and so which lanes a query reads. The view's `lanes { … }` block
/// generates it, naming a [`lane`] image per column.
///
/// **The lane rule.** A lane is read if one of the query's Boolean alternatives
/// admits it: for each lane column the alternative restricts, some value the
/// lane shows satisfies all of that column's conditions. A condition that every
/// value of the column satisfies restricts nothing, so the lanes of the
/// `unknown` sentinel, which is no value, stay, and the caller's predicate
/// decides.
///
/// For example, on invocations `effective_status = 'failed'` reads one lane,
/// (finished, failed), the only pair whose effective status is `failed`;
/// `stage = 'running'` reads the 10 lanes of Running; `status = 'invoked'` reads
/// 18: the inbox's backing-off, started and yielded, every lane of Running, and
/// the 5 inbox pairs no code path writes, whose rows may show their stored
/// status. `(stage = 'inbox' AND effective_status = 'new') OR stage =
/// 'running'` reads 11: (inbox, new), which the first alternative admits, and
/// the 10 the second does; not the inbox's others, as the alternatives'
/// union, which doesn't restrict the status, would ([`IndexRestriction`]).
pub trait LaneView: IndexView {
    /// Each column the `lanes { … }` block names, in its order: the primary
    /// column and whether a lane shows one value of it ([`LaneColumn`]).
    const LANE_COLUMNS: &'static [LaneColumn<PrimaryColumnOf<Self>>];

    /// Whether a lane may hold a row `selection`, one Boolean alternative,
    /// matches, by the lane rule. No lane holds a row of [`Selection::Empty`].
    fn admitted(selection: &Selection<Self>) -> impl Fn(lane::Lane) -> bool;

    /// Whether a lane may hold a row of a query of `alternatives`, each a
    /// conjunction ([`IndexRestriction::alternatives`]): whether one of them
    /// admits it ([`Self::admitted`]). No lane holds a row of none.
    fn admitted_by_any(alternatives: &[Selection<Self>]) -> impl Fn(lane::Lane) -> bool {
        let each: Vec<_> = alternatives.iter().map(Self::admitted).collect();
        move |lane| each.iter().any(|admitted| admitted(lane))
    }
}

/// One column a lane shows, as a view's `lanes { … }` block names it.
///
/// For example, on invocations `stage => lane::stage` is the primary column
/// `stage`, one value in every lane; `status => lane::invocation_status` is
/// `status`, one value in most lanes but any of several in the lanes of the
/// `unknown` sentinel.
#[derive(Debug, Clone, Copy)]
pub struct LaneColumn<C: 'static> {
    /// The primary column.
    pub column: C,
    /// Whether every row in a lane shows the same value of the column
    /// ([`lane::Shows::One`]), rather than any of several, each its own
    /// record's ([`lane::Shows::AnyOf`]).
    pub one: fn(lane::Lane) -> bool,
}

impl<C> LaneColumn<C> {
    /// Whether every lane a key can hold shows one value of the column: then a
    /// read rebuilds the column from the lane alone.
    pub fn one_per_lane(&self) -> bool {
        lane::all().all(self.one)
    }

    /// Whether every lane but the `unknown` sentinel's shows one value of the
    /// column ([`lane::makes_value`]): then a read that shows NULL in the
    /// sentinel's lanes rebuilds the column from the lane alone too.
    pub fn one_per_known_lane(&self) -> bool {
        lane::all()
            .filter(|&lane| lane::makes_value(lane))
            .all(self.one)
    }
}

/// A stored key field that holds a column of native type `T`, as storage binds
/// it: it prepares a condition on the column as a condition on the field's
/// bytes. A view's generated `prepare_key_clause` passes each condition on a
/// column the view shows to the field that holds it; the partition store
/// implements this with the field's codec.
pub trait PrepareKeyColumn<T> {
    type Prepared;
    type Error;

    /// The condition on the field's bytes; `None` if the field can't use the
    /// condition, which the caller then keeps to check on each row.
    fn prepare(
        &self,
        predicate: &ValuePredicate<T>,
        literals: &mut Vec<u8>,
    ) -> Result<Option<Self::Prepared>, Self::Error>;

    /// The condition on the field's bytes for a literal prefix of the column,
    /// a `#[starts_with]` clause; `None` if the field's codec can't seek one,
    /// which the caller then keeps to check on each row.
    fn prepare_prefix(
        &self,
        _prefix: &str,
        _literals: &mut Vec<u8>,
    ) -> Result<Option<Self::Prepared>, Self::Error> {
        Ok(None)
    }
}

/// A stored key field derived from a column of native type `T`, such as the hour
/// of a time, as storage binds it. A view's generated `prepare_key_bucket`
/// passes it the conditions on the column the field buckets.
pub trait PrepareKeyBucket<T> {
    type Prepared;
    type Error;

    /// The buckets that may hold a value meeting every one of `predicates`, the
    /// conditions on the column; `None` if they don't restrict it. The caller
    /// keeps the conditions to check on each row.
    fn prepare<'a>(
        &self,
        predicates: impl Iterator<Item = &'a ValuePredicate<T>>,
        literals: &mut Vec<u8>,
    ) -> Result<Option<Self::Prepared>, Self::Error>
    where
        T: 'a;
}

/// The conditions `selection` places on `column`: none for [`Selection::All`]
/// and [`Selection::Empty`]. For generated code, which picks a column's clauses
/// by variant.
#[doc(hidden)]
pub fn column_clauses<T: SelectionSchema>(
    selection: &Selection<T>,
    column: T::Column,
) -> &[T::Clause] {
    match selection {
        Selection::Predicates(predicates) => predicates.for_column(column),
        Selection::All | Selection::Empty => &[],
    }
}

/// Each Boolean alternative of `filters`, a conjunction over the primary
/// schema, that can be true, carried over to index `I`'s columns: the
/// necessary restrictions on the index rows whose records can satisfy it.
///
/// The primary predicate is analyzed per Boolean alternative (dynamic filters
/// excluded, at most 16 alternatives), and each surviving alternative is mapped
/// to the index's columns. None survives if the read is empty. Callers retain
/// the original predicate as a residual.
pub fn index_alternatives<I: IndexSchema>(
    filters: &[Arc<dyn PhysicalExpr>],
) -> anyhow::Result<Vec<<I as SelectionSchema>::Domains>> {
    let branches = I::Primary::analyze(&static_conjuncts(filters), NonZeroUsize::new(16).unwrap())?;
    Ok(branches.iter().map(I::from_primary_domains).collect())
}

/// The restriction `filters`, a conjunction over the primary schema, places on
/// index `I` ([`index_alternatives`]): each alternative, for the lanes, and
/// their union, for the key's other fields. `None` means no alternative can be
/// true: the read is empty.
///
/// The function is deterministic in the predicate, so a coordinator choosing an
/// index and the worker navigating it derive the same restriction.
pub fn index_restriction<I: IndexSchema>(
    filters: &[Arc<dyn PhysicalExpr>],
) -> anyhow::Result<Option<IndexRestriction<I>>> {
    Ok(IndexRestriction::new(index_alternatives::<I>(filters)?)
        .map(|restriction| restriction.with_prefixes(filters)))
}

/// A query's restriction on index view `I`, from its predicate on the primary
/// ([`index_restriction`]): each Boolean alternative that can be true, and
/// their union, column by column.
///
/// A read opens the lanes one of the alternatives admits, by the lane rule
/// ([`LaneView::admitted_by_any`]), and restricts the key's other fields, such
/// as the hour, by the union. The union may admit crossed combinations of the
/// alternatives' conditions, never fewer rows, so it is sound for navigation;
/// for the lanes, it would lose what each alternative ties together. For
/// example, on entries,
///
/// ```sql
/// WHERE (stage = 'inbox' AND status IN ('new', 'ready')) OR stage = 'running'
/// ```
///
/// is, column by column, `stage` in inbox or running and `status` anything,
/// since the second alternative doesn't restrict it: every lane of both stages,
/// 20. Alternative by alternative, it is the inbox's lanes of `new` and `ready`
/// and Running's 10: 12, without (inbox, scheduled), which may hold most
/// entries. Either way, the caller keeps its predicate to check on each row.
pub struct IndexRestriction<I: SelectionSchema> {
    union: Selection<I>,
    /// Each alternative where there are several; `None` for one: the union.
    alternatives: Option<Vec<Selection<I>>>,
}

impl<I: SelectionSchema> IndexRestriction<I> {
    /// The restriction of `alternatives`, each on the index's columns; `None`
    /// without any.
    fn new(alternatives: Vec<I::Domains>) -> Option<Self> {
        let union = I::selection(&I::guarantees(&alternatives)?);
        let alternatives =
            (alternatives.len() > 1).then(|| alternatives.iter().map(I::selection).collect());
        Some(Self {
            union,
            alternatives,
        })
    }

    /// What every row of the query satisfies: the union of its alternatives,
    /// column by column, which restricts the key's fields after the lanes.
    pub fn union(&self) -> &Selection<I> {
        &self.union
    }

    /// Each alternative that can be true, which the lane rule takes one at a
    /// time.
    pub fn alternatives(&self) -> &[Selection<I>] {
        self.alternatives
            .as_deref()
            .unwrap_or_else(|| std::slice::from_ref(&self.union))
    }
}

impl<I: IndexSchema> IndexRestriction<I> {
    /// Adds the literal prefixes the query's conjuncts require of a column, such
    /// as `scope LIKE 'tenant-%'`, to the union and to every alternative, as
    /// [`compile`](crate::selection::compile) reads them: one trailing `%`, no
    /// `_`, case-sensitive, not negated, or `starts_with(column, 'tenant-')`.
    /// Domains hold values, not prefixes, so they come from the primary's
    /// clauses, for a column both the primary and the index declare
    /// `#[starts_with]`. A prefix inside an OR stays the caller's to check.
    fn with_prefixes(mut self, filters: &[Arc<dyn PhysicalExpr>]) -> Self {
        for conjunct in static_conjuncts(filters) {
            let Some(clause) = parse_clause::<I::Primary>(&conjunct) else {
                continue;
            };
            let Some(prefix) = I::Primary::starts_with_prefix(&clause) else {
                continue;
            };
            let Some(column) =
                I::Primary::sql_name(I::Primary::column(&clause)).and_then(I::column_from_sql)
            else {
                continue;
            };
            for selection in
                std::iter::once(&mut self.union).chain(self.alternatives.iter_mut().flatten())
            {
                if let Some(clause) = I::starts_with_clause(column, prefix) {
                    *selection = std::mem::replace(selection, Selection::All).and(clause);
                }
            }
        }
        self
    }
}

/// The restriction of a query of one alternative, `selection`, such as one
/// without OR: both its union and its only alternative.
impl<I: SelectionSchema> From<Selection<I>> for IndexRestriction<I> {
    fn from(selection: Selection<I>) -> Self {
        Self {
            union: selection,
            alternatives: None,
        }
    }
}
