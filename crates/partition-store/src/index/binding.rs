// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! How storage serves an index view: the contract between a stored key and the
//! tables that read it.
//!
//! # Concepts
//!
//! - **View** ([`IndexView`]): one table's reading of a stored index, in
//!   storage-query-api: what the table sees of each key field, which stored
//!   value fields equal its columns, and what the reference gives.
//! - **Binding** ([`ViewBinding`]): storage's side, here. It names the key, the
//!   definition that stores it and the first release that reads the view, then
//!   gives every key field a **role** in byte order, lists the value's fields,
//!   and says which order a merging read **delivers**.
//! - **Role** ([`Role`]): what a key field does for a read.
//!
//! | Role | What it does for a read | Example |
//! |---|---|---|
//! | `Lane` | a leading field with few values: a read opens one lane per value it needs and merges them | `stage`, `status` |
//! | `Bucket` | derived from another field of the key, its source (`= hour(created_at)`): a read takes the buckets that can hold the source's values, in key order, and merges the runs inside each | `created_hour` |
//! | `Run` | splits a bucket into runs, merged by the fields after it | `target_service_name` |
//! | `Plain` | an ordinary field, restricted through its codec | `created_at`, `vqueue_id` |
//! | `Ref` | the last field: the row's identity | `canonical_id` |
//!
//! # Key order and delivered order
//!
//! The key order is how the bytes sort; the delivered order is what a read
//! returns after merging lanes, buckets and runs. They differ.
//! `entry_by_created/1` stores
//!
//! ```text
//! created_hour ↓ │ target_service_name │ created_at ↓ │ canonical_id
//!     h9               "Other"              t9
//!     h9               "Utils"              t8
//!     h9               "Utils"              t5
//!     h8               "Other"              t7      ← t7 sorts after t5
//! ```
//!
//! and a read that merges each hour's runs delivers `created_at DESC`: t9, t8,
//! t7, t5. The delivered field is the first plain field after the lanes, buckets
//! and runs, and every bucket sorts the same way, or the hours would arrive out
//! of order. A key without a merging reader, or whose bytes are not the column's
//! order (the stage tables' queue IDs), delivers none.
//!
//! # What a mismatch fails
//!
//! - **The build**, for the shape: [`check_view`] compares the key's fields, the
//!   roles and the view's fields by tag and position, each direction with its
//!   codec's ([`OrderedFieldCodec::DESCENDING`]),
//!   the view's name with the definition, the view's reference with the one
//!   storage serves, the delivered order with the roles,
//!   each bucket's source with the column the view buckets, and the stored value
//!   fields with the value's. A bucket's source stores a time its bucket takes
//!   ([`bucket_source`]); a view's reference is a column of its primary, or the
//!   view doesn't compile. A column restricts its field
//!   only through a codec of its own type: a generated selection hands the
//!   view's hook each field's codec ([`reads_column`] states it by hand); the
//!   value's field names, types and optionality are destructured in a typed
//!   function next to each binding.
//! - **A test**, for what types can't say: a codec's direction against its
//!   bytes, the bucket a write stores against the buckets a read takes, a
//!   reference assembled from a key against the one its entry has, the stored
//!   and given columns against the primary after each kind of change, and the
//!   binding's version against its definition's.
//!
//! # Where the bindings come from
//!
//! `define_secondary_index!` generates each registered index's bindings from its
//! declaration, one per view it `serves:`, and with each the key's selection for
//! that view: [`PrepareKeySelection`](crate::keys::selection::PrepareKeySelection),
//! or [`PrepareLaneSelection`] for a key that leads with lanes. A selection binds
//! the view's columns to the key's fields through the view's generated hooks,
//! passing each field's codec (`ColumnField`) or bucket (`BucketField`); the
//! lanes it reads follow the view's lane rule
//! ([`LaneView`](restate_storage_query_api::schema::index::LaneView)). The stage
//! tables' binding comes from `stage_index!`; their navigation stays written by
//! hand next to it. The planner of distributed-datafusion describes each read
//! from them and chooses among the descriptions by its rules (its `access`
//! module).

use std::marker::PhantomData;
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::ops::RangeInclusive;

use enum_map::EnumMap;

use restate_clock::time::MillisSinceEpoch;
use restate_clock::{RoughTimestamp, UniqueTimestamp};
use restate_storage_api::StorageError;
use restate_storage_api::vqueue_table::{Stage, Status};
use restate_storage_query_api::LogicalSchema;
use restate_storage_query_api::schema::index::lane::Lane;
use restate_storage_query_api::schema::index::{
    Direction, IndexView, LaneColumn, LaneView, PrepareKeyBucket, PrepareKeyColumn,
    PrimaryColumnOf, Shown,
};
use restate_storage_query_api::selection::{Selection, ValuePredicate};
use restate_types::SemanticRestateVersion;

use crate::keys::codecs::ReverseRoughTimestampCodec;
use crate::keys::selection::codec::{FieldPredicateCodec, prepare_time_buckets};
use crate::keys::selection::{
    KeySelection, OrderedKeyField, OrderedKeySchema, PreparedFieldPredicate,
};
use crate::keys::{FieldCodec, OrderedFieldCodec};

/// How storage serves one index view: storage's half of the contract, checked
/// against the view's half ([`IndexView`]) by [`check_view`].
///
/// Each line of a binding states one fact once: the key, the definition and the
/// release that reads it, the key fields' roles in byte order, the value's
/// fields, and the delivered order. For example, `entry_by_created/1` served to
/// `sys_vqueue_entry_status` reads:
///
/// ```text
/// key         EntryByCreatedKey, after `xI | partition | index ID`
/// definition  entry_by_created/1, read since v1.8.2, with index reads on
/// roles       created_hour          bucket ↓, the HOUR of created_at
///             target_service_name   run ↑
///             created_at            plain ↓
///             canonical_id          ref
/// value       handler: Option<&str> (none: a state mutation), scope: Option<&str>
/// delivers    created_at ↓
/// ```
///
/// [`check_view`] shows it as code.
pub trait ViewBinding: IndexView {
    /// The stored key: its fields in byte order, each with the codec that writes
    /// it ([`OrderedKeySchema::FIELDS`]).
    type Key: OrderedKeySchema;

    /// The definition that stores the index: its registry name with the version,
    /// such as `"entry_by_created/1"`, or `"vqueue_stages"` for the scheduler's
    /// stage tables. The view is named after it.
    const DEFINITION: &'static str;

    /// The first release that reads this view. Usually the definition's own
    /// version; a view added to an existing definition later states its own,
    /// since a node that knows the stored format may not know this table's read.
    /// Never older than the definition (checked by a test).
    const INTRODUCED: SemanticRestateVersion;

    /// Whether the view is read only with index reads switched on
    /// (`index_reads_enabled`): true for the registry's indexes, false for the
    /// stage tables, which the scheduler always keeps.
    const GATED: bool;

    /// Each key field's role, by tag, in byte order: the same fields as
    /// [`Self::Key`]'s, which the build checks.
    const ROLES: &'static [(&'static str, Role)];

    /// The reference, by its column's name, when no key field holds it and
    /// storage assembles it from other fields, as the stage tables assemble
    /// `canonical_id` (`ref canonical_id = StageReference`). `None`: the key's
    /// [`Role::Ref`] field holds it. The view names the same column
    /// ([`IndexView::REFERENCE`]), which the build checks.
    const ASSEMBLED_REFERENCE: Option<&'static str> = None;

    /// The value's fields, by name, in order. Their types and optionality are
    /// stated by a typed destructuring next to the binding, which fails to
    /// compile where they differ from the value's:
    ///
    /// ```
    /// use restate_partition_store::vqueue_table::EntryTargetValueRef;
    ///
    /// // `entry_by_created/1`'s value: a handler, none for a state mutation, and a scope.
    /// const _: fn(EntryTargetValueRef<'_>) -> (Option<&str>, Option<&str>) = |value| {
    ///     let EntryTargetValueRef { handler, scope } = value;
    ///     (handler, scope)
    /// };
    /// ```
    ///
    /// A handler stated as always present doesn't compile:
    ///
    /// ```compile_fail,E0308
    /// # use restate_partition_store::vqueue_table::EntryTargetValueRef;
    /// const _: fn(EntryTargetValueRef<'_>) -> (&str, Option<&str>) = |value| {
    ///     let EntryTargetValueRef { handler, scope } = value;
    ///     (handler, scope)
    /// };
    /// ```
    ///
    /// Nor does a field the value doesn't have:
    ///
    /// ```compile_fail,E0026
    /// # use restate_partition_store::vqueue_table::EntryTargetValueRef;
    /// const _: fn(EntryTargetValueRef<'_>) -> (Option<&str>, Option<&str>) = |value| {
    ///     let EntryTargetValueRef { service, scope } = value;
    ///     (service, scope)
    /// };
    /// ```
    const VALUE: &'static [&'static str];

    /// The order a merging read returns, by tag and direction: not the key
    /// order (see the module docs). `None`: no order.
    const DELIVERS: Option<(&'static str, Direction)>;

    /// What a row in each of the key's lanes shows, as the view's lane images
    /// say ([`LaneView::LANE_COLUMNS`]); empty for a key without lanes.
    const LANE_COLUMNS: &'static [LaneColumn<PrimaryColumnOf<Self>>] = &[];

    /// How many of the key's lanes a read of a query of `alternatives` opens,
    /// by the view's lane rule ([`LaneView::admitted_by_any`]), of all the key
    /// holds, and in which stages; `None` for a key without lanes. The status
    /// indexes' lanes are their stage and status pairs, the stage tables' their
    /// stages.
    fn lanes(_alternatives: &[Selection<Self>]) -> Option<Lanes> {
        None
    }
}

/// How many of a key's lanes a read opens, of all the key holds, and in which
/// stages: `stage = 'finished'` opens 10 of the status indexes' 50 lanes, all
/// in the finished stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lanes {
    pub kept: usize,
    pub total: usize,
    stages: EnumMap<Stage, bool>,
}

impl Lanes {
    /// Of `total` lanes, those `kept` opens, each by its stage.
    pub fn new(total: usize, kept: impl IntoIterator<Item = Stage>) -> Self {
        let mut lanes = Self {
            kept: 0,
            total,
            stages: EnumMap::default(),
        };
        for stage in kept {
            lanes.kept += 1;
            lanes.stages[stage] = true;
        }
        lanes
    }

    /// Whether the read opens a lane in `stage`.
    pub fn opens(&self, stage: Stage) -> bool {
        self.stages[stage]
    }
}

/// What a key field does for a read, with the direction its codec sorts it in
/// (see the module docs).
#[derive(Debug, Clone, Copy)]
pub enum Role {
    /// A leading field with few values: one lane per value, merged.
    Lane(Direction),
    /// Derived by a [`TimeBucket`] from its source, the key field it names, such
    /// as the hour of `created_at`.
    Bucket(Direction, TimeBucket, &'static str),
    /// Splits a bucket into runs, merged by the fields after it.
    Run(Direction),
    /// An ordinary field.
    Plain(Direction),
    /// The last field, the row's identity: it claims no order.
    Ref,
}

impl Role {
    /// The direction the role states; none for the reference.
    pub const fn direction(&self) -> Option<Direction> {
        match self {
            Self::Lane(direction)
            | Self::Bucket(direction, ..)
            | Self::Run(direction)
            | Self::Plain(direction) => Some(*direction),
            Self::Ref => None,
        }
    }
}

/// How a bucket field is derived from a time column, once for writes and once
/// for reads. The two must agree: every time's bucket is among those a read
/// takes for any interval holding the time (checked by a test).
#[derive(Debug, Clone, Copy)]
pub struct TimeBucket {
    /// The bucket a write stores for a time.
    pub write: fn(UniqueTimestamp) -> RoughTimestamp,
    /// The buckets, oldest to newest, a read takes for the times in an interval
    /// of milliseconds; `None` when no time fits.
    pub read: fn(
        Bound<&MillisSinceEpoch>,
        Bound<&MillisSinceEpoch>,
    ) -> Option<RangeInclusive<RoughTimestamp>>,
}

/// How a key that leads with lanes, a stored stage and status, serves a view
/// that restricts them by what each lane shows (`LaneView`): a read opens one
/// lane per pair it needs ([`crate::status_lanes`]).
/// `define_secondary_index!` implements it for each view such a key serves.
pub trait PrepareLaneSelection<V: LaneView>: OrderedKeySchema + Sized {
    /// Every lane the key holds, in key order: the definition's membership.
    const LANES: &'static [Lane];

    /// The lanes, in key order, whose keys can hold a row one of
    /// `alternatives` matches: the view's lane rule
    /// ([`LaneView::admitted_by_any`]). The caller keeps its predicate.
    fn candidate_lanes(alternatives: &[Selection<V>]) -> impl Iterator<Item = Lane> {
        let admitted = V::admitted_by_any(alternatives);
        Self::LANES
            .iter()
            .copied()
            .filter(move |lane| admitted(*lane))
    }

    /// The keys `selection` may match in the lanes of every one of `stages`
    /// with every one of `statuses`, with the widening rules of
    /// [`PrepareKeySelection`](crate::keys::selection::PrepareKeySelection). The
    /// caller keeps its predicate.
    fn prepare_lane_candidates(
        selection: &Selection<V>,
        stages: &[Stage],
        statuses: &[Status],
    ) -> crate::Result<KeySelection<Self>>;
}

/// A key field's codec, as a binding passes it to a view's hooks: it prepares a
/// condition on the column the field holds, which compiles only for a codec of
/// the column's type.
pub(crate) struct ColumnField<C>(PhantomData<C>);

impl<C> ColumnField<C> {
    pub(crate) const NEW: Self = Self(PhantomData);
}

impl<C> Clone for ColumnField<C> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<C> Copy for ColumnField<C> {}

impl<C: FieldPredicateCodec> PrepareKeyColumn<C::Literal> for ColumnField<C> {
    type Prepared = PreparedFieldPredicate;
    type Error = StorageError;

    fn prepare(
        &self,
        predicate: &ValuePredicate<C::Literal>,
        literals: &mut Vec<u8>,
    ) -> crate::Result<Option<PreparedFieldPredicate>> {
        C::try_prepare_value(predicate, literals)
    }
}

/// A bucket field, as a binding passes it to a view's hooks: its codec and the
/// bucket it stores, such as [`HOUR`](crate::vqueue_table::HOUR). The buckets a
/// read takes come from the bucket's `read`, the function the bucket's test
/// checks against its `write`.
pub(crate) struct BucketField<C> {
    bucket: TimeBucket,
    _codec: PhantomData<C>,
}

impl<C> BucketField<C> {
    pub(crate) const fn new(bucket: TimeBucket) -> Self {
        Self {
            bucket,
            _codec: PhantomData,
        }
    }
}

impl<C> Clone for BucketField<C> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<C> Copy for BucketField<C> {}

impl<C: BucketCodec> PrepareKeyBucket<MillisSinceEpoch> for BucketField<C> {
    type Prepared = PreparedFieldPredicate;
    type Error = StorageError;

    fn prepare<'a>(
        &self,
        predicates: impl Iterator<Item = &'a ValuePredicate<MillisSinceEpoch>>,
        literals: &mut Vec<u8>,
    ) -> crate::Result<Option<PreparedFieldPredicate>> {
        let read = self.bucket.read;
        let buckets = |lower: Bound<&MillisSinceEpoch>, upper: Bound<&MillisSinceEpoch>| {
            read(lower, upper).map(|buckets| {
                let (oldest, newest) = (C::of(*buckets.start()), C::of(*buckets.end()));
                if C::DESCENDING {
                    (newest, oldest)
                } else {
                    (oldest, newest)
                }
            })
        };
        Ok(match bucket_times(predicates) {
            None => None,
            Some(BucketTimes::Clause(times)) => {
                Some(prepare_time_buckets::<C>(times, literals, buckets))
            }
            Some(BucketTimes::Range(times)) => {
                Some(prepare_time_buckets::<C>(&times, literals, buckets))
            }
        })
    }
}

/// A codec that stores a [`TimeBucket`]'s buckets.
pub(crate) trait BucketCodec: OrderedFieldCodec {
    /// The value the codec stores for a bucket.
    fn of(bucket: RoughTimestamp) -> Self::Value;
}

impl BucketCodec for ReverseRoughTimestampCodec {
    fn of(bucket: RoughTimestamp) -> Self::Value {
        std::cmp::Reverse(bucket)
    }
}

/// The times every match has, from the conditions on a time column: one of its
/// equalities or IN lists, each of which every match satisfies, or else its
/// ranges intersected. `None` when nothing restricts the time.
fn bucket_times<'a>(
    predicates: impl Iterator<Item = &'a ValuePredicate<MillisSinceEpoch>>,
) -> Option<BucketTimes<'a>> {
    let (mut lower, mut upper) = (Unbounded, Unbounded);
    let mut ranged = false;
    for predicate in predicates {
        match predicate {
            ValuePredicate::Equal(_) | ValuePredicate::In(_) => {
                return Some(BucketTimes::Clause(predicate));
            }
            ValuePredicate::Range {
                lower: low,
                upper: high,
            } => {
                lower = tighter(lower, *low, |a, b| a > b);
                upper = tighter(upper, *high, |a, b| a < b);
                ranged = true;
            }
        }
    }
    ranged.then_some(BucketTimes::Range(ValuePredicate::Range { lower, upper }))
}

/// The times every match of a selection has (see [`bucket_times`]).
enum BucketTimes<'a> {
    Clause(&'a ValuePredicate<MillisSinceEpoch>),
    Range(ValuePredicate<MillisSinceEpoch>),
}

/// The stricter of two bounds on the same side: `beyond(a, b)` says whether `a`
/// is further into the interval than `b`; at the same value, exclusive wins.
fn tighter(
    current: Bound<MillisSinceEpoch>,
    other: Bound<MillisSinceEpoch>,
    beyond: impl Fn(u64, u64) -> bool,
) -> Bound<MillisSinceEpoch> {
    let value = |bound: &Bound<MillisSinceEpoch>| match bound {
        Included(millis) | Excluded(millis) => Some(millis.as_u64()),
        Unbounded => None,
    };
    match (value(&current), value(&other)) {
        (_, None) => current,
        (None, Some(_)) => other,
        (Some(a), Some(b)) if beyond(b, a) => other,
        (Some(a), Some(b)) if a == b && matches!(other, Excluded(_)) => other,
        _ => current,
    }
}

/// A lane field pinned to `values`, the lane's own: a read of a lane holds its
/// stage and status whatever the query selects.
pub(crate) fn pin_lane<C: FieldPredicateCodec>(
    values: &[C::Literal],
    literals: &mut Vec<u8>,
) -> crate::Result<Option<PreparedFieldPredicate>>
where
    C::Literal: Clone,
{
    C::try_prepare_value(&ValuePredicate::In(values.to_vec()), literals)
}

/// A codec through which a column of native type `T` restricts its key field:
/// its predicates compare `T`s.
pub trait ReadsColumn<T>: OrderedFieldCodec {}

impl<C: FieldPredicateCodec> ReadsColumn<C::Literal> for C {}

/// Compiles only where codec `C` reads columns of type `T`: a binding calls it
/// for each column that restricts a key field, as the key's selection does when
/// it passes the column's predicate to the codec.
///
/// ```
/// use restate_partition_store::index::reads_column;
/// use restate_partition_store::keys::codecs::ReverseUniqueTimestampCodec;
/// use restate_types::time::MillisSinceEpoch;
///
/// // `created_at`, in milliseconds, restricts a field of reversed times.
/// const _: () = reads_column::<ReverseUniqueTimestampCodec, MillisSinceEpoch>();
/// ```
///
/// A codec of another type doesn't compile:
///
/// ```compile_fail,E0271
/// # use restate_partition_store::index::reads_column;
/// # use restate_partition_store::keys::codecs::SeqCodec;
/// # use restate_types::time::MillisSinceEpoch;
/// const _: () = reads_column::<SeqCodec, MillisSinceEpoch>();
/// ```
pub const fn reads_column<C: ReadsColumn<T>, T>() {}

/// A stored time a [`TimeBucket`] derives its bucket from: the
/// `UniqueTimestamp` its `write` takes, stored in either direction.
pub trait BucketTime {}

impl BucketTime for UniqueTimestamp {}

impl BucketTime for std::cmp::Reverse<UniqueTimestamp> {}

/// Compiles only where codec `C` stores a time a [`TimeBucket`] derives its
/// bucket from: `define_secondary_index!` calls it for each bucket's source,
/// `= hour(created_at)`, with the source field's codec.
///
/// ```
/// use restate_partition_store::index::bucket_source;
/// use restate_partition_store::keys::codecs::ReverseUniqueTimestampCodec;
///
/// // `created_at`, a time stored newest first.
/// const _: () = bucket_source::<ReverseUniqueTimestampCodec>();
/// ```
///
/// A field that holds no time, such as a service name, doesn't compile:
///
/// ```compile_fail,E0277
/// # use restate_partition_store::index::bucket_source;
/// # use restate_partition_store::keys::codecs::ServiceNameCodec;
/// const _: () = bucket_source::<ServiceNameCodec>();
/// ```
pub const fn bucket_source<C: FieldCodec<Value: BucketTime>>() {}

/// Fails the build where binding `B` and its view disagree: call it in a
/// `const _: () = check_view::<B>();` next to the binding. It checks that
///
/// - the view is named after the definition;
/// - the view's reference, a column of its primary, is the one storage serves:
///   the key's `ref` field, or the column it assembles
///   ([`ViewBinding::ASSEMBLED_REFERENCE`]);
/// - the key, the roles and the view list the same fields, by tag, in the
///   same order: none missing, none extra, none moved;
/// - each role's direction is its codec's, and the view shows a field as its
///   role allows (a lane as a lane, a bucket as a bucket, the reference as the
///   reference, other fields as a column in the same direction, or hidden);
/// - each bucket's source is a field of the key, and the column the view
///   buckets, by name;
/// - the delivered order is the first plain field's, shown by the view, with
///   every bucket sorting the same way;
/// - each stored value field the view names is one of the value's fields.
///
/// # Example
///
/// `entry_by_created/1`, served to a view of entries:
///
/// ```
/// use restate_partition_store::index::{RegisteredIndex, Role, ViewBinding, check_view};
/// use restate_partition_store::vqueue_table::{EntryByCreated, EntryByCreatedKey, HOUR};
/// use restate_storage_query_api::schema::__private::DataType;
/// use restate_storage_query_api::schema::index::Direction::{self, Asc, Desc};
/// use restate_storage_query_api::tables::vqueue_entry_status;
/// use restate_types::SemanticRestateVersion;
///
/// // What the view shows of each stored field.
/// restate_storage_query_api::define_schema! {
///     by_created {
///         name: "entry_by_created/1",
///         primary: vqueue_entry_status::VqueueEntryStatus,
///         columns {
///             created_at => TimestampMillisecond,
///             canonical_id => DataType::LargeUtf8,
///         }
///         key {
///             created_hour        => bucket(created_at),
///             target_service_name => hidden,
///             created_at          => desc,
///             canonical_id        => ref gives { canonical_id },
///         }
///         stored {}
///     }
/// }
///
/// // How storage serves it.
/// impl ViewBinding for ByCreated {
///     type Key = EntryByCreatedKey;
///     const DEFINITION: &'static str = EntryByCreated::DEFINITION;
///     const INTRODUCED: SemanticRestateVersion = EntryByCreated::INTRODUCED;
///     const GATED: bool = true;
///     const ROLES: &'static [(&'static str, Role)] = &[
///         ("created_hour", Role::Bucket(Desc, HOUR, "created_at")),
///         ("target_service_name", Role::Run(Asc)),
///         ("created_at", Role::Plain(Desc)),
///         ("canonical_id", Role::Ref),
///     ];
///     const VALUE: &'static [&'static str] = &["handler", "scope"];
///     const DELIVERS: Option<(&'static str, Direction)> = Some(("created_at", Desc));
/// }
///
/// const _: () = check_view::<ByCreated>();
/// ```
///
/// A view that misses a field doesn't compile:
///
/// ```compile_fail,E0080
/// # use restate_partition_store::index::{RegisteredIndex, Role, ViewBinding, check_view};
/// # use restate_partition_store::vqueue_table::{EntryByCreated, EntryByCreatedKey, HOUR};
/// # use restate_storage_query_api::schema::__private::DataType;
/// # use restate_storage_query_api::schema::index::Direction::{self, Asc, Desc};
/// # use restate_storage_query_api::tables::vqueue_entry_status;
/// # use restate_types::SemanticRestateVersion;
/// # impl ViewBinding for ByCreated {
/// #     type Key = EntryByCreatedKey;
/// #     const DEFINITION: &'static str = EntryByCreated::DEFINITION;
/// #     const INTRODUCED: SemanticRestateVersion = EntryByCreated::INTRODUCED;
/// #     const GATED: bool = true;
/// #     const ROLES: &'static [(&'static str, Role)] = &[
/// #         ("created_hour", Role::Bucket(Desc, HOUR, "created_at")),
/// #         ("target_service_name", Role::Run(Asc)),
/// #         ("created_at", Role::Plain(Desc)),
/// #         ("canonical_id", Role::Ref),
/// #     ];
/// #     const VALUE: &'static [&'static str] = &["handler", "scope"];
/// #     const DELIVERS: Option<(&'static str, Direction)> = Some(("created_at", Desc));
/// # }
/// restate_storage_query_api::define_schema! {
///     by_created {
/// #       name: "entry_by_created/1",
/// #       primary: vqueue_entry_status::VqueueEntryStatus,
/// #       columns { created_at => TimestampMillisecond, canonical_id => DataType::LargeUtf8 }
///         key {
///             created_hour        => bucket(created_at),
///             created_at          => desc,
///             canonical_id        => ref gives { canonical_id },
///         }
/// #       stored {}
///         // …
///     }
/// }
/// const _: () = check_view::<ByCreated>();
/// ```
///
/// Nor does one with an extra field:
///
/// ```compile_fail,E0080
/// # use restate_partition_store::index::{RegisteredIndex, Role, ViewBinding, check_view};
/// # use restate_partition_store::vqueue_table::{EntryByCreated, EntryByCreatedKey, HOUR};
/// # use restate_storage_query_api::schema::__private::DataType;
/// # use restate_storage_query_api::schema::index::Direction::{self, Asc, Desc};
/// # use restate_storage_query_api::tables::vqueue_entry_status;
/// # use restate_types::SemanticRestateVersion;
/// # impl ViewBinding for ByCreated {
/// #     type Key = EntryByCreatedKey;
/// #     const DEFINITION: &'static str = EntryByCreated::DEFINITION;
/// #     const INTRODUCED: SemanticRestateVersion = EntryByCreated::INTRODUCED;
/// #     const GATED: bool = true;
/// #     const ROLES: &'static [(&'static str, Role)] = &[
/// #         ("created_hour", Role::Bucket(Desc, HOUR, "created_at")),
/// #         ("target_service_name", Role::Run(Asc)),
/// #         ("created_at", Role::Plain(Desc)),
/// #         ("canonical_id", Role::Ref),
/// #     ];
/// #     const VALUE: &'static [&'static str] = &["handler", "scope"];
/// #     const DELIVERS: Option<(&'static str, Direction)> = Some(("created_at", Desc));
/// # }
/// restate_storage_query_api::define_schema! {
///     by_created {
/// #       name: "entry_by_created/1",
/// #       primary: vqueue_entry_status::VqueueEntryStatus,
/// #       columns { created_at => TimestampMillisecond, canonical_id => DataType::LargeUtf8 }
///         key {
///             created_hour        => bucket(created_at),
///             target_service_name => hidden,
///             created_at          => desc,
///             canonical_id        => ref gives { canonical_id },
///             handler             => hidden,
///         }
/// #       stored {}
///         // …
///     }
/// }
/// const _: () = check_view::<ByCreated>();
/// ```
///
/// Nor does one that moves a field:
///
/// ```compile_fail,E0080
/// # use restate_partition_store::index::{RegisteredIndex, Role, ViewBinding, check_view};
/// # use restate_partition_store::vqueue_table::{EntryByCreated, EntryByCreatedKey, HOUR};
/// # use restate_storage_query_api::schema::__private::DataType;
/// # use restate_storage_query_api::schema::index::Direction::{self, Asc, Desc};
/// # use restate_storage_query_api::tables::vqueue_entry_status;
/// # use restate_types::SemanticRestateVersion;
/// # impl ViewBinding for ByCreated {
/// #     type Key = EntryByCreatedKey;
/// #     const DEFINITION: &'static str = EntryByCreated::DEFINITION;
/// #     const INTRODUCED: SemanticRestateVersion = EntryByCreated::INTRODUCED;
/// #     const GATED: bool = true;
/// #     const ROLES: &'static [(&'static str, Role)] = &[
/// #         ("created_hour", Role::Bucket(Desc, HOUR, "created_at")),
/// #         ("target_service_name", Role::Run(Asc)),
/// #         ("created_at", Role::Plain(Desc)),
/// #         ("canonical_id", Role::Ref),
/// #     ];
/// #     const VALUE: &'static [&'static str] = &["handler", "scope"];
/// #     const DELIVERS: Option<(&'static str, Direction)> = Some(("created_at", Desc));
/// # }
/// restate_storage_query_api::define_schema! {
///     by_created {
/// #       name: "entry_by_created/1",
/// #       primary: vqueue_entry_status::VqueueEntryStatus,
/// #       columns { created_at => TimestampMillisecond, canonical_id => DataType::LargeUtf8 }
///         key {
///             created_hour        => bucket(created_at),
///             created_at          => desc,
///             target_service_name => hidden,
///             canonical_id        => ref gives { canonical_id },
///         }
/// #       stored {}
///         // …
///     }
/// }
/// const _: () = check_view::<ByCreated>();
/// ```
///
/// Nor does a view named other than the definition:
///
/// ```compile_fail,E0080
/// # use restate_partition_store::index::{RegisteredIndex, Role, ViewBinding, check_view};
/// # use restate_partition_store::vqueue_table::{EntryByCreated, EntryByCreatedKey, HOUR};
/// # use restate_storage_query_api::schema::__private::DataType;
/// # use restate_storage_query_api::schema::index::Direction::{self, Asc, Desc};
/// # use restate_storage_query_api::tables::vqueue_entry_status;
/// # use restate_types::SemanticRestateVersion;
/// # impl ViewBinding for ByCreated {
/// #     type Key = EntryByCreatedKey;
/// #     const DEFINITION: &'static str = EntryByCreated::DEFINITION;
/// #     const INTRODUCED: SemanticRestateVersion = EntryByCreated::INTRODUCED;
/// #     const GATED: bool = true;
/// #     const ROLES: &'static [(&'static str, Role)] = &[
/// #         ("created_hour", Role::Bucket(Desc, HOUR, "created_at")),
/// #         ("target_service_name", Role::Run(Asc)),
/// #         ("created_at", Role::Plain(Desc)),
/// #         ("canonical_id", Role::Ref),
/// #     ];
/// #     const VALUE: &'static [&'static str] = &["handler", "scope"];
/// #     const DELIVERS: Option<(&'static str, Direction)> = Some(("created_at", Desc));
/// # }
/// restate_storage_query_api::define_schema! {
///     by_created {
///         name: "entry_by_created/2",
/// #       primary: vqueue_entry_status::VqueueEntryStatus,
/// #       columns { created_at => TimestampMillisecond, canonical_id => DataType::LargeUtf8 }
/// #       key {
/// #           created_hour        => bucket(created_at),
/// #           target_service_name => hidden,
/// #           created_at          => desc,
/// #           canonical_id        => ref gives { canonical_id },
/// #       }
/// #       stored {}
///         // …
///     }
/// }
/// const _: () = check_view::<ByCreated>();
/// ```
///
/// Nor does `desc` on a field whose codec sorts ascending:
///
/// ```compile_fail,E0080
/// # use restate_partition_store::index::{RegisteredIndex, Role, ViewBinding, check_view};
/// # use restate_partition_store::vqueue_table::{EntryByCreated, EntryByCreatedKey, HOUR};
/// # use restate_storage_query_api::schema::__private::DataType;
/// # use restate_storage_query_api::schema::index::Direction::{self, Asc, Desc};
/// # use restate_storage_query_api::tables::vqueue_entry_status;
/// # use restate_types::SemanticRestateVersion;
/// # restate_storage_query_api::define_schema! {
/// #     by_created {
/// #         name: "entry_by_created/1",
/// #         primary: vqueue_entry_status::VqueueEntryStatus,
/// #         columns { created_at => TimestampMillisecond, canonical_id => DataType::LargeUtf8 }
/// #         key {
/// #             created_hour        => bucket(created_at),
/// #             target_service_name => hidden,
/// #             created_at          => desc,
/// #             canonical_id        => ref gives { canonical_id },
/// #         }
/// #         stored {}
/// #     }
/// # }
/// impl ViewBinding for ByCreated {
///     const ROLES: &'static [(&'static str, Role)] = &[
///         ("created_hour", Role::Bucket(Desc, HOUR, "created_at")),
///         ("target_service_name", Role::Run(Desc)), // service names sort ascending
///         ("created_at", Role::Plain(Desc)),
///         ("canonical_id", Role::Ref),
///     ];
/// #   type Key = EntryByCreatedKey;
/// #   const DEFINITION: &'static str = EntryByCreated::DEFINITION;
/// #   const INTRODUCED: SemanticRestateVersion = EntryByCreated::INTRODUCED;
/// #   const GATED: bool = true;
/// #   const VALUE: &'static [&'static str] = &["handler", "scope"];
/// #   const DELIVERS: Option<(&'static str, Direction)> = Some(("created_at", Desc));
///     // …
/// }
/// const _: () = check_view::<ByCreated>();
/// ```
///
/// Nor does a bucket of another field of the key than the column the view
/// buckets, `created_at`:
///
/// ```compile_fail,E0080
/// # use restate_partition_store::index::{RegisteredIndex, Role, ViewBinding, check_view};
/// # use restate_partition_store::vqueue_table::{EntryByCreated, EntryByCreatedKey, HOUR};
/// # use restate_storage_query_api::schema::__private::DataType;
/// # use restate_storage_query_api::schema::index::Direction::{self, Asc, Desc};
/// # use restate_storage_query_api::tables::vqueue_entry_status;
/// # use restate_types::SemanticRestateVersion;
/// # restate_storage_query_api::define_schema! {
/// #     by_created {
/// #         name: "entry_by_created/1",
/// #         primary: vqueue_entry_status::VqueueEntryStatus,
/// #         columns { created_at => TimestampMillisecond, canonical_id => DataType::LargeUtf8 }
/// #         key {
/// #             created_hour        => bucket(created_at),
/// #             target_service_name => hidden,
/// #             created_at          => desc,
/// #             canonical_id        => ref gives { canonical_id },
/// #         }
/// #         stored {}
/// #     }
/// # }
/// impl ViewBinding for ByCreated {
///     const ROLES: &'static [(&'static str, Role)] = &[
///         ("created_hour", Role::Bucket(Desc, HOUR, "target_service_name")),
///         ("target_service_name", Role::Run(Asc)),
///         ("created_at", Role::Plain(Desc)),
///         ("canonical_id", Role::Ref),
///     ];
/// #   type Key = EntryByCreatedKey;
/// #   const DEFINITION: &'static str = EntryByCreated::DEFINITION;
/// #   const INTRODUCED: SemanticRestateVersion = EntryByCreated::INTRODUCED;
/// #   const GATED: bool = true;
/// #   const VALUE: &'static [&'static str] = &["handler", "scope"];
/// #   const DELIVERS: Option<(&'static str, Direction)> = Some(("created_at", Desc));
///     // …
/// }
/// const _: () = check_view::<ByCreated>();
/// ```
///
/// Nor does a bucket of a field the key doesn't have:
///
/// ```compile_fail,E0080
/// # use restate_partition_store::index::{RegisteredIndex, Role, ViewBinding, check_view};
/// # use restate_partition_store::vqueue_table::{EntryByCreated, EntryByCreatedKey, HOUR};
/// # use restate_storage_query_api::schema::__private::DataType;
/// # use restate_storage_query_api::schema::index::Direction::{self, Asc, Desc};
/// # use restate_storage_query_api::tables::vqueue_entry_status;
/// # use restate_types::SemanticRestateVersion;
/// # restate_storage_query_api::define_schema! {
/// #     by_created {
/// #         name: "entry_by_created/1",
/// #         primary: vqueue_entry_status::VqueueEntryStatus,
/// #         columns { created_at => TimestampMillisecond, canonical_id => DataType::LargeUtf8 }
/// #         key {
/// #             created_hour        => bucket(created_at),
/// #             target_service_name => hidden,
/// #             created_at          => desc,
/// #             canonical_id        => ref gives { canonical_id },
/// #         }
/// #         stored {}
/// #     }
/// # }
/// impl ViewBinding for ByCreated {
///     const ROLES: &'static [(&'static str, Role)] = &[
///         ("created_hour", Role::Bucket(Desc, HOUR, "created")),
///         ("target_service_name", Role::Run(Asc)),
///         ("created_at", Role::Plain(Desc)),
///         ("canonical_id", Role::Ref),
///     ];
/// #   type Key = EntryByCreatedKey;
/// #   const DEFINITION: &'static str = EntryByCreated::DEFINITION;
/// #   const INTRODUCED: SemanticRestateVersion = EntryByCreated::INTRODUCED;
/// #   const GATED: bool = true;
/// #   const VALUE: &'static [&'static str] = &["handler", "scope"];
/// #   const DELIVERS: Option<(&'static str, Direction)> = Some(("created_at", Desc));
///     // …
/// }
/// const _: () = check_view::<ByCreated>();
/// ```
///
/// Nor does a view whose reference is another column of its primary than the
/// one storage serves, here the stage tables', which assemble `canonical_id`
/// from the queue, the sequence number and the entry ID:
///
/// ```compile_fail,E0080
/// # use restate_partition_store::index::{Role, ViewBinding, check_view};
/// # use restate_partition_store::vqueue_table::InboxKey;
/// # use restate_storage_query_api::schema::__private::DataType;
/// # use restate_storage_query_api::schema::index::Direction::{self, Asc, Desc};
/// # use restate_storage_query_api::tables::vqueue_entry_status;
/// # use restate_types::SemanticRestateVersion;
/// restate_storage_query_api::define_schema! {
///     by_queue {
/// #       name: "vqueue_stages",
/// #       primary: vqueue_entry_status::VqueueEntryStatus,
/// #       columns {
/// #           vqueue_id => DataType::LargeUtf8,
/// #           has_lock => DataType::Boolean,
/// #           next_at => TimestampMillisecond,
/// #           sequence_number => DataType::UInt64,
/// #           entry_id => DataType::LargeUtf8,
/// #           canonical_id => DataType::LargeUtf8,
/// #       }
/// #       key {
/// #           vqueue_id => asc,
/// #           has_lock => desc,
/// #           next_at => asc,
/// #           sequence_number => asc,
/// #           entry_id => asc,
/// #       }
///         reference: entry_id gives { canonical_id },
/// #       stored {}
///         // …
///     }
/// }
/// impl ViewBinding for ByQueue {
///     const ASSEMBLED_REFERENCE: Option<&'static str> = Some("canonical_id");
/// #   type Key = InboxKey;
/// #   const DEFINITION: &'static str = "vqueue_stages";
/// #   const INTRODUCED: SemanticRestateVersion = SemanticRestateVersion::new(1, 8, 2);
/// #   const GATED: bool = false;
/// #   const ROLES: &'static [(&'static str, Role)] = &[
/// #       ("vqueue_id", Role::Plain(Asc)),
/// #       ("has_lock", Role::Plain(Desc)),
/// #       ("next_at", Role::Plain(Asc)),
/// #       ("sequence_number", Role::Plain(Asc)),
/// #       ("entry_id", Role::Plain(Asc)),
/// #   ];
/// #   const VALUE: &'static [&'static str] = &["status", "metadata", "stats"];
/// #   const DELIVERS: Option<(&'static str, Direction)> = None;
///     // …
/// }
/// const _: () = check_view::<ByQueue>();
/// ```
///
/// A reference that is no column of the primary fails at the view's
/// declaration:
///
/// ```compile_fail,E0599
/// # use restate_partition_store::index::{RegisteredIndex, Role, ViewBinding, check_view};
/// # use restate_partition_store::vqueue_table::{EntryByCreated, EntryByCreatedKey, HOUR};
/// # use restate_storage_query_api::schema::__private::DataType;
/// # use restate_storage_query_api::schema::index::Direction::{self, Asc, Desc};
/// # use restate_storage_query_api::tables::vqueue_entry_status;
/// # use restate_types::SemanticRestateVersion;
/// # impl ViewBinding for ByCreated {
/// #     type Key = EntryByCreatedKey;
/// #     const DEFINITION: &'static str = EntryByCreated::DEFINITION;
/// #     const INTRODUCED: SemanticRestateVersion = EntryByCreated::INTRODUCED;
/// #     const GATED: bool = true;
/// #     const ROLES: &'static [(&'static str, Role)] = &[
/// #         ("created_hour", Role::Bucket(Desc, HOUR, "created_at")),
/// #         ("target_service_name", Role::Run(Asc)),
/// #         ("created_at", Role::Plain(Desc)),
/// #         ("canonical_id", Role::Ref),
/// #     ];
/// #     const VALUE: &'static [&'static str] = &["handler", "scope"];
/// #     const DELIVERS: Option<(&'static str, Direction)> = Some(("created_at", Desc));
/// # }
/// restate_storage_query_api::define_schema! {
///     by_created {
/// #       name: "entry_by_created/1",
/// #       primary: vqueue_entry_status::VqueueEntryStatus,
/// #       columns { created_at => TimestampMillisecond, canonical_id => DataType::LargeUtf8 }
///         key {
///             created_hour               => bucket(created_at),
///             target_service_name        => hidden,
///             created_at                 => desc,
///             this_column_does_not_exist => ref gives { canonical_id },
///         }
/// #       stored {}
///         // …
///     }
/// }
/// # const _: () = check_view::<ByCreated>();
/// ```
///
/// `define_secondary_index!` states a bucket's source in its role,
/// `= hour(created_at)`, and also checks that it stores a time
/// ([`bucket_source`]).
pub const fn check_view<B: ViewBinding>() {
    assert!(
        same(<B as LogicalSchema>::NAME, B::DEFINITION),
        "check_view: a view is named after the definition it reads"
    );
    assert!(
        same(<B as IndexView>::REFERENCE.name, reference::<B>()),
        "check_view: the view's reference is the one storage serves"
    );
    let fields = <B::Key as OrderedKeySchema>::FIELDS;
    let roles = B::ROLES;
    let shown = <B as IndexView>::KEY;
    assert!(
        roles.len() == fields.len(),
        "check_view: the binding gives every field of the key a role, and no other field"
    );
    assert!(
        shown.len() == fields.len(),
        "check_view: the view lists every field of the key, and no other field"
    );
    let mut index = 0;
    while index < fields.len() {
        let (tag, role) = roles[index];
        assert!(
            same(tag, fields[index].tag()),
            "check_view: the roles name the key's fields in byte order"
        );
        assert!(
            same(shown[index].tag, fields[index].tag()),
            "check_view: the view names the key's fields in byte order"
        );
        if let Some(direction) = role.direction() {
            assert!(
                direction.is_descending() == fields[index].descending(),
                "check_view: a field's direction is its codec's"
            );
        }
        assert!(
            shows_as(role, &shown[index].shows),
            "check_view: the view shows a field as its role allows"
        );
        if let Role::Bucket(_, _, source) = role {
            assert!(
                has_field(fields, source),
                "check_view: a bucket's source is a field of the key"
            );
            assert!(
                matches!(shown[index].shows, Shown::Bucket(_, column) if same(column, source)),
                "check_view: the view buckets the column of the bucket's source"
            );
        }
        index += 1;
    }
    if let Some((tag, direction)) = B::DELIVERS {
        check_delivers::<B>(tag, direction);
    }
    let stored = <B as IndexView>::STORED;
    let mut index = 0;
    while index < stored.len() {
        assert!(
            contains(B::VALUE, stored[index].field),
            "check_view: a stored column names one of the value's fields"
        );
        index += 1;
    }
}

/// The delivered order is the first plain field's, which the view shows in that
/// direction, and every bucket before it sorts the same way.
const fn check_delivers<B: ViewBinding>(tag: &str, direction: Direction) {
    let roles = B::ROLES;
    let mut index = 0;
    while index < roles.len() {
        match roles[index].1 {
            Role::Plain(plain) => {
                assert!(
                    same(roles[index].0, tag) && plain.is_descending() == direction.is_descending(),
                    "check_view: a read delivers the first plain field's order"
                );
                assert!(
                    matches!(<B as IndexView>::KEY[index].shows, Shown::Column(..)),
                    "check_view: a read delivers the order of a column the view shows"
                );
                return;
            }
            Role::Bucket(bucket, ..) => assert!(
                bucket.is_descending() == direction.is_descending(),
                "check_view: buckets sort as the order a read delivers"
            ),
            Role::Lane(_) | Role::Run(_) => {}
            Role::Ref => break,
        }
        index += 1;
    }
    panic!("check_view: a read delivers the order of a plain field");
}

/// The reference binding `B` serves, by name: its key's `ref` field, or the
/// column it assembles; exactly one of the two.
const fn reference<B: ViewBinding>() -> &'static str {
    let roles = B::ROLES;
    let mut index = 0;
    while index < roles.len() {
        if matches!(roles[index].1, Role::Ref) {
            assert!(
                B::ASSEMBLED_REFERENCE.is_none(),
                "check_view: a key with a `ref` field assembles no reference"
            );
            return roles[index].0;
        }
        index += 1;
    }
    match B::ASSEMBLED_REFERENCE {
        Some(name) => name,
        None => panic!("check_view: a key without a `ref` field assembles its reference"),
    }
}

/// Whether a view may show a field of this role this way.
const fn shows_as<C>(role: Role, shown: &Shown<C>) -> bool {
    match (role, shown) {
        (Role::Lane(_), Shown::Lane)
        | (Role::Bucket(..), Shown::Bucket(..))
        | (Role::Ref, Shown::Reference)
        | (Role::Run(_) | Role::Plain(_), Shown::Hidden) => true,
        (Role::Run(role) | Role::Plain(role), Shown::Column(_, column)) => {
            role.is_descending() == column.is_descending()
        }
        _ => false,
    }
}

/// Whether the key has a field named `tag`.
const fn has_field(fields: &[OrderedKeyField], tag: &str) -> bool {
    let mut index = 0;
    while index < fields.len() {
        if same(fields[index].tag(), tag) {
            return true;
        }
        index += 1;
    }
    false
}

const fn contains(names: &[&str], name: &str) -> bool {
    let mut index = 0;
    while index < names.len() {
        if same(names[index], name) {
            return true;
        }
        index += 1;
    }
    false
}

/// Whether `left` and `right` are equal, in a const context.
pub(crate) const fn same(left: &str, right: &str) -> bool {
    let (left, right) = (left.as_bytes(), right.as_bytes());
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left[index] != right[index] {
            return false;
        }
        index += 1;
    }
    true
}
