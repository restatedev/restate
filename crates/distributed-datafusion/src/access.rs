// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Source-owned primary access. The engine groups complete keys by partition;
//! their representation and validation belong to the selected physical source.
//!
//! # Reading an index instead of a table
//!
//! A table lists the complete indexes that can replace a scan of it, each a
//! [`CompleteIndex`], in order of preference. For each query the planner
//! decides which of them a partition may read. Four things go into that
//! decision, each stated once, and only the last is a judgement:
//!
//! 1. **The declaration: what storage holds.** The partition store declares
//!    each index once, with the views tables read it through
//!    (`define_secondary_index!`; [`ViewBinding`], [`IndexView`]): which column
//!    each key field shows, which order a read that merges its lanes, hours and
//!    runs delivers, and which columns a read rebuilds exactly.
//! 2. **The description: what reading it would do for this query.**
//!    [`describe`] applies the query's restriction to a view: how many lanes it
//!    keeps, how it restricts each key field, which order a read returns and
//!    which columns it writes from the index alone.
//! 3. **The capabilities: what this binary's reader can do.** [`ViewReader`]
//!    limits the description before anyone judges it: an order only where the
//!    reader merges into it, covered columns only where it writes them from the
//!    index alone. No policy can make a read ordered, or answered from the keys
//!    alone, when its reader can't do that.
//! 4. **The policy: whether to read it.** An `AccessPolicy` is handed the
//!    finished `Candidate`, with the table's preferences for it, and what the
//!    query asks of its rows (a `Demand`), and says whether to read it: in the
//!    demand's order, or in none. `RuleBased` states today's rules, below. Like
//!    the rule-based and cost-based optimizers of Oracle, a later `CostBased`
//!    policy, ranking candidates by statistics, is another implementation of
//!    the same trait.
//!
//! Whatever a policy says, `select_access` keeps every read correct, and keeps
//! the operator's switch:
//!
//! - complete primary keys come first, before any index;
//! - **the index-reads switch**: an index that waits for it is read only where
//!   this coordinator reads indexes (`experimental-enable-indexes`, and not
//!   `admin.query-engine.disable-index-reads`). It is checked before any policy
//!   sees a candidate, so no policy, a cost-based one included, can read past
//!   it. The stage tables don't wait for it;
//! - an index is read only where it holds every row the query can return, which
//!   a partial one may not ([`CompleteIndex::admits`]), and only where every
//!   worker knows the read (`workers_know`);
//! - **the order contract**: candidates are kept in list order, and the first
//!   one sets the order shipped to partitions. After an ordered first, a later
//!   candidate is kept only in that same order; after an unordered first, every
//!   later one is kept and ships no order either, since the plan above sorts. A
//!   read chosen for the demand's order is one that delivers it;
//! - **the fallback bound**, how many rows a partition that scans instead keeps,
//!   sorted, is the first candidate's, and only where it ships the demand's
//!   order and the source's predicate is every condition between the sort and
//!   the source.
//!
//! A partition then reads the first candidate usable on its snapshot, and if
//! none is, the first one's own scan, which the engine sorts where the plan
//! relies on the order.
//!
//! # The rule-based policy
//!
//! `RuleBased` reads a candidate where one of these rules says so:
//!
//! | Rule | Reads the candidate … |
//! |---|---|
//! | **G0** pinned keys | … never, unless the query restricts its first key field to a list of points (as G4), when the conditions pin a finite set of exact partition keys and the source's primary key starts with the partition key (its `PINNED_KEYS`): the scan then reads only those keys' rows, such as one scope's or one unscoped object's, which are usually fewer than an index walks. But for one key's records since a time (as G7), where nothing above the source keeps some of its rows by their position (a LIMIT, an OFFSET or a fetch, short of a JOIN or an aggregation) or merges on its key order, the read compares the index with the key's rows on each partition, and reads the index only where it walks far fewer keys than the key holds rows ([`IndexUse::Compared`]). `admin.query-engine.disable-key-pinned-scans` turns this off |
//! | **G1** order wanted | … in its order, forward or backward, when that is the demand's order, if it narrows the lanes (keeps fewer than all) or has none |
//! | **G2** LIMIT without ORDER BY | … in no order, if it narrows the lanes; without lanes, if the query restricts a column of its key (the hour through the column it buckets) |
//! | **G3** keys alone | … an index with an order, in no order, when it covers the query, the query restricts its order column to points or from below ("since T"), and it doesn't ask for its first rows in an order an entry of the list delivers, this one's or another's (an ORDER BY of an index's order column with a LIMIT, which G1 serves) |
//! | **G4** index without an order | … in no order when the first key field after the lanes is a list of points, or it narrows the lanes and avoids the bulk lanes; when it covers the query, any narrower lanes |
//! | **G5** preference | … in list order: the first rule that fits, for each entry in turn, and the order contract above |
//! | **G6** instead of a scan | … in no order, the first entry that covers the query, when no rule chose any, nothing above the source asks for rows (no ORDER BY or LIMIT the source could serve), the source isn't a JOIN's input, and the entry walks for what the query reads ([`CompleteIndex::WALKS_INSTEAD_OF_SCAN`]): the source would otherwise scan every row |
//! | **G7** records since a time | … an entry that opts in ([`CompleteIndex::FETCHES_SINCE_A_TIME`]), in no order, fetching each row's record, when the index doesn't cover the query, the query restricts its order column from below, and it doesn't ask for its first rows in this index's order; each partition scans instead where the read spans much of the index |
//!
//! A table's preferences, each next to its list with its reason, adjust these
//! rules for one entry ([`CompleteIndex`]): no keys-only read without an
//! ordered demand (G3), records since a time (G7), and, for the stage tables
//! listed twice, what narrows each entry and which lanes are bulk (G4).
//!
//! **Examples.**
//!
//! 1. `SELECT id FROM sys_invocation_status WHERE effective_status = 'failed'
//!    ORDER BY created_at DESC LIMIT 50`: `entry_by_status_created/1` keeps 1
//!    of its 50 lanes, (finished, failed); `entry_by_created/1` has none. Both
//!    deliver `created_at DESC`, the demand's order: G1 reads both, in list
//!    order, `[entry_by_status_created/1, entry_by_created/1]`, with the
//!    bound 50.
//! 2. `SELECT count(*) FROM sys_vqueue_entry_status WHERE stage = 'finished'
//!    AND transitioned_at >= T`: `entry_by_status_transitioned/1` keeps 10 of
//!    its 50 lanes, covers the query, and the time is "since T": G3. The stage
//!    tables keep 1 of 5 stages, and cover the query: G4. The list is
//!    `[entry_by_status_transitioned/1, vqueue_stages]`, in no order, without
//!    a bound.
//! 3. `SELECT entry_id, status, created_at FROM sys_vqueue_entry_status WHERE
//!    vqueue_id = 'q' ORDER BY created_at DESC LIMIT 5`: the queue pins its
//!    partition key, so no index is read but one at a list of points (G0): the
//!    stage tables, for a list of queues (G4), in no order. `entry_by_created/1`
//!    would deliver the demand's order (G1), but G0 drops it: a partition that
//!    can't read the stage tables reads the queue's partition key's entries
//!    instead. `[vqueue_stages]`, without a bound, and the plan sorts above the
//!    source.
//! 4. `SELECT id FROM sys_invocation_status WHERE created_at >= T ORDER BY
//!    created_at DESC LIMIT 5`: `entry_by_status_created/1` keeps all of its
//!    lanes, so G1 declines it; it covers the query since T, but the query asks
//!    for its first rows in an order, so G3 doesn't read it either: in no
//!    order, it would read every lane since T for the plan to sort.
//!    `entry_by_created/1` delivers the order (G1): `[entry_by_created/1]`,
//!    with the bound 5. Without the ORDER BY, for any 5 rows or a count since
//!    T, G3 reads the status index's keys alone first, and so it does for
//!    `ORDER BY id`, an order no index delivers: the plan sorts the keys
//!    since T, fewer than a scan's rows.
//! 5. `SELECT count(status) FROM sys_invocation_status WHERE
//!    invoked_by_service_name = 'Edge' AND created_at >= T`: the status index
//!    holds the status but not the caller, the creation index the caller but
//!    not the status, so G3 reads neither. `entry_by_created/1` opts into G7:
//!    `[entry_by_created/1]`, in no order, without a bound. It checks the
//!    caller on each key since T, and fetches the statuses of Edge's
//!    invocations alone. A partition where RocksDB estimates that the keys
//!    since T take more than `max-index-read-share` of the index's, an eighth
//!    by default, scans instead, before
//!    returning anything.

use std::fmt::Debug;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::Schema;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{physical_exprs_bag_equal, split_conjunction};
use datafusion::physical_plan::PhysicalExpr;

use restate_partition_store::Share;
use restate_partition_store::index::{Lanes, ViewBinding};
use restate_partition_store::invocation_status_table::SORTED_FETCH_KEY_BYTES;
use restate_partition_store::lookup::{KeysOf, LookupBinding, LookupCandidates, LookupTable};
use restate_storage_api::vqueue_table::Stage;
use restate_storage_query_api::scan::ReadDirection;
use restate_storage_query_api::schema::index::{
    IndexRestriction, IndexSchema, IndexView, PrimaryColumnOf, PrimarySchema, Shown,
    index_restriction,
};
use restate_storage_query_api::schema::sharding::PartitionKeySharding;
use restate_storage_query_api::selection::domain::Domain;
use restate_storage_query_api::selection::{
    Restriction, Selection, SelectionLiteral, SelectionValue, ValuePredicate,
    ValuePredicateBuilder, static_conjuncts,
};
use restate_storage_query_api::{LogicalSchema, SelectionSchema};
use restate_types::SemanticRestateVersion;
use restate_types::config::{Configuration, QueryEngineOptions};
use restate_types::nodes_config::NodesConfiguration;
use restate_types::sharding::KeyRange;
use restate_util_string::ReString;

use crate::distributed::demand::Demand;
use crate::source_registry::PartitionSourceDescriptor;

/// How many exact partition keys a source's conditions pin, if a finite set,
/// whose rows its scan reads alone (rule G0).
pub(crate) type PinnedKeys = fn(&[Arc<dyn PhysicalExpr>]) -> anyhow::Result<Option<usize>>;

/// [`PinnedKeys`] of a source sharded by partition key whose primary key starts
/// with it, so a scan of a few partition keys reads their rows alone: how many
/// partition keys the conditions allow, if a finite set, such as one scope's or
/// one unscoped object's.
pub(crate) fn pins_partition_keys<S: LogicalSchema<Sharding = PartitionKeySharding>>(
    filters: &[Arc<dyn PhysicalExpr>],
) -> anyhow::Result<Option<usize>> {
    Ok(S::candidate_shard_keys(filters)?
        .into_values()
        .map(|keys| keys.len()))
}

pub(crate) type SelectPrimary =
    fn(&[Arc<dyn PhysicalExpr>]) -> anyhow::Result<Option<Box<dyn PrimarySelection>>>;

/// One entry of a table's list of indexes: a view of an index that holds a
/// complete reference for every row of the table, so that reading it can
/// replace a scan, the reader that reads it, and the table's preferences for
/// it. What the index holds and what the reader can do are the view's and the
/// reader's ([`describe`]); an entry states only where it differs from the
/// policy's defaults, each with its reason.
pub trait CompleteIndex: 'static {
    /// The view read: storage's binding of it states what the index holds.
    type Index: ViewBinding;

    /// This binary's reader of the view: what it can deliver.
    type Reader: ViewReader<Self::Index>;

    /// Whether to read the index for its keys alone without an ordered demand
    /// (rule G3). Yes, unless the entry says otherwise.
    const COVERED_WITHOUT_DEMAND: bool = true;

    /// Whether to read the index since a time where it doesn't cover the query,
    /// fetching each row's record (rule G7). Only where the entry says so: its
    /// reader must scan instead, on a partition where the read would fetch
    /// more records than a scan reads at the same cost.
    const FETCHES_SINCE_A_TIME: bool = false;

    /// What narrows a read of an index without an order (rule G4). Either,
    /// unless the entry says otherwise, as where a table lists an index twice.
    const NARROWED_BY: Narrowing = Narrowing::Either;

    /// When to walk the index, when it holds every column a query reads,
    /// instead of scanning the source (rule G6). Always, unless the entry says
    /// otherwise.
    const WALKS_INSTEAD_OF_SCAN: Walk = Walk::Always;

    /// The stages whose lanes hold most rows, which a read that fetches each
    /// row's record avoids (rule G4). None, unless the entry says otherwise.
    const BULK_LANES: &'static [Stage] = &[];

    /// Another column, by its SQL name, that the index's order also sorts in the
    /// lanes of one stage: a query whose lanes are all in that stage reads the
    /// index for that column's order too. None, unless the entry says otherwise.
    const ORDER_ALIAS: Option<(&'static str, Stage)> = None;

    /// Whether the index holds every row the query can return. An index of
    /// every row of its primary does. A partial index, which holds only some,
    /// admits a query only if each of its Boolean alternatives, analyzed on the
    /// primary before they are unioned for the index's restriction, proves that
    /// its rows are members.
    fn admits(_alternatives: &[<PrimaryOf<Self> as SelectionSchema>::Domains]) -> bool {
        true
    }
}

/// What narrows a read of an index without an order, such as the stage tables
/// (rule G4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Narrowing {
    /// A list of points on the first key field after the lanes, such as a few
    /// queues.
    Points,
    /// Fewer lanes than all, such as a few stages.
    Lanes,
    /// Either of them.
    Either,
}

/// What this binary's reader of index view `V` can do: facts about the code
/// that reads it, not preferences. Storage's binding says which order a merging
/// read delivers and which columns the index rebuilds; a reader that doesn't
/// merge delivers no order, and one without a keys-only path fetches every
/// record whatever the index holds. [`describe`] applies these facts to each
/// description before any policy sees it. Each reader's are written next to its
/// table's `prepare_read`; one reader may read several views, such as the
/// invocations' reader of both entry indexes.
///
/// For example, `entry_by_created/1`'s reader for entries merges each hour's
/// runs into `created_at DESC` and answers a query of the columns the index
/// rebuilds from its keys alone. The stage tables' reader merges nothing, since
/// they deliver no order, and answers from the stage records alone, which copy
/// exactly what the entry statuses hold, except the metadata.
pub trait ViewReader<V: ViewBinding> {
    /// Whether it merges lanes, buckets and runs into the order the binding
    /// delivers ([`ViewBinding::DELIVERS`]).
    const MERGES: bool;
    /// Whether, for a query of only the columns the index rebuilds, it writes
    /// them from the index alone, fetching no primary record.
    const KEYS_ONLY: bool;
    /// Whether it skips rows of its own, besides the query's conditions, such as
    /// state mutations, which an index of entries holds but invocations don't
    /// show.
    const DROPS_ROWS: bool;
    /// Whether its keys-only path shows NULL, in the lanes of the `unknown`
    /// sentinel, in a lane column whose value there is the row's own record's
    /// ([`Shows::AnyOf`](restate_storage_query_api::schema::index::lane::Shows)),
    /// such as an invocation's deprecated `status`. It then also rebuilds such
    /// a column from the lanes alone ([`LaneColumn::one_per_known_lane`]),
    /// where a read that fetches the record shows the stored value. Only a pair
    /// no code path writes, or a stage or status this binary doesn't know,
    /// makes the sentinel: outside supported operation, where a NULL is
    /// accepted, as in the effective status. No, unless the reader says so.
    ///
    /// [`LaneColumn::one_per_known_lane`]: restate_storage_query_api::schema::index::LaneColumn::one_per_known_lane
    const SENTINEL_AS_NULL: bool = false;
}

/// Fails the build where reader `R` merges into an order view `V`'s binding
/// doesn't deliver: call it in a `const _: () = check_reader::<V, R>();` next
/// to the reader.
pub const fn check_reader<V: ViewBinding, R: ViewReader<V>>() {
    assert!(
        !R::MERGES || V::DELIVERS.is_some(),
        "check_reader: a reader merges into the order its binding delivers"
    );
}

/// What reading one index view would do for a query, before any preference:
/// facts only, as [`describe`] derives them from the view, storage's binding
/// and this binary's reader.
///
/// For example, `entry_by_status_created/1` read for `sys_vqueue_entry_status`
/// where `status = 'failed'`:
///
/// ```text
/// index       entry_by_status_created/1, read since v1.8.2, with index reads on
/// lanes       1 of 50: (finished, failed)
/// fields      created_hour: created_at, unrestricted; target_service_name:
///             unrestricted; created_at: unrestricted
/// order       created_at DESC, never NULL: the reader merges the lanes and their runs
/// covers      partition_key, entry_id, canonical_id, sequence_number, entry_kind,
///             stage, status, created_at, target_service_name,
///             target_handler_name, scope
/// drops rows  no
/// ```
///
/// Read for `sys_invocation_status`, the same index covers the invocation's
/// `id`, `partition_key`, service, handler, `scope` and lane columns, not its
/// `canonical_id`, and the reader skips state mutations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Description<C> {
    /// The definition read, such as `"entry_by_status_created/1"`: what
    /// `EXPLAIN` shows and index work carries.
    pub index: &'static str,
    /// The first release that reads this view: a coordinator reads it only where
    /// every worker runs at least this one (`workers_know`).
    pub introduced: SemanticRestateVersion,
    /// Whether the view is read only with index reads switched on.
    pub gated: bool,
    /// How many of the key's lanes the query keeps, of all the key holds, and
    /// in which stages; `None` for a key without lanes.
    pub lanes: Option<Lanes>,
    /// How the query restricts each key field after the lanes, in key order, up
    /// to the reference.
    pub fields: Vec<FieldRestriction<C>>,
    /// The order in which a read returns a partition's rows; `None` if the key
    /// delivers none, or the reader doesn't merge into it.
    pub order: Option<Delivered<C>>,
    /// The primary columns a read writes from the index alone, as the table's
    /// own rows show them; empty if the reader always fetches the record.
    pub covers: Vec<C>,
    /// Whether the reader skips rows of its own besides the query's conditions:
    /// then not every key it reads becomes a row.
    pub drops_rows: bool,
}

/// How a query restricts one key field: through the column the field shows, or
/// the column it derives a bucket from, such as the hour of `created_at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldRestriction<C> {
    /// That column; `None` for a field the table doesn't show.
    pub column: Option<C>,
    /// The query's conditions on the column; `None` if it has none.
    pub restriction: Option<Restriction>,
}

/// The order a read delivers: by one column, in one direction. NULL, the least
/// value, comes first ascending and last descending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Delivered<C> {
    pub column: C,
    pub descending: bool,
    /// Whether the column is never NULL: its native type isn't an `Option`, so
    /// where a query puts NULLs changes nothing. `created_at DESC`, which is
    /// `NULLS FIRST`, and `created_at DESC NULLS LAST` read the index alike.
    pub never_null: bool,
    /// Another column, by its SQL name, that sorts like `column` in the lanes
    /// the read opens ([`CompleteIndex::ORDER_ALIAS`]), and that a demand may
    /// name instead. It goes where `column` goes, NULLs included.
    pub alias: Option<&'static str>,
}

/// Describes reading view `V` with reader `R` for a query whose restriction on
/// the view is `restriction` ([`index_restriction`]): storage's facts, with the
/// reader's capabilities applied, and no preference.
///
/// - **Identity, version and gate** are the binding's: its definition, the
///   first release that reads the view, and whether reads wait for index reads
///   to be switched on.
/// - **Lanes**: how many of the key's lanes the restriction keeps, by the
///   view's lane rule, which takes each alternative in turn: the lanes the
///   worker opens.
/// - **Fields**: the conditions of the alternatives' union on the column each
///   key field after the lanes shows or buckets, by their shape
///   ([`Restriction`]).
/// - **Order**: the order the binding delivers, by the column the view shows
///   in that field, only if `R` merges into it.
/// - **Coverage**: the columns the view rebuilds exactly, only if `R` writes
///   them from the index alone. They are each key field's column, each lane
///   column a lane shows one value of (but in the `unknown` sentinel's lanes,
///   where `R` shows NULL there, [`ViewReader::SENTINEL_AS_NULL`]), each stored
///   value field's columns, and the columns the reference gives.
///
/// So `entry_by_created/1`'s description covers `created_at`, the service,
/// the handler, the scope, the service key, the caller's service and the
/// limit key, and what its reference gives, for entries and invocations
/// alike.
pub fn describe<V, R>(restriction: &IndexRestriction<V>) -> Description<PrimaryColumnOf<V>>
where
    V: ViewBinding,
    R: ViewReader<V>,
{
    let clauses = |column| match restriction.union() {
        Selection::Predicates(predicates) => predicates.for_column(column),
        Selection::All | Selection::Empty => &[],
    };
    let fields = <V as IndexView>::KEY
        .iter()
        .skip_while(|field| matches!(field.shows, Shown::Lane))
        .take_while(|field| !matches!(field.shows, Shown::Reference))
        .map(|field| {
            let column = match field.shows {
                Shown::Column(column, _) | Shown::Bucket(column, _) => Some(column),
                Shown::Lane | Shown::Hidden | Shown::Reference => None,
            };
            FieldRestriction {
                column: column.and_then(primary::<V>),
                restriction: column.and_then(|column| {
                    clauses(column)
                        .iter()
                        .map(<V as SelectionSchema>::restriction)
                        .reduce(Restriction::and)
                }),
            }
        })
        .collect();
    Description {
        index: V::DEFINITION,
        introduced: V::INTRODUCED,
        gated: V::GATED,
        lanes: V::lanes(restriction.alternatives()),
        fields,
        order: delivered::<V, R>(),
        covers: rebuilt::<V, R>(),
        drops_rows: R::DROPS_ROWS,
    }
}

/// The primary column a column of view `V` is: the one of its name.
fn primary<V: IndexSchema>(column: <V as SelectionSchema>::Column) -> Option<PrimaryColumnOf<V>> {
    <V::Primary as SelectionSchema>::column_from_tag(<V as SelectionSchema>::tag(column))
}

/// The order a read of view `V` by reader `R` delivers: the binding's, by the
/// column the view shows in the delivered field, if `R` merges into it.
fn delivered<V: ViewBinding, R: ViewReader<V>>() -> Option<Delivered<PrimaryColumnOf<V>>> {
    let (tag, direction) = V::DELIVERS.filter(|_| R::MERGES)?;
    let field = <V as IndexView>::KEY
        .iter()
        .find(|field| field.tag == tag)?;
    let Shown::Column(column, _) = field.shows else {
        return None;
    };
    let column = primary::<V>(column)?;
    Some(Delivered {
        column,
        descending: direction.is_descending(),
        never_null: !takes_null::<V::Primary>(column),
        alias: None,
    })
}

/// The primary columns a read of view `V` by reader `R` writes from the index
/// alone: the ones the view rebuilds exactly, if `R` has a keys-only path.
fn rebuilt<V: ViewBinding, R: ViewReader<V>>() -> Vec<PrimaryColumnOf<V>> {
    let mut covers = Vec::new();
    if R::KEYS_ONLY {
        let key = <V as IndexView>::KEY
            .iter()
            .filter_map(|field| match field.shows {
                Shown::Column(column, _) => primary::<V>(column),
                _ => None,
            });
        let lanes = V::LANE_COLUMNS
            .iter()
            .filter(|lane| {
                if R::SENTINEL_AS_NULL {
                    lane.one_per_known_lane()
                } else {
                    lane.one_per_lane()
                }
            })
            .map(|lane| lane.column);
        let stored = <V as IndexView>::STORED
            .iter()
            .flat_map(|stored| stored.shows.iter().copied());
        let given = <V as IndexView>::GIVES.iter().copied();
        for column in key.chain(lanes).chain(stored).chain(given) {
            if !covers.contains(&column) {
                covers.push(column);
            }
        }
    }
    covers
}

/// Whether `column` can hold NULL: its native type takes a NULL literal, which
/// only an `Option` does ([`SelectionValue`]).
pub(crate) fn takes_null<S: SelectionSchema>(column: S::Column) -> bool {
    struct Null;
    impl ValuePredicateBuilder for Null {
        fn build<V: SelectionValue>(self) -> Option<ValuePredicate<V>> {
            V::from_literal(SelectionLiteral::Null)
                .ok()
                .map(ValuePredicate::Equal)
        }
    }
    S::value_clause(column, Null).is_some()
}

type PrimaryOf<B> = <<B as CompleteIndex>::Index as IndexSchema>::Primary;

/// The SQL name of a primary column of `B`, if SQL shows it.
fn sql_name<B: CompleteIndex>(column: PrimaryColumnOf<B::Index>) -> Option<&'static str> {
    <PrimaryOf<B> as SelectionSchema>::sql_name(column)
}

/// The order a read of `B` delivers, by its column's SQL name, with its alias:
/// a worker reads the order the coordinator shipped, which names the alias only
/// for a query whose lanes it holds for ([`Candidate::of`]).
fn order<B: CompleteIndex>() -> Option<Delivered<&'static str>> {
    let order = delivered::<B::Index, B::Reader>().and_then(named::<B>)?;
    Some(Delivered {
        alias: B::ORDER_ALIAS.map(|(alias, _)| alias),
        ..order
    })
}

/// `order`, by its column's SQL name: none if SQL can't name it.
fn named<B: CompleteIndex>(
    order: Delivered<PrimaryColumnOf<B::Index>>,
) -> Option<Delivered<&'static str>> {
    Some(Delivered {
        column: sql_name::<B>(order.column)?,
        descending: order.descending,
        never_null: order.never_null,
        alias: order.alias,
    })
}

/// When a table walks an index that holds every column a query reads instead
/// of scanning its source (rule G6): where the walk reads less than the scan.
#[derive(Debug, Clone, Copy)]
pub enum Walk {
    /// For any query: the source's rows cost more to read than the index's
    /// keys and values, as an invocation's status does.
    Always,
    /// Only for a query that reads a column the source resolves with a lookup
    /// per row, such as an entry's service: the source's own columns it scans
    /// faster than the index is walked.
    Resolving(fn(&Schema) -> bool),
    /// Never: the walk would save nothing.
    Never,
}

impl Walk {
    /// Whether to walk the index for a query reading `projection`.
    fn pays_for(self, projection: &Schema) -> bool {
        match self {
            Self::Always => true,
            Self::Resolving(resolves) => resolves(projection),
            Self::Never => false,
        }
    }
}

/// Whether `projection`, a scan's columns, its conditions' included, lies in
/// the columns a read of `B` writes from the index alone ([`describe`]): the
/// coordinator and the worker read the same projection, so they agree on a
/// covered read.
pub(crate) fn covers<B: CompleteIndex>(projection: &Schema) -> bool {
    covered::<B>(&rebuilt::<B::Index, B::Reader>(), projection)
}

/// Whether `projection` lies in `covers`, columns of `B`'s primary.
fn covered<B: CompleteIndex>(covers: &[PrimaryColumnOf<B::Index>], projection: &Schema) -> bool {
    !covers.is_empty()
        && projection.fields().iter().all(|field| {
            covers
                .iter()
                .any(|&column| sql_name::<B>(column) == Some(field.name()))
        })
}

/// The columns a read of `B` writes from the index alone, such as the stage
/// tables' from their records.
pub(crate) fn covered_columns<B: CompleteIndex>() -> Vec<PrimaryColumnOf<B::Index>> {
    rebuilt::<B::Index, B::Reader>()
}

impl Delivered<&'static str> {
    /// Which way a read returns rows in `demand`'s order, if one does: forward
    /// for exactly this order, backward for its exact reverse, where NULLs go
    /// included unless the column is never NULL. A demand that asks for no
    /// order takes any: forward.
    pub(crate) fn direction_for(&self, demand: &Demand) -> Option<ReadDirection> {
        if demand.ordering.is_empty() {
            return Some(ReadDirection::Forward);
        }
        let mut columns = Vec::with_capacity(demand.ordering.len());
        for sort in demand.ordering.iter() {
            columns.push((sort.expr.downcast_ref::<Column>()?.name(), sort.options));
        }
        self.direction_of(&columns)
    }

    /// Which way `columns`, each a name and its sort options, run through this
    /// order: forward, backward (every column reversed, NULLs too unless never
    /// NULL), or neither.
    fn direction_of(&self, columns: &[(&str, SortOptions)]) -> Option<ReadDirection> {
        let [(name, options)] = columns else {
            return None;
        };
        if *name != self.column && Some(*name) != self.alias {
            return None;
        }
        let runs = |backward: bool| {
            options.descending == (self.descending != backward)
                && (self.never_null || options.nulls_first == (!self.descending != backward))
        };
        if runs(false) {
            Some(ReadDirection::Forward)
        } else if runs(true) {
            Some(ReadDirection::Backward)
        } else {
            None
        }
    }

    /// The order a read ships for `demand`: this order, or its exact reverse
    /// where `demand` asks for that ([`Self::direction_for`]). NULLs go where
    /// `demand` puts them if the column is never NULL: the same rows in the same
    /// order, so that the planner adds no sort for the query's own spelling.
    fn ordering(&self, demand: Option<&Demand>) -> Vec<SortedColumn> {
        let asked = demand.and_then(|demand| Some((&demand.ordering, self.direction_for(demand)?)));
        let backward = matches!(asked, Some((_, ReadDirection::Backward)));
        // The column the demand names: the alias, if it asks for that.
        let named = asked
            .and_then(|(asked, _)| asked.first())
            .and_then(|sort| sort.expr.downcast_ref::<Column>())
            .map(Column::name)
            .filter(|name| Some(*name) == self.alias)
            .unwrap_or(self.column);
        vec![SortedColumn {
            name: named.to_owned(),
            descending: self.descending != backward,
            nulls_first: match asked.and_then(|(asked, _)| asked.first()) {
                Some(asked) if self.never_null => asked.options.nulls_first,
                _ => !self.descending != backward,
            },
        }]
    }
}

/// One column of a declared order, by its SQL name, sent with index work.
#[derive(Debug, Clone, PartialEq, Eq, bilrost::Message)]
pub(crate) struct SortedColumn {
    #[bilrost(1)]
    pub(crate) name: String,
    #[bilrost(2)]
    pub(crate) descending: bool,
    #[bilrost(3)]
    pub(crate) nulls_first: bool,
}

/// Which way to read `order` for work shipped with `ordering`, the order the
/// coordinator planned for and declared to DataFusion: any other order fails the
/// read, since nothing downstream checks that rows come in the declared order.
/// Without an order ([`IndexUse::Unordered`]), forward.
fn shipped_direction(
    index: &str,
    order: Option<Delivered<&'static str>>,
    ordering: &[SortedColumn],
) -> anyhow::Result<ReadDirection> {
    if ordering.is_empty() {
        return Ok(ReadDirection::Forward);
    }
    let columns: Vec<_> = ordering
        .iter()
        .map(|column| {
            (
                column.name.as_str(),
                SortOptions {
                    descending: column.descending,
                    nulls_first: column.nulls_first,
                },
            )
        })
        .collect();
    order
        .and_then(|order| order.direction_of(&columns))
        .ok_or_else(|| {
            anyhow::anyhow!("index '{index}' can't return rows in the order {ordering:?}")
        })
}

/// One list entry's read for one query, as a policy decides on it: its
/// description by SQL column names, whether the query reads only columns it
/// covers, and the table's preferences for the entry. Facts only: a policy
/// reads a candidate and can't change it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Candidate {
    /// The definition read, such as `"entry_by_status_created/1"`.
    pub(crate) index: &'static str,
    /// Whether the view is read only with index reads switched on.
    pub(crate) gated: bool,
    /// The lanes the query keeps; `None` for a key without lanes.
    pub(crate) lanes: Option<LaneChoice>,
    /// How the query restricts each key field after the lanes, in key order, up
    /// to the reference, by the column's SQL name.
    pub(crate) fields: Vec<FieldRestriction<&'static str>>,
    /// The order a read delivers, by its column's SQL name.
    pub(crate) order: Option<Delivered<&'static str>>,
    /// Whether the reader writes every column the query reads from the index
    /// alone, fetching no record.
    pub(crate) covered: bool,
    /// Whether the reader skips rows of its own besides the query's conditions.
    pub(crate) drops_rows: bool,
    /// Whether the query pins a finite set of partition keys whose rows the
    /// source's scan reads alone, with key-pinned scans switched on (rule G0).
    pub(crate) pinned: bool,
    /// Whether it pins exactly one, and nothing around the source takes its
    /// first rows or merges on its key order ([`Surroundings`]): a partition
    /// may compare an index read with that key's rows (rule G0).
    pub(crate) compares_pin: bool,
    /// Whether an entry of the table's list, this one or another, delivers the
    /// order the query asks its first rows in, such as `entry_by_created/1` the
    /// creation order whose time the transition index's values hold too
    /// (rule G3).
    pub(crate) index_order: bool,
    /// The table's preferences for this entry.
    pub(crate) prefer: Preferences,
}

/// How many of a key's lanes a query keeps, of all the key holds, and whether
/// one of them is in the entry's bulk stages ([`CompleteIndex::BULK_LANES`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LaneChoice {
    pub(crate) kept: usize,
    pub(crate) total: usize,
    pub(crate) bulk: bool,
}

impl LaneChoice {
    /// Whether the query keeps fewer lanes than all.
    fn narrow(&self) -> bool {
        self.kept < self.total
    }
}

/// A table's preferences for one list entry ([`CompleteIndex`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Preferences {
    pub(crate) covered_without_demand: bool,
    pub(crate) fetches_since_a_time: bool,
    pub(crate) narrowed_by: Narrowing,
    pub(crate) walks_instead_of_scan: bool,
}

impl Candidate {
    /// List entry `B`'s candidate for a query whose restriction on its view is
    /// `restriction`, reading `projection`.
    fn of<B: CompleteIndex>(restriction: &IndexRestriction<B::Index>, projection: &Schema) -> Self {
        let description = describe::<B::Index, B::Reader>(restriction);
        Self {
            index: description.index,
            gated: description.gated,
            lanes: description.lanes.map(|lanes| LaneChoice {
                kept: lanes.kept,
                total: lanes.total,
                bulk: B::BULK_LANES.iter().any(|&stage| lanes.opens(stage)),
            }),
            fields: description
                .fields
                .iter()
                .map(|field| FieldRestriction {
                    column: field.column.and_then(sql_name::<B>),
                    restriction: field.restriction,
                })
                .collect(),
            order: description
                .order
                .and_then(named::<B>)
                .map(|order| Delivered {
                    alias: B::ORDER_ALIAS
                        .filter(|(_, stage)| {
                            description.lanes.is_some_and(|lanes| lanes.only(*stage))
                        })
                        .map(|(alias, _)| alias),
                    ..order
                }),
            covered: covered::<B>(&description.covers, projection),
            drops_rows: description.drops_rows,
            pinned: false,
            compares_pin: false,
            index_order: false,
            prefer: Preferences {
                covered_without_demand: B::COVERED_WITHOUT_DEMAND,
                fetches_since_a_time: B::FETCHES_SINCE_A_TIME,
                narrowed_by: B::NARROWED_BY,
                walks_instead_of_scan: B::WALKS_INSTEAD_OF_SCAN.pays_for(projection),
            },
        }
    }

    /// The query's conditions on `column`, by its SQL name, where a key field
    /// shows or buckets it.
    fn restriction_of(&self, column: &str) -> Option<Restriction> {
        self.fields
            .iter()
            .find(|field| field.column == Some(column))
            .and_then(|field| field.restriction)
    }
}

/// Why the planner reads an index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexUse {
    /// For what a bounded sort or a LIMIT above the source asks of its rows: the
    /// read ships the index's order, which is the demand's, and stops early.
    Demand,
    /// In no order. Nothing above the source relies on an order, so a partition
    /// that can't read the index scans without sorting.
    Unordered,
    /// In no order, as [`Self::Unordered`], where the query pins one partition
    /// key: each partition reads that key's rows instead where they are denser
    /// than the index keys it would walk, by its estimates (rule G0).
    Compared,
}

/// Decides whether to read a candidate, and why: the one replaceable part of
/// choosing an index read (see the module docs). A policy sees each list entry's
/// finished candidate in turn, with the demand, and can't make a read ordered,
/// or covered, when its reader can't do that, nor read past the index-reads
/// switch; the switch, the order contract, the fallback bound, admission and the
/// workers' versions stay with `select_access`.
pub(crate) trait AccessPolicy {
    /// Whether to read `candidate` for a query whose source is asked `demand`
    /// of its rows, if anything: for the demand, in its order, or in no order.
    /// `None`: not this one.
    fn choose(&self, candidate: &Candidate, demand: Option<&Demand>) -> Option<IndexUse>;

    /// Whether to read `candidate` in no order instead of scanning the source,
    /// when no candidate was chosen for a query whose source is asked `demand`.
    /// Only asked of candidates that cover the query. No, unless the policy
    /// says otherwise.
    fn instead_of_scan(&self, _candidate: &Candidate, _demand: Option<&Demand>) -> bool {
        false
    }
}

/// Today's rules, generic over the candidates (rules G0–G7, module docs). Like
/// the rule-based optimizer of Oracle, it judges by fixed rules on the shape of
/// a read, such as how many lanes it keeps or whether a time is bounded from
/// below, not by statistics; their size guesses, such as "fewer lanes than all"
/// or "since T", stand in for estimates until a cost-based policy ranks reads
/// by them.
pub(crate) struct RuleBased;

impl AccessPolicy for RuleBased {
    fn choose(&self, candidate: &Candidate, demand: Option<&Demand>) -> Option<IndexUse> {
        // G0: the rows of the pinned partition keys, read alone, rather than
        // any index but one read at a list of points; or, for one key's
        // records since a time (as G7), an index each partition compares with
        // them, where nothing above asks for any rows first.
        if candidate.pinned && !Self::points(candidate) {
            let records = candidate.compares_pin
                && demand.is_none()
                && !candidate.covered
                && candidate.prefer.fetches_since_a_time
                && candidate.order.is_some_and(|order| {
                    candidate
                        .restriction_of(order.column)
                        .is_some_and(Restriction::bounded_below)
                });
            return records.then_some(IndexUse::Compared);
        }
        let Some(order) = candidate.order else {
            return Self::unordered(candidate);
        };
        let narrow = candidate.lanes.is_none_or(|lanes| lanes.narrow());
        let served = demand.filter(|_| narrow).and_then(|demand| {
            if demand.ordering.is_empty() {
                // G2: a LIMIT without an ORDER BY, where the read narrows.
                let narrowed = match candidate.lanes {
                    Some(_) => true,
                    None => candidate
                        .fields
                        .iter()
                        .any(|field| field.restriction.is_some()),
                };
                narrowed.then_some(IndexUse::Unordered)
            } else {
                // G1: the demand's order.
                order.direction_for(demand).map(|_| IndexUse::Demand)
            }
        });
        // Whether the query asks for its first rows in this index's order:
        // those are G1's alone, as reading them in no order reads every row
        // since the time for the plan to sort.
        let in_its_order = demand.is_some_and(|demand| {
            !demand.ordering.is_empty() && order.direction_for(demand).is_some()
        });
        let since_a_time = !in_its_order
            && candidate
                .restriction_of(order.column)
                .is_some_and(Restriction::bounded_below);
        served.or_else(|| {
            // G3: the keys alone, since a time, unless another index delivers
            // the order too, such as the creation order of the keys since a
            // transition time. In an order no index delivers, such as by ID,
            // the keys since the time are still fewer than a scan's rows.
            let keys_alone = candidate.covered
                && candidate.prefer.covered_without_demand
                && !candidate.index_order;
            // G7: the records since a time, where the index doesn't cover the
            // query and its reader scans instead of fetching most of them.
            // Another index's order doesn't stop it: G1 may not serve that
            // index either, as when the query keeps all its lanes.
            let records = !candidate.covered && candidate.prefer.fetches_since_a_time;
            (since_a_time && (keys_alone || records)).then_some(IndexUse::Unordered)
        })
    }

    /// G6: a covering index instead of scanning every row. Both visit every
    /// row, but an index's keys and values are smaller than the source's rows,
    /// and they hold every column the query reads, which the source may only
    /// resolve with a lookup per row, such as an entry's service and handler.
    /// Only without a demand: a LIMIT, or an order the source keeps, can stop
    /// a scan early.
    fn instead_of_scan(&self, candidate: &Candidate, demand: Option<&Demand>) -> bool {
        demand.is_none()
            && !candidate.pinned
            && candidate.covered
            && candidate.prefer.walks_instead_of_scan
    }
}

impl RuleBased {
    /// Whether the query restricts the candidate's first key field after the
    /// lanes to a list of points.
    fn points(candidate: &Candidate) -> bool {
        candidate
            .fields
            .first()
            .is_some_and(|field| matches!(field.restriction, Some(Restriction::Points(_))))
    }

    /// G4: an index without an order, by what narrows it.
    fn unordered(candidate: &Candidate) -> Option<IndexUse> {
        let points = || Self::points(candidate);
        let lanes = || {
            candidate
                .lanes
                .is_some_and(|lanes| lanes.narrow() && (candidate.covered || !lanes.bulk))
        };
        let narrowed = match candidate.prefer.narrowed_by {
            Narrowing::Points => points(),
            Narrowing::Lanes => lanes(),
            Narrowing::Either => points() || lanes(),
        };
        narrowed.then_some(IndexUse::Unordered)
    }
}

/// A complete index declared on a source whose logical schema is `P`.
///
/// [`Self::of`] is the only constructor. It derives the identity sent with index
/// work, the restriction analysis and the candidate from one [`CompleteIndex`],
/// so they cannot disagree, and it requires `P` to be that index's primary
/// schema:
///
/// ```
/// use datafusion::arrow::datatypes::DataType;
/// use restate_distributed_datafusion::access::{CompleteIndex, IndexAccess};
/// use restate_partition_store::vqueue_table::StageReads;
/// use restate_storage_query_api::schema::index::PrimarySchema;
/// use restate_storage_query_api::tables::index::EntryByQueue;
/// use restate_storage_query_api::tables::vqueue_entry_status::VqueueEntryStatus;
/// use restate_storage_query_api::{ShardingScheme, define_schema};
/// use restate_types::identifiers::InvocationId;
///
/// struct Queues;
/// impl CompleteIndex for Queues {
///     type Index = EntryByQueue;
///     type Reader = StageReads;
/// }
/// const QUEUES: IndexAccess<VqueueEntryStatus> = IndexAccess::of::<Queues>();
///
/// // Another primary schema, used below.
/// define_schema! {
///     invocations {
///         name: "invocations",
///         sharding: ShardingScheme::ByPartitionKey { is_leader_required: false },
///         sharding_columns { id: InvocationId },
///         primary_key: id,
///         columns { id: InvocationId => DataType::LargeUtf8 }
///     }
/// }
/// fn primary<P: PrimarySchema>() {}
/// primary::<Invocations>();
/// ```
///
/// Declaring the index on that other primary does not compile:
///
/// ```compile_fail
/// # use datafusion::arrow::datatypes::DataType;
/// # use restate_distributed_datafusion::access::{CompleteIndex, IndexAccess};
/// # use restate_partition_store::vqueue_table::StageReads;
/// # use restate_storage_query_api::tables::index::EntryByQueue;
/// # use restate_storage_query_api::{ShardingScheme, define_schema};
/// # use restate_types::identifiers::InvocationId;
/// # struct Queues;
/// # impl CompleteIndex for Queues {
/// #     type Index = EntryByQueue;
/// #     type Reader = StageReads;
/// # }
/// # define_schema! {
/// #     invocations {
/// #         name: "invocations",
/// #         sharding: ShardingScheme::ByPartitionKey { is_leader_required: false },
/// #         sharding_columns { id: InvocationId },
/// #         primary_key: id,
/// #         columns { id: InvocationId => DataType::LargeUtf8 }
/// #     }
/// # }
/// const QUEUES: IndexAccess<Invocations> = IndexAccess::of::<Queues>();
/// ```
pub struct IndexAccess<P> {
    declared: DeclaredIndex,
    primary: PhantomData<fn() -> P>,
}

impl<P> IndexAccess<P> {
    pub const fn of<B>() -> Self
    where
        P: PrimarySchema,
        B: CompleteIndex,
        B::Index: IndexSchema<Primary = P>,
    {
        Self {
            declared: DeclaredIndex {
                identity: <B::Index as LogicalSchema>::NAME,
                candidate: candidate::<B>,
                admits: admits::<B>,
                introduced: introduced::<B>,
            },
            primary: PhantomData,
        }
    }

    /// The declaration once its source is registered.
    pub(crate) fn declared(&self) -> DeclaredIndex {
        self.declared
    }
}

/// `B`'s candidate for a source's filters and projection, if any row can
/// match: proven-empty restrictions read nothing, as the primary scan does.
fn candidate<B: CompleteIndex>(
    filters: &[Arc<dyn PhysicalExpr>],
    projection: &Schema,
) -> anyhow::Result<Option<Candidate>> {
    Ok(index_restriction::<B::Index>(filters)?
        .map(|restriction| Candidate::of::<B>(&restriction, projection)))
}

/// Whether `B` holds every row a source's filters can return
/// ([`CompleteIndex::admits`]), each Boolean alternative checked before they
/// are unioned.
fn admits<B: CompleteIndex>(filters: &[Arc<dyn PhysicalExpr>]) -> anyhow::Result<bool> {
    let alternatives = <PrimaryOf<B> as SelectionSchema>::analyze(
        &static_conjuncts(filters),
        NonZeroUsize::new(16).unwrap(),
    )?;
    Ok(B::admits(&alternatives))
}

fn introduced<B: CompleteIndex>() -> SemanticRestateVersion {
    <B::Index as ViewBinding>::INTRODUCED
}

/// A declared index's candidate for a source's filters and projection, if any
/// row can match.
type DescribeCandidate = fn(&[Arc<dyn PhysicalExpr>], &Schema) -> anyhow::Result<Option<Candidate>>;

/// A declared index of a registered source.
#[derive(Clone, Copy)]
pub(crate) struct DeclaredIndex {
    identity: &'static str,
    candidate: DescribeCandidate,
    admits: fn(&[Arc<dyn PhysicalExpr>]) -> anyhow::Result<bool>,
    introduced: fn() -> SemanticRestateVersion,
}

impl DeclaredIndex {
    /// The index schema's name: the storage definition it reads, such as
    /// `entry_by_created/1`. `EXPLAIN` shows it, and index work carries it.
    pub(crate) fn identity(&self) -> &'static str {
        self.identity
    }

    /// The index's candidate for `filters` and a scan of `projection`; `None`
    /// if no row can match.
    pub(crate) fn candidate(
        &self,
        filters: &[Arc<dyn PhysicalExpr>],
        projection: &Schema,
    ) -> anyhow::Result<Option<Candidate>> {
        (self.candidate)(filters, projection)
    }

    /// Whether the index holds every row `filters` can return.
    pub(crate) fn admits(&self, filters: &[Arc<dyn PhysicalExpr>]) -> anyhow::Result<bool> {
        (self.admits)(filters)
    }

    /// The first release that reads the index for its table
    /// ([`ViewBinding::INTRODUCED`]).
    pub(crate) fn introduced(&self) -> SemanticRestateVersion {
        (self.introduced)()
    }
}

/// An index a partition may read for a source, with the order of the rows its
/// read returns: the index's order, or the exact reverse for a read backwards,
/// or none ([`IndexUse::Unordered`]). Sent with index work.
#[derive(Debug, Clone, PartialEq, Eq, bilrost::Message)]
pub(crate) struct IndexCandidate {
    #[bilrost(1)]
    pub(crate) index: ReString,
    #[bilrost(2)]
    pub(crate) ordering: Vec<SortedColumn>,
    /// The planning node's `max-index-read-share`, in millionths, for a read
    /// in no order that fetches rows, or all of the index for one for a LIMIT
    /// in no order ([`IndexRead::max_share`]).
    #[bilrost(3)]
    pub(crate) max_share: Option<u32>,
    /// How many keys a read in no order sorts before it fetches their rows,
    /// from the planning node's query memory; none for the index's order, for
    /// a LIMIT in no order, with `disable-sorted-index-fetches`
    /// ([`IndexRead::sorted_fetch`]).
    #[bilrost(4)]
    pub(crate) sorted_fetch: Option<u32>,
    /// Whether a partition compares the read with the rows of the one
    /// partition key the query pins, and reads those instead where they are
    /// denser ([`IndexUse::Compared`], [`IndexRead::scans_dense_key`]).
    #[bilrost(5)]
    pub(crate) scan_dense_key: bool,
}

/// The access path chosen for one source before distribution.
#[derive(Debug)]
pub(crate) enum Access {
    Scan,
    Primary(Box<dyn PrimarySelection>),
    /// Reads through one of `candidates`, in the planner's preference order. Each
    /// can answer the query and returns rows in the first one's order, so a
    /// partition may read whichever it can ([`select_access`]).
    Index {
        candidates: Vec<IndexCandidate>,
        /// How many of a partition's rows a read that can't keep the order must
        /// keep, sorted: proven only where everything above the bound is in the
        /// source's predicate ([`select_access`]).
        bound: Option<usize>,
    },
}

/// What the plan around a source relies on besides its demand, which a policy
/// can't see in it.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Surroundings {
    /// It is a JOIN's input: a JOIN may merge on the scan's key order, or turn
    /// the other side's keys into lookups, which a walk of an index can do
    /// neither of, so it never replaces such a scan (G6).
    pub(crate) join_input: bool,
    /// A JOIN merges on the scan's key order.
    pub(crate) merges: bool,
    /// Something keeps some of its rows by their position: a LIMIT the source
    /// holds, or a LIMIT, an OFFSET or a fetch above it, short of a JOIN or an
    /// aggregation ([`RowBounds`]), whether or not it is a demand the policy
    /// sees.
    ///
    /// [`RowBounds`]: crate::distributed::demand::RowBounds
    pub(crate) limited: bool,
}

/// Today's rules ([`RuleBased`]) for a source that isn't a JOIN's input: see
/// [`select_access_with`]. Planning passes whether each source is one.
#[cfg(test)]
pub(crate) fn select_access(
    source: &PartitionSourceDescriptor,
    predicate: Option<&Arc<dyn PhysicalExpr>>,
    demand: Option<&Demand>,
    projection: &Schema,
) -> anyhow::Result<Access> {
    select_access_with(
        &RuleBased,
        source,
        predicate,
        demand,
        projection,
        Surroundings::default(),
    )
}

/// Complete primary keys first, then the declared indexes `policy` chooses,
/// that admit the query and that every worker knows (see [`workers_know`]),
/// else a scan.
///
/// Each chosen index is a candidate, in declaration order, if it returns rows in
/// the first one's order: the order the plan above relies on. A partition reads
/// the first candidate it can, such as one whose index is Complete on its
/// snapshot, and scans if none can (`PartitionReadExec` sorts a scan that must
/// keep an order). The fallback bound is the first candidate's: it depends on
/// the demand and the predicate, which all candidates share.
///
/// Selecting a declared index needs no opt-in: either it is always maintained,
/// or its reader checks on its own snapshot that the index is complete and reads
/// the source instead, before returning anything, when it isn't. It doesn't
/// depend on whether the session shows the index's table either: the read goes
/// through the primary table's source.
///
/// `demand` is what a bounded sort above the source asks of its rows, if any
/// ([`crate::distributed::demand`]). A candidate chosen for it ships the
/// demand's order, which its read must deliver ([`IndexUse`]). An ordered
/// read's fallback bound is the sort's fetch when the source's predicate is
/// exactly every condition between the sort and the source: a partition that
/// scans instead applies that predicate before keeping its first rows, so none
/// of the rows the sort needs is lost.
///
/// `around` says what else the plan around the source relies on: whether it
/// is a JOIN's input, which an index walk never replaces (G6), merged on its
/// key order, or limited, which a read compared with a pinned key's rows
/// isn't (G0).
pub(crate) fn select_access_with(
    policy: &(impl AccessPolicy + ?Sized),
    source: &PartitionSourceDescriptor,
    predicate: Option<&Arc<dyn PhysicalExpr>>,
    demand: Option<&Demand>,
    projection: &Schema,
    around: Surroundings,
) -> anyhow::Result<Access> {
    let filters = predicate.map(std::slice::from_ref).unwrap_or_default();
    if let Some(select) = source.primary_access
        && let Some(keys) = select(filters)?
    {
        return Ok(Access::Primary(keys));
    }
    let nodes = source.manager.metadata().nodes_config_ref();
    // The operator's switch, before any policy: a view that waits for index
    // reads is never read where this coordinator doesn't read indexes.
    let index_reads = Configuration::pinned().index_reads_enabled();
    // G0's facts, behind its switch: how many partition keys the conditions
    // pin, if a finite set, whose rows the source's scan reads alone; and
    // whether a read may compare an index with one key's rows.
    let pins = if Configuration::pinned()
        .admin
        .query_engine
        .disable_key_pinned_scans
    {
        None
    } else {
        source
            .pinned_keys
            .map(|pins| pins(filters))
            .transpose()?
            .flatten()
    };
    let pinned = pins.is_some();
    let compares_pin = pins == Some(1) && !around.merges && !around.limited;
    // Read once for the query's plan, which carries it to the workers.
    let max_share = Share::of(
        Configuration::pinned()
            .admin
            .query_engine
            .max_index_read_share,
    )
    .millionths();
    // The batch a read sorts its keys in, read once for the query's plan:
    // 1/64 of the planning node's query memory.
    let sorted_fetch = {
        let options = &Configuration::pinned().admin.query_engine;
        (!options.disable_sorted_index_fetches).then(|| {
            let keys = options.memory_size.get() / 64 / SORTED_FETCH_KEY_BYTES;
            u32::try_from(keys.max(1)).unwrap_or(u32::MAX)
        })
    };
    // Each list entry's candidate, and whether any of them delivers the order
    // the query asks its first rows in (G3).
    let mut described = source
        .indexes
        .iter()
        .map(|index| index.candidate(filters, projection))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let index_order = demand.is_some_and(|demand| {
        !demand.ordering.is_empty()
            && described
                .iter()
                .flatten()
                .filter_map(|candidate| candidate.order)
                .any(|order| order.direction_for(demand).is_some())
    });
    for candidate in described.iter_mut().flatten() {
        candidate.pinned = pinned;
        candidate.compares_pin = compares_pin;
        candidate.index_order = index_order;
    }
    let mut candidates: Vec<IndexCandidate> = Vec::new();
    let mut bound = None;
    for (index, candidate) in source.indexes.iter().zip(&described) {
        let Some(candidate) = candidate else {
            continue;
        };
        if candidate.gated && !index_reads {
            continue;
        }
        let (ordered, compared) = match policy.choose(candidate, demand) {
            None => continue,
            Some(IndexUse::Unordered) => (None, false),
            Some(IndexUse::Compared) => (None, true),
            // A read chosen for the demand delivers its order, or isn't read.
            Some(IndexUse::Demand) => {
                let Some((order, demand)) = candidate.order.zip(demand) else {
                    continue;
                };
                if order.direction_for(demand).is_none() {
                    continue;
                }
                (Some((order, demand)), false)
            }
        };
        if !workers_know(&nodes, &index.introduced())
            // Declarations sharing a read, such as the stage tables read by
            // queue or by stage, are one candidate.
            || candidates
                .iter()
                .any(|candidate| candidate.index == index.identity())
            || !index.admits(filters)?
        {
            continue;
        }
        let ordering =
            ordered.map_or_else(Vec::new, |(order, demand)| order.ordering(Some(demand)));
        let ordering = match candidates.first() {
            None => {
                let conditions = filters
                    .iter()
                    .flat_map(split_conjunction)
                    .cloned()
                    .collect::<Vec<_>>();
                bound = ordered
                    .filter(|(_, demand)| physical_exprs_bag_equal(&demand.residual, &conditions))
                    .map(|(_, demand)| demand.fetch);
                ordering
            }
            // The plan above relies on no order: read this one in none either.
            Some(first) if first.ordering.is_empty() => Vec::new(),
            Some(first) if first.ordering == ordering => ordering,
            // Rows in another order would break the plan above.
            Some(_) => continue,
        };
        // A read in no order that fetches rows checks how much of the index it
        // spans, and may fetch the rows in their own order instead, as the plan
        // takes every row it finds. One for a LIMIT alone wants the first rows
        // it finds, whatever it spans: the source may not see the LIMIT, which
        // a filter above it holds. A LIMIT in an order this read doesn't
        // deliver still takes every row, to sort. A read of the keys alone
        // fetches none.
        let fetches = ordering.is_empty() && !candidate.covered;
        let first_found = demand.is_some_and(|demand| demand.ordering.is_empty());
        let max_share = fetches.then_some(if first_found {
            Share::ALL.millionths()
        } else {
            max_share
        });
        let sorted_fetch = (fetches && !first_found).then_some(sorted_fetch).flatten();
        candidates.push(IndexCandidate {
            index: ReString::from_static(index.identity()),
            ordering,
            max_share,
            sorted_fetch,
            scan_dense_key: compared,
        });
    }
    // G6: where nothing was chosen, the first index that covers the query, in
    // no order, instead of scanning every row, if the policy says so.
    if candidates.is_empty() && !around.join_input {
        for (index, candidate) in source.indexes.iter().zip(&described) {
            let Some(candidate) = candidate else {
                continue;
            };
            if !candidate.covered
                || (candidate.gated && !index_reads)
                || !policy.instead_of_scan(candidate, demand)
                || !workers_know(&nodes, &index.introduced())
                || !index.admits(filters)?
            {
                continue;
            }
            candidates.push(IndexCandidate {
                index: ReString::from_static(index.identity()),
                ordering: Vec::new(),
                max_share: None,
                sorted_fetch: None,
                scan_dense_key: false,
            });
            break;
        }
    }
    Ok(if candidates.is_empty() {
        Access::Scan
    } else {
        Access::Index { candidates, bound }
    })
}

/// Whether every node that may read partition data for a query knows an index
/// that `introduced` added: every worker-role node, disabled ones included
/// ([`NodesConfiguration::all_workers_including_disabled_run_at_least`]), last
/// started with that release or a newer one.
///
/// - A worker without a recorded version, or with one that doesn't parse,
///   counts as older. Other roles don't count.
/// - A pre-release of the introducing release counts as that release, so that
///   development and release-candidate clusters use their indexes. A
///   development build from before an index existed therefore passes this
///   check, and fails the query when it gets the index work.
///
/// The nodes configuration is the planner's current one: a change applies to
/// later plans, not to a plan already made.
pub(crate) fn workers_know(
    nodes: &NodesConfiguration,
    introduced: &SemanticRestateVersion,
) -> bool {
    nodes.all_workers_including_disabled_run_at_least(introduced)
}

/// A complete finite set of candidate primary keys, including the empty set.
pub(crate) trait PrimarySelection: Debug + Send + Sync {
    /// Encodes the nonempty subset owned by this partition. Called during
    /// planning, and on the worker, once per partition read, for the keys of a
    /// complete dynamic filter: it must stay cheap and must not depend on
    /// planning-time state.
    fn within(&self, ownership: KeyRange) -> Option<PrimaryKeys>;
}

/// Complete-key lookups for a binding that supports them: the IDs a query can
/// match, when they form a finite set across all of its alternatives and every
/// one of them names a stored key. Otherwise the source is scanned: when
/// `into_values` is `None`, as for a surviving range, or when some ID can't name a
/// key, such as an invalid scope. Dynamic filters change during execution, so
/// only static conjuncts count.
pub(crate) fn select_lookup<B: LookupBinding>(
    filters: &[Arc<dyn PhysicalExpr>],
) -> anyhow::Result<Option<Box<dyn PrimarySelection>>> {
    let filters = static_conjuncts(filters);
    let Some(ids) =
        <B::Schema as SelectionSchema>::analyze(&filters, NonZeroUsize::new(16).unwrap())?
            .iter()
            .map(B::lookup_ids)
            .fold(Domain::empty(), Domain::union)
            .into_values()
    else {
        return Ok(None);
    };
    Ok(LookupCandidates::<KeysOf<B>>::prepare(&ids)
        .map(|keys| Box::new(KeyLookup(keys)) as Box<dyn PrimarySelection>))
}

/// The stored keys of a lookup, prepared once; each partition is sent its own.
#[derive(derive_more::Debug)]
struct KeyLookup<T: LookupTable>(LookupCandidates<T>);

impl<T: LookupTable> PrimarySelection for KeyLookup<T> {
    fn within(&self, ownership: KeyRange) -> Option<PrimaryKeys> {
        self.0
            .within(ownership)
            .map(|(count, encoded)| PrimaryKeys {
                count: count as u64,
                encoded,
            })
    }
}

/// Source-specific encoded keys. Workers validate the payload and cardinality
/// against the addressed source before installing a read.
#[derive(Debug, Clone, PartialEq, Eq, bilrost::Message)]
pub struct PrimaryKeys {
    #[bilrost(1)]
    pub(crate) count: u64,
    #[bilrost(tag(2), encoding(plainbytes))]
    pub(crate) encoded: Vec<u8>,
}

impl PrimaryKeys {
    pub(crate) fn len(&self) -> usize {
        self.count as usize
    }

    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.count > 0 && usize::try_from(self.count).is_ok() && !self.encoded.is_empty(),
            "invalid primary key set"
        );
        Ok(())
    }
}

/// Scans prepare navigation from the predicate. Lookups carry the selected
/// source's complete keys; native operators retain SQL residual evaluation.
/// Index reads name a declared index and the order planned for it; the scanner
/// derives its restriction from the predicate and never chooses another access
/// path.
#[derive(Debug, Clone)]
pub enum PrimaryRead {
    Scan,
    MultiGet(Arc<PrimaryKeys>),
    Index(IndexRead),
}

/// A read of a declared index, in the order the coordinator planned for it. With
/// several candidates, each is prepared on its own ([`crate::table_providers::IndexCandidates`]).
#[derive(Debug, Clone)]
pub struct IndexRead {
    name: ReString,
    ordering: Arc<[SortedColumn]>,
    max_share: Option<Share>,
    sorted_fetch: Option<NonZeroUsize>,
    scan_dense_key: bool,
}

impl IndexRead {
    pub(crate) fn new(name: ReString, ordering: Arc<[SortedColumn]>) -> Self {
        Self {
            name,
            ordering,
            max_share: None,
            sorted_fetch: None,
            scan_dense_key: false,
        }
    }

    /// Compares the read with the rows of the one partition key the query
    /// pins, as the planning node decided ([`Self::scans_dense_key`]).
    pub(crate) fn with_scan_dense_key(mut self, compare: bool) -> Self {
        self.scan_dense_key = compare;
        self
    }

    /// Whether a read in no order that fetches its rows reads the rows of the
    /// one partition key the query pins instead, where they are denser than
    /// the index keys it would walk (rule G0). Only where the planning node
    /// found that the query pins one key, that nothing above takes its first
    /// rows or merges on its key order, and that key-pinned scans are on.
    pub fn scans_dense_key(&self) -> bool {
        self.scan_dense_key && self.is_unordered()
    }

    /// The planning node's `max-index-read-share`, in millionths
    /// ([`Self::max_share`]).
    pub(crate) fn with_max_share(mut self, millionths: Option<u32>) -> Self {
        self.max_share = millionths.map(Share::from_millionths);
        self
    }

    /// The largest share of the index a read that fetches the row of every key
    /// it spans reads through the index, scanning instead where it spans more:
    /// the planning node's `max-index-read-share`, or its default for a plan
    /// that doesn't carry one.
    pub fn max_share(&self) -> Share {
        self.max_share
            .unwrap_or_else(|| Share::of(QueryEngineOptions::default().max_index_read_share))
    }

    /// Fetches the rows of a read in no order sorted by their keys, `keys` at a
    /// time ([`Self::sorted_fetch`]).
    pub(crate) fn with_sorted_fetch(mut self, keys: Option<u32>) -> Self {
        self.sorted_fetch = keys
            .and_then(|keys| usize::try_from(keys).ok())
            .and_then(NonZeroUsize::new);
        self
    }

    /// How many keys a read in no order collects and sorts by their rows' keys
    /// before it fetches the rows, as the planning node decided from its query
    /// memory; `None` to fetch in the index's order.
    pub fn sorted_fetch(&self) -> Option<NonZeroUsize> {
        self.sorted_fetch.filter(|_| self.is_unordered())
    }

    /// The index's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether the read delivers no order, so it reads every row it selects
    /// unless a LIMIT stops it.
    pub fn is_unordered(&self) -> bool {
        self.ordering.is_empty()
    }

    /// Which way to read `B`, the declared index this read names: forward for
    /// its declared order, backward for the exact reverse. Any other order is
    /// an error.
    pub fn direction<B: CompleteIndex>(&self) -> anyhow::Result<ReadDirection> {
        shipped_direction(
            <B::Index as LogicalSchema>::NAME,
            order::<B>(),
            &self.ordering,
        )
    }
}

#[cfg(test)]
mod descriptions;
#[cfg(test)]
mod pinned_choices;
#[cfg(test)]
mod policy_guards;

#[cfg(test)]
mod tests {
    use restate_partition_store::vqueue_table::VQueueMetaTable;
    use restate_types::vqueues::VQueueId;

    use super::*;

    /// A source's declared indexes, as registered for planning, are named after
    /// their storage definition and carry the version that introduced reading
    /// them. The name is what `EXPLAIN` shows and index work carries, so the
    /// schema's literal name can't drift from the definition it reads. The
    /// scheduler's stage tables aren't a registered definition: `vqueue_stages`.
    #[restate_core::test]
    async fn registered_index_declarations_are_their_storage_definitions() {
        use restate_partition_store::index::RegisteredIndex;
        use restate_partition_store::vqueue_table::{
            EntryByCreated, EntryByStatusCreated, EntryByStatusTransitioned,
        };

        use crate::source_registry::SourceRegistry;
        use crate::tables::invocation_status::SysInvocationStatusTable;
        use crate::tables::vqueue_entry_status::schema::SysVqueueEntryStatusTable;

        fn stored<I: RegisteredIndex>() -> (&'static str, SemanticRestateVersion) {
            (I::DEFINITION, I::INTRODUCED)
        }
        let stages = || ("vqueue_stages", SemanticRestateVersion::new(1, 8, 2));
        let sources =
            SourceRegistry::local_only(restate_core::MetadataBuilder::default().to_metadata());
        let declared = |indexes: &[DeclaredIndex]| {
            indexes
                .iter()
                .map(|index| (index.identity(), index.introduced()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            declared(
                &sources
                    .create_declared_source::<SysInvocationStatusTable>()
                    .indexes
            ),
            [
                stored::<EntryByStatusCreated>(),
                stored::<EntryByStatusTransitioned>(),
                stored::<EntryByCreated>(),
            ]
        );
        assert_eq!(
            declared(
                &sources
                    .create_declared_source::<SysVqueueEntryStatusTable>()
                    .indexes
            ),
            [
                stages(),
                stored::<EntryByStatusCreated>(),
                stored::<EntryByStatusTransitioned>(),
                stages(),
                stored::<EntryByCreated>(),
            ]
        );
    }

    /// An otherwise useful index is selected only while every worker-role node
    /// runs at least the release that introduced it; otherwise the planner
    /// scans, and complete primary keys still come first. Each plan reads the
    /// nodes configuration current at the time, through the registered source.
    /// Every plan asks for the index's order with a bound, which alone makes
    /// the index useful.
    #[restate_core::test]
    async fn indexes_are_selected_only_where_every_worker_knows_them() {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::common::{DFSchema, ScalarValue};
        use datafusion::physical_expr::PhysicalSortExpr;
        use datafusion::physical_expr::expressions::col as predicate_col;
        use datafusion::prelude::{SessionContext, col, lit};
        use restate_core::test_env::TestCoreEnv;
        use restate_storage_query_api::tables::invocation_status::InvocationStatus;
        use restate_types::config::Configuration;
        use restate_types::nodes_config::{NodeConfig, Role, WorkerState};
        use restate_types::{GenerationalNodeId, RestateVersion};

        use crate::source_registry::SourceRegistry;
        use crate::tables::invocation_status::SysInvocationStatusTable;

        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        let mut config = Configuration::default();
        config.common.experimental.set_indexes(true);
        Configuration::set(config);
        let sources = SourceRegistry::local_only(env.metadata.clone());
        let source = sources.create_declared_source::<SysInvocationStatusTable>();
        let schema = DFSchema::try_from(InvocationStatus::arrow_schema().as_ref().clone()).unwrap();
        let predicate = |expr| {
            SessionContext::new()
                .create_physical_expr(expr, &schema)
                .unwrap()
        };
        let service = predicate(
            col("target_service_name").eq(lit(ScalarValue::LargeUtf8(Some("Promises".into())))),
        );
        let id = predicate(col("id").eq(lit(ScalarValue::Utf8(Some(
            restate_types::identifiers::InvocationId::mock_random().to_string(),
        )))));
        // `ORDER BY created_at DESC LIMIT 51` above the source's own predicate.
        let newest = |predicate: &Arc<dyn PhysicalExpr>| Demand {
            ordering: vec![PhysicalSortExpr {
                expr: predicate_col("created_at", &InvocationStatus::arrow_schema()).unwrap(),
                options: SortOptions {
                    descending: true,
                    nulls_first: false,
                },
            }],
            fetch: 51,
            residual: vec![Arc::clone(predicate)],
        };

        // (role, version, disabled) of each node.
        type Nodes<'a> = &'a [(Role, Option<&'a str>, bool)];
        let mut version = env.metadata.nodes_config_version();
        let mut plan_with = async |nodes: Nodes<'_>, predicate: &Arc<dyn PhysicalExpr>| {
            let current = env.metadata.nodes_config_snapshot();
            let mut config = NodesConfiguration::new(
                version,
                current.cluster_name().to_owned(),
                current.cluster_fingerprint().unwrap(),
            );
            for (id, (role, binary, disabled)) in (1u32..).zip(nodes) {
                let mut node = NodeConfig::builder()
                    .name(format!("node-{id}"))
                    .current_generation(GenerationalNodeId::new(id, 1))
                    .address("unix:/run/f.sock".parse().unwrap())
                    .roles((*role).into())
                    .binary_version(RestateVersion::current())
                    .build();
                node.binary_version = binary.map(|binary| RestateVersion::new(binary.into()));
                if *disabled {
                    node.worker_config.worker_state = WorkerState::Disabled;
                }
                config.upsert_node(node);
            }
            version = version.next();
            config.set_version(version);
            env.metadata_writer.update(Arc::new(config)).await.unwrap();
            assert_eq!(env.metadata.nodes_config_ref().version(), version);
            match select_access(
                &source,
                Some(predicate),
                Some(&newest(predicate)),
                &Schema::empty(),
            )
            .unwrap()
            {
                Access::Index { candidates, bound } => {
                    format!("index {} {bound:?}", candidates[0].index)
                }
                Access::Primary(_) => "primary".to_owned(),
                Access::Scan => "scan".to_owned(),
            }
        };
        let index = "index entry_by_created/1 Some(51)";
        use Role::{Admin, MetadataServer, Worker};
        for (nodes, expected) in [
            (&[(Worker, Some("1.8.2"), false)][..], index),
            (
                &[
                    (Worker, Some("1.9.0"), false),
                    (Worker, Some("1.8.2-dev"), false),
                ],
                index,
            ),
            (
                &[
                    (Worker, Some("1.8.2"), false),
                    (Worker, Some("1.8.1"), false),
                ],
                "scan",
            ),
            (
                &[(Worker, Some("1.8.2"), false), (Worker, None, false)],
                "scan",
            ),
            (
                &[
                    (Worker, Some("1.8.2"), false),
                    (Worker, Some("not a version"), false),
                ],
                "scan",
            ),
            // Other roles don't veto.
            (
                &[
                    (Worker, Some("1.8.2"), false),
                    (MetadataServer, Some("1.7.0"), false),
                    (Admin, None, false),
                ],
                index,
            ),
            // A disabled worker may still serve its partitions: it counts.
            (
                &[
                    (Worker, Some("1.8.2"), false),
                    (Worker, Some("1.8.1"), true),
                ],
                "scan",
            ),
            // The next plan sees the upgrade.
            (
                &[
                    (Worker, Some("1.8.2"), false),
                    (Worker, Some("1.8.2"), true),
                ],
                index,
            ),
        ] {
            assert_eq!(plan_with(nodes, &service).await, expected, "{nodes:?}");
        }
        // The index pays off only for its own order, or its exact reverse,
        // whatever the conditions; the fallback bound needs every condition
        // above the source in its predicate.
        let condition = |column: &str, value: &str| {
            predicate(col(column).eq(lit(ScalarValue::Utf8(Some(value.into())))))
        };
        let oldest = Demand {
            ordering: vec![PhysicalSortExpr {
                options: SortOptions {
                    descending: false,
                    nulls_first: false,
                },
                ..newest(&service).ordering[0].clone()
            }],
            ..newest(&service)
        };
        let mut scheduled = newest(&service);
        scheduled.residual.push(condition("status", "scheduled"));
        let mut typed = newest(&service);
        typed
            .residual
            .push(condition("target_service_ty", "workflow"));
        let chosen = |demand: Option<&Demand>| match select_access(
            &source,
            Some(&service),
            demand,
            &Schema::empty(),
        )
        .unwrap()
        {
            Access::Index { bound, .. } => format!("index {bound:?}"),
            _ => "scan".to_owned(),
        };
        // Without a demand, its keys alone, as they hold every column read,
        // instead of a scan (G6).
        assert_eq!(chosen(None), "index None");
        assert_eq!(chosen(Some(&oldest)), "index Some(51)");
        assert_eq!(chosen(Some(&scheduled)), "index None");
        assert_eq!(chosen(Some(&typed)), "index None");
        assert_eq!(chosen(Some(&newest(&service))), "index Some(51)");
        // `admin.query-engine.disable-index-reads` turns the planner's index reads
        // off while indexing stays on; turning it off again plans the index at once.
        let mut config = Configuration::pinned().as_ref().clone();
        config.admin.query_engine.disable_index_reads = true;
        Configuration::set(config.clone());
        assert_eq!(chosen(Some(&newest(&service))), "scan");
        assert_eq!(chosen(Some(&scheduled)), "scan");
        config.admin.query_engine.disable_index_reads = false;
        Configuration::set(config);
        assert_eq!(chosen(Some(&newest(&service))), "index Some(51)");
        // `created_at` is never NULL: `DESC`, which puts NULLs first, reads the
        // index too, and the read delivers that placement, so no sort is added.
        let nulls_first = Demand {
            ordering: vec![PhysicalSortExpr {
                options: SortOptions {
                    descending: true,
                    nulls_first: true,
                },
                ..newest(&service).ordering[0].clone()
            }],
            ..newest(&service)
        };
        let Access::Index { candidates, bound } = select_access(
            &source,
            Some(&service),
            Some(&nulls_first),
            &Schema::empty(),
        )
        .unwrap() else {
            panic!("the index reads either placement");
        };
        let ordering = &candidates[0].ordering;
        assert_eq!((ordering[0].nulls_first, bound), (true, Some(51)));
        // The exact reverse reads it backwards, oldest first, with the same
        // bound: the order shipped to workers says so.
        let Access::Index { candidates, bound } =
            select_access(&source, Some(&service), Some(&oldest), &Schema::empty()).unwrap()
        else {
            panic!("the index reads backwards");
        };
        let ordering = &candidates[0].ordering;
        assert_eq!(
            (ordering[0].descending, ordering[0].nulls_first, bound),
            (false, false, Some(51))
        );
        // A column that can be NULL keeps its placement: the other one needs a
        // sort. NULL, the least value, comes last in a descending order.
        let nullable = Delivered {
            column: "created_at",
            descending: true,
            never_null: false,
            alias: None,
        };
        let spelled = |descending, nulls_first| Demand {
            ordering: vec![PhysicalSortExpr {
                options: SortOptions {
                    descending,
                    nulls_first,
                },
                ..newest(&service).ordering[0].clone()
            }],
            ..newest(&service)
        };
        use ReadDirection::{Backward, Forward};
        // DESC NULLS LAST, DESC NULLS FIRST, ASC NULLS FIRST, ASC NULLS LAST.
        let spellings = [(true, false), (true, true), (false, true), (false, false)];
        assert_eq!(
            spellings
                .map(|(descending, nulls)| nullable.direction_for(&spelled(descending, nulls))),
            [Some(Forward), None, Some(Backward), None]
        );
        assert!(!nullable.ordering(Some(&nulls_first))[0].nulls_first);
        assert!(nullable.ordering(Some(&spelled(false, true)))[0].nulls_first);
        // A worker reads in the direction of the order shipped to it, and
        // refuses any other order.
        let shipped = |descending, nulls_first| {
            let ordering = [SortedColumn {
                name: "created_at".to_owned(),
                descending,
                nulls_first,
            }];
            shipped_direction("i", Some(nullable), &ordering).ok()
        };
        assert_eq!(
            spellings.map(|(descending, nulls)| shipped(descending, nulls)),
            [Some(Forward), None, Some(Backward), None]
        );
        // Complete primary keys come first, whatever the versions.
        let older = [(Worker, Some("1.8.1"), false)];
        assert_eq!(plan_with(&older, &id).await, "primary");
        assert_eq!(plan_with(&older, &service).await, "scan");
        assert!(matches!(
            select_access(&source, Some(&id), None, &Schema::empty()).unwrap(),
            Access::Primary(_)
        ));
    }

    /// A LIMIT without an ORDER BY reads the creation index only where the
    /// query names its services: the read then ships no order and no bound, so
    /// a partition that can't read the index scans without sorting. A condition
    /// the index doesn't narrow scans, as the scan stops at the LIMIT too. A
    /// page in the index's order ships the order and its bound.
    #[restate_core::test]
    async fn unordered_limits_read_an_index_only_where_it_narrows() {
        use datafusion::common::{DFSchema, ScalarValue};
        use datafusion::physical_expr::PhysicalSortExpr;
        use datafusion::physical_expr::expressions::col as predicate_col;
        use datafusion::prelude::{Expr, SessionContext, col, lit};
        use restate_core::test_env::TestCoreEnv;
        use restate_storage_query_api::tables::invocation_status::InvocationStatus;
        use restate_types::config::Configuration;

        use crate::source_registry::SourceRegistry;
        use crate::tables::invocation_status::SysInvocationStatusTable;

        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        let mut config = Configuration::default();
        config.common.experimental.set_indexes(true);
        Configuration::set(config);
        let sources = SourceRegistry::local_only(env.metadata);
        let source = sources.create_declared_source::<SysInvocationStatusTable>();
        let arrow = InvocationStatus::arrow_schema();
        let schema = DFSchema::try_from(arrow.as_ref().clone()).unwrap();
        let predicate = |condition: Expr| {
            SessionContext::new()
                .create_physical_expr(condition, &schema)
                .unwrap()
        };
        let projection = Schema::new(
            ["id", "created_at"]
                .map(|name| arrow.field_with_name(name).unwrap().clone())
                .to_vec(),
        );
        // `LIMIT 25` right above the source, in no order or newest first.
        let demand = |predicate: &Arc<dyn PhysicalExpr>, ordered: bool| Demand {
            ordering: ordered
                .then(|| PhysicalSortExpr {
                    expr: predicate_col("created_at", &arrow).unwrap(),
                    options: SortOptions {
                        descending: true,
                        nulls_first: false,
                    },
                })
                .into_iter()
                .collect(),
            fetch: 25,
            residual: split_conjunction(predicate).into_iter().cloned().collect(),
        };
        let chosen = |predicate: Arc<dyn PhysicalExpr>, ordered: bool| {
            let demand = demand(&predicate, ordered);
            match select_access(&source, Some(&predicate), Some(&demand), &projection).unwrap() {
                Access::Index { candidates, bound } => (
                    candidates[0].index.to_string(),
                    candidates[0].ordering.len(),
                    bound,
                ),
                other => (format!("{other:?}"), 0, None),
            }
        };
        let utils = || {
            predicate(
                col("target_service_name").eq(lit(ScalarValue::LargeUtf8(Some("Utils".into())))),
            )
        };
        let creation = "entry_by_created/1".to_owned();
        assert_eq!(chosen(utils(), false), (creation.clone(), 0, None));
        assert_eq!(chosen(utils(), true), (creation, 1, Some(25)));
        assert_eq!(
            chosen(predicate(col("idempotency_key").is_not_null()), false),
            ("Scan".to_owned(), 0, None)
        );
    }

    /// Each partition is sent its own keys and nothing else, a partition without
    /// keys is sent nothing, and duplicate IDs give one key.
    #[test]
    fn lookups_send_each_partition_its_own_keys() {
        use restate_partition_store::lookup::LookupKeys;

        let ids: Vec<_> = [5, 50, 500].map(|key| VQueueId::custom(key, "q")).into();
        let lookup = KeyLookup(LookupCandidates::<VQueueMetaTable>::prepare(&ids).unwrap());
        let sent = |range| {
            lookup.within(range).map(|keys| {
                let decoded =
                    LookupKeys::<VQueueMetaTable>::decode(keys.len(), &keys.encoded).unwrap();
                (keys.len(), decoded.outside(range))
            })
        };
        assert_eq!(sent(KeyRange::new(0, 99)), Some((2, false)));
        assert_eq!(sent(KeyRange::new(100, 1000)), Some((1, false)));
        assert_eq!(sent(KeyRange::new(1001, 2000)), None);
        // Duplicate IDs give one key.
        let twice: Vec<_> = ids.iter().chain(&ids).cloned().collect();
        let deduplicated = LookupCandidates::<VQueueMetaTable>::prepare(&twice).unwrap();
        assert_eq!(deduplicated.within(KeyRange::FULL).unwrap().0, 3);
    }

    /// A covered read of a status index without a demand ships no order and
    /// no bound, so a partition that can't read the index scans without
    /// sorting, and a worker reads a work without an order forward. With an
    /// ordered demand it ships the index's order; a column the keys don't hold
    /// leaves it to the ordered path only.
    #[restate_core::test]
    async fn covered_reads_ship_no_order_without_a_demand() {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::common::{DFSchema, ScalarValue};
        use datafusion::physical_expr::PhysicalSortExpr;
        use datafusion::physical_expr::expressions::col as predicate_col;
        use datafusion::prelude::{SessionContext, col, lit};
        use restate_core::test_env::TestCoreEnv;
        use restate_storage_query_api::tables::vqueue_entry_status::VqueueEntryStatus;
        use restate_types::config::Configuration;

        use crate::source_registry::SourceRegistry;
        use crate::tables::vqueue_entry_status::schema::StatusTransitionedIndex;
        use crate::tables::vqueue_entry_status::schema::SysVqueueEntryStatusTable;

        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        let mut config = Configuration::default();
        config.common.experimental.set_indexes(true);
        Configuration::set(config);
        let sources = SourceRegistry::local_only(env.metadata);
        let source = sources.create_declared_source::<SysVqueueEntryStatusTable>();
        let arrow = VqueueEntryStatus::arrow_schema();
        let schema = DFSchema::try_from(arrow.as_ref().clone()).unwrap();
        let DataType::Timestamp(_, zone) = arrow
            .field_with_name("transitioned_at")
            .unwrap()
            .data_type()
            .clone()
        else {
            panic!("a timestamp column");
        };
        // Entries of a stage that transitioned since a time, or until it.
        let window = |stage: &str, since: bool| {
            let time = col("transitioned_at");
            let at = lit(ScalarValue::TimestampMillisecond(
                Some(1_744_010_000_000),
                zone.clone(),
            ));
            SessionContext::new()
                .create_physical_expr(
                    col("stage")
                        .eq(lit(ScalarValue::Utf8(Some(stage.into()))))
                        .and(if since {
                            time.gt_eq(at)
                        } else {
                            time.lt_eq(at)
                        }),
                    &schema,
                )
                .unwrap()
        };
        let since = |stage: &str| window(stage, true);
        let projection = |names: &[&str]| {
            Schema::new(
                names
                    .iter()
                    .map(|name| arrow.field_with_name(name).unwrap().clone())
                    .collect::<Vec<Field>>(),
            )
        };
        // `ORDER BY transitioned_at DESC LIMIT 9` right above the source.
        let newest = |predicate: &Arc<dyn PhysicalExpr>| Demand {
            ordering: vec![PhysicalSortExpr {
                expr: predicate_col("transitioned_at", &arrow).unwrap(),
                options: SortOptions {
                    descending: true,
                    nulls_first: false,
                },
            }],
            fetch: 9,
            residual: split_conjunction(predicate).into_iter().cloned().collect(),
        };
        let chosen = |predicate: Arc<dyn PhysicalExpr>, ordered: bool, names: &[&str]| {
            let demand = ordered.then(|| newest(&predicate));
            match select_access(
                &source,
                Some(&predicate),
                demand.as_ref(),
                &projection(names),
            )
            .unwrap()
            {
                Access::Index { candidates, bound } => (
                    candidates[0].index.to_string(),
                    candidates[0].ordering.len(),
                    bound,
                ),
                other => (format!("{other:?}"), 0, None),
            }
        };
        let transitioned = "entry_by_status_transitioned/1".to_owned();
        let covered = ["stage", "status", "transitioned_at"];
        let queues = ["vqueue_id", "stage", "status", "transitioned_at"];
        // A count of finished entries since a time: no demand, no order, no
        // bound. Until a time, most of the history: not the status index.
        assert_eq!(
            chosen(since("finished"), false, &covered),
            (transitioned.clone(), 0, None)
        );
        assert_ne!(
            chosen(window("finished", false), false, &covered).0,
            transitioned
        );
        assert_ne!(chosen(since("finished"), false, &queues).0, transitioned);
        // Running entries newest first, covered or not: the index's order.
        for names in [&covered[..], &queues] {
            assert_eq!(
                chosen(since("running"), true, names),
                (transitioned.clone(), 1, Some(9))
            );
        }
        // Every index that can answer is a candidate, in declaration order, if
        // it returns rows in the first one's order: the count may read the
        // stage tables too, the ordered page only the index in its order.
        let candidates = |predicate: Arc<dyn PhysicalExpr>, ordered: bool| {
            let demand = ordered.then(|| newest(&predicate));
            match select_access(
                &source,
                Some(&predicate),
                demand.as_ref(),
                &projection(&covered),
            )
            .unwrap()
            {
                Access::Index { candidates, .. } => candidates
                    .into_iter()
                    .map(|candidate| (candidate.index.to_string(), candidate.ordering.len()))
                    .collect::<Vec<_>>(),
                other => panic!("{other:?}"),
            }
        };
        let eligible = |predicate: Arc<dyn PhysicalExpr>| {
            let demand = newest(&predicate);
            source
                .indexes
                .iter()
                .filter_map(|index| {
                    let candidate = index
                        .candidate(std::slice::from_ref(&predicate), &projection(&covered))
                        .unwrap()?;
                    RuleBased
                        .choose(&candidate, Some(&demand))
                        .map(|chosen| (index.identity(), chosen))
                })
                .collect::<Vec<_>>()
        };
        let stages = "vqueue_stages".to_owned();
        assert_eq!(
            candidates(since("finished"), false),
            [(transitioned.clone(), 0), (stages.clone(), 0)]
        );
        // The stage tables could answer the page too, in no order: not listed.
        assert_eq!(
            eligible(since("running")),
            [
                (transitioned.as_str(), IndexUse::Demand),
                (stages.as_str(), IndexUse::Unordered)
            ]
        );
        assert_eq!(candidates(since("running"), true), [(transitioned, 1)]);
        // The worker's side of a work without an order.
        let unordered = IndexRead::new(ReString::from_static("i"), Vec::new().into());
        assert_eq!(
            unordered.direction::<StatusTransitionedIndex>().unwrap(),
            ReadDirection::Forward
        );
    }
}
