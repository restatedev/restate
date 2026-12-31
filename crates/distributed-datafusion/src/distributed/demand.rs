// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! What a query asks of a source's rows: the first `fetch` of them in an order,
//! after the conditions it applies on the way. Found before access selection,
//! while the planner's bounded sort still sits above the source:
//!
//! ```text
//! SortExec: TopK(fetch=51), expr=[created_at DESC NULLS LAST]   ← order, fetch
//!   FilterExec: target_service_name = Promises AND …            ← residual
//!     TableScanExec: sys_invocation_status
//! ```
//!
//! Only filters and projections may separate the sort from the source: neither
//! reorders rows or adds any. Everything is carried into the source's own
//! columns. A projection passes an order only through plain columns of its
//! input; a condition on a column it computes reads that column's definition,
//! as for a subexpression that DataFusion computes once for a filter above. The
//! projection's other columns may be anything. Anything else in between, or a
//! sort without a fetch, demands nothing.
//!
//! A LIMIT without an ORDER BY demands any `fetch` rows that meet the
//! conditions, in no order: an **unordered** demand, with an empty ordering.
//! Repartitioning and coalescing may also separate it from the source, as
//! they keep every row. A sort's ordered demand on a source takes precedence:
//!
//! ```text
//! CoalescePartitionsExec: fetch=250                              ← fetch
//!   FilterExec: status = suspended AND …, fetch=250              ← residual
//!     RepartitionExec: partitioning=RoundRobinBatch(2)
//!       TableScanExec: sys_invocation_status
//! ```
//!
//! A demand belongs to one consumer of the source. A plan may reach the same
//! source node more than once, such as from both inputs of a union; then
//! nothing is demanded of it, as another consumer may need other rows:
//!
//! ```text
//! UnionExec
//!   SortExec: TopK(fetch=51)        ← needs 51 rows
//!     FilterExec: P
//!       S                           ┐ one node: no demand
//!   FilterExec: P                   │ ← needs every row
//!     S                             ┘
//! ```

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr, split_conjunction};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{
    AsOfJoinExec, CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PiecewiseMergeJoinExec,
    SortMergeJoinExec, SymmetricHashJoinExec,
};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;

use super::source::TableScanExec;

/// The first `fetch` rows of a source in `ordering`, among those that meet
/// every condition in `residual`. All in the source's columns.
#[derive(Debug, Clone)]
pub(crate) struct Demand {
    pub(crate) ordering: Vec<PhysicalSortExpr>,
    /// The sort's fetch: its OFFSET is already included.
    pub(crate) fetch: usize,
    /// Every condition evaluated between the source and the sort.
    pub(crate) residual: Vec<Arc<dyn PhysicalExpr>>,
}

/// The demand on each table scan that a plan reaches once.
pub(crate) struct Demands(
    /// By the scan's address. Each scan is kept, so that no other plan node
    /// takes over its address while the plan is rewritten.
    HashMap<*const (), (Arc<dyn ExecutionPlan>, Demand)>,
);

impl Demands {
    pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>) -> Self {
        let mut found = HashMap::new();
        let mut reached = HashMap::new();
        visit(plan, &mut found, &mut reached);
        found.retain(|scan, _| reached.get(scan) == Some(&1));
        Self(found)
    }

    /// The demand on `scan`, a table scan of the plan, if any.
    pub(crate) fn on(&self, scan: &dyn ExecutionPlan) -> Option<&Demand> {
        self.0.get(&address(scan)).map(|(_, demand)| demand)
    }
}

/// The table scans of a plan that feed a JOIN, at any depth below it. A JOIN
/// may merge on a scan's key order, or turn the other side's keys into lookups
/// on it, so access selection keeps such a scan rather than walk an index
/// instead (rule G6).
pub(crate) struct JoinInputs(HashSet<*const ()>);

impl JoinInputs {
    pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>) -> Self {
        fn visit(plan: &Arc<dyn ExecutionPlan>, under_join: bool, found: &mut HashSet<*const ()>) {
            let under_join = under_join || joins(plan.as_ref());
            if under_join && plan.downcast_ref::<TableScanExec>().is_some() {
                found.insert(address(plan.as_ref()));
            }
            for child in plan.children() {
                visit(child, under_join, found);
            }
        }
        let mut found = HashSet::new();
        visit(plan, false, &mut found);
        Self(found)
    }

    /// Whether `scan`, a table scan of the plan, feeds a JOIN.
    pub(crate) fn contains(&self, scan: &dyn ExecutionPlan) -> bool {
        self.0.contains(&address(scan))
    }
}

/// The table scans of a plan whose rows reach a row bound above them: a LIMIT,
/// an OFFSET, or a sort's or any other node's fetch. The bound passes through
/// every node but a JOIN or an aggregation, which reads all of its inputs for
/// any of its rows, so a page of their output bounds no scan beneath them:
///
/// ```text
/// SortExec: TopK(fetch=3), expr=[t DESC]          ← bound
///   ProjectionExec: created_at + 1s AS t, id, …
///     TableScanExec: sys_invocation_status        ← reaches it
/// ```
///
/// Whether or not the bound is a [`Demand`] on the scan, which it isn't for an
/// order on a computed column, an OFFSET alone or a union's input, the plan
/// keeps some of the scan's rows by their position, which depends on how the
/// scan reads them. A read compared with a pinned key's rows reads them in
/// another way (rule G0).
pub(crate) struct RowBounds(HashSet<*const ()>);

impl RowBounds {
    pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>) -> Self {
        fn visit(plan: &Arc<dyn ExecutionPlan>, bounded: bool, found: &mut HashSet<*const ()>) {
            let bounded = !(joins(plan.as_ref()) || plan.is::<AggregateExec>())
                && (bounded
                    || plan.fetch().is_some()
                    || plan
                        .downcast_ref::<GlobalLimitExec>()
                        .is_some_and(|limit| limit.skip() > 0));
            if bounded && plan.downcast_ref::<TableScanExec>().is_some() {
                found.insert(address(plan.as_ref()));
            }
            for child in plan.children() {
                visit(child, bounded, found);
            }
        }
        let mut found = HashSet::new();
        visit(plan, false, &mut found);
        Self(found)
    }

    /// Whether `scan`, a table scan of the plan, reaches a row bound.
    pub(crate) fn contains(&self, scan: &dyn ExecutionPlan) -> bool {
        self.0.contains(&address(scan))
    }
}

/// Whether `plan` is one of DataFusion's join executors. Its tests fail on
/// each new major version of DataFusion, to add the join executors it brings.
fn joins(plan: &dyn ExecutionPlan) -> bool {
    plan.is::<HashJoinExec>()
        || plan.is::<SortMergeJoinExec>()
        || plan.is::<NestedLoopJoinExec>()
        || plan.is::<CrossJoinExec>()
        || plan.is::<SymmetricHashJoinExec>()
        || plan.is::<AsOfJoinExec>()
        || plan.is::<PiecewiseMergeJoinExec>()
}

fn address(plan: &dyn ExecutionPlan) -> *const () {
    std::ptr::from_ref(plan) as *const ()
}

type Found = HashMap<*const (), (Arc<dyn ExecutionPlan>, Demand)>;

/// Finds the demands under `plan`, counting how often it reaches each scan.
fn visit(
    plan: &Arc<dyn ExecutionPlan>,
    found: &mut Found,
    reached: &mut HashMap<*const (), usize>,
) {
    if plan.downcast_ref::<TableScanExec>().is_some() {
        *reached.entry(address(plan.as_ref())).or_default() += 1;
    }
    if let Some(sort) = plan.downcast_ref::<SortExec>()
        && let Some(fetch) = sort.fetch()
    {
        let demand = Demand {
            ordering: sort.expr().iter().cloned().collect(),
            fetch,
            residual: Vec::new(),
        };
        if let Some((scan, demand)) = follow(sort.input(), demand) {
            found.insert(address(scan.as_ref()), (scan, demand));
        }
    } else if let Some((fetch, input)) = unordered_limit(plan) {
        let demand = Demand {
            ordering: Vec::new(),
            fetch,
            residual: Vec::new(),
        };
        // An ordered demand above, found first, takes precedence.
        if let Some((scan, demand)) = follow(input, demand) {
            found
                .entry(address(scan.as_ref()))
                .or_insert((scan, demand));
        }
    }
    for child in plan.children() {
        visit(child, found, reached);
    }
}

/// A LIMIT's rows, its OFFSET included, and its input, for a node that keeps
/// the first rows its input gives.
fn unordered_limit(plan: &Arc<dyn ExecutionPlan>) -> Option<(usize, &Arc<dyn ExecutionPlan>)> {
    if let Some(limit) = plan.downcast_ref::<GlobalLimitExec>() {
        // A sum past `usize` demands nothing: the scan reads as it would.
        return Some((limit.skip().checked_add(limit.fetch()?)?, limit.input()));
    }
    if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>() {
        return Some((coalesce.fetch()?, coalesce.input()));
    }
    None
}

/// Carries `demand`, in the columns of `plan`'s output, down to a table scan.
fn follow(
    plan: &Arc<dyn ExecutionPlan>,
    mut demand: Demand,
) -> Option<(Arc<dyn ExecutionPlan>, Demand)> {
    if plan.downcast_ref::<TableScanExec>().is_some() {
        return Some((Arc::clone(plan), demand));
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        // A condition on a computed column reads the column's definition, as
        // for a subexpression that DataFusion computes once for a filter above:
        //
        //   FilterExec: __common_expr_1 OR stage = paused
        //     ProjectionExec: stage = inbox AS __common_expr_1, ...
        //
        // An order on one stops the demand: a read's order is on its columns.
        let inputs: Vec<_> = projection.expr().iter().map(|expr| &expr.expr).collect();
        demand = remap(demand, |index| {
            inputs.get(index).map(|&expr| Arc::clone(expr))
        })?;
        return follow(projection.input(), demand);
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        if let Some(projection) = filter.projection() {
            let schema = filter.input().schema();
            demand = remap(demand, |index| {
                let input = *projection.get(index)?;
                Some(Arc::new(Column::new(schema.field(input).name(), input)) as _)
            })?;
        }
        demand
            .residual
            .extend(split_conjunction(filter.predicate()).into_iter().cloned());
        return follow(filter.input(), demand);
    }
    // Without an order, nodes that keep every row in its columns, or the
    // first of them per partition, change nothing the demand needs.
    if demand.ordering.is_empty() {
        if let Some(repartition) = plan.downcast_ref::<RepartitionExec>() {
            return follow(repartition.input(), demand);
        }
        if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>() {
            return follow(coalesce.input(), demand);
        }
        if let Some(limit) = plan.downcast_ref::<LocalLimitExec>() {
            return follow(limit.input(), demand);
        }
    }
    None
}

/// Rewrites every column of `demand` to the expression `input` gives for its
/// index: a column for its order, any expression for its conditions.
fn remap(demand: Demand, input: impl Fn(usize) -> Option<Arc<dyn PhysicalExpr>>) -> Option<Demand> {
    let rewrite = |expr: &Arc<dyn PhysicalExpr>, columns: bool| -> Option<Arc<dyn PhysicalExpr>> {
        let mut unmapped = false;
        let rewritten = Arc::clone(expr)
            .transform(|expr| -> Result<_> {
                let Some(column) = expr.downcast_ref::<Column>() else {
                    return Ok(Transformed::no(expr));
                };
                match input(column.index())
                    .filter(|mapped| !columns || mapped.downcast_ref::<Column>().is_some())
                {
                    Some(mapped) => Ok(Transformed::yes(mapped)),
                    None => {
                        unmapped = true;
                        Ok(Transformed::no(expr))
                    }
                }
            })
            .ok()?
            .data;
        (!unmapped).then_some(rewritten)
    };
    Some(Demand {
        ordering: demand
            .ordering
            .iter()
            .map(|sort| {
                Some(PhysicalSortExpr {
                    expr: rewrite(&sort.expr, true)?,
                    options: sort.options,
                })
            })
            .collect::<Option<_>>()?,
        fetch: demand.fetch,
        residual: demand
            .residual
            .iter()
            .map(|condition| rewrite(condition, false))
            .collect::<Option<_>>()?,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::joins;

    /// The DataFusion major version whose join executors [`joins`] lists.
    const JOINS_REVIEWED_FOR: &str = "56";

    /// Every join DataFusion plans is a JOIN to the access rule, so the tables
    /// it reads keep their scans (rule G6), whichever executor it picks: a hash
    /// join for an equality, a sort-merge join where hash joins aren't
    /// preferred, a piecewise merge join for one range condition where enabled,
    /// a nested loop join for others, or a cross join. A union is none.
    ///
    /// **If this test fails** after a DataFusion upgrade:
    /// 1. List the join executors the new version exports from
    ///    `datafusion::physical_plan::joins` (the `pub use` lines of its
    ///    `joins/mod.rs`), and add each one missing from [`joins`]. A join it
    ///    misses gets an index walked under it instead of the scan it may
    ///    merge on or look keys up in, which can be much slower.
    /// 2. Where a query below now plans another executor, add it to [`joins`]
    ///    too, and update the case.
    /// 3. Set [`JOINS_REVIEWED_FOR`] to the new major version.
    #[tokio::test]
    async fn join_executors_are_joins() {
        let major = datafusion::DATAFUSION_VERSION.split('.').next();
        assert_eq!(
            major,
            Some(JOINS_REVIEWED_FOR),
            "DataFusion was upgraded: review its join executors, see this test's docs"
        );

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .unwrap();
        let session = |configure: fn(&mut SessionConfig)| {
            let mut config = SessionConfig::new();
            configure(&mut config);
            let ctx = SessionContext::new_with_config(config);
            for name in ["l", "r"] {
                let table =
                    MemTable::try_new(Arc::clone(&schema), vec![vec![batch.clone()]]).unwrap();
                ctx.register_table(name, Arc::new(table)).unwrap();
            }
            ctx
        };
        let default = session(|_| {});
        let piecewise = session(|config| {
            config.options_mut().optimizer.enable_piecewise_merge_join = true;
        });
        let sort_merge = session(|config| {
            config.options_mut().optimizer.prefer_hash_join = false;
        });
        fn found(plan: &Arc<dyn ExecutionPlan>, names: &mut Vec<String>) {
            if joins(plan.as_ref()) {
                names.push(plan.name().to_owned());
            }
            for child in plan.children() {
                found(child, names);
            }
        }
        for (ctx, sql, expected) in [
            (
                &default,
                "SELECT * FROM l JOIN r ON l.a = r.a",
                &["HashJoinExec"][..],
            ),
            (
                &sort_merge,
                "SELECT * FROM l JOIN r ON l.a = r.a",
                &["SortMergeJoinExec"],
            ),
            (
                &piecewise,
                "SELECT * FROM l JOIN r ON l.a < r.a",
                &["PiecewiseMergeJoinExec"],
            ),
            (
                &default,
                "SELECT * FROM l JOIN r ON l.a < r.a",
                &["NestedLoopJoinExec"],
            ),
            (&default, "SELECT * FROM l CROSS JOIN r", &["CrossJoinExec"]),
            (&default, "SELECT a FROM l UNION ALL SELECT a FROM r", &[]),
        ] {
            let plan = ctx
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let mut names = Vec::new();
            found(&plan, &mut names);
            assert_eq!(names, expected, "{sql}");
        }
    }
}
