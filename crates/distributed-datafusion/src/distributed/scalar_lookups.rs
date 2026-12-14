// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reads by the value of an uncorrelated scalar subquery: a filter such as
//! `id = (SELECT id FROM sys_invocation_status ...)` reads only the chosen
//! invocation's journal, rather than every entry it then drops.
//!
//! A source can't take the condition itself: its value isn't known until the
//! subquery has run, and a source's conditions travel without the scope that
//! the subquery's value needs to decode. Planning puts a [`ScalarLookupExec`]
//! below the filter instead, one per `column = value` condition. It offers a
//! dynamic filter, which the sources below take as they take a hash join's
//! keys, and completes it with the value when it starts, after the subquery
//! has run:
//!
//! ```text
//! FilterExec: id = scalar_subquery(0)       the exact condition, kept
//!   ScalarLookupExec: id                    completes the filter: id = 'inv_1...'
//!     TableScanExec: sys_journal            reads by it: dynamic_filters=1
//! ```
//!
//! A value of NULL completes the filter as `false`: the condition matches
//! nothing, and the source reads nothing. With
//! `admin.query-engine.disable-dynamic-filters`, planning adds none.

use std::fmt;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue, Statistics, internal_err};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::logical_expr::physical_planning_context::{ScalarSubqueryResults, SubqueryIndex};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, DynamicFilterPhysicalExpr, lit};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::split_conjunction;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, FilterDescription, FilterPushdownPhase,
};
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream,
};

use super::source::dynamic_filters_enabled;

/// Puts a [`ScalarLookupExec`] below each filter for each of its `column =
/// value` conditions on an uncorrelated scalar subquery's value of the
/// column's type.
/// Runs before DataFusion's last filter pushdown, which takes its filters to
/// the sources.
#[derive(Debug)]
pub(crate) struct ScalarLookups;

impl PhysicalOptimizerRule for ScalarLookups {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !dynamic_filters_enabled(config) {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            let Some(filter) = node.downcast_ref::<FilterExec>() else {
                return Ok(Transformed::no(node));
            };
            let schema = filter.input().schema();
            let lookups = split_conjunction(filter.predicate())
                .into_iter()
                .filter_map(|condition| ScalarLookup::of(condition, &schema).transpose())
                .collect::<Result<Vec<_>>>()?;
            if lookups.is_empty() {
                return Ok(Transformed::no(node));
            }
            // One filter per operator, as each partition's copy of a template
            // gets its own ([`super::source`]).
            let input =
                lookups
                    .into_iter()
                    .fold(Arc::clone(filter.input()), |input, (lookup, results)| {
                        Arc::new(ScalarLookupExec {
                            input,
                            lookup,
                            results: Some(results),
                        }) as Arc<dyn ExecutionPlan>
                    });
            Ok(Transformed::yes(node.replace_children(
                vec![input],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?))
        })
        .map(|plan| plan.data)
    }

    fn name(&self) -> &str {
        "restate_scalar_lookups"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// One `column = value` condition and the dynamic filter it completes.
#[derive(Debug, Clone)]
pub(super) struct ScalarLookup {
    /// The input's column, which the dynamic filter names.
    pub column: Arc<dyn PhysicalExpr>,
    /// A [`DynamicFilterPhysicalExpr`] on the column alone.
    pub filter: Arc<dyn PhysicalExpr>,
    pub slot: SubqueryIndex,
}

impl ScalarLookup {
    /// The lookup of `condition`, if it is `column = value` or `value = column`
    /// with a scalar subquery's value of the column's type.
    fn of(
        condition: &Arc<dyn PhysicalExpr>,
        schema: &datafusion::arrow::datatypes::Schema,
    ) -> Result<Option<(Self, ScalarSubqueryResults)>> {
        let Some(binary) = condition.downcast_ref::<BinaryExpr>() else {
            return Ok(None);
        };
        if *binary.op() != Operator::Eq {
            return Ok(None);
        }
        let (column, value) = match (
            binary.left().downcast_ref::<Column>(),
            binary.right().downcast_ref::<ScalarSubqueryExpr>(),
        ) {
            (Some(_), Some(value)) => (binary.left(), value),
            _ => match (
                binary.right().downcast_ref::<Column>(),
                binary.left().downcast_ref::<ScalarSubqueryExpr>(),
            ) {
                (Some(_), Some(value)) => (binary.right(), value),
                _ => return Ok(None),
            },
        };
        let value_type = value.return_field(&datafusion::arrow::datatypes::Schema::empty())?;
        if column.data_type(schema)? != *value_type.data_type() {
            return Ok(None);
        }
        let filter = DynamicFilterPhysicalExpr::new(vec![Arc::clone(column)], lit(true));
        Ok(Some((
            Self {
                column: Arc::clone(column),
                filter: Arc::new(filter),
                slot: value.index(),
            },
            value.results().clone(),
        )))
    }

    /// The completed condition for `value`.
    fn condition(&self, value: ScalarValue) -> Arc<dyn PhysicalExpr> {
        if value.is_null() {
            return lit(false);
        }
        Arc::new(BinaryExpr::new(
            Arc::clone(&self.column),
            Operator::Eq,
            lit(value),
        ))
    }
}

/// Completes, when it starts, the dynamic filter of a `column = value`
/// condition of the filter above it, with the scalar subquery's value; passes
/// its input's rows on unchanged.
#[derive(Debug)]
pub(crate) struct ScalarLookupExec {
    input: Arc<dyn ExecutionPlan>,
    lookup: ScalarLookup,
    /// The container the values are in: the coordinator's, as planned, or the
    /// task's on an owner, once it installs the task. A plan rebuilt from
    /// protobuf on the coordinator has none, and never runs.
    results: Option<ScalarSubqueryResults>,
}

impl ScalarLookupExec {
    pub(super) fn decoded(input: Arc<dyn ExecutionPlan>, lookup: ScalarLookup) -> Self {
        Self {
            input,
            lookup,
            results: None,
        }
    }

    pub(super) fn lookup(&self) -> &ScalarLookup {
        &self.lookup
    }

    /// This lookup, reading the values of `results`.
    pub(super) fn with_results(&self, results: ScalarSubqueryResults) -> Self {
        Self {
            input: Arc::clone(&self.input),
            lookup: self.lookup.clone(),
            results: Some(results),
        }
    }

    /// This lookup, completing `filter` instead, as a partition's copy of a
    /// template does.
    pub(super) fn with_filter(&self, filter: Arc<DynamicFilterPhysicalExpr>) -> Self {
        Self {
            input: Arc::clone(&self.input),
            lookup: ScalarLookup {
                filter,
                ..self.lookup.clone()
            },
            results: self.results.clone(),
        }
    }

    fn publish(&self) -> Result<()> {
        let Some(results) = &self.results else {
            return internal_err!("a scalar lookup without its scalar subquery values");
        };
        let lookup = &self.lookup;
        let Some(value) = results.get(lookup.slot) else {
            return internal_err!(
                "scalar subquery {} has no value yet",
                lookup.slot.as_usize()
            );
        };
        let Some(filter) = lookup.filter.downcast_ref::<DynamicFilterPhysicalExpr>() else {
            return internal_err!("a scalar lookup's filter isn't dynamic");
        };
        filter.update(lookup.condition(value))?;
        filter.mark_complete();
        Ok(())
    }
}

impl DisplayAs for ScalarLookupExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        // Not the value: the plan an owner installs shows none yet.
        write!(f, "ScalarLookupExec: {}", self.lookup.column)
    }
}

impl ExecutionPlan for ScalarLookupExec {
    fn name(&self) -> &str {
        "ScalarLookupExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        f(&self.lookup.filter)
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        vec![Arc::clone(&self.lookup.filter)]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    /// Its input's: it passes every row on.
    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        match input_stats {
            [input] => Ok(Arc::clone(input)),
            _ => internal_err!("a scalar lookup has one input"),
        }
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Some(input), true) = (children.pop(), children.is_empty()) else {
            return internal_err!("a scalar lookup has one input");
        };
        Ok(Arc::new(Self {
            input,
            lookup: self.lookup.clone(),
            results: self.results.clone(),
        }))
    }

    /// Passes the filters above on, and offers its own to its input in the
    /// last pushdown, as a Top-K offers its threshold.
    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _: &ConfigOptions,
    ) -> Result<FilterDescription> {
        let child = ChildFilterDescription::from_child(&parent_filters, &self.input)?;
        let child = if phase == FilterPushdownPhase::Post {
            child.with_self_filter(Arc::clone(&self.lookup.filter))
        } else {
            child
        };
        Ok(FilterDescription::new().with_child(child))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // The input's sources read the filters when they start reading, after
        // this; the scalar subqueries have run before anything here runs.
        self.publish()?;
        self.input.execute(partition, context)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::stats::Precision;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::statistics::StatisticsContext;

    use super::*;

    /// A lookup passes every row on, so it reports its input's statistics,
    /// overall and per partition.
    #[test]
    fn a_lookup_reports_its_inputs_statistics() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, true)]));
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(Arc::clone(&schema)).with_partitions(2));
        let id = col("id", &schema).unwrap();
        let lookup = ScalarLookupExec::decoded(
            Arc::clone(&input),
            ScalarLookup {
                column: Arc::clone(&id),
                filter: Arc::new(DynamicFilterPhysicalExpr::new(vec![id], lit(true))),
                slot: SubqueryIndex::new(0),
            },
        );
        for partition in [None, Some(1)] {
            let mut args = StatisticsArgs::new();
            args.set_partition(partition);
            let context = StatisticsContext::new();
            let statistics = context.compute(&lookup, &args).unwrap();
            assert_eq!(statistics.num_rows, Precision::Exact(0));
            assert_eq!(statistics, context.compute(input.as_ref(), &args).unwrap());
        }
    }
}
