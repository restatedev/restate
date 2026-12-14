// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Builds a hash join on its bounded input at query parallelism 1.
//!
//! A hash join holds one input, its build side, in memory and streams the
//! other. At parallelism 1, DataFusion plans every hash join to build on its
//! left input, and `JoinSelection` swaps the inputs only when it can compare
//! their sizes: when both have a byte size, or both a row count. A table
//! without a row estimate has neither, so in
//!
//! ```sql
//! SELECT id FROM sys_vqueue_meta
//! WHERE id IN (SELECT vqueue_id FROM sys_vqueue_entry_status ORDER BY vqueue_id LIMIT 1)
//! ```
//!
//! the join builds on all of `sys_vqueue_meta` and probes it with one ID. At
//! higher parallelism, DataFusion collects an input whose size is known to be
//! small, and builds on the subquery.
//!
//! [`BoundedBuilds`], right after `JoinSelection`, swaps such a join at
//! parallelism 1: when its left input has no size at all and its right input
//! provably returns fewer rows than DataFusion collects into one build side.
//! Only the plan's operators prove it, not an estimate: a global `LIMIT`, a
//! global Top-K, and operators that never return more rows than their input
//! above them. Every other join keeps DataFusion's choice.
//!
//! ```text
//! HashJoinExec: CollectLeft, LeftSemi      HashJoinExec: CollectLeft, RightSemi
//!   sys_vqueue_meta: no statistics   =>      SortExec: TopK(fetch=1)
//!   SortExec: TopK(fetch=1)                  sys_vqueue_meta: no statistics
//! ```
//!
//! A coordinator relays the keys of such a join to the owners, whose sources
//! then read them by key, as at higher parallelism. With
//! `admin.query-engine.disable-dynamic-filters`, it still builds on the
//! bounded input, and the probe side streams.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::StatisticsArgs;

/// Swaps a hash join at parallelism 1 to build on its bounded right input; see
/// the [module](self).
#[derive(Debug)]
pub(crate) struct BoundedBuilds;

impl PhysicalOptimizerRule for BoundedBuilds {
    fn name(&self) -> &str {
        "restate_bounded_builds"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    /// With the optimizer's context, as `JoinSelection`: the statistics the
    /// earlier rules computed, and the session's statistics providers.
    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let config = context.config_options();
        if config.execution.target_partitions != 1 || !config.optimizer.join_reordering {
            return Ok(plan);
        }
        plan.transform_up(|plan| {
            let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(plan));
            };
            if builds_unbounded_beside_bounded(join, context)? {
                Ok(Transformed::yes(
                    join.swap_inputs(PartitionMode::CollectLeft)?,
                ))
            } else {
                Ok(Transformed::no(plan))
            }
        })
        .map(|transformed| transformed.data)
    }
}

/// Whether `join` builds on a left input of unknown size while its right input
/// is bounded below DataFusion's collection thresholds.
fn builds_unbounded_beside_bounded(
    join: &HashJoinExec,
    context: &dyn PhysicalOptimizerContext,
) -> Result<bool> {
    // DataFusion's own swap conditions, without null-aware joins, and before
    // a dynamic filter ties the join to its inputs.
    if *join.partition_mode() != PartitionMode::CollectLeft
        || join.null_aware
        || !join.join_type().supports_swap()
        || !join.dynamic_expressions_produced().is_empty()
    {
        return Ok(false);
    }
    let options = &context.config_options().optimizer;
    let left = context.compute_statistics(join.left(), &StatisticsArgs::new())?;
    if left.num_rows.get_value().is_some()
        || left.total_byte_size.get_value().is_some()
        || bound(join.left()).is_some()
    {
        return Ok(false);
    }
    let Some(rows) = bound(join.right()) else {
        return Ok(false);
    };
    let right = context.compute_statistics(join.right(), &StatisticsArgs::new())?;
    // A row bound doesn't bound bytes: reject a right input known to be large.
    let bytes_fit = right
        .total_byte_size
        .get_value()
        .is_none_or(|bytes| *bytes < options.hash_join_single_partition_threshold);
    Ok(rows < options.hash_join_single_partition_threshold_rows && bytes_fit)
}

/// The most rows `plan` returns across all its partitions, where its operators
/// prove it: a global `LIMIT` or Top-K, under operators that never return more
/// rows than their one input. A per-partition fetch proves nothing.
fn bound(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    if let Some(limit) = plan.downcast_ref::<GlobalLimitExec>() {
        return limit.fetch().or_else(|| bound(limit.input()));
    }
    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        return match sort.fetch() {
            Some(fetch) if !sort.preserve_partitioning() => Some(fetch),
            _ => bound(sort.input()),
        };
    }
    if let Some(merge) = plan.downcast_ref::<SortPreservingMergeExec>() {
        return merge.fetch().or_else(|| bound(merge.input()));
    }
    if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>() {
        return coalesce.fetch().or_else(|| bound(coalesce.input()));
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return bound(projection.input());
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        return bound(filter.input());
    }
    if let Some(repartition) = plan.downcast_ref::<RepartitionExec>() {
        return bound(repartition.input());
    }
    None
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::config::ConfigOptions;
    use datafusion::common::stats::Precision;
    use datafusion::common::{JoinType, Statistics};
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::joins::{HashJoinExec, HashJoinExecBuilder, PartitionMode};
    use datafusion::physical_plan::limit::GlobalLimitExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::test::exec::StatisticsExec;

    use super::BoundedBuilds;

    /// Which joins the rule swaps to build on their right input: only one whose
    /// left input has no size and whose right input the plan bounds below the
    /// collection thresholds, at parallelism 1, with join reordering on.
    #[test]
    fn swaps_only_joins_beside_a_bounded_input() {
        let schema = Schema::new(vec![Field::new("id", DataType::Utf8, false)]);
        // A two-partition input with the given row and byte estimates.
        let input = |rows: Option<usize>, bytes: Option<usize>| -> Arc<dyn ExecutionPlan> {
            let mut statistics = Statistics::new_unknown(&schema);
            statistics.num_rows = rows.map_or(Precision::Absent, Precision::Inexact);
            statistics.total_byte_size = bytes.map_or(Precision::Absent, Precision::Inexact);
            Arc::new(StatisticsExec::new(statistics, schema.clone()))
        };
        let unknown = || input(None, None);
        let limit = |fetch: usize, input: Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
            Arc::new(GlobalLimitExec::new(input, 0, Some(fetch)))
        };
        let top_k = |preserve_partitioning: bool| -> Arc<dyn ExecutionPlan> {
            let order = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new(
                "id", 0,
            )))])
            .unwrap();
            Arc::new(
                SortExec::new(order, unknown())
                    .with_fetch(Some(1))
                    .with_preserve_partitioning(preserve_partitioning),
            )
        };
        let options = |change: fn(&mut ConfigOptions)| {
            let mut options = ConfigOptions::new();
            options.execution.target_partitions = 1;
            change(&mut options);
            options
        };
        let at_one = options(|_| {});
        let large = 8 * 1024 * 1024;
        let cases = [
            (
                "a global LIMIT",
                unknown(),
                limit(1, unknown()),
                JoinType::LeftSemi,
                &at_one,
                true,
            ),
            (
                "an inner join",
                unknown(),
                limit(1, unknown()),
                JoinType::Inner,
                &at_one,
                true,
            ),
            (
                "a global Top-K",
                unknown(),
                top_k(false),
                JoinType::LeftSemi,
                &at_one,
                true,
            ),
            (
                "a Top-K per partition",
                unknown(),
                top_k(true),
                JoinType::LeftSemi,
                &at_one,
                false,
            ),
            (
                "a bound at the row threshold",
                unknown(),
                limit(131_072, unknown()),
                JoinType::LeftSemi,
                &at_one,
                false,
            ),
            (
                "a bound of known large bytes",
                unknown(),
                limit(100_000, input(Some(100_000), Some(large))),
                JoinType::LeftSemi,
                &at_one,
                false,
            ),
            (
                "a left input of known size",
                input(Some(400_000), None),
                limit(1, unknown()),
                JoinType::LeftSemi,
                &at_one,
                false,
            ),
            (
                "a bounded left input",
                limit(5, unknown()),
                limit(1, unknown()),
                JoinType::LeftSemi,
                &at_one,
                false,
            ),
            (
                "a null-aware NOT IN",
                unknown(),
                limit(1, unknown()),
                JoinType::LeftAnti,
                &at_one,
                false,
            ),
            (
                "join reordering off",
                unknown(),
                limit(1, unknown()),
                JoinType::LeftSemi,
                &options(|options| options.optimizer.join_reordering = false),
                false,
            ),
            (
                "parallelism 4",
                unknown(),
                limit(1, unknown()),
                JoinType::LeftSemi,
                &options(|options| options.execution.target_partitions = 4),
                false,
            ),
        ];
        for (case, left, right, join_type, options, swaps) in cases {
            let on = vec![(
                Arc::new(Column::new("id", 0)) as _,
                Arc::new(Column::new("id", 0)) as _,
            )];
            let join: Arc<dyn ExecutionPlan> = Arc::new(
                HashJoinExecBuilder::new(left, Arc::clone(&right), on, join_type)
                    .with_partition_mode(PartitionMode::CollectLeft)
                    .with_null_aware(join_type == JoinType::LeftAnti)
                    .build()
                    .unwrap(),
            );
            let optimized = BoundedBuilds.optimize(Arc::clone(&join), options).unwrap();
            // A swapped inner join restores its output's order with a projection.
            let built = optimized
                .downcast_ref::<HashJoinExec>()
                .or_else(|| optimized.children()[0].downcast_ref::<HashJoinExec>())
                .unwrap();
            assert_eq!(Arc::ptr_eq(built.left(), &right), swaps, "{case}");
            assert_eq!(Arc::ptr_eq(&optimized, &join), !swaps, "{case}");
            assert_eq!(optimized.schema(), join.schema(), "{case}");
        }
    }
}
