// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Explicit, owner-bound stages backed by datafusion-distributed's task runtime.

pub(crate) mod analyze;
pub(crate) mod analyze_view;
pub(crate) mod capture_metrics;
pub(crate) mod demand;
pub(crate) mod emission;
mod ipc;
mod pushdown;
pub(crate) mod report;
mod requirements;
pub(crate) use requirements::TemplateRequirements;
mod relay;
pub(crate) mod source;
mod transport;
mod worker;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod multi_owner_tests;

#[cfg(test)]
mod partition_state_tests;

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, exec_err};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::SessionConfig;
use datafusion_distributed::{
    DistributedConfig, DistributedExec, DistributedExt, NetworkBoundary, NetworkCoalesceExec,
    RouteTaskEvent, RouteTaskEventResponse, RouteTaskHandler, Stage, WorkerResolver,
};
use url::Url;
use uuid::Uuid;

use restate_core::network::NetworkSender;
use restate_types::GenerationalNodeId;

pub(crate) use source::NodeScanExec;
pub use worker::DistributedQueryServer;

#[derive(Debug)]
pub(crate) struct DistributedExecution {
    pub operator_pushdown: bool,
}

/// Runs last so EXPLAIN captures the same mandatory stages that queries execute.
#[derive(Debug)]
pub(crate) struct DistributedPlanRule {
    pub operator_pushdown: bool,
}

impl PhysicalOptimizerRule for DistributedPlanRule {
    fn optimize(
        &self,
        input: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan_with_pushdown(input, self.operator_pushdown, config)
    }

    fn name(&self) -> &str {
        "restate_distributed_stages"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

pub(crate) fn configure(config: &mut SessionConfig, network: impl NetworkSender) {
    library_options(config);
    config.set_extension(Arc::new(DistributedExecution {
        operator_pushdown: true,
    }));
    config.set_distributed_option_extension(runtime_config());
    config.set_distributed_channel_resolver(transport::RestateChannelResolver::new(network));
    config.set_distributed_worker_resolver(SourceOwnersOnly);
    config.set_distributed_route_task_handler(SourceOwnersOnly);
    config.set_distributed_user_codec(source::SourceCodec::default());
}

/// The DataFusion options datafusion-distributed sets on the sessions it plans
/// (`SessionStateBuilderExt::with_distributed_planner`), which ours don't use:
/// they plan with our own planner and place their own stage boundaries.
///
/// An uncorrelated scalar subquery, such as
/// `vqueue_id = (SELECT id FROM sys_vqueue_meta ...)`, is planned as a join
/// rather than as DataFusion's `ScalarSubqueryExec`. That node keeps the
/// subquery's value on the coordinator, where the expressions that read it can
/// only be decoded inside it; a stage that holds such an expression, such as a
/// filter pushed into a partition's read, can't be sent to a worker. A join's
/// subquery side is an ordinary input. Unlike the physical form, a subquery of
/// more than one row then repeats the outer rows instead of failing.
fn library_options(config: &mut SessionConfig) {
    config
        .options_mut()
        .optimizer
        .enable_physical_uncorrelated_scalar_subquery = false;
}

fn runtime_config() -> DistributedConfig {
    let mut config = DistributedConfig::default();
    config.collect_metrics = false;
    config.collect_dynamic_filters = false;
    config.remote_dynamic_filters = false;
    config.max_coordinator_channel_retries = 0;
    config
}

/// Install boundaries *after* ordinary optimization: the library's automatic
/// finalizer intentionally elides 1:1 boundaries, which cannot express ownership.
pub(crate) fn plan(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    plan_with_pushdown(plan, true, &ConfigOptions::default())
}

fn plan_with_pushdown(
    plan: Arc<dyn ExecutionPlan>,
    operator_pushdown: bool,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    if !plan.exists(|plan| Ok(source::source_owner(plan.as_ref()).is_some()))? {
        return Ok(plan);
    }
    // Normalize native requirements against available source lanes before
    // forming stages. This removes speculative fan-out that can otherwise
    // hide owner inputs from partition-local operators.
    let plan = requirements::prepare(plan, config)?;
    let query_id = Uuid::new_v4();
    let mut stage_number = 0;
    let plan = plan
        .transform_up(|plan| {
            if source::source_owner(plan.as_ref()).is_none() {
                if let Some(plan) = pushdown::group_union_sources(&plan)? {
                    return Ok(Transformed::yes(plan));
                }
                if operator_pushdown && let Some(plan) = pushdown::push_into_sources(&plan)? {
                    return Ok(Transformed::yes(plan));
                }
                return Ok(Transformed::no(plan));
            }
            stage_number += 1;
            Ok(Transformed::yes(owner_boundary(
                plan,
                query_id,
                stage_number,
            )?))
        })?
        .data;
    if stage_number == 0 {
        return Ok(plan);
    }
    coordinate(plan, config)
}

/// Runs `plan` as one task at the single owner of all its sources. Unlike
/// [`plan`], which places a boundary above each source, this ships the whole
/// subtree, so operators that combine several sources, such as a shard-local
/// JOIN of node tables, run at that owner.
pub(crate) fn plan_owner_task(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = requirements::prepare(plan, config)?;
    coordinate(owner_boundary(plan, Uuid::new_v4(), 1)?, config)
}

/// Each owner is optimized with its own input budget; the coordinator sees only
/// completed stage outputs and uses their combined budget.
fn coordinate(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = requirements::finalize(plan, config)?;
    let plan = prune_source_filters(plan)?;
    // After the stages are final: the coordinator's joins send their filters to
    // the stages that read them.
    let plan = if source::dynamic_filters_enabled(config) {
        relay::relay_join_filters(plan)?
    } else {
        plan
    };
    let plan = if plan.output_partitioning().partition_count() == 1 {
        plan
    } else {
        Arc::new(CoalescePartitionsExec::new(plan))
    };
    Ok(Arc::new(DistributedExec::new(plan)))
}

/// Drops from the plan's sources, in the coordinator's part and in every stage,
/// the dynamic filters that do them no good ([`source::retain_live_filters`]):
/// - A filter that no operator of the plan publishes any more, because a later
///   planning step rebuilt its operator: it never changes.
/// - The filter of a Top-K that stops early ([`stops_early`]). The Top-K stops
///   once a row past its page reaches it, through whatever filters or joins lie
///   between, and its filter would hide every such row: each read would go on to
///   its end instead.
fn prune_source_filters(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    fn produced(plan: &Arc<dyn ExecutionPlan>, live: &mut BTreeSet<u64>) -> Result<()> {
        plan.apply(|node| {
            if !stops_early(node.as_ref()) {
                live.extend(
                    node.dynamic_expressions_produced()
                        .iter()
                        .filter_map(|expr| expr.expression_id()),
                );
            }
            if let Some(boundary) = node.downcast_ref::<NetworkCoalesceExec>()
                && let Stage::Local(stage) = boundary.input_stage()
            {
                produced(&stage.plan, live)?;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(())
    }
    fn retain(
        plan: Arc<dyn ExecutionPlan>,
        live: &BTreeSet<u64>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            if let Some(boundary) = node.downcast_ref::<NetworkCoalesceExec>()
                && let Stage::Local(stage) = boundary.input_stage()
            {
                let input = retain(Arc::clone(&stage.plan), live)?;
                if Arc::ptr_eq(&input, &stage.plan) {
                    return Ok(Transformed::no(node));
                }
                return Ok(Transformed::yes(owner_boundary(
                    input,
                    stage.query_id,
                    stage.num,
                )?));
            }
            Ok(match source::retain_live_filters(node.as_ref(), live) {
                Some(source) => Transformed::yes(source),
                None => Transformed::no(node),
            })
        })
        .map(|plan| plan.data)
    }
    let mut live = BTreeSet::new();
    produced(&plan, &mut live)?;
    retain(plan, &live)
}

/// Whether `plan` is a Top-K that DataFusion stops early: its input comes in an
/// order that starts as its own does (the sort's `sort_prefix`), so once a row
/// past its page arrives, no later row can make the page.
///
/// ```text
/// SortExec: TopK(fetch=3), expr=[partition_key ASC, service_key ASC], sort_prefix=[partition_key ASC]
///   PartitionReadExec   <- rows in partition_key order
/// ```
fn stops_early(plan: &dyn ExecutionPlan) -> bool {
    plan.downcast_ref::<SortExec>().is_some_and(|sort| {
        sort.fetch().is_some()
            && sort
                .input()
                .equivalence_properties()
                .extract_common_sort_prefix(sort.expr().clone())
                .is_ok_and(|(prefix, _)| !prefix.is_empty())
    })
}

/// [`prune_source_filters`] once DataFusion has pushed the filters, for plans
/// without stages; a plan with stages prunes again once its stages are final.
#[derive(Debug)]
pub(crate) struct PruneSourceFilters;

impl PhysicalOptimizerRule for PruneSourceFilters {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        prune_source_filters(plan)
    }

    fn name(&self) -> &str {
        "restate_prune_source_filters"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn owner_boundary(
    plan: Arc<dyn ExecutionPlan>,
    query_id: Uuid,
    number: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    // The library replaces a task-root repartition with its producer head.
    // A coalesce boundary uses ProducerHead::None, so protect owner-local
    // redistribution from being mistaken for a removable network exchange.
    let plan = if plan.is::<RepartitionExec>() {
        Arc::new(CooperativeExec::new(plan)) as Arc<dyn ExecutionPlan>
    } else {
        plan
    };
    let boundary = NetworkCoalesceExec::try_new(plan, 1, 1)?;
    let mut stage = boundary.input_stage().clone();
    if let Stage::Local(local) = &mut stage {
        local.query_id = query_id;
        local.num = number;
    }
    Ok(boundary.with_input_stage(stage)? as Arc<dyn ExecutionPlan>)
}

fn worker_url(owner: GenerationalNodeId) -> Result<Url> {
    Url::parse(&format!("restate-query:///{owner}"))
        .map_err(|err| datafusion::error::DataFusionError::External(Box::new(err)))
}

struct SourceOwnersOnly;

impl WorkerResolver for SourceOwnersOnly {
    fn get_urls(&self) -> Result<Vec<Url>> {
        // Assignment is exclusively through the mandatory handler below.
        Ok(vec![])
    }
}

#[async_trait]
impl RouteTaskHandler for SourceOwnersOnly {
    async fn handle(&self, ev: RouteTaskEvent<'_>) -> Option<Result<RouteTaskEventResponse>> {
        Some(
            async {
                if ev.task_count != 1 || ev.task_key.task_number != 0 {
                    return exec_err!("owner-bound stages must have exactly one task");
                }
                let mut owner = None;
                ev.task_specialized_plan.apply(|plan| {
                    if let Some(source_owner) = source::source_owner(plan.as_ref()) {
                        if owner.is_some_and(|owner| owner != source_owner) {
                            return exec_err!("task contains conflicting source owners");
                        }
                        owner = Some(source_owner);
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
                let Some(owner) = owner else {
                    return exec_err!("task has no source owner");
                };
                ev.dialer.dial(worker_url(owner)?).await
            }
            .await,
        )
    }
}
