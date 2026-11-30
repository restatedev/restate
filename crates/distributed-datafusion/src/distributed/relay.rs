// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Relays the dynamic filter of a hash join on the coordinator to the owner tasks
//! whose sources read it.
//!
//! A join that runs on the coordinator, such as one whose subquery picks rows
//! globally (`id IN (SELECT … LIMIT n)`), builds its hash table from one input,
//! then publishes the keys it holds as a dynamic filter on its probe input. The
//! probe input is read by the owners, each in a task of its own, and
//! `datafusion-distributed` forwards no filter that the coordinator's own stage
//! publishes. So the sources the filter was pushed into hold copies of it that
//! nothing ever completes, and read every row:
//!
//! ```text
//! coordinator  HashJoinExec (CollectLeft): build = 3 IDs ──▶ filter: id IN (…)
//!                └─ RelayFiltersExec ─ NetworkCoalesceExec ─▶ owner task
//! owner        … TableScanExec, dynamic_filters=1          ◀── the filter, complete,
//!                                                              with the task's start
//! ```
//!
//! [`relay_join_filters`] wraps each network boundary whose stage reads the
//! filter of a `CollectLeft` hash join of the coordinator in a
//! [`RelayFiltersExec`], which holds the live filter. The library starts a
//! remote task as soon as the join starts, before its build side is read; the
//! transport waits for the relayed filters to complete, which they do once the
//! join has read its build side, and sends them with the task's start
//! (`QueryTaskExecute::filters`). The owner applies them to the task's sources
//! by id before it starts them ([`apply_filters`]), which then read the keys by
//! key.
//!
//! The transport waits only where the join will publish: a `CollectLeft` join,
//! which completes its filter once its single build side is read, with join
//! filters on in the session that runs it. A Top-K's threshold, which changes
//! until the end, isn't relayed.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, internal_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_distributed::{NetworkBoundary, NetworkBoundaryExt, NetworkCoalesceExec, Stage};
use datafusion_proto::physical_plan::{
    DefaultPhysicalExtensionCodec, DefaultPhysicalProtoConverter, PhysicalPlanDecodeContext,
    PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::PhysicalExprNode;
use prost::Message;

use restate_types::net::distributed_query::QueryTaskFilter;

use crate::{decode_schema, encode_schema};

/// A join's live dynamic filter, and the schema of its probe input, which the
/// filter's columns refer to.
#[derive(Debug, Clone)]
pub(super) struct RelayedFilter {
    filter: Arc<DynamicFilterPhysicalExpr>,
    schema: SchemaRef,
}

/// The filters a [`RelayFiltersExec`] relays, set on the context it runs its
/// boundary with, for the transport to send with the remote task's start.
#[derive(Debug, Clone)]
pub(super) struct RelayedFilters(Arc<[RelayedFilter]>);

impl RelayedFilters {
    /// Each filter, once complete. Waits for a join on the coordinator to read
    /// its build side; only joins that complete their filters are relayed
    /// ([`relay_join_filters`]).
    ///
    /// The join's own filter is sent, whole: its final expression is in the
    /// join's columns, which every reader's columns map from.
    pub(super) async fn completed(&self) -> Result<Vec<QueryTaskFilter>> {
        let mut filters = Vec::with_capacity(self.0.len());
        for relayed in self.0.iter() {
            relayed.filter.wait_complete().await;
            filters.push(encode_filter(&relayed.filter, &relayed.schema)?);
        }
        Ok(filters)
    }
}

/// `filter`, as it is now, for a task's sources that read it: the operator's
/// own filter, whose expression is in the operator's columns (`schema`).
fn encode_filter(
    filter: &Arc<DynamicFilterPhysicalExpr>,
    schema: &SchemaRef,
) -> Result<QueryTaskFilter> {
    let Some(expression_id) = filter.expression_id() else {
        return internal_err!("a dynamic filter without an id");
    };
    let expression: Arc<dyn PhysicalExpr> = Arc::clone(filter) as _;
    let expression = DefaultPhysicalProtoConverter {}
        .physical_expr_to_proto(&expression, &DefaultPhysicalExtensionCodec {})?
        .encode_to_vec();
    Ok(QueryTaskFilter {
        expression_id,
        expression: Bytes::from(expression),
        schema: Bytes::from(encode_schema(schema)),
    })
}

/// Runs a network boundary with the dynamic filters of the coordinator's joins
/// that its stage reads ([`RelayedFilters`]).
#[derive(Debug)]
pub(crate) struct RelayFiltersExec {
    input: Arc<dyn ExecutionPlan>,
    filters: RelayedFilters,
}

impl DisplayAs for RelayFiltersExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "RelayFiltersExec: filters={}", self.filters.0.len())
    }
}

impl ExecutionPlan for RelayFiltersExec {
    fn name(&self) -> &str {
        "RelayFiltersExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Some(input), true) = (children.pop(), children.is_empty()) else {
            return internal_err!("RelayFiltersExec has one input");
        };
        Ok(Arc::new(Self {
            input,
            filters: self.filters.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let config = context
            .session_config()
            .clone()
            .with_extension(Arc::new(self.filters.clone()));
        let context = Arc::new(TaskContext::new(
            context.task_id(),
            context.session_id(),
            config,
            context.scalar_functions().clone(),
            context.higher_order_functions().clone(),
            context.aggregate_functions().clone(),
            context.window_functions().clone(),
            context.runtime_env(),
        ));
        self.input.execute(partition, context)
    }
}

/// Wraps each network boundary of `plan`'s coordinator stage whose stage reads
/// the dynamic filter of a `CollectLeft` hash join of that stage in a
/// [`RelayFiltersExec`].
pub(super) fn relay_join_filters(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let mut joins = BTreeMap::new();
    coordinator_nodes(&plan, &mut |node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>()
            && *join.partition_mode() == PartitionMode::CollectLeft
        {
            for produced in node.dynamic_expressions_produced() {
                let (Some(id), Ok(filter)) = (
                    produced.expression_id(),
                    Arc::downcast::<DynamicFilterPhysicalExpr>(produced),
                ) else {
                    continue;
                };
                joins.insert(
                    id,
                    RelayedFilter {
                        filter,
                        schema: join.right().schema(),
                    },
                );
            }
        }
    });
    if joins.is_empty() {
        return Ok(plan);
    }
    relay_boundaries(plan, &joins)
}

/// Calls `f` on each node of the coordinator's stage: not below a network
/// boundary.
fn coordinator_nodes(plan: &Arc<dyn ExecutionPlan>, f: &mut impl FnMut(&Arc<dyn ExecutionPlan>)) {
    f(plan);
    if plan.is_network_boundary() {
        return;
    }
    for child in plan.children() {
        coordinator_nodes(child, f);
    }
}

fn relay_boundaries(
    plan: Arc<dyn ExecutionPlan>,
    joins: &BTreeMap<u64, RelayedFilter>,
) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(plan
        .transform_down(|node| {
            if !node.is_network_boundary() {
                return Ok(Transformed::no(node));
            }
            // Not into a stage: a stage's plan has no join of the coordinator.
            let read = match node.downcast_ref::<NetworkCoalesceExec>() {
                Some(boundary) => match boundary.input_stage() {
                    Stage::Local(stage) => filters_read(&stage.plan, joins)?,
                    Stage::Remote(_) => Vec::new(),
                },
                None => Vec::new(),
            };
            if read.is_empty() {
                return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
            }
            let relay: Arc<dyn ExecutionPlan> = Arc::new(RelayFiltersExec {
                input: node,
                filters: RelayedFilters(read.into()),
            });
            Ok(Transformed::new(relay, true, TreeNodeRecursion::Jump))
        })?
        .data)
}

/// The filters of `joins` that a source of `plan`, a stage's, reads.
fn filters_read(
    plan: &Arc<dyn ExecutionPlan>,
    joins: &BTreeMap<u64, RelayedFilter>,
) -> Result<Vec<RelayedFilter>> {
    let mut read = BTreeMap::new();
    plan.apply(|node| {
        node.apply_expressions(&mut |expr| {
            expr.apply(|expr| {
                if expr.downcast_ref::<DynamicFilterPhysicalExpr>().is_some()
                    && let Some((id, relayed)) = expr
                        .expression_id()
                        .and_then(|id| joins.get(&id).map(|relayed| (id, relayed)))
                {
                    read.insert(id, relayed.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    Ok(read.into_values().collect())
}

/// Updates the task plan's dynamic filters that `filters` name, before the
/// task starts or while it runs. A filter no node of the plan reads is ignored.
///
/// The readers of a filter share its state, but each may read the filter's
/// columns at other positions, and maps the expression from the publishing
/// operator's columns when it reads it. So the state takes the operator's
/// expression as the operator left it
/// ([`DynamicFilterPhysicalExpr::update_from`]), never a reader's mapping of
/// it, which another reader would evaluate on the wrong columns. A complete
/// filter no longer changes.
///
/// A filter only drops rows its operator would drop: one this node can't
/// decode, such as one a coordinator of a later release publishes, is skipped,
/// and the task reads more rows for the same result.
pub(super) fn apply_filters(
    plan: &Arc<dyn ExecutionPlan>,
    filters: &[QueryTaskFilter],
    context: &TaskContext,
) -> Result<()> {
    let mut relayed = BTreeMap::new();
    for filter in filters {
        match decode_filter(filter, context) {
            Ok(decoded) => {
                relayed.insert(filter.expression_id, decoded);
            }
            Err(error) => tracing::debug!(
                %error,
                expression_id = filter.expression_id,
                "Skipping a dynamic filter this node can't read"
            ),
        }
    }
    if relayed.is_empty() {
        return Ok(());
    }
    plan.apply(|node| {
        node.apply_expressions(&mut |expr| {
            expr.apply(|expr| {
                if let Some(consumer) = expr.downcast_ref::<DynamicFilterPhysicalExpr>()
                    && let Some(relayed) = expr.expression_id().and_then(|id| relayed.get(&id))
                {
                    consumer.update_from(relayed)?;
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    Ok(())
}

fn decode_filter(
    filter: &QueryTaskFilter,
    context: &TaskContext,
) -> Result<Arc<DynamicFilterPhysicalExpr>> {
    let schema = decode_schema(&filter.schema).map_err(external)?;
    let node =
        PhysicalExprNode::decode(filter.expression.as_ref()).map_err(|err| external(err.into()))?;
    let decoded = DefaultPhysicalProtoConverter {}.proto_to_physical_expr(
        &node,
        &schema,
        &PhysicalPlanDecodeContext::new(context, &DefaultPhysicalExtensionCodec {}),
    )?;
    match Arc::downcast::<DynamicFilterPhysicalExpr>(decoded) {
        Ok(decoded) if decoded.expression_id() == Some(filter.expression_id) => Ok(decoded),
        _ => internal_err!("filter {} isn't that dynamic filter", filter.expression_id),
    }
}

fn external(error: anyhow::Error) -> DataFusionError {
    DataFusionError::External(error.into())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, col, lit};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter::FilterExec;

    use super::*;

    /// Each version of a coordinator's filter reaches every reader of the task,
    /// each in its own columns, and a complete one no longer changes. A filter
    /// the task can't decode, such as one of a later release, is skipped.
    #[test]
    fn filter_versions_reach_every_reader_in_its_own_columns() {
        let published = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let k = col("k", &published).unwrap();
        let operator = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&k)],
            lit(true),
        ));
        let context = TaskContext::default();
        // The task's filter, decoded with its plan, read with `k` at position 1
        // by one source and 2 by another.
        let task_filter: Arc<dyn PhysicalExpr> =
            decode_filter(&encode_filter(&operator, &published).unwrap(), &context).unwrap();
        let reader = |position: usize| {
            let mut fields: Vec<_> = (0..position)
                .map(|i| Field::new(format!("c{i}"), DataType::Utf8, true))
                .collect();
            fields.push(Field::new("k", DataType::Int64, false));
            let filter = Arc::clone(&task_filter)
                .with_new_children(vec![Arc::new(Column::new("k", position))])
                .unwrap();
            let input = Arc::new(EmptyExec::new(Arc::new(Schema::new(fields))));
            let plan: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(Arc::clone(&filter), input).unwrap());
            (plan, filter)
        };
        let (first, first_reads) = reader(1);
        let (second, second_reads) = reader(2);
        let state = |reads: &Arc<dyn PhysicalExpr>| {
            let filter = reads.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap();
            (filter.current().unwrap().to_string(), filter.is_complete())
        };
        let above = |value: i64| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(Arc::clone(&k), Operator::Gt, lit(value)))
        };

        operator.update(above(5)).unwrap();
        let in_progress = encode_filter(&operator, &published).unwrap();
        apply_filters(&first, std::slice::from_ref(&in_progress), &context).unwrap();
        assert_eq!(state(&first_reads), ("k@1 > 5".to_owned(), false));
        assert_eq!(state(&second_reads), ("k@2 > 5".to_owned(), false));

        operator.update(above(7)).unwrap();
        operator.mark_complete();
        let complete = encode_filter(&operator, &published).unwrap();
        apply_filters(&second, &[complete], &context).unwrap();
        // An earlier version arriving late, and one this node can't decode.
        let unreadable = QueryTaskFilter {
            expression: Bytes::from_static(b"\xff\xff"),
            ..in_progress.clone()
        };
        apply_filters(&first, &[in_progress, unreadable], &context).unwrap();
        assert_eq!(state(&first_reads), ("k@1 > 7".to_owned(), true));
        assert_eq!(state(&second_reads), ("k@2 > 7".to_owned(), true));
    }
}
