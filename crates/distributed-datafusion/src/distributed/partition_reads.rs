// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! A compact template, run once per storage partition within that partition's
//! admitted scope. Native operators inside the template share its TaskContext
//! and snapshot; an index-to-primary pipeline can use the same capability for
//! both accesses. A template can have several outputs, such as a table's two
//! layouts, which then read the same snapshot.
//!
//! A node reads all of its partitions of a read at once, each in a task of its
//! own. The lanes bound the CPU parallelism of the operators above. Rows come
//! together in the template's order wherever it has one: a partition merges
//! its template's outputs, and a lane merges its partitions. Without an order,
//! they interleave as they come.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, Statistics, exec_err, internal_err, plan_err};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, SchedulingType, reset_plan_states,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, FilterDescription, FilterPushdownPhase,
};
use datafusion::physical_plan::limit::LimitStream;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::sorts::streaming_merge::StreamingMergeBuilder;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::{RecordBatchReceiverStream, RecordBatchStreamAdapter};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, EmptyRecordBatchStream, ExecutionPlan, Partitioning,
    PhysicalExpr, PlanProperties, execute_stream,
};
use futures::StreamExt;
use tokio::time::Instant;

use restate_types::GenerationalNodeId;
use restate_types::identifiers::PartitionId;
use restate_types::net::distributed_query::{QueryFailureKind, QueryTaskError};

use crate::distributed::analyze::AnalyzeCollector;
use crate::distributed::capture_metrics::CaptureSample;
use crate::source_registry::PartitionLocation;
use crate::table_providers::PartitionReadContext;

use super::{LocalBinding, SourceWork, external, source_plan};

#[derive(Clone, Debug)]
pub(crate) struct PartitionReadExec {
    input: Arc<dyn ExecutionPlan>,
    partitions: Arc<[PartitionId]>,
    owner: Option<GenerationalNodeId>,
    parallelism: usize,
    fetch: Option<usize>,
    /// The orders of each lane's rows ([`Self::lane_orderings`]).
    orderings: Vec<LexOrdering>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl PartitionReadExec {
    pub(super) fn new(
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        parallelism: usize,
        fetch: Option<usize>,
    ) -> Result<Self> {
        let input = UnionExec::try_new(inputs)?;
        let mut owner = None;
        let mut partitions = BTreeSet::new();
        input.apply(|node| {
            if let Some(source) = source_plan(node.as_ref()) {
                if owner.is_some_and(|owner| owner != source.descriptor.owner) {
                    return plan_err!("partition sources must share an owner");
                }
                owner = Some(source.descriptor.owner);
                match &source.descriptor.work {
                    SourceWork::MultiGet(work) => {
                        partitions.extend(work.reads.iter().map(|read| read.partition))
                    }
                    work => match work.scans() {
                        Some(work) => {
                            partitions.extend(work.reads.iter().map(|read| read.partition))
                        }
                        None => return plan_err!("partition read cannot contain a node source"),
                    },
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if partitions.is_empty() {
            return plan_err!("partition read has no storage partitions");
        }
        let parallelism = parallelism.max(1).min(partitions.len());
        let orderings = Self::lane_orderings(&input, parallelism, partitions.len());
        Ok(Self {
            properties: Self::properties(&input, &orderings, parallelism),
            input,
            partitions: partitions.into_iter().collect(),
            owner: owner.flatten(),
            parallelism,
            fetch,
            orderings,
            metrics: Default::default(),
        })
    }

    /// The orders of each lane's rows: the template's own, which each of its
    /// outputs delivers. A lane of one storage partition, with a template of one
    /// output, keeps all of them. Otherwise rows are merged, a partition's outputs
    /// and a lane's partitions, by the first, which then holds, as DataFusion's
    /// own merge does. So do the orders that differ from it, or from its start,
    /// only in where NULLs go: a template declares those only on columns that are
    /// never NULL, as a key-ordered read does, so they're the same order of rows.
    fn lane_orderings(
        input: &Arc<dyn ExecutionPlan>,
        lanes: usize,
        partitions: usize,
    ) -> Vec<LexOrdering> {
        let properties = input.properties();
        let orderings = properties.equivalence_properties().oeq_class();
        let merged = lanes != partitions || properties.output_partitioning().partition_count() != 1;
        let Some(first) = orderings.first().filter(|_| merged) else {
            return orderings.iter().cloned().collect();
        };
        let same_rows = |ordering: &&LexOrdering| {
            ordering.len() <= first.len()
                && ordering.iter().zip(first.iter()).all(|(sort, merged)| {
                    sort.expr.eq(&merged.expr)
                        && sort.options.descending == merged.options.descending
                })
        };
        orderings.iter().filter(same_rows).cloned().collect()
    }

    fn properties(
        input: &Arc<dyn ExecutionPlan>,
        orderings: &[LexOrdering],
        parallelism: usize,
    ) -> Arc<PlanProperties> {
        Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new_with_orderings(
                    input.schema(),
                    orderings.iter().cloned(),
                ),
                Partitioning::UnknownPartitioning(parallelism),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative),
        )
    }

    pub(super) fn owner(&self) -> Option<GenerationalNodeId> {
        self.owner
    }

    pub(crate) fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub(super) fn to_proto(&self) -> PartitionReadsProto {
        PartitionReadsProto {
            parallelism: Some(self.parallelism as u64),
            fetch: self.fetch.map(|n| n as u64),
        }
    }

    async fn admit(
        input: &Arc<dyn ExecutionPlan>,
        partition: PartitionId,
        context: &TaskContext,
    ) -> Result<(PartitionReadContext, Option<CaptureSample>)> {
        let mut requirements = restate_worker_api::PartitionCaptureRequirements::default();
        let mut require_leader = false;
        let mut registry = None;
        // Only participating leaves contribute requirements. All accesses within
        // this subtree receive the same resulting capability, including lookups.
        input.apply(|node| {
            if let Some(source) = source_plan(node.as_ref()) {
                let Some(LocalBinding::Partition {
                    manager,
                    placement,
                    reads,
                }) = &source.binding
                else {
                    return exec_err!("unbound partition read reached execution");
                };
                if let Ok(index) = reads.binary_search_by_key(&partition, |read| read.partition) {
                    if !matches!(
                        manager
                            .get_partition_target_node(partition, *placement)
                            .map_err(external)?,
                        PartitionLocation::Local
                    ) {
                        return exec_err!("storage ownership changed for partition {partition}");
                    }
                    requirements.include(reads[index].read.capture_requirements());
                    require_leader |= placement.requires_leader();
                    registry = Some(manager.clone());
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if requirements.storage || requirements.needs_live_state() {
            let registry = registry.expect("participating storage source");
            let query_io = registry.query_io().map_err(external)?;
            let requested = Instant::now();
            let read = registry
                .capture_partition(
                    partition,
                    require_leader,
                    context.session_config().get_extension(),
                    requirements,
                )
                .await
                .map_err(external)?;
            let sample = CaptureSample {
                requested,
                timing: read.timing,
                resumed: Instant::now(),
            };
            Ok((
                PartitionReadContext::from_capture(read).with_query_io(query_io),
                Some(sample),
            ))
        } else {
            Ok((PartitionReadContext::live(partition), None))
        }
    }

    /// One storage partition's rows, at most the read's fetch of them: a fresh
    /// copy of the template run in its own task, within the partition's
    /// admitted scope, its outputs merged in the read's order if it has one.
    /// Dropping the stream stops the task.
    fn read(
        &self,
        partition: PartitionId,
        context: &Arc<TaskContext>,
        opened: &Count,
        collector: &Option<Arc<AnalyzeCollector>>,
    ) -> SendableRecordBatchStream {
        let input = Arc::clone(&self.input);
        let (fetch, ordering) = (self.fetch, self.orderings.first().cloned());
        let remaining = fetch.unwrap_or(usize::MAX);
        let (context, opened, collector) = (Arc::clone(context), opened.clone(), collector.clone());
        let mut output = RecordBatchReceiverStream::builder(self.schema(), 1);
        let tx = output.tx();
        output.spawn(async move {
            let result = async {
                if tx.is_closed() {
                    return Ok(());
                }
                // Registered before any of its work: a failure or a cancellation
                // from here on leaves it unsettled, which the report says.
                let mut copy = collector.as_ref().map(|collector| collector.begin_copy());
                let (scope, sample) = Self::admit(&input, partition, &context).await?;
                opened.add(1);
                if let (Some(collector), Some(sample)) = (&collector, sample) {
                    collector.captured(&sample);
                }
                let closed = scope.snapshot.as_ref().map(|read| read.closed());
                let cancel = scope
                    .snapshot
                    .as_ref()
                    .map(|read| read.cancellation_token());
                let _cancel_on_drop = cancel.as_ref().map(|cancel| cancel.clone().drop_guard());
                let mut config = context.session_config().clone();
                config.set_extension(Arc::new(scope));
                let scoped_context = Arc::new(TaskContext::new(
                    context.task_id(),
                    context.session_id(),
                    config,
                    context.scalar_functions().clone(),
                    context.higher_order_functions().clone(),
                    context.aggregate_functions().clone(),
                    context.window_functions().clone(),
                    context.runtime_env(),
                ));
                let executed = crate::distributed::source::own_dynamic_filters(
                    &input,
                    reset_plan_states(Arc::clone(&input))?,
                )?;
                let template = Arc::clone(&input);
                let tx = tx.clone();
                let run = async move {
                    let mut remaining = remaining;
                    let outputs = executed
                        .properties()
                        .output_partitioning()
                        .partition_count();
                    let mut stream = match &ordering {
                        Some(ordering) if outputs > 1 => {
                            let streams = (0..outputs)
                                .map(|output| executed.execute(output, Arc::clone(&scoped_context)))
                                .collect::<Result<_>>()?;
                            // Only the copy's operators report what it did.
                            let metrics = BaselineMetrics::new(&ExecutionPlanMetricsSet::new(), 0);
                            merge(
                                streams,
                                ordering,
                                &scoped_context,
                                fetch,
                                metrics,
                                format!("PartitionReadExec[{partition}]"),
                            )?
                        }
                        _ => execute_stream(Arc::clone(&executed), scoped_context)?,
                    };
                    let mut ended = false;
                    while remaining > 0 {
                        let Some(batch) = stream.next().await else {
                            ended = true;
                            break;
                        };
                        let mut batch = batch?;
                        if batch.num_rows() > remaining {
                            batch = batch.slice(0, remaining);
                        }
                        remaining -= batch.num_rows();
                        if tx.send(Ok(batch)).await.is_err() {
                            break;
                        }
                    }
                    drop(stream);
                    // The copy can hold its scope open, so it must not outlive
                    // its stream: only its metrics' handles are kept.
                    if let Some(copy) = copy.as_mut() {
                        copy.observe(&template, &executed, ended);
                    }
                    Ok::<_, datafusion::common::DataFusionError>(copy)
                };
                let copy = if let Some(cancel) = cancel {
                    // Poll cancellation independently of the consumer, including
                    // while blocked sending a full output buffer. Dropping the
                    // native subtree closes its storage batch channels.
                    match cancel.run_until_cancelled(run).await {
                        Some(result) if !cancel.is_cancelled() => result?,
                        Some(_) | None => return Err(read_cancelled()),
                    }
                } else {
                    run.await?
                };
                // Async stream completion can precede raw iterator teardown: the
                // read ends once both the subtree and its storage jobs have
                // released this scope.
                drop(_cancel_on_drop);
                if let Some(closed) = closed {
                    closed.await;
                }
                // Its storage is released: merge what it did, and settle it.
                if let Some(copy) = copy {
                    copy.finish();
                }
                Ok(())
            }
            .await;
            // Keep terminal errors behind batches already sent by this producer.
            // Returning an error from the task would race the buffered channel.
            if let Err(error) = result {
                let _ = tx.send(Err(error)).await;
            }
            Ok(())
        });
        output.build()
    }
}

/// `streams`, each in `ordering`, as one stream in that order, which ends once it
/// has `fetch` rows. The batches it holds count against the query's memory pool
/// as `consumer`'s.
fn merge(
    streams: Vec<SendableRecordBatchStream>,
    ordering: &LexOrdering,
    context: &TaskContext,
    fetch: Option<usize>,
    metrics: BaselineMetrics,
    consumer: String,
) -> Result<SendableRecordBatchStream> {
    let Some(schema) = streams.first().map(|stream| stream.schema()) else {
        return internal_err!("merge of no streams");
    };
    StreamingMergeBuilder::new()
        .with_schema(schema)
        .with_streams(streams)
        .with_expressions(ordering)
        .with_metrics(metrics)
        .with_batch_size(context.session_config().batch_size())
        .with_fetch(fetch)
        .with_reservation(
            MemoryConsumer::new(consumer).register(&context.runtime_env().memory_pool),
        )
        .build()
}

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct PartitionReadsProto {
    #[prost(uint64, optional, tag = "201")]
    pub parallelism: Option<u64>,
    #[prost(uint64, optional, tag = "202")]
    pub fetch: Option<u64>,
}

/// Combine complementary physical layouts on the same owner before ordinary
/// optimization. Repeated SQL UNION ALL branches retain their multiplicity.
pub(super) fn group_sources(
    plan: Arc<dyn ExecutionPlan>,
    parallelism: usize,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(union) = plan.downcast_ref::<UnionExec>() else {
        return Ok(Transformed::no(plan));
    };
    fn collect(
        plan: &Arc<dyn ExecutionPlan>,
        owners: &mut BTreeMap<Option<GenerationalNodeId>, Vec<Arc<dyn ExecutionPlan>>>,
    ) -> bool {
        if let Some(union) = plan.downcast_ref::<UnionExec>() {
            union.inputs().iter().all(|input| collect(input, owners))
        } else if let Some(group) = plan.downcast_ref::<PartitionReadExec>()
            && group.fetch.is_none()
        {
            owners
                .entry(group.owner())
                .or_default()
                .push(Arc::clone(&group.input));
            true
        } else {
            false
        }
    }
    let mut owners = BTreeMap::new();
    if !union
        .inputs()
        .iter()
        .all(|input| collect(input, &mut owners))
    {
        return Ok(Transformed::no(plan));
    }
    let inputs = owners
        .into_values()
        .map(|inputs| {
            Ok(Arc::new(PartitionReadExec::new(inputs, parallelism, None)?)
                as Arc<dyn ExecutionPlan>)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Transformed::yes(UnionExec::try_new(inputs)?))
}

impl DisplayAs for PartitionReadExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "PartitionReadExec: partitions={}, parallelism={}",
            self.partitions.len(),
            self.parallelism
        )?;
        if let Some(fetch) = self.fetch {
            write!(f, ", fetch={fetch}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for PartitionReadExec {
    fn name(&self) -> &str {
        "PartitionReadExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input]: [Arc<dyn ExecutionPlan>; 1] = children.try_into().map_err(|_| {
            datafusion::common::plan_datafusion_err!("partition read requires one template")
        })?;
        // Requirement enforcement temporarily hides union branches behind opaque
        // planning inputs. Preserve the selected partition universe across these
        // native rewrites rather than rediscovering it through those wrappers.
        let mut plan = self.as_ref().clone();
        plan.orderings = Self::lane_orderings(&input, self.parallelism, self.partitions.len());
        plan.properties = Self::properties(&input, &plan.orderings, self.parallelism);
        plan.input = input;
        Ok(Arc::new(plan))
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    /// Passes the filters operators above publish while the query runs, a
    /// join's build keys or a Top-K's threshold, to the template's sources:
    /// they hold for every partition, so every copy reads the same one. The last
    /// filter pushdown offers only those; the earlier one's static filters stay
    /// above, where access selection planned them.
    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        options: &datafusion::common::config::ConfigOptions,
    ) -> Result<FilterDescription> {
        // Only the last pushdown's, dynamic, filters, and none below a fetch: the
        // fetch takes the first rows its copies return, and a filter below it
        // would change which. DataFusion's `SortExec` refuses them for the same
        // reason.
        Ok(FilterDescription::new().with_child(
            if phase == FilterPushdownPhase::Post
                && self.fetch.is_none()
                && crate::distributed::source::dynamic_filters_enabled(options)
            {
                ChildFilterDescription::from_child(&parent_filters, &self.input)?
            } else {
                ChildFilterDescription::all_unsupported(&parent_filters)
            },
        ))
    }
    fn with_fetch(&self, fetch: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let fetch = self.fetch.into_iter().chain(fetch).min();
        // Source bounds are safe through a lane's merge or interleave of its
        // partitions, but not through residuals or other native operators inside
        // a future partition-local pipeline.
        fn bound(
            plan: Arc<dyn ExecutionPlan>,
            fetch: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            if let Some(union) = plan.downcast_ref::<UnionExec>() {
                UnionExec::try_new(
                    union
                        .inputs()
                        .iter()
                        .map(|input| bound(Arc::clone(input), fetch))
                        .collect::<Result<_>>()?,
                )
            } else {
                Ok(plan.with_fetch(fetch).unwrap_or(plan))
            }
        }
        let mut plan = self.clone();
        plan.input = bound(Arc::clone(&self.input), fetch).ok()?;
        plan.fetch = fetch;
        Some(Arc::new(plan))
    }
    fn fetch(&self) -> Option<usize> {
        self.fetch
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn child_stats_requests(&self, _: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(None)]
    }
    fn statistics_from_inputs(
        &self,
        inputs: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let stats = if args.partition().is_some() {
            crate::statistics::estimate_source_statistics(
                &inputs[0],
                1.0 / self.parallelism as f64,
                None,
            )?
        } else {
            Arc::clone(&inputs[0])
        };
        Ok(Arc::new(stats.as_ref().clone().with_fetch(
            self.fetch,
            0,
            if args.partition().is_some() {
                1
            } else {
                self.parallelism
            },
        )?))
    }

    /// Lane `lane` reads storage partitions `lane`, `lane + parallelism`, …, all
    /// at once, and returns at most the read's fetch rows of them.
    fn execute(&self, lane: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        if lane >= self.parallelism {
            return exec_err!("invalid partition read lane {lane}");
        }
        if self.fetch == Some(0) {
            return Ok(Box::pin(EmptyRecordBatchStream::new(self.schema())));
        }
        let opened = MetricBuilder::new(&self.metrics).counter("partition_scopes", lane);
        // Only a task asked for a report collects what its copies did.
        let collector = context.session_config().get_extension::<AnalyzeCollector>();
        let mut reads: Vec<_> = self
            .partitions
            .iter()
            .skip(lane)
            .step_by(self.parallelism)
            .map(|&partition| self.read(partition, &context, &opened, &collector))
            .collect();
        let metrics = BaselineMetrics::new(&self.metrics, lane);
        let rows = match (reads.len(), self.orderings.first()) {
            (1, _) => reads.pop().expect("one partition"),
            // Several partitions merge by the order the lane declares. The merge
            // ends, and drops the reads, once it has the fetch's rows.
            (_, Some(ordering)) => {
                let consumer = format!("PartitionReadExec[lane {lane}]");
                return merge(reads, ordering, &context, self.fetch, metrics, consumer);
            }
            (_, None) => Box::pin(RecordBatchStreamAdapter::new(
                self.schema(),
                futures::stream::select_all(reads),
            )),
        };
        // Drops the reads once it has the fetch's rows.
        Ok(Box::pin(LimitStream::new(rows, 0, self.fetch, metrics)))
    }
}

/// The error of a read whose partition scope was cancelled, for example by its
/// stopping processor: a typed `CANCELLED` task failure, so that a worker reports
/// it as such.
fn read_cancelled() -> datafusion::common::DataFusionError {
    datafusion::common::DataFusionError::External(Box::new(QueryTaskError::new(
        QueryFailureKind::CANCELLED,
        "partition query read cancelled",
    )))
}
