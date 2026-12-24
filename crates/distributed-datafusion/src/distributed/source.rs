// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Concrete access leaves share placement, serialization and local resource binding.
//! Their access path is fixed before distribution; workers never choose it from SQL.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Formatter};
use std::sync::Arc;

use bilrost::{Message as _, OwnedMessage};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::cast::as_boolean_array;
use datafusion::common::config::{ConfigEntry, ConfigExtension, ConfigOptions, ExtensionOptions};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, Statistics, exec_err, plan_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::SubqueryIndex;
use datafusion::physical_expr::expressions::{
    Column, DynamicFilterPhysicalExpr, InListExpr, Literal, col,
};
use datafusion::physical_expr::utils::reassign_expr_columns;
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::limit::LimitStream;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties, StatisticsArgs,
};
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext, PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::PhysicalExprNode;
use futures::{TryStreamExt, stream};
use prost::Message;

use restate_storage_query_api::ordering::OrderFunction;
use restate_types::GenerationalNodeId;
use restate_types::config::Configuration;
use restate_types::identifiers::{PartitionId, PartitionKey};
use restate_types::partition_table::Partition;
use restate_types::sharding::KeyRange;
use restate_util_string::ReString;

use crate::access::{
    Access, IndexCandidate, IndexRead, PrimaryKeys, PrimaryRead, RuleBased, SortedColumn,
    Surroundings, select_access_with,
};
use crate::order_key::order_key;
use crate::placement::PartitionPlacement;
use crate::selection::Domain;
use crate::source_registry::{
    PartitionLocation, PartitionSourceDescriptor, SourceOrder, SourceOrders, SourceRegistry,
    SourceTerm,
};
use crate::statistics::estimate_source_statistics;
use crate::table_providers::{
    IndexCandidates, PartitionReadContext, PreparedPartitionRead, ProjectedColumns, ReadMetrics,
    Scan, ScanInstead, ScanPartition,
};
use crate::{decode_schema, encode_schema};

use super::demand::{Demands, JoinInputs, RowBounds};
use super::emission;
use super::scalar_lookups::{ScalarLookup, ScalarLookupExec};
use super::scalars::{ScalarScopes, ScalarSlotExec, ScalarSlotProto};

#[cfg(test)]
#[path = "source_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "partition_read_tests.rs"]
mod partition_read_tests;

#[path = "partition_reads.rs"]
mod partition_reads;
#[path = "shard_joins.rs"]
mod shard_joins;
pub(crate) use partition_reads::PartitionReadExec;
use partition_reads::PartitionReadsProto;

#[derive(Debug, Clone, Copy, bilrost::Message)]
struct PartitionScan {
    #[bilrost(1)]
    partition: PartitionId,
}

#[derive(Debug, Clone, bilrost::Message)]
struct PrimaryLookup {
    #[bilrost(1)]
    partition: PartitionId,
    #[bilrost(tag(2), encoding(restate_encoding::Arced))]
    keys: Arc<PrimaryKeys>,
}

#[derive(Debug, Clone, bilrost::Message)]
struct PartitionWork<T> {
    #[bilrost(1)]
    placement: PartitionPlacement,
    // One source partition per storage partition. Scan bounds and navigation are
    // prepared by the owner from the predicate, never serialized as range work.
    #[bilrost(2)]
    reads: Vec<T>,
}

impl<T> PartitionWork<T> {
    fn from_reads(placement: PartitionPlacement, reads: Vec<T>) -> Self {
        Self { placement, reads }
    }

    fn fmt_summary(&self, f: &mut Formatter, partition: impl Fn(&T) -> PartitionId) -> fmt::Result {
        let mut partitions: Vec<_> = self.reads.iter().map(partition).collect();
        partitions.sort_unstable();
        partitions.dedup();
        write!(f, ", partitions={partitions:?}, reads={}", self.reads.len(),)
    }

    fn validate(&self, partition: impl Fn(&T) -> PartitionId) -> Result<usize> {
        if self.reads.is_empty() {
            return plan_err!("storage source has no partitions");
        }
        let mut partitions = BTreeSet::new();
        if self
            .reads
            .iter()
            .any(|read| !partitions.insert(partition(read)))
        {
            return plan_err!("storage source contains duplicate partitions");
        }
        Ok(self.reads.len())
    }
}

/// Partition reads through one of the source's complete indexes. Workers derive
/// each index's restriction from the shipped predicate.
///
/// The contract, for every worker version that reads this:
/// - every candidate can answer the query: its restriction holds every row the
///   predicate can match, and the predicate is checked on every row it returns;
/// - every candidate returns each partition's rows in the order of the first,
///   the order the plan above relies on, or the first has none;
/// - a partition may read any candidate usable on its snapshot, or scan, keeping
///   that order by sorting under `bound`;
/// - the list is the planner's preference, most preferred first.
///
/// A worker of this version reads the first candidate it knows that is usable on
/// its snapshot (`IndexCandidates`); a later one may choose by its own estimates
/// instead.
#[derive(Debug, Clone, bilrost::Message)]
struct IndexWork {
    #[bilrost(2)]
    work: PartitionWork<PartitionScan>,
    /// How many rows a partition that can't keep the order keeps, sorted: the
    /// query's bound, proven where the partition's predicate is every condition
    /// above it. Unbounded otherwise.
    #[bilrost(4)]
    bound: Option<u64>,
    /// The candidate indexes, each with the order of its read: the index's
    /// declared order, or its exact reverse for a read backwards, except that a
    /// never-NULL column's null placement follows the query
    /// ([`Delivered::never_null`](crate::access::Delivered::never_null)). The
    /// worker reads in the direction this order says ([`IndexRead::direction`]).
    /// Never empty.
    #[bilrost(5)]
    candidates: Vec<IndexCandidate>,
}

impl IndexWork {
    /// The order every partition's rows come in: the first candidate's.
    fn ordering(&self) -> &[SortedColumn] {
        self.candidates
            .first()
            .map_or(&[], |candidate| candidate.ordering.as_slice())
    }
}

/// Workers that predate a variant decode it as `Unknown` and fail the query.
#[derive(Debug, Clone, bilrost::Message, bilrost::Oneof)]
enum SourceWork {
    Unknown,
    #[bilrost(1)]
    TableScan(PartitionWork<PartitionScan>),
    #[bilrost(2)]
    Node(()),
    #[bilrost(3)]
    MultiGet(PartitionWork<PrimaryLookup>),
    #[bilrost(4)]
    IndexScan(IndexWork),
}

impl SourceWork {
    /// Partition scans of table and index work.
    fn scans(&self) -> Option<&PartitionWork<PartitionScan>> {
        match self {
            Self::TableScan(work) | Self::IndexScan(IndexWork { work, .. }) => Some(work),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, bilrost::Message)]
struct SourceDescriptor {
    #[bilrost(1)]
    table: ReString,
    #[bilrost(2)]
    owner: Option<GenerationalNodeId>,
    #[bilrost(3)]
    work: SourceWork,
    /// A primary-key scan's columns, in order, for workers that predate
    /// `orders` ([`SourceOrders::columns`]).
    #[bilrost(4)]
    ordering: Vec<String>,
    #[bilrost(5)]
    limit: Option<u64>,
    /// The orders of key-ordered reads ([`SourceOrders`]). A worker that predates
    /// them ignores them; rows come in key order either way.
    #[bilrost(6)]
    orders: Vec<SourceOrder>,
    /// The partition keys a JOIN admits from this read, in ascending ranges;
    /// empty for every key. Rows of other keys can't match the JOIN's other
    /// input ([`shard_joins::restrict_join_keys`]), so the read may skip them.
    /// Apart from the predicate, which alone chooses the access and allows
    /// lookups; a worker that predates it reads every key, and the JOIN drops
    /// the rows.
    #[bilrost(7)]
    restriction: Vec<KeyRange>,
}

impl SourceDescriptor {
    /// The orders of key-ordered reads; from a coordinator that predates them, the
    /// plain column order it sent.
    fn orders(&self) -> SourceOrders {
        if self.orders.is_empty() && !self.ordering.is_empty() {
            let terms = self.ordering.iter().map(|column| SourceTerm {
                column: column.clone(),
                function: None,
                never_null: false,
            });
            return SourceOrders(vec![SourceOrder {
                terms: terms.collect(),
            }]);
        }
        SourceOrders(self.orders.clone())
    }
}

#[derive(Debug, Clone)]
enum LocalBinding {
    Partition {
        manager: SourceRegistry,
        placement: PartitionPlacement,
        reads: Arc<[BoundPartitionRead]>,
    },
    Node(Arc<dyn Scan>),
}

#[derive(Debug)]
struct BoundPartitionRead {
    partition: PartitionId,
    requested_keys: usize,
    read: Arc<dyn PreparedPartitionRead>,
}

/// Shared source metadata and resources, not an execution operator or access selector.
#[derive(Debug, Clone)]
struct SourcePlan {
    descriptor: SourceDescriptor,
    schema: SchemaRef,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    /// Dynamic filters a hash join or a Top-K above pushed into this source
    /// ([`DynamicFilterPhysicalExpr`]): conditions found while the query runs,
    /// such as the keys a join's build side holds. Kept apart from the
    /// planning-time `predicate`, which prepares the read; each only ever drops
    /// rows the operator that published it discards, so the source checks them
    /// on every row it emits, after its fetch.
    dynamic: Vec<Arc<dyn PhysicalExpr>>,
    properties: Arc<PlanProperties>,
    binding: Option<LocalBinding>,
    metrics: ExecutionPlanMetricsSet,
    // Coordinator planning hints. Serialized tasks already have their join order
    // fixed, so workers can decode the existing wire format with unknown estimates.
    statistics: Arc<Statistics>,
    planning: Option<ScanPlanning>,
}

#[derive(Debug, Clone)]
struct ScanPlanning {
    source: PartitionSourceDescriptor,
    local: bool,
    /// The source's partitions as the provider read them. A shard-local JOIN
    /// requires both inputs' snapshots to agree, so that a split between two
    /// provider reads cannot place matching keys in different partitions.
    topology: Arc<[(PartitionId, Partition)]>,
    // Topology metadata is only needed to group complete primary keys. Scan
    // execution receives partition identities and the original predicate.
    partitions: Vec<(PartitionId, Partition)>,
    /// The partition keys the predicate allows, before their resolution to
    /// `partitions`: what this read can offer a JOIN's other input. `None` for
    /// sources sharded by partition ID.
    candidates: Option<Domain<PartitionKey>>,
}

#[derive(Debug)]
pub(crate) struct TableScanExec(SourcePlan);

#[derive(Debug)]
pub(crate) struct MultiGetExec(SourcePlan);

#[derive(Debug)]
pub(crate) struct IndexScanExec(SourcePlan);

#[derive(Debug)]
pub(crate) struct NodeScanExec(SourcePlan);

impl TableScanExec {
    /// Providers create query-specific plans. The first physical rule selects
    /// access and placement before ordering/distribution enforcement can rely on
    /// the resulting properties.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn for_query(
        source: PartitionSourceDescriptor,
        topology: Arc<[(PartitionId, Partition)]>,
        partitions: Vec<(PartitionId, Partition)>,
        placement: PartitionPlacement,
        schema: SchemaRef,
        statistics: Arc<Statistics>,
        orders: SourceOrders,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        limit: Option<usize>,
        local: bool,
        candidates: Option<Domain<PartitionKey>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // The placeholder advertises the same partition count as the access
        // leaves produced by the first physical rule, before primary-key pruning.
        let work = PartitionWork::from_reads(
            placement,
            partitions
                .iter()
                .map(|(partition, _)| PartitionScan {
                    partition: *partition,
                })
                .collect(),
        );
        let descriptor = SourceDescriptor {
            table: source.table.clone(),
            owner: None,
            work: SourceWork::TableScan(work),
            ordering: orders.columns(),
            limit: limit.map(|l| l as u64),
            orders: orders.0,
            restriction: Vec::new(),
        };
        let mut plan = SourcePlan::new(descriptor, schema, predicate, None, Some(statistics))?;
        plan.planning = Some(ScanPlanning {
            source,
            local,
            topology,
            partitions,
            candidates,
        });
        Ok(Arc::new(Self(plan)))
    }
}

/// Static access selection is a physical rewrite, before owner-stage lowering.
/// Residual FilterExec nodes remain in the plan, including unsupported conjuncts.
/// The same selection applies to ordinary and shard-JOIN inputs.
#[derive(Debug)]
pub(crate) struct PrimaryAccessRule;

impl PhysicalOptimizerRule for PrimaryAccessRule {
    fn name(&self) -> &str {
        "restate_primary_access"
    }
    fn schema_check(&self) -> bool {
        true
    }
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Before grouping, which leaves bounded inputs alone: a bounded input still
        // narrows the other.
        let plan = plan
            .transform_up(shard_joins::restrict_join_keys)?
            .data
            .transform_down(|plan| shard_joins::group_join(plan, config))?
            .data;
        // While the planner's bounded sorts still sit above their sources.
        let demands = Demands::of(&plan);
        let join_inputs = JoinInputs::of(&plan);
        let bounds = RowBounds::of(&plan);
        plan.transform_up(|plan| {
            let demand = demands.on(plan.as_ref());
            let join_input = join_inputs.contains(plan.as_ref());
            let bounded = bounds.contains(plan.as_ref());
            let Some(scan) = plan.downcast_ref::<TableScanExec>() else {
                return Ok(Transformed::no(plan));
            };
            let Some(planning) = &scan.0.planning else {
                return Ok(Transformed::no(plan));
            };
            let SourceWork::TableScan(work) = &scan.0.descriptor.work else {
                unreachable!("table scan planning")
            };
            let access = select_access_with(
                &RuleBased,
                &planning.source,
                scan.0.predicate.as_ref(),
                demand,
                &scan.0.schema,
                Surroundings {
                    join_input,
                    merges: false,
                    limited: bounded || scan.0.descriptor.limit.is_some(),
                },
            )
            .map_err(external)?;
            Ok(Transformed::yes(plan_partition_access(
                planning.source.table.clone(),
                &planning.source.manager,
                planning.partitions.clone(),
                work.placement,
                Arc::clone(&scan.0.schema),
                Arc::clone(&scan.0.statistics),
                scan.0.descriptor.orders(),
                scan.0.predicate.clone(),
                scan.0.descriptor.limit.map(|l| l as usize),
                access,
                planning.local,
                config.execution.target_partitions,
                &scan.0.descriptor.restriction,
            )?))
        })
        .and_then(|result| {
            result.data.transform_up(|plan| {
                partition_reads::group_sources(plan, config.execution.target_partitions)
            })
        })
        .map(|result| result.data)
    }
}

/// Group each physical source by owner, retaining explicit storage partition IDs.
/// PartitionReadExec owns admission of each partition's scope.
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_partition_access(
    table: ReString,
    manager: &SourceRegistry,
    partitions: Vec<(PartitionId, Partition)>,
    placement: PartitionPlacement,
    schema: SchemaRef,
    statistics: Arc<Statistics>,
    orders: SourceOrders,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    limit: Option<usize>,
    access: Access,
    local: bool,
    parallelism: usize,
    restriction: &[KeyRange],
) -> Result<Arc<dyn ExecutionPlan>> {
    let total_partitions = partitions.len();
    let keys = match &access {
        Access::Primary(keys) => Some(keys),
        _ => None,
    };
    let mut owners: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (partition, metadata) in partitions {
        // A JOIN's restriction leaves no row of a partition outside it.
        if !restriction.is_empty()
            && !restriction
                .iter()
                .any(|range| range.intersect(&metadata.key_range).is_some())
        {
            continue;
        }
        let selected = keys.and_then(|keys| keys.within(metadata.key_range));
        if keys.is_some() && selected.is_none() {
            continue;
        }
        let owner = if local {
            None
        } else {
            Some(
                manager
                    .partition_owner(partition, placement)
                    .map_err(external)?,
            )
        };
        owners.entry(owner).or_default().push((partition, selected));
    }
    if owners.is_empty() {
        return Ok(Arc::new(EmptyExec::new(schema)));
    }
    let plans = owners
        .into_iter()
        .map(|(owner, reads)| {
            let count = reads.len();
            let max_rows = keys.map(|_| {
                reads
                    .iter()
                    .map(|(_, keys)| keys.as_ref().expect("selected keys").len())
                    .sum()
            });
            let statistics = estimate_source_statistics(
                &statistics,
                count as f64 / total_partitions as f64,
                max_rows,
            )?;
            let scans = |reads: Vec<(PartitionId, Option<PrimaryKeys>)>| {
                PartitionWork::from_reads(
                    placement,
                    reads
                        .into_iter()
                        .map(|(partition, _)| PartitionScan { partition })
                        .collect(),
                )
            };
            let work = match &access {
                Access::Primary(_) => SourceWork::MultiGet(PartitionWork::from_reads(
                    placement,
                    reads
                        .into_iter()
                        .map(|(partition, keys)| PrimaryLookup {
                            partition,
                            keys: Arc::new(keys.expect("selected primary keys")),
                        })
                        .collect(),
                )),
                Access::Scan => SourceWork::TableScan(scans(reads)),
                Access::Index { candidates, bound } => SourceWork::IndexScan(IndexWork {
                    work: scans(reads),
                    bound: bound.map(|bound| bound as u64),
                    candidates: candidates.clone(),
                }),
            };
            let descriptor = SourceDescriptor {
                table: table.clone(),
                owner,
                work,
                ordering: orders.columns(),
                limit: limit.map(|l| l as u64),
                orders: orders.0.clone(),
                restriction: restriction.to_vec(),
            };
            let source = SourcePlan::new(
                descriptor,
                Arc::clone(&schema),
                predicate.clone(),
                local.then_some(manager),
                Some(statistics),
            )?
            .into_plan();
            Ok(
                Arc::new(PartitionReadExec::new(vec![source], parallelism, None)?)
                    as Arc<dyn ExecutionPlan>,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    UnionExec::try_new(plans)
}

fn external(error: anyhow::Error) -> DataFusionError {
    // The ordinary anyhow-to-Box conversion hides the underlying type from
    // downcasting, which would erase admission metadata before transport.
    DataFusionError::External(error.reallocate_into_boxed_dyn_error_without_backtrace())
}

impl NodeScanExec {
    pub(crate) fn for_node(
        table: ReString,
        owner: GenerationalNodeId,
        schema: SchemaRef,
        limit: Option<usize>,
        statistics: Option<Arc<Statistics>>,
    ) -> Result<Self> {
        Ok(Self(SourcePlan::new(
            SourceDescriptor {
                table,
                owner: Some(owner),
                work: SourceWork::Node(()),
                ordering: Vec::new(),
                limit: limit.map(|l| l as u64),
                orders: Vec::new(),
                restriction: Vec::new(),
            },
            schema,
            None,
            None,
            statistics,
        )?))
    }
}

impl SourcePlan {
    fn new(
        descriptor: SourceDescriptor,
        schema: SchemaRef,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        manager: Option<&SourceRegistry>,
        statistics: Option<Arc<Statistics>>,
    ) -> Result<Self> {
        match &descriptor.work {
            SourceWork::TableScan(work) | SourceWork::IndexScan(IndexWork { work, .. }) => {
                work.validate(|read| read.partition)?
            }
            SourceWork::MultiGet(work) => {
                let count = work.validate(|read| read.partition)?;
                for lookup in &work.reads {
                    lookup.keys.validate().map_err(external)?;
                }
                count
            }
            SourceWork::Node(()) => 1,
            SourceWork::Unknown => return plan_err!("unknown query source scope"),
        };
        let binding = manager
            .map(|manager| {
                if descriptor
                    .owner
                    .is_some_and(|owner| owner != manager.node_id())
                {
                    return exec_err!("storage task delivered to the wrong owner");
                }
                match &descriptor.work {
                    SourceWork::Node(()) => manager
                        .local_node_scanner(&descriptor.table)
                        .map(LocalBinding::Node)
                        .ok_or_else(|| {
                            datafusion::common::exec_datafusion_err!(
                                "local node source '{}' is unavailable",
                                descriptor.table
                            )
                        }),
                    SourceWork::TableScan(work) | SourceWork::IndexScan(IndexWork { work, .. }) => {
                        Self::bind_partition(
                            manager,
                            &descriptor.table,
                            work.placement,
                            &descriptor.work,
                            &schema,
                            &predicate,
                            descriptor.limit,
                            &descriptor.restriction,
                        )
                    }
                    SourceWork::MultiGet(work) => Self::bind_partition(
                        manager,
                        &descriptor.table,
                        work.placement,
                        &descriptor.work,
                        &schema,
                        &predicate,
                        descriptor.limit,
                        &descriptor.restriction,
                    ),
                    SourceWork::Unknown => plan_err!("unknown query source scope"),
                }
            })
            .transpose()?;
        // Key-ordered reads (scans and lookups) declare every order they deliver;
        // they always keep them, so they never need the fallback sort below, which
        // sorts by the first order only. Index reads declare their single index
        // order.
        let orderings = match &descriptor.work {
            SourceWork::TableScan(_) | SourceWork::MultiGet(_) => {
                key_orderings(&descriptor.orders(), &schema)
            }
            // An index read's order is its own, up to the first unprojected column.
            SourceWork::IndexScan(index) => vec![
                index
                    .ordering()
                    .iter()
                    .map_while(|column| {
                        Some(PhysicalSortExpr {
                            expr: col(&column.name, &schema).ok()?,
                            options: SortOptions {
                                descending: column.descending,
                                nulls_first: column.nulls_first,
                            },
                        })
                    })
                    .collect(),
            ],
            _ => vec![],
        };
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new_with_orderings(Arc::clone(&schema), orderings),
                // Concrete sources are single-partition templates. The enclosing
                // PartitionReadExec supplies partition identity and resources.
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        let statistics = statistics.unwrap_or_else(|| Arc::new(Statistics::new_unknown(&schema)));
        if statistics.column_statistics.len() != schema.fields().len() {
            return plan_err!("source statistics do not match the projected schema");
        }
        Ok(Self {
            descriptor,
            schema,
            predicate,
            dynamic: Vec::new(),
            properties,
            binding,
            metrics: ExecutionPlanMetricsSet::new(),
            statistics,
            planning: None,
        })
    }

    /// The read of `work`'s candidates this worker knows, prepared once:
    /// [`IndexCandidates`] chooses among several per partition. A worker that
    /// knows none of them scans, and the engine sorts the rows ([`ScanInstead`]).
    fn prepare_candidates(
        reader: &Arc<dyn ScanPartition>,
        work: &IndexWork,
        prepare: impl Fn(PrimaryRead) -> Result<Arc<dyn PreparedPartitionRead>>,
    ) -> Result<Arc<dyn PreparedPartitionRead>> {
        let mut reads = work
            .candidates
            .iter()
            .filter(|candidate| reader.supports_index(&candidate.index))
            .map(|candidate| {
                prepare(PrimaryRead::Index(
                    IndexRead::new(
                        candidate.index.clone(),
                        candidate.ordering.as_slice().into(),
                    )
                    .with_max_share(candidate.max_share)
                    .with_sorted_fetch(candidate.sorted_fetch)
                    .with_scan_dense_key(candidate.scan_dense_key),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(match reads.len() {
            0 => Arc::new(ScanInstead(prepare(PrimaryRead::Scan)?)),
            1 => reads.pop().expect("one read"),
            _ => Arc::new(IndexCandidates(reads)),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn bind_partition(
        manager: &SourceRegistry,
        table: &str,
        placement: PartitionPlacement,
        work: &SourceWork,
        schema: &SchemaRef,
        predicate: &Option<Arc<dyn PhysicalExpr>>,
        limit: Option<u64>,
        restriction: &[KeyRange],
    ) -> Result<LocalBinding> {
        let Some(reader) = manager.local_partition_scanner(table) else {
            return exec_err!("local query source '{table}' is unavailable");
        };
        if reader.requires_leader() && !placement.require_leader {
            return exec_err!("local query source has incompatible placement requirements");
        }
        if matches!(work, SourceWork::MultiGet(_)) && !reader.supports_primary_lookup() {
            return exec_err!("local query source has incompatible primary lookup capability");
        }
        // A read takes the source's limit only if it always keeps the order the
        // limit is for. An index read can scan instead, out of order, where the
        // index isn't usable on the partition, such as while it is built: its
        // first rows are then any rows, and only the sort that follows, under
        // the fallback's bound, keeps the right ones. The source's own fetch
        // still ends an index read in order.
        let limit = match work {
            SourceWork::IndexScan(_) => None,
            _ => limit.map(|limit| limit as usize),
        };
        // A JOIN's restriction narrows scans and index reads; lookups read their
        // keys alone.
        let prepare = |access: PrimaryRead| {
            Arc::clone(&reader)
                .prepare_read_within(
                    access,
                    Arc::clone(schema),
                    predicate.clone(),
                    limit,
                    restriction,
                )
                .map_err(external)
        };
        // Scans prepare once from the predicate and share it across partitions;
        // lookups prepare each partition's keys.
        let (shared, mut requests): (Option<Arc<dyn PreparedPartitionRead>>, Vec<_>) = match work {
            SourceWork::TableScan(work) => (
                Some(prepare(PrimaryRead::Scan)?),
                work.reads
                    .iter()
                    .map(|read| (read.partition, None))
                    .collect(),
            ),
            SourceWork::IndexScan(index) => (
                Some(Self::prepare_candidates(&reader, index, prepare)?),
                index
                    .work
                    .reads
                    .iter()
                    .map(|read| (read.partition, None))
                    .collect(),
            ),
            SourceWork::MultiGet(work) => (
                None,
                work.reads
                    .iter()
                    .map(|lookup| (lookup.partition, Some(Arc::clone(&lookup.keys))))
                    .collect(),
            ),
            _ => return plan_err!("partition binding requires partition work"),
        };
        requests.sort_unstable_by_key(|(partition, _)| *partition);
        let reads = requests
            .into_iter()
            .map(|(partition, keys)| {
                Ok(BoundPartitionRead {
                    partition,
                    requested_keys: keys.as_ref().map_or(0, |keys| keys.len()),
                    read: match (&shared, keys) {
                        (Some(shared), _) => Arc::clone(shared),
                        (None, Some(keys)) => prepare(PrimaryRead::MultiGet(keys))?,
                        (None, None) => return plan_err!("a lookup without keys"),
                    },
                })
            })
            .collect::<Result<Arc<[_]>>>()?;
        Ok(LocalBinding::Partition {
            manager: manager.clone(),
            placement,
            reads,
        })
    }

    fn into_plan(self) -> Arc<dyn ExecutionPlan> {
        match self.descriptor.work {
            SourceWork::TableScan(_) => Arc::new(TableScanExec(self)),
            SourceWork::MultiGet(_) => Arc::new(MultiGetExec(self)),
            SourceWork::IndexScan(_) => Arc::new(IndexScanExec(self)),
            SourceWork::Node(()) => Arc::new(NodeScanExec(self)),
            SourceWork::Unknown => unreachable!("validated source work"),
        }
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Self> {
        let mut source = self.clone();
        source.descriptor.limit = self
            .descriptor
            .limit
            .into_iter()
            .chain(limit.map(|limit| limit as u64))
            .min();
        if source.descriptor.limit != self.descriptor.limit
            && let Some(LocalBinding::Partition {
                manager, placement, ..
            }) = &self.binding
        {
            source.binding = Some(
                Self::bind_partition(
                    manager,
                    &source.descriptor.table,
                    *placement,
                    &source.descriptor.work,
                    &source.schema,
                    &source.predicate,
                    source.descriptor.limit,
                    &source.descriptor.restriction,
                )
                .ok()?,
            );
        }
        Some(source)
    }

    /// How this source reads the rows a complete dynamic filter admits, if it
    /// can: a scan of a whole partition, without conditions of its own, reads the
    /// keys the filter names by key, if its source reads by primary key, or
    /// narrows its scan to the filter's conditions otherwise ([`Keyed`]). A scan
    /// with conditions may already read only a few of the partition's rows, such
    /// as one virtual object's, fewer than the join's keys: it never reads by
    /// key, and narrows only to a short list ([`DynamicLookup::keyed`]). A scan
    /// with a limit keeps its read, and checks the filter on every row: the limit
    /// takes the first rows of the scan, where a read by key would take the first
    /// of the rows that match.
    ///
    /// An index read compared with the rows of the one partition key its query
    /// pins, in no order and without a bound ([`IndexUse::Compared`]), is
    /// replaced the same way, by its scan narrowed to a short list, but only to
    /// one that names the source's primary keys: invocations by ID, which the
    /// scan finds within the pinned key one by one. A list of service names, say,
    /// narrows nothing there, and the index read may well read fewer rows.
    ///
    /// [`IndexUse::Compared`]: crate::access::IndexUse::Compared
    fn dynamic_lookup(&self, manager: &SourceRegistry) -> Option<DynamicLookup> {
        if self.dynamic.is_empty() || self.descriptor.limit.is_some() {
            return None;
        }
        let names_keys = match &self.descriptor.work {
            SourceWork::TableScan(_) => None,
            SourceWork::IndexScan(IndexWork {
                bound: None,
                candidates,
                ..
            }) if candidates
                .first()
                .is_some_and(|read| read.scan_dense_key && read.ordering.is_empty()) =>
            {
                Some(manager.primary_access(&self.descriptor.table)?)
            }
            _ => return None,
        };
        Some(DynamicLookup {
            filters: self.dynamic.clone(),
            select: match (&self.predicate, names_keys) {
                (None, None) => manager.primary_access(&self.descriptor.table),
                _ => None,
            },
            names_keys,
            predicate: self.predicate.clone(),
            reader: manager.local_partition_scanner(&self.descriptor.table)?,
            schema: Arc::clone(&self.schema),
            restriction: self.descriptor.restriction.clone(),
        })
    }

    /// Takes the dynamic filters among the `filters` the last filter pushdown
    /// offers: a hash join's keys, a Top-K's threshold. Each is rebound to the
    /// source's columns by name, as V1's sources do. `None` if it took none.
    ///
    /// Every filter is reported as not pushed down, so that the operators above
    /// keep checking them: a source sees a dynamic filter's updates only from
    /// its next batch on, and drops nothing until it is published.
    ///
    /// Takes each filter once: the pushdown that runs again once a stage's plan
    /// is final offers again the filters of the operators it didn't rebuild,
    /// such as a partial `max` aggregate's.
    ///
    /// Takes none with `admin.query-engine.disable-dynamic-filters`: joins then
    /// attach none either, as before.
    fn accept_dynamic_filters(
        &self,
        phase: FilterPushdownPhase,
        filters: impl IntoIterator<Item = Arc<dyn PhysicalExpr>>,
        options: &ConfigOptions,
    ) -> Result<(Vec<PushedDown>, Option<Self>)> {
        let enabled = dynamic_filters_enabled(options);
        let mut accepted = Vec::new();
        let mut pushed = Vec::new();
        let held = |filters: &[Arc<dyn PhysicalExpr>], id: Option<u64>| {
            id.is_some_and(|id| filters.iter().any(|held| held.expression_id() == Some(id)))
        };
        for filter in filters {
            if enabled
                && phase == FilterPushdownPhase::Post
                && filter.downcast_ref::<DynamicFilterPhysicalExpr>().is_some()
                && !held(&self.dynamic, filter.expression_id())
                && !held(&accepted, filter.expression_id())
            {
                accepted.push(reassign_expr_columns(filter, &self.schema)?);
            }
            pushed.push(PushedDown::No);
        }
        if accepted.is_empty() {
            return Ok((pushed, None));
        }
        let mut source = self.clone();
        source.dynamic.extend(accepted);
        Ok((pushed, Some(source)))
    }

    /// What a partition read checks before it emits a row: the scan's whole
    /// planning-time predicate, if all of it is in the safe subset
    /// ([`emission`]), else nothing. Only for table and index scans without a
    /// source fetch. A fetch reaches a source only where no condition above it
    /// remains to check, so its rows need no filter; a table scan's reader also
    /// stops after that many raw rows, which a later filter couldn't make up
    /// for.
    pub(super) fn emission_filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        if self.descriptor.limit.is_some()
            || !matches!(
                self.descriptor.work,
                SourceWork::TableScan(_) | SourceWork::IndexScan(_)
            )
        {
            return None;
        }
        emission::emission_filter(self.predicate.as_ref()?, &self.schema)
    }

    fn execute(&self, lane: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let rows = self.read(lane, context)?;
        // After the fetch: a dynamic filter drops only rows its publisher would
        // discard, so it can't change which rows the fetch should have kept.
        Ok(self
            .dynamic
            .iter()
            .fold(rows, |rows, filter| filtered(rows, Arc::clone(filter))))
    }

    /// The rows the source reads, before its dynamic filters.
    fn read(&self, lane: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let Some(binding) = &self.binding else {
            return exec_err!("unbound owner-only storage scan reached the coordinator");
        };
        let (manager, placement, reads) = match binding {
            LocalBinding::Node(reader) => {
                if lane != 0 {
                    return exec_err!("invalid node scan lane {lane}");
                }
                let stream = reader.scan(
                    Arc::clone(&self.schema),
                    &[],
                    context.session_config().batch_size(),
                    self.descriptor.limit.map(|l| l as usize),
                );
                return Ok(Box::pin(LimitStream::new(
                    stream,
                    0,
                    self.descriptor.limit.map(|l| l as usize),
                    BaselineMetrics::new(&self.metrics, lane),
                )));
            }
            LocalBinding::Partition {
                manager,
                placement,
                reads,
            } => (manager.clone(), *placement, reads),
        };
        if lane != 0 {
            return exec_err!("invalid partition source lane {lane}");
        }
        let scope = context
            .session_config()
            .get_extension::<PartitionReadContext>()
            .ok_or_else(|| {
                datafusion::common::exec_datafusion_err!(
                    "partition source has no admitted execution scope"
                )
            })?;
        let Ok(index) = reads.binary_search_by_key(&scope.partition_id(), |read| read.partition)
        else {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream::empty(),
            )));
        };
        let read = &reads[index];
        let partition = read.partition;
        let prepared = Arc::clone(&read.read);
        let num_keys = read.requested_keys;
        let metrics = BaselineMetrics::new(&self.metrics, lane);
        // A safe source fetch also bounds the batch target. Zero fetches are
        // short-circuited by the stream; readers still require a positive size.
        let batch_size = context.session_config().batch_size().min(
            self.descriptor
                .limit
                .map_or(usize::MAX, |limit| limit as usize)
                .max(1),
        );
        let compute = metrics.elapsed_compute().clone();
        let leaf_metrics = self.metrics.clone();
        let requests = MetricBuilder::new(&self.metrics).counter("storage_requests", lane);
        let requested_keys = MetricBuilder::new(&self.metrics).counter("requested_keys", lane);
        let ordering = self.properties.output_ordering().cloned();
        // The fallback sort below restores the first order only.
        let orders = self.properties.equivalence_properties().oeq_class().len();
        let predicate = self.predicate.clone();
        let emission = self.emission_filter();
        let read_rows = MetricBuilder::new(&self.metrics).counter("read_rows", lane);
        let bound = match &self.descriptor.work {
            SourceWork::IndexScan(IndexWork { bound, .. }) => bound.map(|bound| bound as usize),
            _ => None,
        };
        let lookup = self.dynamic_lookup(&manager);
        let dynamic_lookups = MetricBuilder::new(&self.metrics).counter("dynamic_lookups", lane);
        let schema = Arc::clone(&self.schema);
        let stream = stream::once(async move {
            if !matches!(
                manager
                    .get_partition_target_node(partition, placement)
                    .map_err(external)?,
                PartitionLocation::Local
            ) {
                return exec_err!("storage ownership changed for partition {partition}");
            }
            // A hash join above has read its build side before it reads this one:
            // if it published the keys that can match, read those, by key or by a
            // scan narrowed to them.
            let (prepared, num_keys) = match (&lookup, &scope.snapshot) {
                (Some(lookup), Some(snapshot)) => {
                    match lookup.keyed(snapshot.partition_key_range())? {
                        Keyed::Scan => (prepared, num_keys),
                        Keyed::Nothing => {
                            dynamic_lookups.add(1);
                            let rows: SendableRecordBatchStream =
                                Box::pin(RecordBatchStreamAdapter::new(schema, stream::empty()));
                            return Ok(rows);
                        }
                        Keyed::Keys(read, keys) => {
                            dynamic_lookups.add(1);
                            (read, keys)
                        }
                        Keyed::Narrowed(read) => {
                            dynamic_lookups.add(1);
                            (read, num_keys)
                        }
                    }
                }
                _ => (prepared, num_keys),
            };
            requests.add(1);
            requested_keys.add(num_keys);
            let scope = scope
                .as_ref()
                .clone()
                .with_memory_pool(Arc::clone(&context.runtime_env().memory_pool));
            let metrics = ReadMetrics::new(compute, &leaf_metrics, lane);
            let Some(ordering) = ordering else {
                let rows = prepared
                    .execute(scope, batch_size, metrics)
                    .map_err(external)?;
                return Ok(counted(rows, read_rows));
            };
            let (rows, in_order) = prepared
                .execute_in_order(scope, batch_size, metrics)
                .map_err(external)?;
            let rows = counted(rows, read_rows);
            // A read that can't keep its declared order on this snapshot, such as
            // an index read that scans instead, is sorted before it's emitted.
            // Sorting restores one order: a read that declares several must keep
            // them, or the plan would trust the others wrongly.
            if in_order.await {
                Ok(rows)
            } else if orders > 1 {
                exec_err!("a read declaring several orders came out of order")
            } else {
                sorted(rows, predicate, ordering, bound, context)
            }
        })
        .try_flatten();
        let rows = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        ));
        // Enforce the physical fetch contract even for registered readers that
        // treat their limit as a hint. Readers of table scans and lookups also
        // stop materializing at the bound, rather than relying on cancellation
        // after a full batch. An index read takes no bound (`bind_partition`):
        // it ends here, a batch or so past it, its batches capped at the fetch.
        // The fetch counts emitted rows, so it follows the emission filter.
        Ok(Box::pin(LimitStream::new(
            match emission {
                Some(filter) => filtered(rows, filter),
                None => rows,
            },
            0,
            self.descriptor.limit.map(|l| l as usize),
            metrics,
        )))
    }
}

/// A table scan's alternative read, of the rows a complete dynamic filter
/// admits: by primary key, of the keys the filter names, or a scan narrowed to
/// the filter's conditions where they name no complete keys. A hash join
/// publishes its build side's keys as such a filter, an `IN` list when they are
/// few (DataFusion's `hash_join_inlist_pushdown_max_distinct_values`), before
/// it reads its probe side; every probe row with another key would be dropped
/// by the join.
struct DynamicLookup {
    filters: Vec<Arc<dyn PhysicalExpr>>,
    /// The source's primary access, for a scan without conditions of its own.
    select: Option<crate::access::SelectPrimary>,
    /// For a read that isn't a scan, the source's primary access, which must
    /// find complete keys in a filter for the scan narrowed to it to replace
    /// the read.
    names_keys: Option<crate::access::SelectPrimary>,
    /// The scan's own conditions, which a narrowed scan keeps.
    predicate: Option<Arc<dyn PhysicalExpr>>,
    reader: Arc<dyn ScanPartition>,
    schema: SchemaRef,
    /// The partition keys a JOIN admits ([`SourceDescriptor::restriction`]),
    /// which a scan narrowed to the filters' conditions keeps.
    restriction: Vec<KeyRange>,
}

/// How a table scan with dynamic filters reads a partition.
enum Keyed {
    /// As planned: no filter is complete yet.
    Scan,
    /// Nothing: a filter names keys, none of them in the partition.
    Nothing,
    /// The keys a filter names in the partition, by primary key, and how many.
    Keys(Arc<dyn PreparedPartitionRead>, usize),
    /// The scan, narrowed to the complete filters' conditions, which name no
    /// complete keys, and to its own: journal entries by the invocations a
    /// join's build side holds, say, which the journal reads by invocation, as
    /// it would for the same condition in the query.
    Narrowed(Arc<dyn PreparedPartitionRead>),
}

impl DynamicLookup {
    /// The read of the partition of `range`. Only a complete filter counts: an
    /// incomplete one may still admit more keys. A filter the source's primary
    /// access can't read complete keys from narrows the scan to its conditions,
    /// as far as the table can read by them: a hash table lookup for a large
    /// build side, for one, only by its bounds. Every row is still checked
    /// against the filters.
    ///
    /// A scan with conditions of its own narrows to them and a filter's
    /// conditions both, as the table would read the same conditions in a query,
    /// and only to a filter that lists at most [`MAX_NARROWING_VALUES`] values: a
    /// small build side's keys, `id IN (…)`. Its conditions may already read
    /// few rows, such as one partition key's, which reading a long list's
    /// values one by one would read more slowly. It keeps its read for a filter
    /// with only bounds, or a large build side's hash table lookup. A read that
    /// isn't a scan also keeps it for a list that names no complete keys
    /// ([`SourceDescriptor::dynamic_lookup`]).
    fn keyed(&self, range: KeyRange) -> Result<Keyed> {
        let mut conditions = Vec::new();
        for filter in &self.filters {
            let Some(dynamic) = filter.downcast_ref::<DynamicFilterPhysicalExpr>() else {
                continue;
            };
            if !dynamic.is_complete() {
                continue;
            }
            let current = dynamic.current()?;
            if self.predicate.is_some() && !lists_few_values(&current) {
                continue;
            }
            if let Some(names_keys) = self.names_keys
                && names_keys(std::slice::from_ref(&current))
                    .map_err(external)?
                    .is_none()
            {
                continue;
            }
            let selection = match self.select {
                Some(select) => select(std::slice::from_ref(&current)).map_err(external)?,
                None => None,
            };
            let Some(selection) = selection else {
                conditions.push(current);
                continue;
            };
            let Some(keys) = selection.within(range) else {
                return Ok(Keyed::Nothing);
            };
            let count = keys.len();
            let read = Arc::clone(&self.reader)
                .prepare_read(
                    PrimaryRead::MultiGet(Arc::new(keys)),
                    Arc::clone(&self.schema),
                    None,
                    None,
                )
                .map_err(external)?;
            return Ok(Keyed::Keys(read, count));
        }
        if conditions.is_empty() {
            return Ok(Keyed::Scan);
        }
        // The table prepares the conditions as it would a query's: those it
        // can't read by, such as a large build side's hash table lookup, leave
        // it reading more. Every row is still checked against the filters.
        let read = Arc::clone(&self.reader)
            .prepare_read_within(
                PrimaryRead::Scan,
                Arc::clone(&self.schema),
                Some(datafusion::physical_expr::conjunction(
                    self.predicate.iter().cloned().chain(conditions),
                )),
                None,
                &self.restriction,
            )
            .map_err(external)?;
        Ok(Keyed::Narrowed(read))
    }
}

/// The most values a complete dynamic filter may list for a scan with
/// conditions of its own to narrow to them ([`DynamicLookup::keyed`]). Whether
/// narrowing wins depends on the share of the scan's rows a list selects, which
/// a count can't see; this one won on both partition keys measured on mk02. On
/// a key of about 9,900 invocations, narrowing its journal to 2,000 of them
/// took 37 ms against 43 ms for the whole key, broke even at about 3,500 and
/// lost from there on (95 against 67 ms at 9,000). On a key of about 270,000,
/// it won at 9,000 too (276 against 1,293 ms).
const MAX_NARROWING_VALUES: usize = 2_000;

/// Whether one of `condition`'s conjuncts is `column IN (…)` of at most
/// [`MAX_NARROWING_VALUES`] literals, as a hash join's small build side
/// publishes its keys. Neither bounds nor a hash table lookup list any. The
/// length is checked first, so a longer list is declined without reading it;
/// duplicates count, so a list of a few values repeated is declined whole.
fn lists_few_values(condition: &Arc<dyn PhysicalExpr>) -> bool {
    datafusion::physical_expr::split_conjunction(condition)
        .into_iter()
        .filter_map(|conjunct| conjunct.downcast_ref::<InListExpr>())
        .any(|list| {
            list.list().len() <= MAX_NARROWING_VALUES
                && !list.negated()
                && list.expr().downcast_ref::<Column>().is_some()
                && list
                    .list()
                    .iter()
                    .all(|value| value.downcast_ref::<Literal>().is_some())
        })
}

/// `rows`, adding every batch's rows to `read_rows` as the read produces them:
/// before a fallback's sort keeps its first rows, and before the emission
/// filter.
fn counted(rows: SendableRecordBatchStream, read_rows: Count) -> SendableRecordBatchStream {
    let schema = rows.schema();
    let counted = rows.inspect_ok(move |batch| read_rows.add(batch.num_rows()));
    Box::pin(RecordBatchStreamAdapter::new(schema, counted))
}

/// Keeps the rows of `rows` for which `filter` is true, as `FilterExec` does:
/// false and NULL drop a row, and an evaluation error fails the stream. Batches
/// left empty aren't emitted.
fn filtered(
    rows: SendableRecordBatchStream,
    filter: Arc<dyn PhysicalExpr>,
) -> SendableRecordBatchStream {
    let schema = rows.schema();
    let kept = rows.try_filter_map(move |batch| {
        let kept = filter
            .evaluate(&batch)
            .and_then(|mask| mask.into_array(batch.num_rows()))
            .and_then(|mask| {
                let mask = as_boolean_array(&mask)?;
                Ok(filter_record_batch(&batch, mask)?)
            })
            .map(|kept| (kept.num_rows() > 0).then_some(kept));
        std::future::ready(kept)
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, kept))
}

/// The orders of a key-ordered read, a primary-key scan or a lookup: each of its
/// source's orders, up to the first term it doesn't project (or whose function it
/// doesn't know). A function of the ID is declared on its key field where the read
/// emits it, for a JOIN that merges on it, and otherwise on the function of the ID
/// where the read projects the ID. Never both: an order that ties neither, such as
/// the key field's then the function's, would make a merge evaluate the function.
///
/// Keys sort NULL first. Where an order starts with columns that are never NULL,
/// it's also declared with NULLs last on them, right after itself: the same rows
/// in the same order, as a plain `ORDER BY partition_key`, which puts NULLs last,
/// spells it. That copy ends before the order's first function, which SQL can't
/// name; a JOIN, which merges on it, asks for NULLs first.
fn key_orderings(orders: &SourceOrders, schema: &Schema) -> Vec<Vec<PhysicalSortExpr>> {
    let ordering = |order: &SourceOrder, key_fields: bool| -> Vec<PhysicalSortExpr> {
        order
            .terms
            .iter()
            .map_while(|term| {
                let expr = match &term.function {
                    None => col(&term.column, schema).ok()?,
                    Some(name) => {
                        let function = OrderFunction::from_name(name)?;
                        if key_fields {
                            col(&function.key_field(&term.column), schema).ok()?
                        } else {
                            order_key(function, col(&term.column, schema).ok()?, schema).ok()?
                        }
                    }
                };
                Some(PhysicalSortExpr::new_default(expr))
            })
            .collect()
    };
    let nulls_last = |order: &SourceOrder, ordering: &[PhysicalSortExpr]| {
        let columns = order
            .terms
            .iter()
            .take_while(|term| term.function.is_none());
        let copy: Vec<_> = columns
            .zip(ordering)
            .map(|(term, sort)| PhysicalSortExpr {
                expr: Arc::clone(&sort.expr),
                options: SortOptions {
                    nulls_first: !term.never_null,
                    ..sort.options
                },
            })
            .collect();
        copy.iter()
            .any(|sort| !sort.options.nulls_first)
            .then_some(copy)
    };
    let mut orderings = Vec::new();
    for order in &orders.0 {
        let key_fields = order.terms.iter().any(|term| {
            term.function
                .as_deref()
                .and_then(OrderFunction::from_name)
                .is_some_and(|function| schema.index_of(&function.key_field(&term.column)).is_ok())
        });
        let ordering = ordering(order, key_fields);
        if ordering.is_empty() {
            continue;
        }
        let copy = nulls_last(order, &ordering);
        orderings.push(ordering);
        orderings.extend(copy);
    }
    orderings
}

/// Sorts the `rows` that match `predicate` with the query's memory pool. The
/// plan above applies the predicate again.
/// - Unbounded, it sorts every match, spilling as the pool requires.
/// - Bounded, it keeps only the first `bound` matches (a top-K, which doesn't
///   spill): a reservation the pool refuses fails the read.
fn sorted(
    rows: SendableRecordBatchStream,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    ordering: LexOrdering,
    bound: Option<usize>,
    context: Arc<TaskContext>,
) -> Result<SendableRecordBatchStream> {
    /// Hands out one stream to the sort.
    #[derive(derive_more::Debug)]
    struct Rows(
        SchemaRef,
        #[debug(skip)] std::sync::Mutex<Option<SendableRecordBatchStream>>,
    );
    impl PartitionStream for Rows {
        fn schema(&self) -> &SchemaRef {
            &self.0
        }
        fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
            self.1
                .lock()
                .expect("not poisoned")
                .take()
                .expect("the sort reads its input once")
        }
    }
    let schema = rows.schema();
    let mut input: Arc<dyn ExecutionPlan> = Arc::new(StreamingTableExec::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Rows(schema, std::sync::Mutex::new(Some(rows))))],
        None,
        [],
        false,
        None,
    )?);
    if let Some(predicate) = predicate {
        input = Arc::new(FilterExec::try_new(predicate, input)?);
    }
    SortExec::new(ordering, input)
        .with_fetch(bound)
        .execute(0, context)
}

/// Whether a query runs dynamic filters through V2's sources
/// (`admin.query-engine.disable-dynamic-filters`). Only the node that plans a
/// query reads the switch, once, when the query starts
/// ([`DynamicFilterDecision`]), and every planning step reads that decision:
/// with the switch on, the plan's sources hold no filters, and no relay is
/// planned, so the nodes that run the query's tasks get none, whatever their
/// own setting. A plan made outside a query's execution reads the switch as
/// it is.
pub(crate) fn dynamic_filters_enabled(options: &ConfigOptions) -> bool {
    options
        .extensions
        .get::<DynamicFilterDecision>()
        .map_or_else(DynamicFilterDecision::node_setting, |decision| {
            decision.enabled
        })
}

/// A query's decision whether to run dynamic filters, taken once when it
/// starts, from this node's `disable-dynamic-filters`: a configuration change
/// during planning can't split one query between the two. Lives in the query's
/// options, which every planning step sees; SQL can't set it, and tasks don't
/// carry it, as their plans carry its effect.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DynamicFilterDecision {
    enabled: bool,
}

impl DynamicFilterDecision {
    /// Takes the decision for the query planned with `options`.
    pub(crate) fn take(options: &mut ConfigOptions) {
        options.extensions.insert(Self {
            enabled: Self::node_setting(),
        });
    }

    fn node_setting() -> bool {
        !Configuration::pinned()
            .admin
            .query_engine
            .disable_dynamic_filters
    }
}

impl ExtensionOptions for DynamicFilterDecision {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(*self)
    }

    fn set(&mut self, key: &str, _: &str) -> Result<()> {
        datafusion::common::config_err!(
            "{}.{key} follows admin.query-engine.disable-dynamic-filters and can't be set",
            Self::PREFIX
        )
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        Vec::new()
    }
}

impl ConfigExtension for DynamicFilterDecision {
    const PREFIX: &'static str = "restate_dynamic_filters";
}

/// `plan` with only the dynamic filters that `live` names, if it's a source that
/// reads any other: a filter whose operator a later planning step rebuilt, with
/// a filter of its own, which it pushed again. Such a filter never changes, so
/// it only costs its checks. `None` if `plan` keeps every filter it reads.
pub(super) fn retain_live_filters(
    plan: &dyn ExecutionPlan,
    live: &BTreeSet<u64>,
) -> Option<Arc<dyn ExecutionPlan>> {
    let source = source_plan(plan)?;
    let is_live = |filter: &&Arc<dyn PhysicalExpr>| {
        filter.expression_id().is_some_and(|id| live.contains(&id))
    };
    if source.dynamic.iter().all(|filter| is_live(&filter)) {
        return None;
    }
    let mut source = source.clone();
    source.dynamic.retain(|filter| is_live(&filter));
    Some(source.into_plan())
}

fn source_plan(plan: &dyn ExecutionPlan) -> Option<&SourcePlan> {
    plan.downcast_ref::<TableScanExec>()
        .map(|plan| &plan.0)
        .or_else(|| plan.downcast_ref::<MultiGetExec>().map(|plan| &plan.0))
        .or_else(|| plan.downcast_ref::<IndexScanExec>().map(|plan| &plan.0))
        .or_else(|| plan.downcast_ref::<NodeScanExec>().map(|plan| &plan.0))
}

/// Gives `copy`, one partition's copy of a partition read's `template` (its
/// `reset_plan_states`), dynamic filters of its own.
///
/// A partition read runs a copy of its template for each partition, several at
/// a time, and DataFusion's operators share their dynamic filters with every copy
/// of a plan: one partition's hash join would publish its build keys into the
/// filter another partition's probe side reads, and drop rows that partition
/// needs. So each filter an operator of the template publishes, a hash join's, a
/// Top-K's or an aggregate's, has a counterpart of the copy's own, which the
/// copy's sources that read it then read. A filter published outside the copy,
/// such as by a Top-K above the partition read, stays shared: it holds for
/// every partition.
///
/// DataFusion documents running reset copies of a plan at the same time as
/// unsupported (`reset_plan_states`). How copies should get their own dynamic
/// filters is open upstream, for DataFusion 57:
/// <https://github.com/apache/datafusion/issues/19905>. Once DataFusion offers
/// a way, this function and the deprecated setters it uses can go.
///
/// Resetting a Top-K already gives the copy's Top-K a new filter, which its
/// sources are pointed at. A hash join or an aggregate resets the filter it
/// shares with the template in place, so the copy's gets a new one. The
/// copy's operators are paired with the template's by position, not by the ids
/// of their filters, which differ for a Top-K.
///
/// A copy in which nothing reads its operators' filters is returned as it is,
/// as with dynamic filters off: a filter that is only written can be shared.
///
/// Fails if anything but a source of the copy reads a replaced filter: that
/// reader would keep reading the shared one.
pub(super) fn own_dynamic_filters(
    template: &Arc<dyn ExecutionPlan>,
    copy: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_plan::aggregates::AggregateExec;
    use datafusion::physical_plan::joins::HashJoinExec;

    // The template's filters, which the copy's sources read, in the order the
    // copy's operators are visited below (children first): the copy has the
    // template's shape.
    fn produced(
        plan: &Arc<dyn ExecutionPlan>,
        filters: &mut Vec<Arc<DynamicFilterPhysicalExpr>>,
    ) -> Result<()> {
        for child in plan.children() {
            produced(child, filters)?;
        }
        for expr in plan.dynamic_expressions_produced() {
            let Ok(filter) = Arc::downcast::<DynamicFilterPhysicalExpr>(expr) else {
                return plan_err!("{} publishes an unknown dynamic expression", plan.name());
            };
            filters.push(filter);
        }
        Ok(())
    }
    let mut template_filters = Vec::new();
    produced(template, &mut template_filters)?;
    let produced_ids: BTreeSet<u64> = template_filters
        .iter()
        .filter_map(|filter| filter.expression_id())
        .collect();
    if !reads_any(template, &produced_ids)? {
        return Ok(copy);
    }
    let mut copy_filters = Vec::new();
    produced(&copy, &mut copy_filters)?;
    if copy_filters.len() != template_filters.len() {
        return plan_err!("a partition copy differs from its template");
    }
    // For each of the copy's operators, in order: the filter that the copy's
    // readers of the template's filter read instead, and whether the operator
    // still shares the template's, and so needs it installed.
    let mut renewed: BTreeMap<u64, Arc<DynamicFilterPhysicalExpr>> = BTreeMap::new();
    let mut in_order = Vec::with_capacity(template_filters.len());
    for (filter, copy_filter) in template_filters.iter().zip(copy_filters) {
        let Some(id) = filter.expression_id() else {
            return plan_err!("a dynamic filter without an id");
        };
        let (own, shared) = if Arc::ptr_eq(filter, &copy_filter) {
            let fresh = Arc::new(DynamicFilterPhysicalExpr::new(
                filter.children().into_iter().cloned().collect(),
                datafusion::physical_expr::expressions::lit(true),
            ));
            (fresh, true)
        } else {
            (copy_filter, false)
        };
        renewed.insert(id, Arc::clone(&own));
        in_order.push((own, shared));
    }
    let renew = |expr: &Arc<dyn PhysicalExpr>| -> Result<Arc<dyn PhysicalExpr>> {
        match expr.expression_id().and_then(|id| renewed.get(&id)) {
            Some(fresh) if expr.downcast_ref::<DynamicFilterPhysicalExpr>().is_some() => {
                Arc::clone(fresh).with_new_children(expr.children().into_iter().cloned().collect())
            }
            _ => Ok(Arc::clone(expr)),
        }
    };
    let mut next = in_order.iter();
    // The setters are deprecated in DataFusion 56 as unused by DataFusion
    // itself, without a replacement: per-copy filters are the use case,
    // discussed upstream in https://github.com/apache/datafusion/issues/19905.
    #[expect(
        deprecated,
        reason = "the only way to give an operator a new dynamic filter"
    )]
    let owned = copy
        .transform_up(|node| {
            if let Some(source) = source_plan(node.as_ref()) {
                if source.dynamic.is_empty() {
                    return Ok(Transformed::no(node));
                }
                let mut source = source.clone();
                source.dynamic = source.dynamic.iter().map(renew).collect::<Result<_>>()?;
                return Ok(Transformed::yes(source.into_plan()));
            }
            let fresh = match node.dynamic_expressions_produced().len() {
                0 => return Ok(Transformed::no(node)),
                1 => match next.next() {
                    Some((fresh, true)) => Arc::clone(fresh),
                    // The copy's operator has a filter of its own already.
                    Some((_, false)) => return Ok(Transformed::no(node)),
                    None => return plan_err!("a partition copy differs from its template"),
                },
                _ => return plan_err!("{} publishes several dynamic filters", node.name()),
            };
            let replaced: Arc<dyn ExecutionPlan> =
                if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                    Arc::new(join.builder().build()?.with_dynamic_filter_expr(fresh)?)
                } else if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
                    Arc::new(aggregate.clone().with_dynamic_filter_expr(fresh)?)
                } else if let Some(lookup) = node.downcast_ref::<ScalarLookupExec>() {
                    Arc::new(lookup.with_filter(fresh))
                } else {
                    return plan_err!(
                        "{} shares its dynamic filter with every copy and can't get its own",
                        node.name()
                    );
                };
            Ok(Transformed::yes(replaced))
        })?
        .data;
    if next.next().is_some() {
        return plan_err!("a partition copy differs from its template");
    }
    // No reader left on a replaced filter but the copy's sources. A filter's id
    // comes from a counter of the process that created it: a new filter's can
    // repeat the id of a filter decoded from the coordinator, and then names the
    // new filter.
    let fresh: BTreeSet<u64> = renewed
        .values()
        .filter_map(|filter| filter.expression_id())
        .collect();
    owned.apply(|node| {
        node.apply_expressions(&mut |expr| {
            expr.apply(|expr| {
                if expr.downcast_ref::<DynamicFilterPhysicalExpr>().is_some()
                    && expr
                        .expression_id()
                        .is_some_and(|id| renewed.contains_key(&id) && !fresh.contains(&id))
                {
                    return plan_err!("{} reads a dynamic filter of another copy", node.name());
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    Ok(owned)
}

/// Whether a node of `plan` reads one of the dynamic filters `ids`, other than
/// the operator that publishes it.
fn reads_any(plan: &Arc<dyn ExecutionPlan>, ids: &BTreeSet<u64>) -> Result<bool> {
    let mut read = false;
    if ids.is_empty() {
        return Ok(read);
    }
    plan.apply(|node| {
        let own: BTreeSet<u64> = node
            .dynamic_expressions_produced()
            .iter()
            .filter_map(|expr| expr.expression_id())
            .collect();
        node.apply_expressions(&mut |expr| {
            expr.apply(|expr| {
                read |= expr.downcast_ref::<DynamicFilterPhysicalExpr>().is_some()
                    && expr
                        .expression_id()
                        .is_some_and(|id| ids.contains(&id) && !own.contains(&id));
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(if read {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(read)
}

/// Shared source discovery for placement, stage construction and transport.
pub(super) fn source_owner(plan: &dyn ExecutionPlan) -> Option<GenerationalNodeId> {
    plan.downcast_ref::<PartitionReadExec>()
        .and_then(PartitionReadExec::owner)
        .or_else(|| {
            plan.downcast_ref::<NodeScanExec>()
                .and_then(|source| source.0.descriptor.owner)
        })
}

macro_rules! impl_access_exec {
    ($ty:ident) => {
        impl DisplayAs for $ty {
            fn fmt_as(&self, format: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
                let source = &self.0;
                write!(f, "{}: table={}", self.name(), source.descriptor.table)?;
                if let Some(owner) = source.descriptor.owner {
                    write!(f, ", owner={owner}")?;
                }
                let placement = match &source.descriptor.work {
                    SourceWork::TableScan(work) => {
                        work.fmt_summary(f, |read| read.partition)?;
                        Some(work.placement)
                    }
                    SourceWork::MultiGet(work) => {
                        work.fmt_summary(f, |lookup| lookup.partition)?;
                        let keys: usize = work.reads.iter().map(|lookup| lookup.keys.len()).sum();
                        write!(f, ", keys={keys}")?;
                        Some(work.placement)
                    }
                    SourceWork::IndexScan(IndexWork {
                        candidates,
                        work,
                        bound,
                    }) => {
                        // The preferred index, then those a partition reads
                        // where it can't read the ones before.
                        if let [first, rest @ ..] = candidates.as_slice() {
                            write!(f, ", index={}", first.index)?;
                            if !rest.is_empty() {
                                let rest: Vec<String> = rest
                                    .iter()
                                    .map(|candidate| candidate.index.to_string())
                                    .collect();
                                write!(f, ", alternatives=[{}]", rest.join(", "))?;
                            }
                        }
                        if let Some(bound) = bound {
                            write!(f, ", fallback_fetch={bound}")?;
                        }
                        if let Some(keys) = candidates.first().and_then(|first| first.sorted_fetch)
                        {
                            write!(f, ", sorted_fetch={keys}")?;
                        }
                        // Each partition compares the read with the rows of
                        // the one partition key the query pins.
                        if candidates.first().is_some_and(|first| first.scan_dense_key) {
                            write!(f, ", scan_dense_key=true")?;
                        }
                        work.fmt_summary(f, |read| read.partition)?;
                        Some(work.placement)
                    }
                    _ => None,
                };
                if let Some(limit) = source.descriptor.limit {
                    write!(f, ", fetch={limit}")?;
                }
                if matches!(format, DisplayFormatType::Verbose) {
                    if let Some(placement) = placement {
                        write!(f, ", require_leader={}", placement.requires_leader())?;
                    }
                    write!(
                        f,
                        ", projection=[{}], bound={}",
                        ProjectedColumns(&source.schema),
                        source.binding.is_some()
                    )?;
                }
                if let Some(predicate) = &source.predicate {
                    write!(f, ", predicate={predicate}")?;
                }
                if !source.descriptor.restriction.is_empty() {
                    let ranges: Vec<_> = source
                        .descriptor
                        .restriction
                        .iter()
                        .map(|range| match range.start() == range.end() {
                            true => range.start().to_string(),
                            false => format!("{}..={}", range.start(), range.end()),
                        })
                        .collect();
                    write!(f, ", join_keys=[{}]", ranges.join(", "))?;
                }
                // Their number, not their state: it changes while the query runs,
                // and a task's report must describe the plan the coordinator
                // sent (`analyze::identity`, which hashes this line).
                if !source.dynamic.is_empty() {
                    write!(f, ", dynamic_filters={}", source.dynamic.len())?;
                }
                if matches!(format, DisplayFormatType::Verbose) {
                    for filter in &source.dynamic {
                        write!(f, ", dynamic_filter={filter}")?;
                    }
                }
                Ok(())
            }
        }
        impl ExecutionPlan for $ty {
            fn name(&self) -> &str {
                stringify!($ty)
            }
            fn properties(&self) -> &Arc<PlanProperties> {
                &self.0.properties
            }
            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![]
            }
            fn with_new_children(
                self: Arc<Self>,
                children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                if !children.is_empty() {
                    return plan_err!("storage access leaves cannot have children");
                }
                Ok(self)
            }
            fn apply_expressions(
                &self,
                f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
            ) -> Result<TreeNodeRecursion> {
                // The dynamic filters too: a hash join keeps its filter only if a
                // node below it holds it.
                datafusion::physical_plan::apply_expression_roots(
                    self.0.predicate.iter().chain(&self.0.dynamic),
                    f,
                )
            }
            fn handle_child_pushdown_result(
                &self,
                phase: FilterPushdownPhase,
                child_pushdown_result: ChildPushdownResult,
                options: &ConfigOptions,
            ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
                let (filters, source) = self.0.accept_dynamic_filters(
                    phase,
                    child_pushdown_result
                        .parent_filters
                        .into_iter()
                        .map(|filter| filter.filter),
                    options,
                )?;
                let propagation = FilterPushdownPropagation::with_parent_pushdown_result(filters);
                Ok(match source {
                    Some(source) => propagation.with_updated_node(Arc::new(Self(source))),
                    None => propagation,
                })
            }
            fn execute(
                &self,
                partition: usize,
                context: Arc<TaskContext>,
            ) -> Result<SendableRecordBatchStream> {
                self.0.execute(partition, context)
            }
            fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
                Some(Arc::new(Self(self.0.with_fetch(limit)?)))
            }
            fn fetch(&self) -> Option<usize> {
                self.0.descriptor.limit.map(|limit| limit as usize)
            }
            fn metrics(&self) -> Option<MetricsSet> {
                Some(self.0.metrics.clone_inner())
            }
            fn statistics_from_inputs(
                &self,
                _: &[Arc<Statistics>],
                args: &StatisticsArgs,
            ) -> Result<Arc<Statistics>> {
                if let Some(partition) = args.partition() {
                    let lanes = self.0.properties.partitioning.partition_count();
                    if partition >= lanes {
                        return plan_err!("invalid source statistics partition {partition}");
                    }
                    estimate_source_statistics(&self.0.statistics, 1.0 / lanes as f64, None)
                } else {
                    Ok(Arc::clone(&self.0.statistics))
                }
            }
        }
    };
}

impl_access_exec!(TableScanExec);
impl_access_exec!(MultiGetExec);
impl_access_exec!(IndexScanExec);
impl_access_exec!(NodeScanExec);

#[derive(Debug, Default)]
pub(super) struct SourceCodec {
    pub manager: Option<SourceRegistry>,
    pub scalar_scopes: ScalarScopes,
}

/// How [`SourceCodec`] encodes a [`ScalarLookupExec`], in fields none of its
/// other messages has: a worker that predates it refuses its input, as a
/// source's, and fails the install.
#[derive(Clone, PartialEq, prost::Message)]
struct ScalarLookupProto {
    #[prost(message, optional, tag = "401")]
    column: Option<PhysicalExprNode>,
    #[prost(message, optional, tag = "402")]
    filter: Option<PhysicalExprNode>,
    /// The slot of the value, in the scope of the stand-in the lookup is in.
    #[prost(uint64, tag = "403")]
    slot: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct SourceProto {
    #[prost(bytes = "vec", tag = "101")]
    descriptor: Vec<u8>,
    #[prost(bytes = "vec", tag = "102")]
    schema: Vec<u8>,
    #[prost(message, optional, tag = "103")]
    predicate: Option<PhysicalExprNode>,
    /// The source's dynamic filters, through the plan's converter, which keeps
    /// each one's identity, so that it stays linked to the operator that
    /// publishes it.
    #[prost(message, repeated, tag = "104")]
    dynamic: Vec<PhysicalExprNode>,
}

impl PhysicalExtensionCodec for SourceCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let group = PartitionReadsProto::decode(buf).map_err(|err| external(err.into()))?;
        if let Some(parallelism) = group.parallelism {
            return Ok(Arc::new(PartitionReadExec::new(
                inputs.to_vec(),
                parallelism as usize,
                group.fetch.map(|v| v as usize),
            )?));
        }
        let lookup = ScalarLookupProto::decode(buf).map_err(|err| external(err.into()))?;
        if lookup.column.is_some() {
            let [input] = inputs else {
                return plan_err!("a scalar lookup has one input");
            };
            let schema = input.schema();
            let decode = |expr: &Option<PhysicalExprNode>| match expr {
                Some(expr) => converter.proto_to_physical_expr(
                    expr,
                    &schema,
                    &PhysicalPlanDecodeContext::new(ctx, self),
                ),
                None => plan_err!("a scalar lookup without its filter"),
            };
            let filter = decode(&lookup.filter)?;
            if !filter.is::<DynamicFilterPhysicalExpr>() {
                return plan_err!("a scalar lookup's filter isn't dynamic");
            }
            let lookup = ScalarLookup {
                column: decode(&lookup.column)?,
                filter,
                slot: SubqueryIndex::new(lookup.slot as usize),
            };
            return Ok(Arc::new(ScalarLookupExec::decoded(
                Arc::clone(input),
                lookup,
            )));
        }
        if !inputs.is_empty() {
            return plan_err!("storage access leaves cannot have children");
        }
        let slot = ScalarSlotProto::decode(buf).map_err(|err| external(err.into()))?;
        if slot.slot {
            let scope = slot.scope.and_then(|id| self.scalar_scopes.resolve(id));
            return Ok(Arc::new(ScalarSlotExec::new(scope)));
        }
        let proto = SourceProto::decode(buf).map_err(|err| external(err.into()))?;
        let descriptor = SourceDescriptor::decode(proto.descriptor.as_slice())
            .map_err(|err| external(err.into()))?;
        if descriptor.owner.is_none() {
            return plan_err!("distributed source is missing its owner");
        }
        let schema = Arc::new(decode_schema(&proto.schema).map_err(external)?);
        let decode = |expr| {
            converter.proto_to_physical_expr(
                expr,
                &schema,
                &PhysicalPlanDecodeContext::new(ctx, self),
            )
        };
        let predicate = proto.predicate.as_ref().map(decode).transpose()?;
        // A dynamic filter only drops rows its operator would drop: one this
        // node can't decode, from a coordinator of a later release, is left out.
        let dynamic = proto
            .dynamic
            .iter()
            .filter_map(|expr| {
                decode(expr)
                    .inspect_err(|error| {
                        tracing::debug!(%error, "Skipping a dynamic filter this node can't read")
                    })
                    .ok()
            })
            .collect();
        let mut source =
            SourcePlan::new(descriptor, schema, predicate, self.manager.as_ref(), None)?;
        source.dynamic = dynamic;
        Ok(source.into_plan())
    }

    fn try_encode(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        if let Some(group) = plan.downcast_ref::<PartitionReadExec>() {
            return group
                .to_proto()
                .encode(buf)
                .map_err(|err| external(err.into()));
        }
        if let Some(lookup) = plan.downcast_ref::<ScalarLookupExec>() {
            let lookup = lookup.lookup();
            let encode = |expr| converter.physical_expr_to_proto(expr, self).map(Some);
            return ScalarLookupProto {
                column: encode(&lookup.column)?,
                filter: encode(&lookup.filter)?,
                slot: lookup.slot.as_usize() as u64,
            }
            .encode(buf)
            .map_err(|err| external(err.into()));
        }
        if let Some(slot) = plan.downcast_ref::<ScalarSlotExec>() {
            let scope = slot.scope().map(|scope| self.scalar_scopes.register(scope));
            return ScalarSlotProto { slot: true, scope }
                .encode(buf)
                .map_err(|err| external(err.into()));
        }
        let Some(source) = source_plan(plan.as_ref()) else {
            return plan_err!("unsupported Restate query source");
        };
        if source.planning.is_some() || source.descriptor.owner.is_none() {
            return plan_err!("cannot encode an unplanned or local-only query source");
        }
        SourceProto {
            descriptor: source.descriptor.encode_to_vec(),
            schema: encode_schema(&source.schema),
            predicate: source
                .predicate
                .as_ref()
                .map(|expr| converter.physical_expr_to_proto(expr, self))
                .transpose()?,
            dynamic: source
                .dynamic
                .iter()
                .map(|expr| converter.physical_expr_to_proto(expr, self))
                .collect::<Result<_>>()?,
        }
        .encode(buf)
        .map_err(|err| external(err.into()))
    }
}
