// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The values of the coordinator's uncorrelated scalar subqueries, for the
//! owner tasks that read them.
//!
//! DataFusion runs uncorrelated scalar subqueries in a `ScalarSubqueryExec`:
//! it runs the subqueries first and keeps their values in a results container,
//! then runs its input, whose `ScalarSubqueryExpr`s read the container by slot.
//! Such an expression decodes only inside a `ScalarSubqueryExec`. So a stage
//! that holds one, such as the filter of `id = (SELECT ...)` on an owner, can
//! neither be sent alone nor rebuilt from protobuf, as datafusion-distributed
//! rebuilds a task plan with dynamic filters before the transport gets it.
//! Planning puts each such stage inside a stand-in `ScalarSubqueryExec` whose
//! subqueries are [`ScalarSlotExec`] placeholders, and each Execute of the
//! task carries the values of the slots the stage reads:
//!
//! ```text
//! coordinator                               owner
//! ScalarSubqueryExec: 1 subquery
//!   NetworkCoalesceExec
//!     ScalarSubqueryExec     ── Install ──▶ ScalarSubqueryExec   stand-in: removed,
//!       FilterExec: id = $0                   FilterExec: id = $0     its container kept
//!         TableScanExec                         TableScanExec         installed
//!       ScalarSlotExec                        ScalarSlotExec
//!                            ── Execute ─▶  "0": ['inv_1...']         bound, then run
//! ```
//!
//! On the coordinator, the placeholders hold the container they stand for
//! ([`ScalarScope`]); the codec keeps it through a rebuild ([`ScalarScopes`]),
//! so the transport finds the values to send.
//!
//! The values travel as one Arrow IPC stream of one batch of one row: a
//! nullable column per slot the stage reads, named by its number, in slot
//! order, of the slot's exact type. The installed plan tells which slots the
//! task reads, and of which types, so the owner knows the batch's schema; an
//! Execute that carries no batch, a batch of another schema or of another
//! number of rows, or one the task doesn't read, fails before the task reads
//! anything. The first Execute fills the slots; a later one, for other output
//! partitions, must carry the same bytes. A worker that predates the
//! placeholder can't decode it, and fails the install.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use datafusion::arrow::buffer::Buffer;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue, internal_err};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::physical_planning_context::{ScalarSubqueryResults, SubqueryIndex};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::scalar_subquery::{ScalarSubqueryExec, ScalarSubqueryLink};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream,
};
use datafusion_distributed::NetworkCoalesceExec;

use restate_platform::sync::Mutex;
use restate_types::net::distributed_query::QueryTaskBatch;

use super::ipc;
use super::scalar_lookups::ScalarLookupExec;
use super::worker::protocol_error;

/// Each stage of `plan` that reads scalar subqueries, inside a stand-in
/// `ScalarSubqueryExec` with a placeholder for each slot up to the last it
/// reads, so that each keeps its number. Runs once the stages are final.
pub(super) fn stand_in_stages(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        let stage = match node.downcast_ref::<NetworkCoalesceExec>() {
            Some(_) => match node.children()[..] {
                [stage] => stand_in(Arc::clone(stage))?,
                _ => None,
            },
            None => None,
        };
        Ok(match stage {
            Some(stage) => Transformed::yes(node.replace_children(
                vec![stage],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?),
            None => Transformed::no(node),
        })
    })
    .map(|plan| plan.data)
}

fn stand_in(stage: Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let references = references(&stage)?;
    let Some((results, ..)) = references.first() else {
        return Ok(None);
    };
    let results = results.clone();
    // The expressions encode their slot, not their container: one stand-in
    // serves one container.
    let slots = coordinator_slots(references, |other| *other == results)?;
    let count = slots.last_key_value().map_or(0, |(slot, _)| slot + 1);
    let scope = Arc::new(ScalarScope::new(results));
    let placeholders = (0..count)
        .map(|slot| ScalarSubqueryLink {
            plan: Arc::new(ScalarSlotExec::new(Some(Arc::clone(&scope)))),
            index: SubqueryIndex::new(slot),
        })
        .collect();
    let stand_in = ScalarSubqueryExec::new(stage, placeholders, ScalarSubqueryResults::new(count));
    Ok(Some(Arc::new(stand_in)))
}

/// The container of a coordinator's `ScalarSubqueryExec` that a stand-in's
/// placeholders stand for, under an ID of its own on this node.
#[derive(Debug)]
pub(super) struct ScalarScope {
    id: u64,
    results: ScalarSubqueryResults,
}

impl ScalarScope {
    pub(super) fn new(results: ScalarSubqueryResults) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        Self {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            results,
        }
    }
}

/// The [`ScalarScope`]s of the placeholders a codec encoded, by ID, so that
/// it decodes them with the same scope, as when datafusion-distributed rebuilds
/// a task plan from protobuf on the coordinator. A worker's codec encodes no
/// scoped placeholder, so its placeholders have none. A scope is gone once its
/// plans are.
#[derive(Debug, Default)]
pub(super) struct ScalarScopes(Mutex<HashMap<u64, Weak<ScalarScope>>>);

impl ScalarScopes {
    pub(super) fn register(&self, scope: &Arc<ScalarScope>) -> u64 {
        let mut scopes = self.0.lock();
        if !scopes.contains_key(&scope.id) {
            scopes.retain(|_, scope| scope.strong_count() > 0);
            scopes.insert(scope.id, Arc::downgrade(scope));
        }
        scope.id
    }

    pub(super) fn resolve(&self, id: u64) -> Option<Arc<ScalarScope>> {
        self.0.lock().get(&id).and_then(Weak::upgrade)
    }
}

/// The scalar subquery values a stage's tasks read, from the container of the
/// coordinator's `ScalarSubqueryExec`.
#[derive(Debug)]
pub(super) struct StageScalars {
    results: ScalarSubqueryResults,
    /// The slots the stage reads, ascending.
    slots: Vec<SubqueryIndex>,
    /// The schema of the batch that carries their values ([`values_schema`]).
    schema: SchemaRef,
}

impl StageScalars {
    /// The values `plan`, a task's plan as the transport gets it, reads: those
    /// its stand-in stands for. The stage's expressions read the coordinator's
    /// container, or the stand-in's once the plan was rebuilt from protobuf.
    pub(super) fn of(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Self>> {
        let Some(exec) = stand_in_of(plan) else {
            if references(plan)?.is_empty() {
                return Ok(None);
            }
            return internal_err!("a task reads scalar subqueries outside a stand-in");
        };
        let mut scopes = exec.subqueries().iter().map(|link| {
            link.plan
                .downcast_ref::<ScalarSlotExec>()
                .and_then(|slot| slot.scope.clone())
        });
        let Some(Some(scope)) = scopes.next() else {
            return internal_err!("a scalar subquery stand-in without its coordinator's values");
        };
        if !scopes.all(|other| other.is_some_and(|other| Arc::ptr_eq(&other, &scope))) {
            return internal_err!("a scalar subquery stand-in for two scopes");
        }
        let slots = coordinator_slots(references(exec.input())?, |results| {
            results == exec.results() || *results == scope.results
        })?;
        if slots
            .last_key_value()
            .is_some_and(|(slot, _)| *slot >= exec.subqueries().len())
        {
            return internal_err!("a task reads a scalar subquery its stand-in doesn't have");
        }
        Ok(Some(Self {
            results: scope.results.clone(),
            schema: values_schema(&slots),
            slots: slots.into_keys().map(SubqueryIndex::new).collect(),
        }))
    }

    /// The batch of the values of the slots the stage reads. The coordinator's
    /// `ScalarSubqueryExec` sets them all before it runs its input, which
    /// executes the stage's tasks.
    pub(super) fn values(&self) -> Result<QueryTaskBatch> {
        let columns = self
            .slots
            .iter()
            .map(|&slot| match self.results.get(slot) {
                Some(value) => value.to_array_of_size(1),
                None => internal_err!("scalar subquery {} has no value yet", slot.as_usize()),
            })
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), columns)?;
        ipc::Encoder::new(Arc::clone(&self.schema), None)?.encode(&batch)
    }
}

/// The type of each slot the coordinator's `references` read, all of the scope
/// `in_scope` accepts.
fn coordinator_slots(
    references: Vec<(ScalarSubqueryResults, SubqueryIndex, DataType)>,
    in_scope: impl Fn(&ScalarSubqueryResults) -> bool,
) -> Result<BTreeMap<usize, DataType>> {
    let mut slots = BTreeMap::new();
    for (results, slot, data_type) in references {
        if !in_scope(&results) {
            return internal_err!("a stage reads the scalar subqueries of two scopes");
        }
        if slots
            .insert(slot.as_usize(), data_type.clone())
            .is_some_and(|other| other != data_type)
        {
            return internal_err!("a stage reads a scalar subquery slot as two types");
        }
    }
    Ok(slots)
}

/// `plan`'s stand-in `ScalarSubqueryExec`, if it is one: its subqueries are
/// placeholders.
pub(super) fn stand_in_of(plan: &Arc<dyn ExecutionPlan>) -> Option<&ScalarSubqueryExec> {
    plan.downcast_ref::<ScalarSubqueryExec>().filter(|exec| {
        exec.subqueries()
            .iter()
            .any(|link| link.plan.is::<ScalarSlotExec>())
    })
}

/// The schema of the batch that carries the values of `slots`: a nullable
/// column per slot, named by its number, in slot order, of its exact type.
fn values_schema(slots: &BTreeMap<usize, DataType>) -> SchemaRef {
    Arc::new(Schema::new(
        slots
            .iter()
            .map(|(slot, data_type)| Field::new(slot.to_string(), data_type.clone(), true))
            .collect::<Vec<_>>(),
    ))
}

/// The scalar subquery slots an installed task reads, and the values its first
/// Execute bound.
#[derive(Debug)]
pub(super) struct TaskScalars {
    results: ScalarSubqueryResults,
    /// The slots the plan reads, ascending.
    slots: Vec<SubqueryIndex>,
    /// The schema of the batch that carries their values ([`values_schema`]).
    schema: SchemaRef,
    /// The batch the first Execute bound, which a later one repeats.
    bound: Mutex<Option<Buffer>>,
}

impl TaskScalars {
    /// The plan a worker installs from `plan`, as decoded, and the slots it
    /// reads: a stand-in `ScalarSubqueryExec` is removed, and its container
    /// kept. A placeholder anywhere else, or a slot the stand-in doesn't have,
    /// fails the install.
    pub(super) fn unwrap(plan: Arc<dyn ExecutionPlan>) -> Result<(Arc<dyn ExecutionPlan>, Self)> {
        let (installed, results, slots) = match stand_in_of(&plan) {
            None => (plan, ScalarSubqueryResults::default(), BTreeMap::new()),
            Some(exec) => {
                let count = exec.subqueries().len();
                if !exec
                    .subqueries()
                    .iter()
                    .all(|link| link.plan.is::<ScalarSlotExec>())
                {
                    return Err(protocol_error(
                        "a task's scalar subqueries mix placeholders and plans",
                    ));
                }
                let installed = Arc::clone(exec.input());
                let mut slots = BTreeMap::new();
                for (results, slot, data_type) in references(&installed)? {
                    if results != *exec.results() {
                        return Err(protocol_error(
                            "a task reads a scalar subquery of another scope",
                        ));
                    }
                    // Decoding takes a slot's number as it is; the container
                    // has a slot per placeholder.
                    if slot.as_usize() >= count {
                        return Err(protocol_error(format!(
                            "a task reads scalar subquery {} of {count}",
                            slot.as_usize()
                        )));
                    }
                    if slots
                        .insert(slot.as_usize(), data_type.clone())
                        .is_some_and(|other| other != data_type)
                    {
                        return Err(protocol_error(
                            "a task reads a scalar subquery slot as two types",
                        ));
                    }
                }
                (installed, exec.results().clone(), slots)
            }
        };
        // A lookup reads the values the task binds, of the slots it reads.
        let installed = installed
            .transform_up(|node| {
                let Some(lookup) = node.downcast_ref::<ScalarLookupExec>() else {
                    return Ok(Transformed::no(node));
                };
                if !slots.contains_key(&lookup.lookup().slot.as_usize()) {
                    return Err(protocol_error(
                        "a scalar lookup of a slot its task doesn't read",
                    ));
                }
                Ok(Transformed::yes(
                    Arc::new(lookup.with_results(results.clone())) as Arc<dyn ExecutionPlan>,
                ))
            })?
            .data;
        let mut stray = false;
        installed.apply(|node| {
            stray |= node.is::<ScalarSlotExec>();
            Ok(TreeNodeRecursion::Continue)
        })?;
        if stray {
            return Err(protocol_error(
                "a scalar subquery placeholder outside its stand-in",
            ));
        }
        let scalars = Self {
            results,
            schema: values_schema(&slots),
            slots: slots.into_keys().map(SubqueryIndex::new).collect(),
            bound: Mutex::new(None),
        };
        Ok((installed, scalars))
    }

    /// Binds the values an Execute carries, before it starts any output
    /// partition: one row of exactly the slots the plan reads, each of its
    /// type, or nothing if it reads none. The first Execute fills the slots; a
    /// later one must carry the same bytes.
    pub(super) fn bind(&self, values: &QueryTaskBatch) -> Result<()> {
        match (self.slots.is_empty(), values.is_empty()) {
            (true, true) => return Ok(()),
            (true, false) => {
                return Err(protocol_error(
                    "an Execute carries scalar subquery values its task doesn't read",
                ));
            }
            (false, true) => {
                return Err(protocol_error(
                    "an Execute doesn't carry the scalar subquery values its task reads",
                ));
            }
            (false, false) => {}
        }
        let bytes = values.clone().into_buffer();
        let batch = ipc::Decoder::new(Arc::clone(&self.schema))
            .decode(QueryTaskBatch::from(vec![bytes.clone()]))
            .map_err(|err| protocol_error(format!("unreadable scalar subquery values: {err}")))?;
        if batch.num_rows() != 1 {
            return Err(protocol_error(format!(
                "scalar subquery values in {} rows, not one",
                batch.num_rows()
            )));
        }
        let mut bound = self.bound.lock();
        match bound.as_ref() {
            Some(previous) if previous.as_slice() == bytes.as_slice() => Ok(()),
            Some(_) => Err(protocol_error(
                "an Execute carries other scalar subquery values than the task's first",
            )),
            None => {
                let values = batch
                    .columns()
                    .iter()
                    .map(|column| ScalarValue::try_from_array(column, 0))
                    .collect::<Result<Vec<_>>>()?;
                for (slot, value) in self.slots.iter().zip(values) {
                    self.results.set(*slot, value)?;
                }
                *bound = Some(bytes);
                Ok(())
            }
        }
    }
}

/// The scalar subqueries `plan`'s operators read whose values come from
/// outside it: each one's container, slot and type. A `ScalarSubqueryExec`
/// within the plan provides its own; a boundary's stage is another task's.
fn references(
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<Vec<(ScalarSubqueryResults, SubqueryIndex, DataType)>> {
    let mut provided = Vec::new();
    let mut found = Vec::new();
    plan.apply(|node| {
        if node.is::<NetworkCoalesceExec>() {
            return Ok(TreeNodeRecursion::Jump);
        }
        if let Some(exec) = node.downcast_ref::<ScalarSubqueryExec>() {
            provided.push(exec.results().clone());
        }
        node.apply_expressions(&mut |expr| {
            expr.apply(|expr| {
                if let Some(scalar) = expr.downcast_ref::<ScalarSubqueryExpr>() {
                    // The type is the subquery's: no column's.
                    let field = scalar.return_field(&Schema::empty())?;
                    found.push((
                        scalar.results().clone(),
                        scalar.index(),
                        field.data_type().clone(),
                    ));
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    found.retain(|(results, ..)| !provided.contains(results));
    Ok(found)
}

/// A subquery of a stand-in `ScalarSubqueryExec`, which only numbers its slot:
/// it never runs. On the coordinator, it holds the container it stands for.
#[derive(Debug)]
pub(super) struct ScalarSlotExec {
    properties: Arc<PlanProperties>,
    scope: Option<Arc<ScalarScope>>,
}

impl ScalarSlotExec {
    pub(super) fn new(scope: Option<Arc<ScalarScope>>) -> Self {
        Self {
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::new(Schema::empty())),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            scope,
        }
    }

    pub(super) fn scope(&self) -> Option<&Arc<ScalarScope>> {
        self.scope.as_ref()
    }
}

impl DisplayAs for ScalarSlotExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ScalarSlotExec")
    }
}

impl ExecutionPlan for ScalarSlotExec {
    fn name(&self) -> &str {
        "ScalarSlotExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("a scalar subquery placeholder has no children");
        }
        Ok(self)
    }

    fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        internal_err!("a scalar subquery placeholder never runs")
    }
}

/// How [`SourceCodec`](super::source::SourceCodec) encodes a [`ScalarSlotExec`]:
/// in fields none of its other messages has, so that a worker that predates
/// it reads a source without an owner, and fails the install.
#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct ScalarSlotProto {
    #[prost(bool, tag = "301")]
    pub slot: bool,
    /// The ID of the placeholder's [`ScalarScope`], which only the codec that
    /// encoded it resolves ([`ScalarScopes`]).
    #[prost(uint64, optional, tag = "302")]
    pub scope: Option<u64>,
}

#[cfg(test)]
mod tests {
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::physical_plan::union::UnionExec;
    use datafusion::prelude::SessionContext;
    use datafusion_proto::bytes::{
        physical_plan_from_bytes_with_extension_codec, physical_plan_to_bytes_with_extension_codec,
    };

    use super::super::source::SourceCodec;
    use super::*;

    fn row() -> Arc<dyn ExecutionPlan> {
        Arc::new(PlaceholderRowExec::new(Arc::new(Schema::empty())))
    }

    /// Projects slots 1 and 2 of `results`'s three, a string and a half
    /// float: the stage doesn't read slot 0.
    fn reads_slots_one_and_two(results: &ScalarSubqueryResults) -> Arc<dyn ExecutionPlan> {
        let slot = |index, data_type| {
            let value: Arc<dyn PhysicalExpr> = Arc::new(ScalarSubqueryExpr::new(
                data_type,
                true,
                SubqueryIndex::new(index),
                results.clone(),
            ));
            (value, format!("slot {index}"))
        };
        let slots = [slot(1, DataType::Utf8), slot(2, DataType::Float16)];
        Arc::new(ProjectionExec::try_new(slots, row()).unwrap())
    }

    /// A batch of `rows` rows of each of `columns`' value, under its name.
    fn values(rows: usize, columns: &[(&str, ScalarValue)]) -> QueryTaskBatch {
        let batch = RecordBatch::try_from_iter_with_nullable(
            columns
                .iter()
                .map(|(name, value)| (*name, value.to_array_of_size(rows).unwrap(), true)),
        )
        .unwrap();
        ipc::Encoder::new(batch.schema(), None)
            .unwrap()
            .encode(&batch)
            .unwrap()
    }

    fn message(result: Result<()>) -> String {
        result.unwrap_err().to_string()
    }

    /// Planning puts a stage inside a stand-in that numbers its slots as the
    /// coordinator does, and its Executes carry only the values of the slots
    /// it reads, in their exact types, also once the coordinator rebuilt the
    /// plan from protobuf. The owner installs the stage alone; its first
    /// Execute binds one row of exactly those values before the plan runs, and
    /// a later one repeats them. Wrappers that aren't stand-ins are refused at
    /// install.
    #[tokio::test]
    async fn owners_bind_the_scalar_subquery_values_their_stage_reads() {
        let ctx = SessionContext::new().task_ctx();
        let coordinator = ScalarSubqueryResults::new(3);
        assert!(stand_in(row()).unwrap().is_none());
        assert!(StageScalars::of(&row()).unwrap().is_none());
        let other = ScalarSubqueryResults::new(3);
        let two_scopes = UnionExec::try_new(vec![
            reads_slots_one_and_two(&coordinator),
            reads_slots_one_and_two(&other),
        ]);
        assert!(stand_in(two_scopes.unwrap()).is_err());
        let stage = reads_slots_one_and_two(&coordinator);
        assert!(StageScalars::of(&stage).is_err(), "outside a stand-in");

        let sent = stand_in(stage).unwrap().unwrap();
        let stand_in = sent.downcast_ref::<ScalarSubqueryExec>().unwrap();
        assert_eq!(stand_in.subqueries().len(), 3);
        // The coordinator's codec rebuilds the plan with the same scope; a
        // worker's, with its own codec, without one.
        let (codec, worker_codec) = (SourceCodec::default(), SourceCodec::default());
        let bytes = physical_plan_to_bytes_with_extension_codec(sent.clone(), &codec).unwrap();
        let decode = |codec| physical_plan_from_bytes_with_extension_codec(&bytes, &ctx, codec);
        let rebuilt = decode(&codec).unwrap();
        assert!(StageScalars::of(&decode(&worker_codec).unwrap()).is_err());
        let [stage, rebuilt] =
            [&sent, &rebuilt].map(|plan| StageScalars::of(plan).unwrap().unwrap());
        assert!(stage.values().is_err(), "before the subqueries ran");
        // DataFusion's protobuf scalars would turn this one into a `Float32`.
        let half = ScalarValue::Float32(Some(1.5))
            .cast_to(&DataType::Float16)
            .unwrap();
        for (slot, value) in [
            ScalarValue::Int64(Some(7)),
            ScalarValue::Utf8(None),
            half.clone(),
        ]
        .into_iter()
        .enumerate()
        {
            coordinator.set(SubqueryIndex::new(slot), value).unwrap();
        }
        let sent_values = stage.values().unwrap();
        assert_eq!(
            rebuilt.values().unwrap().into_buffer().as_slice(),
            sent_values.clone().into_buffer().as_slice()
        );

        let (installed, task) = TaskScalars::unwrap(decode(&worker_codec).unwrap()).unwrap();
        assert!(installed.is::<ProjectionExec>());
        assert_eq!(
            *task.schema,
            *values_schema(&BTreeMap::from([
                (1, DataType::Utf8),
                (2, DataType::Float16)
            ]))
        );
        let (null, other_half) = (ScalarValue::Utf8(None), ScalarValue::Float16(None));
        for (values, error) in [
            (
                QueryTaskBatch::default(),
                "doesn't carry the scalar subquery values",
            ),
            (
                QueryTaskBatch::from(bytes::Bytes::from_static(b"\xff")),
                "unreadable scalar subquery values",
            ),
            (
                values(
                    1,
                    &[("1", null.clone()), ("2", ScalarValue::Float32(Some(1.5)))],
                ),
                "unreadable scalar subquery values",
            ),
            (
                values(1, &[("1", null.clone())]),
                "unreadable scalar subquery values",
            ),
            (
                values(
                    1,
                    &[
                        ("0", ScalarValue::Int64(Some(7))),
                        ("1", null.clone()),
                        ("2", half.clone()),
                    ],
                ),
                "unreadable scalar subquery values",
            ),
            (
                values(2, &[("1", null.clone()), ("2", half.clone())]),
                "in 2 rows, not one",
            ),
            (
                values(0, &[("1", null.clone()), ("2", half.clone())]),
                "in 0 rows, not one",
            ),
        ] {
            assert!(message(task.bind(&values)).contains(error), "{error}");
        }
        assert_eq!(task.results.get(SubqueryIndex::new(1)), None);
        task.bind(&sent_values).unwrap();
        let output = collect(Arc::clone(&installed), Arc::clone(&ctx))
            .await
            .unwrap();
        let output: Vec<_> = output[0]
            .columns()
            .iter()
            .map(|column| ScalarValue::try_from_array(column, 0).unwrap())
            .collect();
        assert_eq!(output, [null.clone(), half.clone()]);
        task.bind(&sent_values).unwrap();
        assert!(
            message(task.bind(&values(1, &[("1", null), ("2", other_half)])))
                .contains("other scalar subquery values than the task's first")
        );
        let (_, none) = TaskScalars::unwrap(row()).unwrap();
        none.bind(&QueryTaskBatch::default()).unwrap();
        assert!(message(none.bind(&sent_values)).contains("its task doesn't read"));

        // Only a stand-in holds placeholders, only placeholders, and a slot for
        // each it reads.
        let link = |plan, index| ScalarSubqueryLink {
            plan,
            index: SubqueryIndex::new(index),
        };
        let slot = || -> Arc<dyn ExecutionPlan> { Arc::new(ScalarSlotExec::new(None)) };
        let wrapped = |links| -> Arc<dyn ExecutionPlan> {
            Arc::new(ScalarSubqueryExec::new(
                reads_slots_one_and_two(&coordinator),
                links,
                coordinator.clone(),
            ))
        };
        let stray = UnionExec::try_new(vec![row(), slot()]).unwrap();
        for (plan, error) in [
            (
                wrapped(vec![link(slot(), 0), link(row(), 1), link(slot(), 2)]),
                "mix placeholders",
            ),
            (
                wrapped(vec![link(slot(), 0), link(slot(), 1)]),
                "reads scalar subquery 2 of 2",
            ),
            (stray, "outside its stand-in"),
        ] {
            let result = TaskScalars::unwrap(plan).map(|_| ());
            assert!(message(result).contains(error), "{error}");
        }
    }
}
