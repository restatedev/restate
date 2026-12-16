// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Today's index choices, pinned row by row: for each query, the candidates
//! [`select_access`] ships, in order, the order each one ships, and the
//! fallback bound. A change to how indexes are declared or chosen must leave
//! every row as it is, unless it means to change a choice: then the rows it
//! flips are the change, for review.
//!
//! A row is a query on one table, planned without storage:
//!
//! ```text
//! SELECT <columns> [WHERE <condition>] [ORDER BY <column> ASC|DESC NULLS FIRST|LAST, …] [LIMIT <n>]
//! ```
//!
//! and what the planner chose for it, as one line:
//!
//! ```text
//! entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 5
//! ```
//!
//! The candidates are listed in the planner's preference order. A candidate
//! read in its index's order shows the order it ships in parentheses; one
//! read in no order shows none; one each partition compares with the rows of
//! the partition key the query pins shows `vs key` (G0). `; bound n` is the
//! fallback bound: how many rows a partition that can't read any candidate
//! keeps, sorted. `scan`: no index.
//!
//! The source reads the columns the query selects, its condition's and its
//! order's: a candidate whose keys hold all of them is a covered read. An
//! `ORDER BY` with a `LIMIT` asks for the first rows in that order, a `LIMIT`
//! alone for any rows, and a query without a `LIMIT` asks for nothing. Every
//! condition is the source's own, as if the planner pushed all of them down,
//! so an ordered first candidate's bound is the `LIMIT`.

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::DFSchema;
use datafusion::logical_expr::Operator;
use datafusion::optimizer::simplify_expressions::{ExprSimplifier, SimplifyContext};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{PhysicalSortExpr, expressions, split_conjunction};
use datafusion::prelude::SessionContext;

use restate_core::test_env::TestCoreEnv;
use restate_partition_store::vqueue_table::EntryByStatusCreatedKey;
use restate_storage_api::vqueue_table::{Stage, Status};
use restate_storage_query_api::schema::index::{index_alternatives, index_restriction};
use restate_storage_query_api::tables::index::{
    EntryByCreated, EntryByStatusCreated, EntryStatusByStatusCreated,
};
use restate_storage_query_api::tables::invocation_status::InvocationStatus;
use restate_storage_query_api::tables::vqueue_entry_status::VqueueEntryStatus;
use restate_types::config::Configuration;
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::VQueueId;

use crate::source_registry::{PartitionSourceDescriptor, SourceRegistry};
use crate::tables::invocation_status::SysInvocationStatusTable;
use crate::tables::vqueue_entry_status::schema::SysVqueueEntryStatusTable;

use super::*;

/// `T2 < T1`, as SQL.
const T1: &str = "to_timestamp_millis(1744020000000)";
const T2: &str = "to_timestamp_millis(1744010000000)";

/// Plans queries of one table's registered source, without storage.
struct Planner {
    source: PartitionSourceDescriptor,
    arrow: SchemaRef,
    schema: DFSchema,
}

impl Planner {
    fn new(source: PartitionSourceDescriptor, arrow: SchemaRef) -> Self {
        let schema = DFSchema::try_from(arrow.as_ref().clone()).unwrap();
        Self {
            source,
            arrow,
            schema,
        }
    }

    /// A condition as the planner gets it: coerced and simplified, so a
    /// literal like `T1` is one value. `T1`, `T2` and `{queue}` stand for
    /// their values.
    fn condition(&self, sql: &str) -> Arc<dyn PhysicalExpr> {
        let sql = sql
            .replace("T1", T1)
            .replace("T2", T2)
            .replace("{queue}", &VQueueId::custom(7, "q").to_string());
        let context = SessionContext::new();
        let simplifier = ExprSimplifier::new(
            SimplifyContext::builder()
                .with_schema(Arc::new(self.schema.clone()))
                .build(),
        );
        let expr = context.parse_sql_expr(&sql, &self.schema).unwrap();
        let expr = simplifier
            .simplify(simplifier.coerce(expr, &self.schema).unwrap())
            .unwrap();
        context.create_physical_expr(expr, &self.schema).unwrap()
    }

    /// What the planner chooses for `sql`, a query of the module's form, as one
    /// line.
    fn plan(&self, sql: &str) -> String {
        self.plan_around(sql, Surroundings::default())
    }

    /// What the planner chooses for `sql` in a plan that relies on `around`.
    fn plan_around(&self, sql: &str, around: Surroundings) -> String {
        let query = sql.strip_prefix("SELECT ").expect("a SELECT");
        let (query, limit) = match query.rsplit_once(" LIMIT ") {
            Some((query, limit)) => (query, Some(limit.parse::<usize>().unwrap())),
            None => (query, None),
        };
        let (query, order) = match query.split_once(" ORDER BY ") {
            Some((query, order)) => (query, Some(order)),
            None => (query, None),
        };
        let (columns, condition) = match query.split_once(" WHERE ") {
            Some((columns, condition)) => (columns, Some(self.condition(condition))),
            None => (query, None),
        };
        let ordering: Vec<PhysicalSortExpr> = order
            .into_iter()
            .flat_map(|order| order.split(", "))
            .map(|sort| {
                let words: Vec<&str> = sort.split_whitespace().collect();
                let [column, direction, "NULLS", nulls] = words[..] else {
                    panic!("'{sort}': column ASC|DESC NULLS FIRST|LAST");
                };
                PhysicalSortExpr {
                    expr: expressions::col(column, &self.arrow).unwrap(),
                    options: SortOptions {
                        descending: direction == "DESC",
                        nulls_first: nulls == "FIRST",
                    },
                }
            })
            .collect();
        // The columns the source reads: the selected ones, the condition's and
        // the order's.
        let mut read: Vec<String> = columns
            .split(", ")
            .filter(|column| *column != "count(*)")
            .map(str::to_owned)
            .collect();
        read.extend(
            condition
                .iter()
                .flat_map(collect_columns)
                .map(|column| column.name().to_owned()),
        );
        read.extend(ordering.iter().map(|sort| {
            let column = sort.expr.downcast_ref::<Column>().unwrap();
            column.name().to_owned()
        }));
        read.sort();
        read.dedup();
        let projection = Schema::new(
            read.iter()
                .map(|name| self.arrow.field_with_name(name).unwrap().clone())
                .collect::<Vec<_>>(),
        );
        let demand = limit.map(|fetch| Demand {
            ordering,
            fetch,
            residual: condition
                .iter()
                .flat_map(split_conjunction)
                .cloned()
                .collect(),
        });
        match select_access_with(
            &RuleBased,
            &self.source,
            condition.as_ref(),
            demand.as_ref(),
            &projection,
            around,
        )
        .unwrap()
        {
            Access::Scan => "scan".to_owned(),
            Access::Primary(_) => "primary".to_owned(),
            Access::Index { candidates, bound } => {
                let candidates = candidates
                    .iter()
                    .map(|candidate| {
                        let order = candidate
                            .ordering
                            .iter()
                            .map(|column| {
                                format!(
                                    "{} {} NULLS {}",
                                    column.name,
                                    if column.descending { "DESC" } else { "ASC" },
                                    if column.nulls_first { "FIRST" } else { "LAST" },
                                )
                            })
                            .collect::<Vec<_>>();
                        let compared = if candidate.scan_dense_key {
                            " vs key"
                        } else {
                            ""
                        };
                        if order.is_empty() {
                            format!("{}{compared}", candidate.index)
                        } else {
                            format!("{} ({}){compared}", candidate.index, order.join(", "))
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                match bound {
                    Some(bound) => format!("{candidates}; bound {bound}"),
                    None => candidates,
                }
            }
        }
    }

    /// Plans every row, and lists those whose choice isn't the expected one.
    fn mismatches(&self, rows: &[(&str, &str)]) -> Vec<String> {
        rows.iter()
            .filter_map(|&(sql, expected)| {
                let chosen = self.plan(sql);
                (chosen != expected)
                    .then(|| format!("{sql}\n  expected: {expected}\n  chosen:   {chosen}"))
            })
            .collect()
    }

    /// The lanes `index`'s candidate for `condition` keeps, as the policy sees
    /// them.
    fn lanes(&self, index: &str, condition: &str) -> Option<LaneChoice> {
        self.candidate(index, &[], condition).lanes
    }

    /// `index`'s candidate for a query of `columns` and `condition`, which
    /// the source reads.
    fn candidate(&self, index: &str, columns: &[&str], condition: &str) -> Candidate {
        let declared = self
            .source
            .indexes
            .iter()
            .find(|declared| declared.identity() == index)
            .unwrap();
        let condition = self.condition(condition);
        let mut read: Vec<_> = collect_columns(&condition)
            .into_iter()
            .map(|column| column.name().to_owned())
            .chain(columns.iter().map(|&column| column.to_owned()))
            .collect();
        read.sort();
        read.dedup();
        let projection = Schema::new(
            read.iter()
                .map(|name| self.arrow.field_with_name(name).unwrap().clone())
                .collect::<Vec<_>>(),
        );
        declared
            .candidate(&[condition], &projection)
            .unwrap()
            .unwrap()
    }
}

/// The planners of `sys_invocation_status` and `sys_vqueue_entry_status`, on
/// a single-node cluster that reads indexes.
async fn planners() -> (Planner, Planner) {
    let env = TestCoreEnv::create_with_single_node(1, 1).await;
    let mut config = Configuration::default();
    config.common.experimental.set_indexes(true);
    Configuration::set(config);
    let sources = SourceRegistry::local_only(env.metadata);
    (
        Planner::new(
            sources.create_declared_source::<SysInvocationStatusTable>(),
            InvocationStatus::arrow_schema(),
        ),
        Planner::new(
            sources.create_declared_source::<SysVqueueEntryStatusTable>(),
            VqueueEntryStatus::arrow_schema(),
        ),
    )
}

/// Each table chooses its index reads as today, for each kind of condition
/// and demand: the first rows in an index's order, forward and backward with
/// either NULL placement; any rows (`LIMIT` alone); none (no `LIMIT`); with
/// the index's keys holding every column the query reads, or not.
///
/// `sys_invocation_status` declares `entry_by_status_created/1`,
/// `entry_by_status_transitioned/1`, then `entry_by_created/1`;
/// `sys_vqueue_entry_status` the stage tables by queue
/// (`vqueue_stages`), `entry_by_status_created/1`,
/// `entry_by_status_transitioned/1`, the stage tables by stage, then
/// `entry_by_created/1`. `sys_vqueues` is a view of the entries' table, its
/// `id` their `vqueue_id`: its queries reach the same source and choose as
/// the entries' rows below.
#[restate_core::test]
async fn each_table_chooses_its_index_reads_as_today() {
    let (invocations, entries) = planners().await;
    #[rustfmt::skip]
    let invocation_rows = [
        // Every invocation by creation time: the creation index, in its order
        // or its exact reverse, either NULL placement, as `created_at` is never
        // NULL. The query's spelling is shipped.
        ("SELECT id ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "entry_by_created/1 (created_at DESC NULLS LAST); bound 5"),
        ("SELECT id ORDER BY created_at DESC NULLS FIRST LIMIT 5",
            "entry_by_created/1 (created_at DESC NULLS FIRST); bound 5"),
        ("SELECT id ORDER BY created_at ASC NULLS FIRST LIMIT 5",
            "entry_by_created/1 (created_at ASC NULLS FIRST); bound 5"),
        ("SELECT id ORDER BY created_at ASC NULLS LAST LIMIT 5",
            "entry_by_created/1 (created_at ASC NULLS LAST); bound 5"),
        // One scope's, or one unscoped object's, invocations: their partition
        // key is pinned, and their statuses are read alone (G0).
        ("SELECT id WHERE scope = 'tenant' ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "scan"),
        ("SELECT id WHERE scope IS NULL AND target_service_key = 'k' ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "scan"),
        ("SELECT id WHERE scope = 'tenant' AND effective_status = 'failed' ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "scan"),
        // But one key's statuses since a time: the creation index, which each
        // partition compares with the key's statuses, reading whichever has
        // fewer bytes (G0, as G7). Not for any of its first rows, its keys
        // alone, several keys, or up to a time.
        ("SELECT modified_at WHERE scope = 'tenant' AND created_at >= T1",
            "entry_by_created/1 vs key"),
        ("SELECT modified_at WHERE scope IS NULL AND target_service_key = 'k' AND created_at >= T1",
            "entry_by_created/1 vs key"),
        ("SELECT modified_at WHERE scope = 'tenant' AND created_at >= T1 LIMIT 5",
            "scan"),
        ("SELECT modified_at WHERE scope = 'tenant' AND created_at >= T1 ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "scan"),
        ("SELECT id WHERE scope = 'tenant' AND created_at >= T1",
            "scan"),
        ("SELECT count(*) WHERE scope = 'tenant' AND created_at >= T1",
            "scan"),
        ("SELECT modified_at WHERE scope IN ('a', 'b') AND created_at >= T1",
            "scan"),
        ("SELECT modified_at WHERE scope = 'tenant' AND created_at <= T1",
            "scan"),
        // A status narrows the status index's lanes: it comes first, the
        // creation index after it, in the same order.
        ("SELECT id WHERE effective_status = 'failed' ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 5"),
        ("SELECT id WHERE effective_status = 'failed' ORDER BY created_at DESC NULLS FIRST LIMIT 5",
            "entry_by_status_created/1 (created_at DESC NULLS FIRST), entry_by_created/1 (created_at DESC NULLS FIRST); bound 5"),
        ("SELECT id WHERE effective_status = 'failed' ORDER BY created_at ASC NULLS FIRST LIMIT 5",
            "entry_by_status_created/1 (created_at ASC NULLS FIRST), entry_by_created/1 (created_at ASC NULLS FIRST); bound 5"),
        ("SELECT id WHERE effective_status = 'failed' ORDER BY created_at ASC NULLS LAST LIMIT 5",
            "entry_by_status_created/1 (created_at ASC NULLS LAST), entry_by_created/1 (created_at ASC NULLS LAST); bound 5"),
        // The deprecated `status` narrows the lanes too, and so does
        // `completed`, either way.
        ("SELECT id WHERE status = 'completed' ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 5"),
        ("SELECT id WHERE completed ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 5"),
        ("SELECT id WHERE NOT completed ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 5"),
        // Finished invocations by transition time, when they finished: the
        // transition index alone, in its order or its exact reverse.
        ("SELECT id WHERE completed ORDER BY transitioned_at DESC NULLS LAST LIMIT 5",
            "entry_by_status_transitioned/1 (transitioned_at DESC NULLS LAST); bound 5"),
        ("SELECT id WHERE completed ORDER BY transitioned_at DESC NULLS FIRST LIMIT 5",
            "entry_by_status_transitioned/1 (transitioned_at DESC NULLS FIRST); bound 5"),
        ("SELECT id WHERE completed ORDER BY transitioned_at ASC NULLS FIRST LIMIT 5",
            "entry_by_status_transitioned/1 (transitioned_at ASC NULLS FIRST); bound 5"),
        ("SELECT id WHERE effective_status = 'failed' ORDER BY transitioned_at ASC NULLS LAST LIMIT 5",
            "entry_by_status_transitioned/1 (transitioned_at ASC NULLS LAST); bound 5"),
        // Finished invocations by when they completed: a finished entry's
        // transition is its completion, so the transition index serves
        // `completed_at` for finished lanes only, shipped under that name.
        ("SELECT id WHERE completed ORDER BY completed_at DESC NULLS LAST LIMIT 5",
            "entry_by_status_transitioned/1 (completed_at DESC NULLS LAST); bound 5"),
        ("SELECT id WHERE stage = 'finished' ORDER BY completed_at DESC NULLS FIRST LIMIT 5",
            "entry_by_status_transitioned/1 (completed_at DESC NULLS FIRST); bound 5"),
        ("SELECT id WHERE effective_status IN ('succeeded', 'failed') ORDER BY completed_at ASC NULLS LAST LIMIT 5",
            "entry_by_status_transitioned/1 (completed_at ASC NULLS LAST); bound 5"),
        ("SELECT id WHERE effective_status = 'killed' ORDER BY completed_at DESC NULLS LAST LIMIT 5",
            "entry_by_status_transitioned/1 (completed_at DESC NULLS LAST); bound 5"),
        ("SELECT id WHERE effective_status IN ('cancelled', 'killed') ORDER BY completed_at DESC NULLS LAST LIMIT 5",
            "entry_by_status_transitioned/1 (completed_at DESC NULLS LAST); bound 5"),
        // A lane outside Finished, whose invocations have no `completed_at`, or
        // every lane: the transition index doesn't serve it.
        ("SELECT id WHERE effective_status IN ('failed', 'running') ORDER BY completed_at DESC NULLS LAST LIMIT 5",
            "scan"),
        ("SELECT id ORDER BY completed_at DESC NULLS LAST LIMIT 5",
            "scan"),
        // Every invocation by transition time keeps all of its lanes: scan.
        ("SELECT id ORDER BY transitioned_at DESC NULLS LAST LIMIT 5",
            "scan"),
        // Another order, or a longer one, isn't an index's: scan, unless the
        // keys alone since a time hold every column read, for the plan to sort.
        ("SELECT id WHERE stage = 'finished' ORDER BY modified_at DESC NULLS LAST LIMIT 5",
            "scan"),
        ("SELECT id ORDER BY created_at DESC NULLS LAST, id ASC NULLS LAST LIMIT 5",
            "scan"),
        ("SELECT id WHERE created_at >= T1 ORDER BY id ASC NULLS LAST LIMIT 5",
            "entry_by_status_created/1, entry_by_created/1"),
        // Any rows: an index whose read the conditions narrow, in no order,
        // without a bound. The creation index narrows by service, or a prefix
        // of it, or time, not by what its values hold; since a time, the
        // status index's keys alone come first, as they hold the IDs, but not
        // `canonical_id`.
        ("SELECT id LIMIT 5",
            "scan"),
        ("SELECT id WHERE target_service_name = 'Utils' LIMIT 5",
            "entry_by_created/1"),
        ("SELECT id WHERE target_service_name LIKE 'Util%' LIMIT 5",
            "entry_by_created/1"),
        ("SELECT id WHERE scope LIKE 'tenant-%' LIMIT 5",
            "scan"),
        ("SELECT id WHERE created_at >= T1 LIMIT 5",
            "entry_by_status_created/1, entry_by_created/1"),
        ("SELECT id, canonical_id WHERE created_at >= T1 LIMIT 5",
            "entry_by_created/1"),
        ("SELECT id WHERE effective_status = 'failed' LIMIT 5",
            "entry_by_status_created/1, entry_by_status_transitioned/1"),
        ("SELECT id WHERE stage = 'inbox' AND target_service_name = 'Utils' LIMIT 5",
            "entry_by_status_created/1, entry_by_status_transitioned/1, entry_by_created/1"),
        // No rows asked for, an ORDER BY without a LIMIT included: the status
        // index's keys alone where they hold every column read, since a time
        // (G3) or instead of a scan (G6), here only the failed lane. Not for
        // `canonical_id`. Since a time, the creation index's statuses after
        // them (G7), which a partition fetches unless they're much of it.
        ("SELECT id WHERE effective_status = 'failed'",
            "entry_by_status_created/1"),
        ("SELECT id WHERE effective_status = 'failed' ORDER BY created_at DESC NULLS LAST",
            "entry_by_status_created/1"),
        ("SELECT count(*) WHERE stage = 'finished' AND created_at >= T1",
            "entry_by_status_created/1, entry_by_created/1"),
        ("SELECT count(*) WHERE effective_status = 'failed' AND created_at >= T1",
            "entry_by_status_created/1, entry_by_created/1"),
        ("SELECT count(*) WHERE completed AND transitioned_at >= T1",
            "entry_by_status_transitioned/1"),
        ("SELECT id WHERE transitioned_at >= T1 LIMIT 5",
            "entry_by_status_transitioned/1"),
        ("SELECT canonical_id WHERE stage = 'finished' AND created_at >= T1",
            "entry_by_created/1"),
        ("SELECT modified_at WHERE created_at >= T1",
            "entry_by_created/1"),
        ("SELECT modified_at WHERE created_at >= T1 ORDER BY modified_at DESC NULLS LAST LIMIT 5",
            "entry_by_created/1"),
        // In the transition order, which the transition index delivers but
        // can't serve with all its lanes: the statuses since the time.
        ("SELECT id, transitioned_at WHERE created_at >= T1 ORDER BY transitioned_at DESC NULLS LAST LIMIT 5",
            "entry_by_created/1"),
        ("SELECT id, transitioned_at WHERE created_at >= T1 ORDER BY transitioned_at ASC NULLS FIRST LIMIT 5",
            "entry_by_created/1"),
        // The status index holds the status, the creation index the caller;
        // neither both.
        ("SELECT status WHERE invoked_by_service_name = 'Edge' AND created_at >= T1",
            "entry_by_created/1"),
        // Up to a time, the statuses of most invocations: a scan.
        ("SELECT modified_at WHERE created_at <= T1",
            "scan"),
    ];
    #[rustfmt::skip]
    let entry_rows = [
        // Every entry by creation time: the creation index, as for invocations.
        ("SELECT entry_id, deployment ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "entry_by_created/1 (created_at DESC NULLS LAST); bound 5"),
        ("SELECT entry_id, deployment ORDER BY created_at DESC NULLS FIRST LIMIT 5",
            "entry_by_created/1 (created_at DESC NULLS FIRST); bound 5"),
        ("SELECT entry_id, deployment ORDER BY created_at ASC NULLS FIRST LIMIT 5",
            "entry_by_created/1 (created_at ASC NULLS FIRST); bound 5"),
        ("SELECT entry_id, deployment ORDER BY created_at ASC NULLS LAST LIMIT 5",
            "entry_by_created/1 (created_at ASC NULLS LAST); bound 5"),
        // A stage narrows the status index's lanes. The stage tables could
        // read the running entries in no order: after an ordered first
        // candidate, they aren't listed.
        ("SELECT entry_id, deployment WHERE stage = 'running' ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 5"),
        ("SELECT entry_id, deployment WHERE stage = 'running' ORDER BY created_at DESC NULLS FIRST LIMIT 5",
            "entry_by_status_created/1 (created_at DESC NULLS FIRST), entry_by_created/1 (created_at DESC NULLS FIRST); bound 5"),
        ("SELECT entry_id, deployment WHERE stage = 'running' ORDER BY created_at ASC NULLS FIRST LIMIT 5",
            "entry_by_status_created/1 (created_at ASC NULLS FIRST), entry_by_created/1 (created_at ASC NULLS FIRST); bound 5"),
        ("SELECT entry_id, deployment WHERE stage = 'running' ORDER BY created_at ASC NULLS LAST LIMIT 5",
            "entry_by_status_created/1 (created_at ASC NULLS LAST), entry_by_created/1 (created_at ASC NULLS LAST); bound 5"),
        // Finished entries by transition time: the transition index alone.
        ("SELECT entry_id, deployment WHERE stage = 'finished' ORDER BY transitioned_at DESC NULLS LAST LIMIT 5",
            "entry_by_status_transitioned/1 (transitioned_at DESC NULLS LAST); bound 5"),
        ("SELECT entry_id, deployment WHERE stage = 'finished' ORDER BY transitioned_at DESC NULLS FIRST LIMIT 5",
            "entry_by_status_transitioned/1 (transitioned_at DESC NULLS FIRST); bound 5"),
        ("SELECT entry_id, deployment WHERE stage = 'finished' ORDER BY transitioned_at ASC NULLS FIRST LIMIT 5",
            "entry_by_status_transitioned/1 (transitioned_at ASC NULLS FIRST); bound 5"),
        ("SELECT entry_id, deployment WHERE stage = 'finished' ORDER BY transitioned_at ASC NULLS LAST LIMIT 5",
            "entry_by_status_transitioned/1 (transitioned_at ASC NULLS LAST); bound 5"),
        // A queue's page by creation time: the stage tables, at the queue's
        // points, in no order, and no bound: the plan sorts above the source.
        // The queue pins its partition key, so a partition that can't read
        // the stage tables reads that key's entries alone, not another index
        // (G0).
        ("SELECT entry_id, status, created_at WHERE vqueue_id = '{queue}' AND stage = 'inbox' ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "vqueue_stages"),
        ("SELECT entry_id, status, created_at WHERE vqueue_id = '{queue}' ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "vqueue_stages"),
        // One scope's entries: their partition key is pinned (G0).
        ("SELECT entry_id, deployment WHERE scope = 'tenant' ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "scan"),
        // Alternatives of a stage and a time: the status index reads both
        // stages from the earlier time, wider than the condition, which each
        // row is checked against.
        ("SELECT entry_id, status, created_at WHERE (stage = 'inbox' AND created_at >= T1) OR (stage = 'finished' AND created_at >= T2) ORDER BY created_at DESC NULLS LAST LIMIT 5",
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 5"),
        // Any rows: the creation index narrows by time only; a stage reads
        // both status indexes, the transition index after its sibling, and an
        // active stage the stage tables too.
        ("SELECT entry_id, deployment LIMIT 5",
            "scan"),
        ("SELECT entry_id, deployment WHERE created_at >= T1 LIMIT 5",
            "entry_by_created/1"),
        ("SELECT entry_id, deployment WHERE stage = 'inbox' LIMIT 5",
            "entry_by_status_created/1, entry_by_status_transitioned/1, vqueue_stages"),
        ("SELECT entry_id, deployment WHERE stage = 'finished' LIMIT 5",
            "entry_by_status_created/1, entry_by_status_transitioned/1"),
        // No rows asked for: the stage tables for a queue, or for active
        // stages; any stages where the query reads only what they hold.
        ("SELECT entry_id, deployment WHERE vqueue_id = '{queue}'",
            "vqueue_stages"),
        ("SELECT entry_id, deployment WHERE stage = 'inbox'",
            "vqueue_stages"),
        ("SELECT entry_id, deployment WHERE stage = 'finished'",
            "scan"),
        ("SELECT count(*) WHERE stage = 'finished'",
            "vqueue_stages"),
        // An index's keys alone where they hold every column read and the time
        // is bounded from below ("since T"), the creation index's included
        // (G3). Up to a time, the first index whose keys hold every column
        // read, instead of a scan (G6), only for a query that reads a target:
        // the transition index, not the stage tables, whose records are as
        // large as the entries'. The scan reads the entries' own columns
        // faster than the walk.
        ("SELECT count(*) WHERE stage = 'finished' AND transitioned_at >= T1",
            "entry_by_status_transitioned/1, vqueue_stages"),
        ("SELECT count(*) WHERE created_at >= T1",
            "entry_by_status_created/1, entry_by_created/1"),
        ("SELECT count(*) WHERE transitioned_at <= T1 AND target_handler_name = 'h'",
            "entry_by_status_transitioned/1"),
        ("SELECT count(*) WHERE transitioned_at <= T1",
            "scan"),
        // So for a page in an order no index delivers, for the plan to sort.
        ("SELECT entry_id WHERE created_at >= T1 ORDER BY entry_id ASC NULLS LAST LIMIT 5",
            "entry_by_status_created/1, entry_by_created/1"),
        // The transition index's values hold the creation time: its keys alone
        // answer a page of those created since a time, newest transitioned
        // first, and the keys transitioned since a time, which a scan or the
        // stage tables would read all of.
        ("SELECT entry_id, transitioned_at WHERE stage = 'finished' AND status IN ('succeeded') AND created_at > T1 ORDER BY transitioned_at DESC NULLS LAST LIMIT 250",
            "entry_by_status_transitioned/1 (transitioned_at DESC NULLS LAST); bound 250"),
        ("SELECT entry_id, created_at WHERE transitioned_at >= T1",
            "entry_by_status_transitioned/1"),
        ("SELECT entry_id, created_at WHERE stage = 'finished' AND transitioned_at >= T1",
            "entry_by_status_transitioned/1, vqueue_stages"),
        // But not a page in the creation order another index delivers.
        ("SELECT entry_id, created_at WHERE transitioned_at >= T1 ORDER BY created_at DESC NULLS LAST LIMIT 250",
            "entry_by_created/1 (created_at DESC NULLS LAST); bound 250"),
        ("SELECT entry_id, created_at WHERE stage = 'finished' AND status = 'succeeded' AND transitioned_at >= T1 ORDER BY created_at DESC NULLS LAST LIMIT 250",
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 250"),
    ];
    let mut mismatches = invocations.mismatches(&invocation_rows);
    mismatches.extend(entries.mismatches(&entry_rows));
    assert!(mismatches.is_empty(), "\n{}", mismatches.join("\n"));

    // The alternatives' union: both stages, from the earlier time.
    let restriction = EntryStatusByStatusCreated::guarantees(
        &index_alternatives::<EntryStatusByStatusCreated>(&[entries.condition(
            "(stage = 'inbox' AND created_at >= T1) OR (stage = 'finished' AND created_at >= T2)",
        )])
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        restriction.stage,
        Domain::values([Stage::Inbox, Stage::Finished])
    );
    assert_eq!(
        restriction.created_at,
        Domain::comparison(Operator::GtEq, MillisSinceEpoch::new(1_744_010_000_000))
    );
}

/// What entries choose, next to invocations.
enum Entries {
    /// The same.
    Alike,
    /// Something else, for the reason the row gives.
    Differ(&'static str),
}

/// The same conditions choose alike on both tables: invocations' `stage`, their
/// `effective_status` as the entries' `status`, their `completed` as the
/// entries' Finished stage, and windows of creation time. Where they don't
/// today, the row says why and pins both sides, so a later change that removes
/// a difference flips its own row.
///
/// A row selects the IDs, `id` of invocations, `entry_id` and `deployment`,
/// which no index holds, of entries, or only `entry_id`; or `count(*)`,
/// nothing.
#[restate_core::test]
async fn the_same_conditions_choose_alike_on_both_tables() {
    use Entries::{Alike, Differ};

    let (invocations, entries) = planners().await;
    let (ids, count) = (("id", "entry_id, deployment"), ("count(*)", "count(*)"));
    let page = "ORDER BY created_at DESC NULLS LAST LIMIT 5";
    // The active entries, as a query found slow on a cluster asks for them:
    // the inbox's of some statuses, every other active stage's.
    let active = |status: &str| {
        format!(
            "stage IN ('inbox', 'running', 'suspended', 'paused') AND ((stage = 'inbox' AND \
             {status} IN ('new', 'backing-off', 'started', 'ready', 'yielded')) OR \
             stage = 'running' OR stage = 'suspended' OR stage = 'paused')"
        )
    };
    let (active_invocations, active_entries) = (active("effective_status"), active("status"));
    #[rustfmt::skip]
    let rows = [
        // (selected, invocations' condition, the entries', the rest of the
        // query, what invocations choose, what entries choose)
        (ids, "stage = 'finished'", "stage = 'finished'", page,
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 5", Alike),
        (ids, "effective_status = 'failed'", "status = 'failed'", "ORDER BY created_at ASC NULLS FIRST LIMIT 5",
            "entry_by_status_created/1 (created_at ASC NULLS FIRST), entry_by_created/1 (created_at ASC NULLS FIRST); bound 5", Alike),
        (ids, "effective_status IN ('running', 'suspended')", "status IN ('running', 'suspended')", page,
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 5", Alike),
        (ids, "stage = 'inbox' AND created_at < T1", "stage = 'inbox' AND created_at < T1", "ORDER BY created_at DESC NULLS FIRST LIMIT 5",
            "entry_by_status_created/1 (created_at DESC NULLS FIRST), entry_by_created/1 (created_at DESC NULLS FIRST); bound 5", Alike),
        // The newest since a time: both status indexes hold the IDs and
        // creation times, but read in no order (G3) they would read every lane
        // since the time for the plan to sort. The creation index reads in
        // order and stops after the LIMIT (G1).
        (("id", "entry_id"), "created_at >= T1", "created_at >= T1", page,
            "entry_by_created/1 (created_at DESC NULLS LAST); bound 5", Alike),
        // Any rows of a window: invocations' IDs and creation times are in the
        // status index's keys, which come first (G3), in no order; entries'
        // query reads `deployment`, which no key holds.
        (ids, "created_at >= T2 AND created_at < T1", "created_at >= T2 AND created_at < T1", "LIMIT 5",
            "entry_by_status_created/1, entry_by_created/1", Differ("entry_by_created/1")),
        // Invocations' `completed` narrows the status index's lanes to
        // Finished's, as the finished stage does.
        (ids, "completed", "stage = 'finished'", page,
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 5", Alike),
        // Both count since a time through the status index's keys alone, all
        // of its lanes, and the creation index's after it.
        (count, "created_at >= T1", "created_at >= T1", "",
            "entry_by_status_created/1, entry_by_created/1", Alike),
        // The transition index is read for any rows too, after its creation
        // sibling.
        (ids, "stage = 'finished'", "stage = 'finished'", "LIMIT 5",
            "entry_by_status_created/1, entry_by_status_transitioned/1", Alike),
        // And for the newest finished, by when they finished.
        (ids, "completed", "stage = 'finished'", "ORDER BY transitioned_at DESC NULLS LAST LIMIT 5",
            "entry_by_status_transitioned/1 (transitioned_at DESC NULLS LAST); bound 5", Alike),
        // Both read a status index's keys alone; invocations the creation
        // index's statuses since the time too (G7), entries the stage tables'
        // records.
        (count, "stage = 'finished' AND created_at >= T1", "stage = 'finished' AND created_at >= T1", "",
            "entry_by_status_created/1, entry_by_created/1", Differ("entry_by_status_created/1, vqueue_stages")),
        // Each alternative of the active entries keeps its own lanes, below,
        // which narrow the status index as their union did.
        (("id", "entry_id"), active_invocations.as_str(), active_entries.as_str(), "ORDER BY created_at DESC NULLS LAST LIMIT 250",
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 250", Alike),
        // An impossible condition reads complete primary keys, none of them,
        // before any index is considered; nor would an index get a restriction
        // (below). So no index needs to check for an empty list of services.
        (ids, "target_service_name = 'A' AND target_service_name = 'B'", "target_service_name = 'A' AND target_service_name = 'B'", page,
            "primary", Alike),
        // A service and a stage: the status index with the service's runs.
        (ids, "target_service_name = 'Utils' AND stage = 'inbox'", "target_service_name = 'Utils' AND stage = 'inbox'", page,
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 5", Alike),
    ];
    let query = |select: &str, condition: &str, rest: &str| {
        format!("SELECT {select} WHERE {condition} {rest}")
            .trim_end()
            .to_owned()
    };
    let mut mismatches = Vec::new();
    for ((select, entry_select), condition, entry_condition, rest, chosen, entry_chosen) in rows {
        let entry_chosen = match entry_chosen {
            Alike => chosen,
            Differ(entry_chosen) => {
                assert_ne!(entry_chosen, chosen, "a difference differs");
                entry_chosen
            }
        };
        mismatches.extend(invocations.mismatches(&[(&query(select, condition, rest), chosen)]));
        mismatches.extend(
            entries.mismatches(&[(&query(entry_select, entry_condition, rest), entry_chosen)]),
        );
    }
    assert!(mismatches.is_empty(), "\n{}", mismatches.join("\n"));

    // The active entries' lanes, alike on both tables: each alternative's, 4
    // of the inbox's and the 30 of the other stages, not (inbox, scheduled),
    // which may hold most entries. The alternatives' union restricts no
    // status, since the other stages' alternatives don't: it keeps every lane
    // of the four stages, 40.
    for (planner, condition) in [
        (&invocations, &active_invocations),
        (&entries, &active_entries),
    ] {
        assert_eq!(
            planner.lanes("entry_by_status_created/1", condition),
            Some(LaneChoice {
                kept: 34,
                total: 50,
                bulk: false
            }),
            "{condition}"
        );
    }
    let invocation =
        index_restriction::<EntryByStatusCreated>(&[invocations.condition(&active_invocations)])
            .unwrap()
            .unwrap();
    let entry =
        index_restriction::<EntryStatusByStatusCreated>(&[entries.condition(&active_entries)])
            .unwrap()
            .unwrap();
    let read: Vec<_> = EntryByStatusCreatedKey::entry_lanes(entry.alternatives()).collect();
    assert_eq!(
        EntryByStatusCreatedKey::lanes(invocation.alternatives()).collect::<Vec<_>>(),
        read
    );
    assert!(!read.contains(&(Stage::Inbox, Status::Scheduled)));
    let union: Vec<_> =
        EntryByStatusCreatedKey::entry_lanes(std::slice::from_ref(entry.union())).collect();
    assert_eq!(union.len(), 40);
    assert!(union.contains(&(Stage::Inbox, Status::Scheduled)));
    assert!(read.iter().all(|lane| union.contains(lane)));

    // Nor would an index's policy run: no alternative of an impossible
    // condition survives the analysis, so neither index of invocations gets a
    // restriction, and none needs to check for an empty list of services.
    for condition in [
        "target_service_name = 'A' AND target_service_name = 'B'",
        "target_service_name IN ('A', 'B') AND target_service_name = 'C'",
        "(target_service_name = 'A' AND target_service_name = 'B') OR (target_service_name = 'C' AND target_service_name <> 'C')",
    ] {
        let filters = [invocations.condition(condition)];
        assert!(
            index_restriction::<EntryByCreated>(&filters)
                .unwrap()
                .is_none(),
            "{condition}"
        );
        assert!(
            index_restriction::<EntryByStatusCreated>(&filters)
                .unwrap()
                .is_none(),
            "{condition}"
        );
    }
}

/// A service restricts the runs of the entry indexes' keys, which hold it, so
/// a page of a service's entries seeks to its runs: the UI's page of a
/// service's inbox, newest created first, and a page of some services'
/// finished entries read the status index, then the creation index, each
/// with the service restricted. Every entry index's keys and values hold an
/// entry's target, so a read of a status index's keys alone covers the
/// target's columns with the stage, but not the deployment, which no key holds.
#[restate_core::test]
async fn a_service_narrows_the_entry_indexes() {
    let (_, entries) = planners().await;
    let ui = "target_service_name = 'Utils' AND stage = 'inbox'";
    let finished = "stage = 'finished' AND target_service_name IN ('Utils', 'Counter')";
    let since = "stage = 'finished' AND created_at >= T1";
    #[rustfmt::skip]
    let rows = [
        (format!("SELECT entry_id WHERE {ui} ORDER BY created_at DESC NULLS LAST LIMIT 250"),
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 250"),
        (format!("SELECT entry_id WHERE {finished} ORDER BY created_at DESC NULLS LAST LIMIT 250"),
            "entry_by_status_created/1 (created_at DESC NULLS LAST), entry_by_created/1 (created_at DESC NULLS LAST); bound 250"),
        // No rows asked for: the status index's keys alone, which hold the
        // targets, as for `count(*)` (above), but not the stage tables'.
        (format!("SELECT entry_id, target_service_name, target_handler_name, scope WHERE {since}"),
            "entry_by_status_created/1"),
        (format!("SELECT entry_id, deployment WHERE {since}"),
            "scan"),
    ];
    let rows: Vec<_> = rows
        .iter()
        .map(|(sql, chosen)| (sql.as_str(), *chosen))
        .collect();
    let mismatches = entries.mismatches(&rows);
    assert!(mismatches.is_empty(), "\n{}", mismatches.join("\n"));

    let targets = [
        "entry_id",
        "created_at",
        "target_service_name",
        "target_handler_name",
        "scope",
    ];
    for (condition, services) in [(ui, 1), (finished, 2)] {
        for index in ["entry_by_status_created/1", "entry_by_created/1"] {
            let candidate = entries.candidate(index, &targets, condition);
            // The fields after the lanes: the hour, the service, the time.
            assert_eq!(
                candidate.fields[1],
                FieldRestriction {
                    column: Some("target_service_name"),
                    restriction: Some(Restriction::Points(services)),
                },
                "{index}: {condition}"
            );
            // The status index's keys hold the condition's stage too, so they
            // alone cover the query; the creation index's don't hold it.
            assert_eq!(
                candidate.covered,
                index == "entry_by_status_created/1",
                "{index}: {condition}"
            );
            assert!(
                !entries
                    .candidate(index, &["entry_id", "deployment"], condition)
                    .covered
            );
        }
    }
}

/// A query that reads only what an index's keys hold, and asks nothing of the
/// source's rows, walks the first such index instead of scanning every row
/// (G6), as the counts by an entry's target or an invocation's caller do. A
/// key lookup still wins, and a LIMIT, the stage tables, an index that doesn't
/// hold every column read, or a query of the entries that reads nothing the
/// scan looks up per entry (no handler or origin) keep the scan.
#[restate_core::test]
async fn covered_reads_walk_an_index_instead_of_a_scan() {
    let (invocations, entries) = planners().await;
    #[rustfmt::skip]
    let invocation_rows = [
        // Counts by service, or of a caller's invocations.
        ("SELECT target_service_name",
            "entry_by_status_created/1"),
        ("SELECT id WHERE invoked_by_service_name = 'Edge'",
            "entry_by_created/1"),
        // A LIMIT can stop a scan early.
        ("SELECT id WHERE invoked_by_service_name = 'Edge' LIMIT 5",
            "scan"),
        // No index holds the deployment.
        ("SELECT id, pinned_deployment_id",
            "scan"),
    ];
    #[rustfmt::skip]
    let entry_rows = [
        // Counts by target.
        ("SELECT target_service_name, target_handler_name, scope",
            "entry_by_status_created/1"),
        // The scan takes the service and the scope from each queue, once.
        ("SELECT target_service_name, scope",
            "scan"),
        // A queue is read by its keys, before any index.
        ("SELECT entry_id, target_service_name WHERE vqueue_id = 'q'",
            "primary"),
        ("SELECT target_service_name LIMIT 5",
            "scan"),
        // The transition index's keys hold the time; the stage tables, whose
        // records hold it too, aren't walked.
        ("SELECT entry_id, transitioned_at, target_handler_name",
            "entry_by_status_transitioned/1"),
        // The scan reads the entries' own columns faster than the walk.
        ("SELECT entry_id, transitioned_at",
            "scan"),
        ("SELECT stage, status",
            "scan"),
        ("SELECT entry_id, deployment",
            "scan"),
    ];
    let mut mismatches = invocations.mismatches(&invocation_rows);
    mismatches.extend(entries.mismatches(&entry_rows));
    assert!(mismatches.is_empty(), "\n{}", mismatches.join("\n"));
}

/// A read compared with the rows of the one partition key a query pins (G0)
/// is chosen only where nothing around the source takes its first rows or
/// merges on its key order, which the source's demand may not show, such as
/// a JOIN's; a JOIN's input is otherwise compared alike. With key-pinned scans
/// off, the query reads the creation index's statuses since the time, as any
/// other (G7).
#[restate_core::test]
async fn a_pinned_key_is_compared_where_nothing_relies_on_its_rows() {
    let (invocations, _) = planners().await;
    let since = "SELECT modified_at WHERE scope = 'tenant' AND created_at >= T1";
    let join_input = Surroundings {
        join_input: true,
        ..Surroundings::default()
    };
    assert_eq!(
        invocations.plan_around(since, join_input),
        "entry_by_created/1 vs key"
    );
    for around in [
        Surroundings {
            merges: true,
            ..join_input
        },
        Surroundings {
            limited: true,
            ..join_input
        },
        Surroundings {
            limited: true,
            ..Surroundings::default()
        },
    ] {
        assert_eq!(invocations.plan_around(since, around), "scan", "{around:?}");
    }
    let mut config = Configuration::pinned().as_ref().clone();
    config.admin.query_engine.disable_key_pinned_scans = true;
    Configuration::set(config);
    assert_eq!(invocations.plan(since), "entry_by_created/1");
}
