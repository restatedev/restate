// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt;
use std::time::Duration;

use datafusion::common::{DataFusionError, human_readable_duration};
use datafusion::physical_plan::ExecutionPlan;
use http::HeaderMap;
use tracing::info;

use restate_clock::UniqueTimestamp;
use restate_util_string::ReString;

use crate::metrics::{Metric, MetricType, MetricValue, MetricsSet};
use crate::{NodeWarning, QueryEngineVersion};

/// Information known before result streaming starts.
#[derive(Debug, Clone)]
pub struct QueryMetadata {
    pub session_id: ReString,
    /// Query timestamp, used together with `session_id` to identify an execution.
    /// A fresh timestamp is allocated before planning from the environment's shared clock.
    /// This does not yet establish a storage snapshot or a cluster-wide read cutoff.
    pub query_ts: UniqueTimestamp,
    /// Allow-listed request headers retained from the session, including repeated values.
    pub headers: HeaderMap,
    /// Diagnostic SQL with literal values replaced by `?`, or an omission marker.
    /// Identifiers, aliases, and type parameters are retained. Never used for execution.
    pub redacted_sql: ReString,
    /// Parsing, logical planning, optimization, and physical planning.
    pub planning_duration: Duration,
}

/// Query-scoped observations, independent of the result consumer and transport.
pub trait QueryDiagnostics: Send + Sync {
    /// Reads allocation-free output counters and timings without traversing the plan.
    fn snapshot(&self) -> QueryStats;

    /// Reads coordinator operator metrics on demand. Each call walks the plan afresh;
    /// partitions can register metrics lazily. Native DataFusion metric sets preserve
    /// names, labels, partitions, and custom values. Their counters remain live;
    /// only the set membership is snapshotted. Remote scanner internals require
    /// separate reporting.
    fn plan_metrics(&self) -> QueryOperatorStats;

    /// Copies accumulated warnings without draining them or traversing the plan.
    fn warnings(&self) -> Vec<NodeWarning>;
}

/// State of the output stream, not an acknowledgement of remote-task cleanup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryStatus {
    /// The stream has not yet ended or been dropped.
    Running,
    /// Normal end of stream. Warnings can still indicate partial node results.
    Completed,
    /// The output stream yielded an execution error.
    Failed,
    /// The consumer dropped the stream before observing its end or an error.
    Cancelled,
}

impl QueryStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            QueryStatus::Running => "running",
            QueryStatus::Completed => "completed",
            QueryStatus::Failed => "failed",
            QueryStatus::Cancelled => "cancelled",
        }
    }
}

/// Lightweight summary, independent of detailed operator metrics and warnings.
#[derive(Debug, Clone, Copy)]
pub struct QueryStats {
    pub status: QueryStatus,
    /// Wall time from entry to `QuerySession::execute`, including planning and
    /// consumer backpressure. Stops when the output stream ends or is dropped;
    /// does not include session creation or response serialization after that point.
    pub total_duration: Duration,
    /// Wall time since execution started, including consumer backpressure,
    /// excluding planning. Stops when the stream ends or is dropped.
    pub execution_duration: Duration,
    /// Rows and batches yielded by the output stream, not sums over operators.
    pub output_rows: u64,
    pub output_batches: u64,
    /// Wall time since the stream last yielded a batch, or since execution started
    /// if it hasn't yet. Stops when the stream ends or is dropped.
    pub since_last_batch: Duration,
    /// Whether the consumer's last poll found no batch ready, so it was waiting for
    /// the engine rather than the engine for it. For a cancelled query, whether the
    /// consumer gave up waiting, for example on a timeout, or stopped reading.
    pub awaiting_engine: bool,
}

/// Preserves the operator tree, partition identities, and labels without aggregation.
#[derive(Debug, Clone)]
pub struct QueryOperatorStats {
    pub name: ReString,
    pub metrics: Option<MetricsSet>,
    pub children: Vec<QueryOperatorStats>,
}

/// How a query ended. [`Self::log`] writes it as "Query finished" under the
/// `query_engine` target, the counterpart of "Executing query" with the same
/// `session` and `query_ts`: each query that logs one logs the other.
pub struct QueryEnd<'a> {
    pub engine: QueryEngineVersion,
    pub session_id: &'a str,
    pub query_ts: UniqueTimestamp,
    pub stats: QueryStats,
    /// The kind of the error a failed query yielded, see [`crate::errors::error_kind`].
    pub error_kind: Option<&'static str>,
    /// Warnings of nodes whose results are missing or partial.
    pub warnings: usize,
    /// The executed plan, whose operators' metrics are logged. `None` for a query
    /// that failed before it had one.
    pub plan: Option<&'a dyn ExecutionPlan>,
}

impl<'a> QueryEnd<'a> {
    /// A query that failed before it had an output stream: while it was parsed,
    /// planned, or started. All of `elapsed` counts as planning.
    pub fn failed_before_output(
        engine: QueryEngineVersion,
        session_id: &'a str,
        query_ts: UniqueTimestamp,
        elapsed: Duration,
        error: &DataFusionError,
    ) -> Self {
        QueryEnd {
            engine,
            session_id,
            query_ts,
            stats: QueryStats {
                status: QueryStatus::Failed,
                total_duration: elapsed,
                execution_duration: Duration::ZERO,
                output_rows: 0,
                output_batches: 0,
                since_last_batch: Duration::ZERO,
                awaiting_engine: false,
            },
            error_kind: Some(crate::errors::error_kind(error)),
            warnings: 0,
            plan: None,
        }
    }

    pub fn log(&self) {
        let stats = &self.stats;
        // Who was waiting for whom when the consumer dropped the stream.
        let waiting_for =
            (stats.status == QueryStatus::Cancelled).then_some(if stats.awaiting_engine {
                "engine"
            } else {
                "consumer"
            });
        info!(
            target: "query_engine",
            session = %self.session_id,
            query_ts = self.query_ts.as_u64(),
            engine = self.engine.as_str(),
            status = stats.status.as_str(),
            error_kind = self.error_kind,
            waiting_for,
            rows = stats.output_rows,
            batches = stats.output_batches,
            elapsed = %readable(stats.total_duration),
            planning = %readable(stats.total_duration.saturating_sub(stats.execution_duration)),
            since_last_batch = %readable(stats.since_last_batch),
            warnings = self.warnings,
            operators = self.plan.map(|plan| tracing::field::display(OperatorMetrics(plan))),
            "Query finished"
        );
    }
}

/// `duration` as DataFusion shows its metrics' times, such as `elapsed_compute`:
/// `5.93ms`, `1.23s`.
fn readable(duration: Duration) -> String {
    human_readable_duration(u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX))
}

/// The metrics that the operators of an executed plan recorded on this node, for a
/// log line: `Name(metric=value, ...)` for each operator, in plan order. Only
/// DataFusion's summary metrics (rows, bytes and compute time an operator output)
/// and counters are shown, summed over partitions and labels, and only those that
/// aren't zero: per-expression timings, batch counts and timestamps are left out.
/// Operators' expressions aren't shown, so neither is any literal from the query.
///
/// A distributed plan's own operators show only what they recorded on this node,
/// and a plan that executes a copy of its children, as datafusion-distributed's
/// `DistributedExec` does, shows nothing below itself.
pub struct OperatorMetrics<'a>(pub &'a dyn ExecutionPlan);

impl OperatorMetrics<'_> {
    /// Operators shown before the rest are elided.
    const MAX_OPERATORS: usize = 32;

    fn is_shown(metric: &Metric) -> bool {
        let value = metric.value();
        value.as_usize() != 0
            && (metric.metric_type() == MetricType::Summary
                || matches!(
                    value,
                    MetricValue::OutputRows(_)
                        | MetricValue::OutputBytes(_)
                        | MetricValue::SpillCount(_)
                        | MetricValue::SpilledBytes(_)
                        | MetricValue::SpilledRows(_)
                        | MetricValue::Count { .. }
                ))
    }
}

impl fmt::Display for OperatorMetrics<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut shown = 0;
        let mut stack = vec![self.0];
        while let Some(plan) = stack.pop() {
            stack.extend(
                plan.children()
                    .into_iter()
                    .rev()
                    .map(|child| child.as_ref()),
            );
            let Some(metrics) = plan.metrics() else {
                continue;
            };
            let metrics = metrics
                .aggregate_by_name()
                .sorted_for_display()
                .timestamps_removed();
            let mut values = metrics.iter().filter(|metric| Self::is_shown(metric));
            let Some(first) = values.next() else {
                continue;
            };
            if shown == Self::MAX_OPERATORS {
                return f.write_str(" ...");
            }
            if shown > 0 {
                f.write_str(" ")?;
            }
            shown += 1;
            write!(f, "{}({first}", plan.name())?;
            for metric in values {
                write!(f, ", {metric}")?;
            }
            f.write_str(")")?;
        }
        Ok(())
    }
}
