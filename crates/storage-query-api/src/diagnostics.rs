// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::fmt;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use datafusion::common::{DataFusionError, human_readable_duration};
use datafusion::physical_plan::ExecutionPlan;
use http::HeaderMap;
use metrics::{gauge, histogram};
use tracing::info;

use restate_clock::UniqueTimestamp;
use restate_platform::sync::Mutex;
use restate_util_string::ReString;

use crate::errors::QueryExecutionError;
use crate::metric_definitions::{
    QUERY_DURATION, RUNNING_QUERIES, RUNNING_QUERIES_MAX_AGE, STATUS_LABEL,
};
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

/// State of the output stream, or how a query ended before it had one. Not an
/// acknowledgement of remote-task cleanup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryStatus {
    /// The stream has not yet ended or been dropped.
    Running,
    /// Normal end of stream. Warnings can still indicate partial node results.
    Completed,
    /// The output stream yielded an execution error; or the query failed before it
    /// had one, while it was parsed, planned or started; or its thread panicked.
    Failed,
    /// The consumer dropped the stream before observing its end or an error, or the
    /// caller dropped the query before it had a stream.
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

/// How a query ended. [`Self::report`] writes it as "Query finished" under the
/// `query_engine` target, and ends it in the query metrics. A query that logs
/// "Executing query" ([`PendingQueryEnd::start`]) logs exactly one "Query
/// finished" with the same `session` and `query_ts`. SQL that doesn't parse into
/// a statement has no redacted text to show, so it logs only "Query finished"
/// ([`PendingQueryEnd::unparsed`]).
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
    /// that ended before it had one.
    pub plan: Option<&'a dyn ExecutionPlan>,
}

impl QueryEnd<'_> {
    /// Logs the query's end, records its duration, and stops counting it as running.
    pub fn report(&self) {
        let stats = &self.stats;
        RUNNING.lock().finish(self.session_id, self.query_ts);
        histogram!(
            QUERY_DURATION,
            STATUS_LABEL => stats.status.as_str(),
        )
        .record(stats.total_duration);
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

/// A query from its "Executing query" line until it has an output stream, which
/// then logs its end. [`Self::start`] logs the start line; [settle](Self::settle)
/// it with the result of planning and starting the query:
///
/// - An error ends the query: "Query finished" with `status="failed"`.
/// - Dropped unsettled, because the caller dropped the query meanwhile, for
///   example on a disconnect, it logs `status="cancelled"` with
///   `waiting_for="engine"`, or `status="failed"` with `error_kind="panic"` if its
///   thread is panicking.
///
/// Either way, all of the query's time counts as planning.
#[must_use = "dropping it logs the query as cancelled"]
pub struct PendingQueryEnd<'a> {
    engine: QueryEngineVersion,
    session_id: &'a str,
    query_ts: UniqueTimestamp,
    started: Instant,
    settled: bool,
}

impl<'a> PendingQueryEnd<'a> {
    /// Logs "Executing query" for a query whose SQL parsed, as `redacted_sql`.
    /// `started` is when the query arrived, from which planning is timed.
    pub fn start(
        engine: QueryEngineVersion,
        session_id: &'a str,
        query_ts: UniqueTimestamp,
        started: Instant,
        headers: &HeaderMap,
        redacted_sql: &str,
    ) -> Self {
        RUNNING.lock().start(session_id, query_ts, started);
        info!(
            target: "query_engine",
            session = %session_id,
            query_ts = query_ts.as_u64(),
            engine = engine.as_str(),
            headers = ?headers,
            query = %redacted_sql,
            "Executing query"
        );
        Self {
            engine,
            session_id,
            query_ts,
            started,
            settled: false,
        }
    }

    /// Logs the end of a query whose SQL didn't parse into a statement, which
    /// logged no "Executing query".
    pub fn unparsed(
        engine: QueryEngineVersion,
        session_id: &str,
        query_ts: UniqueTimestamp,
        started: Instant,
        error: &DataFusionError,
    ) {
        log_end_before_output(
            engine,
            session_id,
            query_ts,
            started,
            Some(crate::errors::error_kind(error)),
        );
    }

    /// Logs the query's end if planning or starting it failed. Otherwise its
    /// output stream logs it.
    pub fn settle<T>(mut self, result: &Result<T, QueryExecutionError>) {
        self.settled = true;
        if let Err(error) = result {
            // Irrefutable, so that a new kind of error has to say how it ends the query.
            let QueryExecutionError::DataFusion(error) = error;
            self.log(Some(crate::errors::error_kind(error)));
        }
    }

    fn log(&self, error_kind: Option<&'static str>) {
        log_end_before_output(
            self.engine,
            self.session_id,
            self.query_ts,
            self.started,
            error_kind,
        );
    }
}

impl Drop for PendingQueryEnd<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.log(std::thread::panicking().then_some(crate::errors::PANIC_ERROR_KIND));
        }
    }
}

/// Logs the end of a query that never had an output stream: failed, with
/// `error_kind`, or else cancelled. All of its time counts as planning.
fn log_end_before_output(
    engine: QueryEngineVersion,
    session_id: &str,
    query_ts: UniqueTimestamp,
    started: Instant,
    error_kind: Option<&'static str>,
) {
    let elapsed = started.elapsed();
    QueryEnd {
        engine,
        session_id,
        query_ts,
        stats: QueryStats {
            status: if error_kind.is_some() {
                QueryStatus::Failed
            } else {
                QueryStatus::Cancelled
            },
            total_duration: elapsed,
            execution_duration: Duration::ZERO,
            output_rows: 0,
            output_batches: 0,
            since_last_batch: elapsed,
            // Cancelled, its caller was still waiting for the engine.
            awaiting_engine: error_kind.is_none(),
        },
        error_kind,
        warnings: 0,
        plan: None,
    }
    .report();
}

/// The queries this node coordinates that logged "Executing query" and not yet
/// "Query finished", by identity, with when they arrived.
static RUNNING: LazyLock<Mutex<RunningQueries>> = LazyLock::new(Default::default);

#[derive(Default)]
struct RunningQueries(HashMap<(UniqueTimestamp, ReString), Instant>);

impl RunningQueries {
    fn start(&mut self, session_id: &str, query_ts: UniqueTimestamp, started: Instant) {
        self.0.insert((query_ts, session_id.into()), started);
    }

    /// A query whose SQL didn't parse never started, and isn't here.
    fn finish(&mut self, session_id: &str, query_ts: UniqueTimestamp) {
        self.0.remove(&(query_ts, session_id.into()));
    }

    /// How many queries run at `now`, and for how long the oldest of them has.
    fn at(&self, now: Instant) -> (usize, Duration) {
        let oldest = self
            .0
            .values()
            .map(|started| now.saturating_duration_since(*started))
            .max()
            .unwrap_or_default();
        (self.0.len(), oldest)
    }
}

/// Sets the gauges of the queries this node coordinates, as they are now. The
/// node calls it for each metrics scrape.
pub fn submit_metrics() {
    let (running, max_age) = RUNNING.lock().at(Instant::now());
    gauge!(RUNNING_QUERIES).set(running as f64);
    gauge!(RUNNING_QUERIES_MAX_AGE).set(max_age.as_secs_f64());
}

/// How many queries of `session_id` run, as the query metrics count them.
#[cfg(any(test, feature = "test-util"))]
pub fn running_queries_of(session_id: &str) -> usize {
    RUNNING
        .lock()
        .0
        .keys()
        .filter(|(_, session)| session.as_str() == session_id)
        .count()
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
/// aren't zero: per-expression timings, batch counts and timestamps are left out,
/// and so are ratios and pruning metrics, which have no single value.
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
        let kind_shown = match value {
            MetricValue::Ratio { .. } | MetricValue::PruningMetrics { .. } => false,
            MetricValue::OutputRows(_)
            | MetricValue::OutputBytes(_)
            | MetricValue::SpillCount(_)
            | MetricValue::SpilledBytes(_)
            | MetricValue::SpilledRows(_)
            | MetricValue::Count { .. } => true,
            _ => metric.metric_type() == MetricType::Summary,
        };
        kind_shown && value.as_usize() != 0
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

#[cfg(test)]
mod tests {
    use datafusion::sql::parser::DFParser;

    use super::*;
    use crate::test_util::QueryLog;

    #[test]
    fn a_query_that_ends_before_its_output_logs_one_end() {
        let log = QueryLog::capture();
        let start = || {
            PendingQueryEnd::start(
                QueryEngineVersion::V2,
                "session",
                UniqueTimestamp::MIN,
                Instant::now(),
                &HeaderMap::new(),
                "SELECT ?",
            )
        };
        // Planned and started: the output stream logs the end.
        start().settle(&Ok::<(), QueryExecutionError>(()));
        start().settle(&Err::<(), _>(QueryExecutionError::DataFusion(
            DataFusionError::Plan("no table named 'secret'".into()),
        )));
        // The caller dropped the query while it was planned; a panic dropped it.
        drop(start());
        assert!(
            std::panic::catch_unwind(|| {
                let _end = start();
                panic!("while planning");
            })
            .is_err()
        );
        let unparsed = DFParser::parse_sql("SELEC 1").unwrap_err();
        PendingQueryEnd::unparsed(
            QueryEngineVersion::V2,
            "session",
            UniqueTimestamp::MIN,
            Instant::now(),
            &unparsed,
        );

        let lines = log.lines();
        let starts = lines
            .iter()
            .filter(|line| line.contains("message=Executing query"))
            .count();
        let ends: Vec<_> = lines
            .iter()
            .filter(|line| line.contains("message=Query finished"))
            .collect();
        assert_eq!((starts, ends.len()), (4, 4), "{lines:#?}");
        let [failed, cancelled, panicked, unparsed] = ends[..] else {
            unreachable!()
        };
        assert!(
            failed.contains(r#"status="failed" error_kind="plan""#),
            "{failed}"
        );
        assert!(
            !failed.contains("secret"),
            "messages are never logged: {failed}"
        );
        assert!(
            cancelled.contains(r#"status="cancelled" waiting_for="engine""#),
            "{cancelled}"
        );
        assert!(
            panicked.contains(r#"status="failed" error_kind="panic""#),
            "{panicked}"
        );
        assert!(
            unparsed.contains(r#"status="failed" error_kind="sql""#),
            "{unparsed}"
        );
        // None of them had a plan to show.
        assert!(ends.iter().all(|line| !line.contains("operators")));
    }

    /// A query runs from its start until its end, and the oldest query is the one
    /// that arrived first.
    #[test]
    fn running_queries_count_from_start_to_end() {
        let ts = |n: u64| UniqueTimestamp::try_from(n).unwrap();
        let secs = Duration::from_secs;
        let arrived = Instant::now();
        let now = arrived + secs(10);
        let mut running = RunningQueries::default();
        running.start("a", ts(1), arrived);
        running.start("b", ts(1), arrived + secs(4));
        running.start("a", ts(2), arrived + secs(1));
        assert_eq!(running.at(now), (3, secs(10)));

        running.finish("a", ts(1));
        // A query whose SQL didn't parse ends without having started.
        running.finish("c", ts(3));
        assert_eq!(running.at(now), (2, secs(9)));
        running.finish("a", ts(2));
        assert_eq!(running.at(now), (1, secs(6)));
        running.finish("b", ts(1));
        assert_eq!(running.at(now), (0, Duration::ZERO));
    }
}
