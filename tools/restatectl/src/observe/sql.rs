// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The cluster's SQL tables: read as JSON rows, kept that way in a dump, and decoded into typed
//! rows for the views.
//!
//! Rows decode into structs whose fields all default, so a server that lacks a column (an older
//! version) yields `None` instead of failing the whole read.

use std::collections::{BTreeMap, HashMap};

use arrow::json::ArrayWriter;
use chrono::{DateTime, NaiveDateTime, Utc};
use futures::StreamExt;
use futures::future::join_all;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use tonic::Streaming;
use tonic::transport::Channel;

use restate_cli_util::CliContext;
use restate_core::protobuf::cluster_ctrl_svc::{
    QueryResponse, QueryWarning, new_cluster_ctrl_client,
};

use crate::commands::sql::{QueryEngine, QueryOrigin, RecordBatchStream, query_request_on};

/// The tables the views read once per snapshot.
pub const SETTLED: &[&str] = &["partitions"];
/// The tables whose rows change by the second, sampled for rates.
pub const SAMPLED: &[&str] = &["loglet_workers", "bifrost_read_streams"];
/// More tables a dump keeps for a closer look; the views don't use them.
pub const DUMPED: &[&str] = &["nodes", "logs", "partition_state", "partition_replica_set"];
/// The partition stores' registries and background migration jobs, for the views of their
/// progress; read only by what shows them.
pub const MIGRATIONS: &[&str] = &["registry", "migration_jobs"];
/// The replicas whose processors are starting, with how far each start is. Not a table of the
/// cluster: the columns of `partition_state` that only its node knows, see [`fetch_starts`].
pub const STARTS: &str = "partition_starts";

/// Tables by name: their rows, or why they couldn't be read.
pub type Tables = BTreeMap<String, Result<Vec<Value>, String>>;

/// Reads `tables` concurrently from the node behind `channel`, with the server's default query
/// engine, and warns about each table some node couldn't answer for.
pub async fn fetch(channel: &Channel, tables: &[&str]) -> (Tables, Vec<String>) {
    let results = join_all(tables.iter().map(|table| async move {
        let result = query(channel.clone(), &format!("SELECT * FROM {table}"), None).await;
        (*table, result)
    }))
    .await;
    let mut warnings = Vec::new();
    let tables = results
        .into_iter()
        .map(|(table, result)| {
            let rows = result
                .map(|(rows, node_warnings)| {
                    warnings.extend(incomplete(table, &node_warnings));
                    rows
                })
                .map_err(|err| format!("{err:#}"));
            (table.to_owned(), rows)
        })
        .collect();
    (tables, warnings)
}

/// A warning per node whose rows of `table` are missing from the result: it couldn't be asked,
/// or failed while answering.
/// Reads [`STARTS`], with the warnings about nodes whose rows are missing. Only the distributed
/// query engine has these columns: it asks every node about the processors that it starts. A
/// server that doesn't know the columns is older than them: `None`.
pub async fn fetch_starts(channel: &Channel) -> Option<(Result<Vec<Value>, String>, Vec<String>)> {
    const SQL: &str = "SELECT partition_id, plain_node_id, start_phase, start_phase_since, \
        start_failures, start_last_error, start_snapshot_id, start_snapshot_origin, \
        start_snapshot_bytes, start_snapshot_downloaded_bytes \
        FROM partition_state WHERE start_failures IS NOT NULL";
    match query(channel.clone(), SQL, Some(QueryEngine::V2)).await {
        Ok((rows, node_warnings)) => Some((Ok(rows), incomplete(STARTS, &node_warnings).collect())),
        Err(err) if format!("{err:#}").contains("No field named") => None,
        Err(err) => Some((Err(format!("{err:#}")), Vec::new())),
    }
}

fn incomplete<'a>(
    table: &'a str,
    node_warnings: &'a [QueryWarning],
) -> impl Iterator<Item = String> + 'a {
    node_warnings.iter().map(move |warning| {
        format!(
            "{} incomplete: node {}: {}",
            label(table),
            warning.node_id,
            warning.message
        )
    })
}

/// What `table` holds, for warnings.
pub(crate) fn label(table: &str) -> &str {
    match table {
        "partitions" => "partition replica sets",
        "loglet_workers" => "log tails and trim points",
        "bifrost_read_streams" => "read streams",
        "registry" => "partition store registries",
        "migration_jobs" => "migration jobs",
        STARTS => "starting partition processors",
        other => other,
    }
}

/// A partition's replica set as observed by the queried node (`partitions` table).
#[derive(Debug, Default, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
#[serde(default)]
pub struct PartitionRow {
    pub partition_id: u32,
    pub v_current: Option<u32>,
    pub current_replica_set: Option<String>,
    pub v_next: Option<u32>,
    pub next_replica_set: Option<String>,
}

/// A log-server's state of one loglet (`loglet_workers` table), offsets are loglet-local.
#[derive(Debug, Default, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
#[serde(default)]
pub struct LogletWorkerRow {
    pub plain_node_id: String,
    pub log_id: u32,
    pub segment_index: u32,
    pub local_tail: Option<u32>,
    pub known_global_tail: Option<u32>,
    pub trim_point: Option<u32>,
    pub is_sealed: Option<bool>,
    pub seal_enqueued: Option<bool>,
    pub pending_seals: Option<u32>,
}

/// A bifrost read stream on a node (`bifrost_read_streams` table).
#[derive(Debug, Default, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
#[serde(default)]
pub struct ReadStreamRow {
    pub plain_node_id: String,
    pub log_id: u32,
    pub read_pointer: Option<u64>,
    pub end_lsn: Option<u64>,
    pub state: Option<String>,
    pub current_segment: Option<u32>,
    pub is_tailing: Option<bool>,
    /// Since v1.8.2: who reads, e.g. `pp-3`, and what for, e.g. `leader`
    pub name: Option<String>,
    pub role: Option<String>,
    /// Since v1.8.2: records the stream delivered since it was created, and their size
    pub records_read: Option<u64>,
    pub bytes_read: Option<u64>,
}

/// An entry of a partition replica's registry (`registry` table): an index, a statistic or a
/// one-time migration, or the registry itself.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct RegistryRow {
    pub plain_node_id: String,
    pub partition_id: u32,
    /// e.g. `service_stats/1`; `registry` for the registry's own row
    pub definition: String,
    /// `secondary`, `aggregate`, `migration` or `registry`
    pub kind: String,
    pub id: u32,
    /// `backfilling`, `complete` or `dropped` for an index; `in_progress` or `complete` for a
    /// migration; `present` for the registry row
    pub status: String,
    pub job_id: Option<u32>,
    #[serde(deserialize_with = "timestamp")]
    pub registered_at: Option<DateTime<Utc>>,
    pub registered_by_version: Option<String>,
    #[serde(deserialize_with = "timestamp")]
    pub completed_at: Option<DateTime<Utc>>,
    #[serde(deserialize_with = "timestamp")]
    pub dropped_at: Option<DateTime<Utc>>,
    pub drop_reason: Option<String>,
    pub approx_size_bytes: Option<u64>,
}

/// A partition replica's background job building an index or running a migration
/// (`migration_jobs` table).
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct MigrationJobRow {
    pub plain_node_id: String,
    pub partition_id: u32,
    pub job_id: u32,
    /// `index_backfill` or `migration`
    pub kind: String,
    /// the definition it runs, e.g. `service_stats/1`
    pub name: String,
    /// `pending`, `running`, `waiting`, `completed` or `cancelled`
    pub status: String,
    pub mode: Option<String>,
    /// the walk running it, unique on its replica; the jobs of one walk share its rows examined
    /// and failures. Unset while waiting or finished, and from servers without the column.
    pub walk: Option<u64>,
    /// through the current pass's key range
    pub progress_percent: Option<u32>,
    #[serde(deserialize_with = "timestamp")]
    pub eta: Option<DateTime<Utc>>,
    /// why it isn't progressing right now, e.g. `throttled`
    pub blocked_by: Option<String>,
    #[serde(deserialize_with = "timestamp")]
    pub created_at: Option<DateTime<Utc>>,
    #[serde(deserialize_with = "timestamp")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(deserialize_with = "timestamp")]
    pub pass_started_at: Option<DateTime<Utc>>,
    #[serde(deserialize_with = "timestamp")]
    pub finished_at: Option<DateTime<Utc>>,
    #[serde(deserialize_with = "timestamp")]
    pub next_eligible_at: Option<DateTime<Utc>>,
    pub passes: u32,
    /// shared by the jobs of one walk: doesn't add up across jobs
    pub rows_examined: u64,
    pub rows_changed: u64,
    pub rows_uncovered: Option<u64>,
    pub slices: u64,
    pub work_ms: u64,
    #[serde(deserialize_with = "timestamp")]
    pub last_slice_at: Option<DateTime<Utc>>,
    pub failures: u32,
    pub consecutive_failures: u32,
    pub last_error: Option<String>,
    #[serde(deserialize_with = "timestamp")]
    pub last_error_at: Option<DateTime<Utc>>,
}

/// A replica whose processor is starting ([`STARTS`]).
#[derive(Clone, Debug, Default, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
#[serde(default)]
pub struct StartRow {
    pub partition_id: u32,
    pub plain_node_id: String,
    /// `waiting_to_retry`, `opening_store`, `downloading_snapshot`, `importing_snapshot`,
    /// `migrating_store` or `starting_processor`; unset between two attempts
    pub start_phase: Option<String>,
    #[serde(deserialize_with = "timestamp")]
    pub start_phase_since: Option<DateTime<Utc>>,
    /// how often the processor failed in a row
    pub start_failures: u32,
    pub start_last_error: Option<String>,
    pub start_snapshot_id: Option<String>,
    /// `repository` or `restore_source`
    pub start_snapshot_origin: Option<String>,
    pub start_snapshot_bytes: Option<u64>,
    pub start_snapshot_downloaded_bytes: Option<u64>,
}

/// A timestamp column as the JSON writer prints it, RFC 3339 with the column's `+00:00` zone,
/// or without a zone, as UTC.
fn timestamp<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<DateTime<Utc>>, D::Error> {
    let Some(text) = Option::<String>::deserialize(deserializer)? else {
        return Ok(None);
    };
    DateTime::parse_from_rfc3339(&text)
        .map(|at| at.to_utc())
        .or_else(|_| {
            NaiveDateTime::parse_from_str(&text, "%Y-%m-%dT%H:%M:%S%.f").map(|at| at.and_utc())
        })
        .map(Some)
        .map_err(serde::de::Error::custom)
}

#[derive(Default)]
pub struct SqlData {
    /// keyed by partition id
    pub memberships: HashMap<u32, PartitionRow>,
    /// log-servers' loglet workers, keyed by log id
    pub loglet_workers: HashMap<u32, Vec<LogletWorkerRow>>,
    /// nodes' read streams, keyed by log id
    pub read_streams: HashMap<u32, Vec<ReadStreamRow>>,
    /// the replicas whose processors are starting, keyed by partition id and node
    pub starts: HashMap<(u32, String), StartRow>,
}

impl SqlData {
    /// Decodes the tables the views use; one that couldn't be read is reported in `warnings`.
    pub fn parse(tables: &Tables, warnings: &mut Vec<String>) -> Self {
        let mut data = SqlData::default();
        if let Some(rows) = rows::<PartitionRow>(tables, "partitions", warnings) {
            data.memberships = rows.into_iter().map(|r| (r.partition_id, r)).collect();
        }
        for row in rows::<LogletWorkerRow>(tables, "loglet_workers", warnings)
            .into_iter()
            .flatten()
        {
            data.loglet_workers.entry(row.log_id).or_default().push(row);
        }
        for row in rows::<ReadStreamRow>(tables, "bifrost_read_streams", warnings)
            .into_iter()
            .flatten()
        {
            data.read_streams.entry(row.log_id).or_default().push(row);
        }
        for row in rows::<StartRow>(tables, STARTS, warnings)
            .into_iter()
            .flatten()
        {
            data.starts
                .insert((row.partition_id, row.plain_node_id.clone()), row);
        }
        data
    }
}

/// The rows of `table` as `T`, if it was read.
fn rows<T: DeserializeOwned>(
    tables: &Tables,
    table: &str,
    warnings: &mut Vec<String>,
) -> Option<Vec<T>> {
    let rows = tables
        .get(table)?
        .as_ref()
        .map_err(String::clone)
        .and_then(|rows| {
            rows.iter()
                .map(|row| T::deserialize(row).map_err(|err| err.to_string()))
                .collect()
        });
    rows.inspect_err(|err| warnings.push(format!("{} unavailable: {err}", label(table))))
        .ok()
}

/// Runs `sql` on `engine`, or on the cluster's default query engine without one, and returns
/// its rows and the warnings about nodes whose rows are missing.
async fn query(
    channel: Channel,
    sql: &str,
    engine: Option<QueryEngine>,
) -> anyhow::Result<(Vec<Value>, Vec<QueryWarning>)> {
    let response = new_cluster_ctrl_client(channel, &CliContext::get().network)
        .query(query_request_on(
            sql.to_owned(),
            QueryOrigin::BuiltIn,
            engine,
        ))
        .await?
        .into_inner();
    read_rows(response).await
}

/// The rows of a query's `response`, and the warnings about nodes whose rows are missing.
pub async fn read_rows(
    response: Streaming<QueryResponse>,
) -> anyhow::Result<(Vec<Value>, Vec<QueryWarning>)> {
    let mut stream = RecordBatchStream::from(response);
    let mut rows = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        let mut writer = ArrayWriter::new(Vec::new());
        writer.write(&batch)?;
        writer.finish()?;
        rows.extend(serde_json::from_slice::<Vec<Value>>(&writer.into_inner())?);
    }
    Ok((rows, stream.warnings().to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Nodes missing from a table's result become one warning each, naming what's incomplete.
    #[test]
    fn node_warnings_say_what_is_incomplete() {
        let warning = |node: &str, message: &str| QueryWarning {
            node_id: node.to_owned(),
            message: message.to_owned(),
        };
        let warnings = [
            warning("N2", "node source requires distributed execution"),
            warning("N3", "connection lost"),
        ];
        assert_eq!(
            incomplete("loglet_workers", &warnings).collect::<Vec<_>>(),
            [
                "log tails and trim points incomplete: node N2: node source requires distributed execution",
                "log tails and trim points incomplete: node N3: connection lost",
            ]
        );
        assert_eq!(
            incomplete("nodes", &warnings[1..]).collect::<Vec<_>>(),
            ["nodes incomplete: node N3: connection lost"]
        );
    }
}
