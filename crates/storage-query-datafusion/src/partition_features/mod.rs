// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The cluster table `partition_features`: the features of each partition
//! replica on a worker node, and of each partition's latest snapshot.
//!
//! Each worker answers for its replicas from two sources, read side by side:
//! the features its open partition stores record (see
//! [`PartitionStoreManager::feature_report`]), and the latest snapshot status
//! that its partition processor manager keeps. Both engines use this scanner.
//!
//! A node whose report finds an unreadable record still returns its other rows,
//! then ends its stream with an error naming each unreadable replica and record.

mod schema;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{StreamExt, stream};

use restate_core::Metadata;
use restate_partition_store::snapshots::PartitionSnapshotStatus;
use restate_partition_store::{FeatureReport, PartitionStoreManager, QueryIoExecutor};
use restate_storage_query_api::QueryEngineTable;
use restate_types::config::Configuration;
use restate_types::identifiers::PartitionId;
use restate_types::net::connect_opts::CommonClientConnectionOptions;
use restate_types::nodes_config::Role;
use restate_types::partitions::features::PartitionFeatureChange;
use restate_types::{GenerationalNodeId, SemanticRestateVersion};
use restate_util_string::ReString;
use restate_worker_api::ProcessorsManagerHandle;

use crate::node_fan_out::{NodeFanOutTableProvider, RoleBasedNodeLocator};
use crate::remote_query_scanner_manager::RemoteScannerManager;
use crate::table_providers::Scan;
use crate::table_util::Builder;

pub use schema::{PartitionFeaturesBuilder, PartitionFeaturesTable};

impl PartitionFeaturesTable {
    /// The `partition_features` fan-out table over the worker nodes. Each node's
    /// scanner is registered separately (see [`create_local_scanner`]).
    pub(crate) fn create_provider(
        metadata: Metadata,
        remote_scanner_manager: RemoteScannerManager,
    ) -> Arc<dyn TableProvider> {
        Arc::new(NodeFanOutTableProvider::new(
            PartitionFeaturesBuilder::schema(),
            Arc::new(RoleBasedNodeLocator::new(Role::Worker, metadata)),
            remote_scanner_manager,
            None,
            Self::identity(),
        ))
    }
}

/// This node's scanner of `partition_features`, for both engines. It reads the
/// replicas `partition_store_manager` has open on `io_executor`, and asks
/// `processors` for the latest snapshots.
pub fn create_local_scanner(
    partition_store_manager: Arc<PartitionStoreManager>,
    processors: ProcessorsManagerHandle,
    metadata: Metadata,
    io_executor: QueryIoExecutor,
) -> Arc<dyn Scan> {
    Arc::new(FeaturesScanner {
        manager: partition_store_manager,
        processors,
        executor: io_executor,
        metadata,
    })
}

struct FeaturesScanner {
    manager: Arc<PartitionStoreManager>,
    processors: ProcessorsManagerHandle,
    executor: QueryIoExecutor,
    metadata: Metadata,
}

impl Debug for FeaturesScanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeaturesScanner").finish_non_exhaustive()
    }
}

impl Scan for FeaturesScanner {
    fn scan(
        &self,
        projection: SchemaRef,
        _filters: &[Expr],
        batch_size: usize,
        limit: Option<usize>,
    ) -> SendableRecordBatchStream {
        let report = self.manager.feature_report(&self.executor);
        let processors = self.processors.clone();
        let node = self.metadata.my_node_id();
        // The same bound as the `partition_state` scanner's wait for the manager.
        let timeout = Configuration::pinned().networking.keep_alive_timeout();
        let schema = projection.clone();
        let read = async move {
            let report = async {
                report
                    .map_err(|err| DataFusionError::External(err.into()))?
                    .await
                    .map_err(|err| DataFusionError::External(err.into()))
            };
            let (report, snapshots) =
                tokio::try_join!(report, latest_snapshots(&processors, timeout))?;
            let rows = rows(&report, snapshots.as_ref()).take(limit.unwrap_or(usize::MAX));
            let batches = batches(schema, batch_size, node, rows)?;
            Ok::<_, DataFusionError>((batches, unreadable(&report)))
        };
        let items = stream::once(read).flat_map(|read| {
            let (batches, error) = read.unwrap_or_else(|error| (Vec::new(), Some(error)));
            stream::iter(batches.into_iter().map(Ok).chain(error.map(Err)))
        });
        Box::pin(RecordBatchStreamAdapter::new(projection, items))
    }
}

/// The latest snapshot status of each partition, as the partition processor
/// manager knows it; `None` without a snapshot repository. A manager that is
/// alive but stuck fails the scan on its own.
async fn latest_snapshots(
    processors: &ProcessorsManagerHandle,
    timeout: Duration,
) -> Result<Option<BTreeMap<PartitionId, PartitionSnapshotStatus>>, DataFusionError> {
    tokio::time::timeout(timeout, processors.get_latest_snapshots())
        .await
        .map_err(|_| {
            DataFusionError::Execution(format!(
                "the partition processor manager didn't answer within {timeout:?}"
            ))
        })?
        .map_err(|err| DataFusionError::External(err.into()))
}

/// One row of `partition_features`.
struct Row<'a> {
    partition_id: PartitionId,
    kind: &'static str,
    source: &'static str,
    feature: &'a str,
    min_required_version: Option<&'a SemanticRestateVersion>,
    enabled_by_version: Option<&'a SemanticRestateVersion>,
    snapshot: Option<&'a PartitionSnapshotStatus>,
}

/// The rows of the replicas in `report`, then those of the latest `snapshots`.
fn rows<'a>(
    report: &'a FeatureReport,
    snapshots: Option<&'a BTreeMap<PartitionId, PartitionSnapshotStatus>>,
) -> impl Iterator<Item = Row<'a>> {
    let replicas = report.replicas.iter().flat_map(|replica| {
        let partition_id = replica.partition_id;
        let state_machine = replica.state_machine.enabled_names().map(move |name| Row {
            partition_id,
            kind: "partition",
            source: "replica",
            feature: name,
            min_required_version: PartitionFeatureChange::from_enabled_name(name)
                .map(PartitionFeatureChange::min_required_version),
            enabled_by_version: None,
            snapshot: None,
        });
        let storage = replica.storage.iter().map(move |entry| Row {
            partition_id,
            kind: "storage",
            source: "replica",
            feature: entry.name.as_str(),
            min_required_version: Some(&entry.min_required_version),
            enabled_by_version: entry.enabled_by_version.as_ref(),
            snapshot: None,
        });
        state_machine.chain(storage)
    });
    let snapshots = snapshots.into_iter().flatten().flat_map(|(id, status)| {
        let compatibility = status.latest_snapshot_compatibility.as_ref();
        let row = move |kind, feature: &'a ReString| Row {
            partition_id: *id,
            kind,
            source: "snapshot",
            feature: feature.as_str(),
            min_required_version: None,
            enabled_by_version: None,
            snapshot: Some(status),
        };
        let partition = compatibility
            .into_iter()
            .flat_map(|c| c.partition_features.iter())
            .map(move |feature| row("partition", feature));
        let storage = compatibility
            .into_iter()
            .flat_map(|c| c.storage_features.iter())
            .map(move |feature| row("storage", feature));
        partition.chain(storage)
    });
    replicas.chain(snapshots)
}

fn append_row(builder: &mut PartitionFeaturesBuilder, node: GenerationalNodeId, row: Row<'_>) {
    let mut out = builder.row();
    out.fmt_plain_node_id(node.as_plain());
    out.fmt_gen_node_id(node);
    out.partition_id(row.partition_id.into());
    out.kind(row.kind);
    out.source(row.source);
    out.feature(row.feature);
    if let Some(version) = row.min_required_version {
        out.fmt_min_required_version(version);
    }
    if let Some(version) = row.enabled_by_version {
        out.fmt_enabled_by_version(version);
    }
    if let Some(snapshot) = row.snapshot {
        out.fmt_snapshot_id(snapshot.latest_snapshot_id);
        out.snapshot_lsn(snapshot.latest_snapshot_lsn.as_u64());
    }
}

/// Appends `rows`, cutting a batch every `batch_size` rows like the other
/// scanners. This bounds the rows of a batch, not its bytes.
fn batches<'a>(
    schema: SchemaRef,
    batch_size: usize,
    node: GenerationalNodeId,
    rows: impl Iterator<Item = Row<'a>>,
) -> Result<Vec<RecordBatch>, DataFusionError> {
    let mut builder = PartitionFeaturesBuilder::new(schema);
    let mut batches = Vec::new();
    for row in rows {
        append_row(&mut builder, node, row);
        if builder.num_rows() >= batch_size.max(1) {
            batches.push(builder.finish_and_new()?);
        }
    }
    if !builder.empty() {
        batches.push(builder.finish()?);
    }
    Ok(batches)
}

/// The error a node ends its rows with when some replica's features couldn't be
/// read, naming each replica and record.
fn unreadable(report: &FeatureReport) -> Option<DataFusionError> {
    if report.unreadable.is_empty() {
        return None;
    }
    let replicas: Vec<_> = report
        .unreadable
        .iter()
        .map(|replica| {
            format!(
                "partition {} ({}): {}",
                replica.partition_id, replica.record, replica.error
            )
        })
        .collect();
    Some(DataFusionError::Execution(format!(
        "unreadable partition features, rows of these replicas are missing: {}",
        replicas.join("; ")
    )))
}
