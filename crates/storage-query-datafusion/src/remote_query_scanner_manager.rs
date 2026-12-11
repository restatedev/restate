// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::fmt::{Debug, Formatter};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{anyhow, bail};
use async_trait::async_trait;
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions, new_null_array};
use datafusion::arrow::datatypes::{Fields, Schema, SchemaRef};
use datafusion::common::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::metrics::Time;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::StreamExt;
use parking_lot::Mutex;

use restate_core::Metadata;
use restate_core::partitions::PartitionRouting;
use restate_storage_query_api::QueryEngineTable;
use restate_types::identifiers::PartitionId;
use restate_types::net::remote_query_scanner::{RemoteQueryScannerOpen, ScannerId};
use restate_types::sharding::KeyRange;
use restate_types::{NodeId, RESTATE_VERSION_1_8_2, SemanticRestateVersion};
use restate_util_string::ReString;

use crate::remote_query_scanner_client::{
    RemoteScanner, RemoteScannerService, remote_scan_as_datafusion_stream,
};
use crate::table_providers::{Scan, ScanPartition, ScanPredicate};

// A global scanner sequence generate shared across all RemoteScannerManager
// instances to avoid scanner-id conflicts
static NEXT_SCANNER_SEQ: AtomicU64 = AtomicU64::new(1);

/// Maps stable query-source identities to local scanner implementations, independently of
/// the SQL names under which sessions expose their providers.
/// This registry is populated during local capability registration and accessed by both
/// local plans and the RemoteQueryScannerServer.
#[derive(Clone, Debug, Default)]
struct LocalPartitionScannerRegistry {
    local_store_scanners: Arc<Mutex<BTreeMap<ReString, Arc<dyn ScanPartition>>>>,
}

impl LocalPartitionScannerRegistry {
    pub fn get(&self, table_name: &str) -> Option<Arc<dyn ScanPartition>> {
        let guard = self.local_store_scanners.lock();
        guard.get(table_name).cloned()
    }

    fn register<T: QueryEngineTable>(&self, scanner: Arc<dyn ScanPartition>) {
        let mut guard = self.local_store_scanners.lock();
        match guard.entry(T::identity()) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(scanner);
            }
            std::collections::btree_map::Entry::Occupied(entry) => {
                panic!("duplicate local query scanner identity '{}'", entry.key());
            }
        }
    }
}

#[derive(Clone)]
pub struct RemoteScannerManager {
    remote_scanner: Arc<dyn RemoteScannerService>,
    partition_locator: Arc<dyn PartitionLocator>,
    local_store_scanners: LocalPartitionScannerRegistry,
    metadata: Metadata,
}

impl Debug for RemoteScannerManager {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str("RemoteScannerManager")
    }
}

pub enum PartitionLocation {
    Local,
    Remote { node_id: NodeId },
}

pub trait PartitionLocator: Send + Sync + 'static {
    fn get_partition_target_node(
        &self,
        partition_id: PartitionId,
    ) -> anyhow::Result<PartitionLocation>;
}

#[derive(Clone)]
struct MetadataAwarePartitionLocator {
    partition_routing: PartitionRouting,
    metadata: Metadata,
}

pub fn create_partition_locator(
    partition_routing: PartitionRouting,
    metadata: Metadata,
) -> Arc<dyn PartitionLocator> {
    Arc::new(MetadataAwarePartitionLocator {
        partition_routing,
        metadata,
    })
}

impl PartitionLocator for MetadataAwarePartitionLocator {
    fn get_partition_target_node(
        &self,
        partition_id: PartitionId,
    ) -> anyhow::Result<PartitionLocation> {
        let my_node_id = self.metadata.my_node_id();
        match self.partition_routing.get_node_by_partition(partition_id) {
            None => {
                bail!("node lookup for partition {} failed", partition_id)
            }
            Some(node_id) if node_id == my_node_id => Ok(PartitionLocation::Local),
            Some(node_id) => Ok(PartitionLocation::Remote {
                node_id: NodeId::from(node_id),
            }),
        }
    }
}

/// A locator that reports every partition as local. Used by [`RemoteScannerManager::local_only`].
struct AlwaysLocalPartitionLocator;

impl PartitionLocator for AlwaysLocalPartitionLocator {
    fn get_partition_target_node(
        &self,
        _partition_id: PartitionId,
    ) -> anyhow::Result<PartitionLocation> {
        Ok(PartitionLocation::Local)
    }
}

/// A remote-scan service that is never invoked because [`AlwaysLocalPartitionLocator`] keeps all
/// scans local. Used by [`RemoteScannerManager::local_only`].
#[derive(Debug)]
struct NoopRemoteScanner;

#[async_trait]
impl RemoteScannerService for NoopRemoteScanner {
    async fn open(
        &self,
        _peer: NodeId,
        _req: RemoteQueryScannerOpen,
    ) -> Result<RemoteScanner, DataFusionError> {
        Err(DataFusionError::External(
            anyhow!("remote scanner is not available in local-only mode").into(),
        ))
    }
}

impl RemoteScannerManager {
    pub fn new(
        remote_scanner: Arc<dyn RemoteScannerService>,
        partition_locator: Arc<dyn PartitionLocator>,
        metadata: Metadata,
    ) -> Self {
        Self {
            remote_scanner,
            partition_locator,
            local_store_scanners: LocalPartitionScannerRegistry::default(),
            metadata,
        }
    }

    /// Builds a manager for a single-process tool that only ever scans local partitions
    /// (e.g. an offline snapshot inspector). The remote-scan path is never exercised because
    /// the locator always reports partitions as [`PartitionLocation::Local`]; the metadata only
    /// needs to be valid enough for local scans.
    pub fn local_only(metadata: Metadata) -> Self {
        Self::new(
            Arc::new(NoopRemoteScanner),
            Arc::new(AlwaysLocalPartitionLocator),
            metadata,
        )
    }

    /// Allocates a fresh `ScannerId` for a remote scan initiated from this node.
    ///
    /// Combining this node's generational id with a process-local monotonic counter
    /// guarantees uniqueness across the cluster: the generation distinguishes restarts,
    /// and the counter distinguishes concurrent scans within one process lifetime.
    pub fn allocate_scanner_id(&self) -> ScannerId {
        ScannerId(
            self.metadata.my_node_id(),
            NEXT_SCANNER_SEQ.fetch_add(1, Ordering::Relaxed),
        )
    }

    /// Creates a routing adapter without changing the node's registered local capabilities.
    pub fn create_distributed_scanner<T: QueryEngineTable>(&self) -> impl ScanPartition + Clone {
        RemotePartitionsScanner::<T>::new(self.clone())
    }

    /// Registers a node-local implementation for a partition-scoped source.
    /// Registration does not open a partition or grant access to its database.
    pub fn register_partition_scanner<T: QueryEngineTable>(&self, scanner: Arc<dyn ScanPartition>) {
        self.local_store_scanners.register::<T>(scanner);
    }

    /// Registers a node-level scanner that can serve remote scan RPCs for a
    /// node-scoped table (e.g., `loglet_workers`). This wraps the `Scan` impl
    /// as a `ScanPartition` adapter so it integrates with the existing remote
    /// scanner server infrastructure.
    pub fn register_node_scanner<T: QueryEngineTable>(&self, scanner: Arc<dyn Scan>) {
        self.local_store_scanners
            .register::<T>(Arc::new(ScanToScanPartitionAdapter(scanner)));
    }

    pub fn local_partition_scanner(&self, table: &str) -> Option<Arc<dyn ScanPartition>> {
        self.local_store_scanners.get(table)
    }

    pub fn get_partition_target_node(
        &self,
        partition_id: PartitionId,
    ) -> anyhow::Result<PartitionLocation> {
        self.partition_locator
            .get_partition_target_node(partition_id)
    }

    /// Returns a reference to the remote scanner service for use by node-fan-out tables.
    pub fn remote_scanner_service(&self) -> Arc<dyn RemoteScannerService> {
        self.remote_scanner.clone()
    }
}

// ----- remote partition scanner -----

#[derive(Clone, Debug)]
pub struct RemotePartitionsScanner<T> {
    manager: RemoteScannerManager,
    _phantom: PhantomData<T>,
}

impl<T: QueryEngineTable> RemotePartitionsScanner<T> {
    pub fn new(manager: RemoteScannerManager) -> Self {
        Self {
            manager,
            _phantom: PhantomData,
        }
    }
}

/// Adapts a node-level `Scan` into a `ScanPartition` for the remote scanner
/// server. The partition_id and range are ignored since this is a node-scoped table.
#[derive(Debug)]
struct ScanToScanPartitionAdapter(Arc<dyn Scan>);

impl ScanPartition for ScanToScanPartitionAdapter {
    fn scan_partition(
        &self,
        _partition_id: PartitionId,
        _range: KeyRange,
        projection: SchemaRef,
        _predicate: Option<ScanPredicate>,
        batch_size: usize,
        limit: Option<usize>,
        _elapsed_compute: Time,
    ) -> anyhow::Result<SendableRecordBatchStream> {
        // Node-level scanners don't use partition-based predicates
        Ok(self.0.scan(projection, &[], batch_size, limit))
    }
}

impl<T: QueryEngineTable> ScanPartition for RemotePartitionsScanner<T> {
    fn scan_partition(
        &self,
        partition_id: PartitionId,
        range: KeyRange,
        projection: SchemaRef,
        predicate: Option<ScanPredicate>,
        batch_size: usize,
        limit: Option<usize>,
        elapsed_compute: Time,
    ) -> anyhow::Result<SendableRecordBatchStream> {
        match self.manager.get_partition_target_node(partition_id)? {
            PartitionLocation::Local => {
                let scanner = self.manager.local_partition_scanner(&T::identity()).ok_or_else(
                    ||anyhow!("was expecting a local partition to be present on this node. It could be that this partition is being opened right now.")
                )?;
                Ok(scanner.scan_partition(
                    partition_id,
                    range,
                    projection,
                    predicate,
                    batch_size,
                    limit,
                    elapsed_compute,
                )?)
            }
            PartitionLocation::Remote { node_id } => {
                let scanner_id = self.manager.allocate_scanner_id();
                let version = self
                    .manager
                    .metadata
                    .nodes_config_ref()
                    .find_node_by_id(node_id)
                    .ok()
                    .and_then(|node| node.binary_version.as_ref())
                    .and_then(|binary| SemanticRestateVersion::try_from(binary).ok());
                let Some(known) = known_projection(&T::identity(), &projection, version.as_ref())
                else {
                    return Ok(remote_scan_as_datafusion_stream(
                        self.manager.remote_scanner.clone(),
                        node_id,
                        scanner_id,
                        partition_id,
                        range,
                        T::identity(),
                        projection,
                        predicate.map(ScanPredicate::into_initial),
                        batch_size,
                        limit,
                    ));
                };
                // The predicate refers to the columns of the whole projection. It is only a hint
                // (inexact pushdown), so the filters above the scan apply it anyway, but the
                // limit only holds for the rows that pass it.
                let limit = limit.filter(|_| predicate.is_none());
                Ok(with_null_columns(
                    remote_scan_as_datafusion_stream(
                        self.manager.remote_scanner.clone(),
                        node_id,
                        scanner_id,
                        partition_id,
                        range,
                        T::identity(),
                        known,
                        None,
                        batch_size,
                        limit,
                    ),
                    projection,
                ))
            }
        }
    }
}

/// The columns of `table` in `projection` that a node that last started with `version` knows,
/// or `None` if it knows all of them. The nullable columns that later releases added to a
/// partition table are unknown to older nodes, which fail the scans that read them. A node
/// without a known version counts as older.
fn known_projection(
    table: &str,
    projection: &SchemaRef,
    version: Option<&SemanticRestateVersion>,
) -> Option<SchemaRef> {
    let older_than = |release: &SemanticRestateVersion| {
        version.is_none_or(|version| !version.release_is_equal_or_newer_than(release))
    };
    let unknown: &[&str] = match table {
        // Nodes before v1.8.2 never record a deployment tag, so it reads as NULL on them.
        "sys_invocation_status" if older_than(&RESTATE_VERSION_1_8_2) => &["deployment_tag"],
        _ => &[],
    };
    projection
        .fields()
        .iter()
        .any(|field| unknown.contains(&field.name().as_str()))
        .then(|| {
            Arc::new(Schema::new(
                projection
                    .fields()
                    .iter()
                    .filter(|field| !unknown.contains(&field.name().as_str()))
                    .cloned()
                    .collect::<Fields>(),
            ))
        })
}

/// Reads the columns of `schema` that the batches of `stream` lack as NULL.
fn with_null_columns(
    stream: SendableRecordBatchStream,
    schema: SchemaRef,
) -> SendableRecordBatchStream {
    let padded = Arc::clone(&schema);
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        stream.map(move |batch| {
            let batch = batch?;
            let columns = padded
                .fields()
                .iter()
                .map(|field| match batch.column_by_name(field.name()) {
                    Some(column) => Arc::clone(column),
                    None => new_null_array(field.data_type(), batch.num_rows()),
                })
                .collect();
            Ok(RecordBatch::try_new_with_options(
                Arc::clone(&padded),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
            )?)
        }),
    ))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, AsArray, LargeStringArray, UInt64Array};
    use datafusion::arrow::datatypes::{DataType, Field};
    use futures::TryStreamExt;

    use super::*;

    /// A node before v1.8.2 doesn't know `deployment_tag`: its scans leave it out, and it reads
    /// as NULL where it was projected, while the other columns keep their position.
    #[tokio::test]
    async fn older_nodes_read_newer_columns_as_null() {
        let projection = Arc::new(Schema::new(vec![
            Field::new("partition_key", DataType::UInt64, true),
            Field::new("deployment_tag", DataType::LargeUtf8, true),
            Field::new("id", DataType::LargeUtf8, true),
        ]));
        let v1_8_1 = SemanticRestateVersion::new(1, 8, 1);
        let current = SemanticRestateVersion::current();
        let table = "sys_invocation_status";
        assert!(known_projection(table, &projection, Some(current)).is_none());
        assert!(known_projection("sys_invocation_state", &projection, Some(&v1_8_1)).is_none());
        let known = known_projection(table, &projection, Some(&v1_8_1)).unwrap();
        assert_eq!(
            known_projection(table, &projection, None).as_deref(),
            Some(known.as_ref())
        );
        assert_eq!(
            known
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec!["partition_key", "id"]
        );

        let batch = RecordBatch::try_new(
            Arc::clone(&known),
            vec![
                Arc::new(UInt64Array::from(vec![1, 2])),
                Arc::new(LargeStringArray::from(vec!["inv_1", "inv_2"])),
            ],
        )
        .unwrap();
        let stream = Box::pin(RecordBatchStreamAdapter::new(
            known,
            futures::stream::iter([Ok(batch)]),
        ));
        let batches: Vec<RecordBatch> = with_null_columns(stream, Arc::clone(&projection))
            .try_collect()
            .await
            .unwrap();
        let [batch] = &batches[..] else {
            panic!("expected one batch, got {batches:?}")
        };
        assert_eq!(batch.schema(), projection);
        assert_eq!(batch.column(1).null_count(), 2);
        assert_eq!(batch.column(2).as_string::<i64>().value(1), "inv_2");
    }
}
