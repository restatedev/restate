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
use std::fmt::Debug;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use futures::{FutureExt, TryStreamExt};

use googletest::matcher::{Matcher, MatcherResult};
use serde_json::Value;

use restate_clock::MockClock;
use restate_core::{TaskCenter, TaskCenterFutureExt, TaskKind, cancellation_watcher};
use restate_metadata_store::MetadataStoreClient;
use restate_partition_store::{PartitionStore, PartitionStoreManager, QueryIoExecutor};
use restate_rocksdb::RocksDbManager;
use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
use restate_storage_api::journal_table_v2::{JournalBlobOrigin, WriteJournalTable};
use restate_storage_query_api::errors::QueryExecutionError;
use restate_storage_query_api::{
    QueryEngine, QueryOptions, QueryResult, QuerySession, SessionOptions,
};
use restate_storage_query_datafusion as v1;
use restate_types::GenerationalNodeId;
use restate_types::blob::BlobId;
use restate_types::config::{Configuration, QueryEngineOptions};
use restate_types::deployment::{DeploymentAddress, Headers};
use restate_types::errors::GenericError;
use restate_types::identifiers::{DeploymentId, InvocationId, PartitionId, ServiceRevision};
use restate_types::journal_v2::{Entry, OutputCommand, OutputResult};
use restate_types::live::Live;
use restate_types::logs::Lsn;
use restate_types::net::address::{AdvertisedAddress, HttpIngressPort};
use restate_types::partition_table::Partition;
use restate_types::schema::deployment::{Deployment, DeploymentIdOrVersionId, DeploymentResolver};
use restate_types::schema::service::test_util::MockServiceMetadataResolver;
use restate_types::schema::service::{ServiceMetadata, ServiceMetadataResolver};
use restate_types::sharding::KeyRange;
use restate_types::storage::{StoredRawEntry, StoredRawEntryHeader};
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::Seq;

use super::context::DataFusionQueryEngine;
use crate::catalog::RegisterTable;
use crate::context::SelectPartitions;
use crate::distributed::DistributedQueryServer;
use crate::local_scanners::{
    register_live_scanners, register_metadata_scanners, register_partition_scanners,
};
use crate::source_registry::{PartitionLocation, PartitionLocator, SourceRegistry};
use crate::{DataFusionEnv, UserTables};

/// Turns on blob storage of large journal outputs in `store`, as
/// `experimental-enable-write-blob-table` does.
pub(crate) async fn enable_journal_blobs(store: &mut PartitionStore) {
    let mut config = Configuration::default();
    config.common.experimental.set_write_blob_table(true);
    store
        .verify_and_run_migrations(Default::default(), &config)
        .await
        .unwrap();
}

/// Writes an output of `size` bytes as entry `index` of `id`'s journal, as a
/// processor does: with blob storage on ([`enable_journal_blobs`]), a large
/// output goes to a blob, whose ID this returns, and a tiny one stays inline.
pub(crate) fn put_output(
    tx: &mut impl WriteJournalTable,
    id: &InvocationId,
    index: u32,
    size: usize,
) -> Option<BlobId> {
    let output = StoredRawEntry::new(
        StoredRawEntryHeader::new(MillisSinceEpoch::new(1_700_000_000_000)),
        Entry::from(OutputCommand {
            result: OutputResult::Success(Bytes::from(vec![b'a'; size])),
            name: "out".into(),
        })
        .encode::<ServiceProtocolV4Codec>(),
    );
    let origin = JournalBlobOrigin {
        creation_seq: Seq::new(1),
        record_lsn: Lsn::new(2),
    };
    tx.put_journal_entry(id, index, &output, &[], Some(origin))
        .unwrap()
}

/// The rows the read of `table` in `analyzed`, an EXPLAIN ANALYZE, read.
pub(crate) fn read_rows(analyzed: &str, table: &str) -> Option<u64> {
    read_metric(analyzed, table, "read_rows")
}

/// The count `metric` of the read of `table` in `analyzed`, an EXPLAIN ANALYZE.
pub(crate) fn read_metric(analyzed: &str, table: &str, metric: &str) -> Option<u64> {
    let read = analyzed
        .lines()
        .find(|line| line.contains(&format!("table={table}")))?;
    let (_, value) = read.split_once(&format!("{metric}="))?;
    let digits = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    value[..digits].parse().ok()
}

/// A one-thread query IO pool for tests that read partition storage.
pub(crate) fn query_io() -> QueryIoExecutor {
    QueryIoExecutor::new(NonZeroUsize::MIN)
}

/// Starts a query server as a node does: a system service that drains and stops
/// on shutdown.
///
/// A mock connector routes the first RPC as soon as it has built a node's router,
/// so the server's receiver must already be started, which takes a first poll
/// here. That poll also binds the server's shutdown to the task it runs in. In
/// the caller's task, that is whichever task connected first, such as a query's
/// connection pseudo-task, which shutdown never cancels: the server would stop
/// only once its connector is dropped. So the server polls in a pseudo-task of
/// its own, which the spawned task cancels on shutdown.
pub(crate) fn spawn_query_server(name: &'static str, server: DistributedQueryServer) {
    let shutdown = Arc::new(OnceLock::new());
    let mut run = Box::pin(
        {
            let shutdown = Arc::clone(&shutdown);
            async move {
                shutdown.get_or_init(restate_core::cancellation_token);
                server.run().await
            }
        }
        .in_current_tc_as_task(TaskKind::SystemService, name),
    );
    assert!(run.as_mut().now_or_never().is_none());
    let shutdown = shutdown.get().cloned().expect("the server has started");
    TaskCenter::spawn(TaskKind::SystemService, name, async move {
        tokio::select! {
            result = &mut run => return result,
            () = cancellation_watcher() => shutdown.cancel(),
        }
        run.await
    })
    .unwrap();
}

/// Keeps `network` until the storage teardown checks have run.
///
/// A failed distributed query can outlive its test: datafusion-distributed
/// closes the query's remote tasks from plain Tokio tasks, which hold the query's
/// session and, through its channel resolver, the network. Holding the network
/// through teardown makes that worst case deterministic: a fixture whose network
/// reaches storage fails every test, not one run in many.
///
/// ```text
/// cleanup task ──▶ session ──▶ network ──▶ MockConnector ──╳──▶ sources ──▶ partition DBs
/// ```
pub(crate) fn keep_network_past_teardown(network: impl Send + 'static) {
    // The manager registers its teardown checks on first init. Finalizers run in
    // registration order, so the network is dropped after those checks.
    RocksDbManager::init();
    TaskCenter::register_test_finalizer(Box::pin(async move { drop(network) }));
}

/// Metadata for query tests. Deployments carry their service names as listed by
/// [`DeploymentResolver::get_deployments`], the only deployment read query tables make.
#[derive(Default, Clone, Debug)]
pub(crate) struct MockSchemas {
    pub(crate) services: MockServiceMetadataResolver,
    pub(crate) deployments: Vec<(Deployment, Vec<(String, ServiceRevision)>)>,
}

impl ServiceMetadataResolver for MockSchemas {
    fn resolve_latest_service(&self, service_name: impl AsRef<str>) -> Option<ServiceMetadata> {
        self.services.resolve_latest_service(service_name)
    }

    fn resolve_latest_service_openapi(
        &self,
        _: impl AsRef<str>,
        _ingress_address: AdvertisedAddress<HttpIngressPort>,
    ) -> Option<Value> {
        todo!()
    }

    fn list_services(&self) -> Vec<ServiceMetadata> {
        self.services.list_services()
    }

    fn list_service_names(&self) -> Vec<String> {
        self.services.list_service_names()
    }
}

impl DeploymentResolver for MockSchemas {
    fn resolve_latest_deployment_for_service(&self, _: impl AsRef<str>) -> Option<Deployment> {
        unimplemented!("query tables only list deployments")
    }

    fn find_deployment(
        &self,
        _: &DeploymentAddress,
        _: &Headers,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
        unimplemented!("query tables only list deployments")
    }

    fn get_deployment(&self, _: &DeploymentId) -> Option<Deployment> {
        unimplemented!("query tables only list deployments")
    }

    fn get_deployment_if_has_handler(
        &self,
        _: &DeploymentId,
        _: impl AsRef<str>,
        _: impl AsRef<str>,
    ) -> Option<Deployment> {
        unimplemented!("query tables only list deployments")
    }

    fn get_deployment_and_services(
        &self,
        _: &DeploymentId,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
        unimplemented!("query tables only list deployments")
    }

    fn get_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)> {
        self.deployments.clone()
    }
    fn resolve_deployment_id(&self, _: &DeploymentIdOrVersionId) -> Option<DeploymentId> {
        unimplemented!("query tables only list deployments")
    }
}

#[derive(Clone, Debug)]
pub(crate) struct MockPartitionSelector;

#[async_trait]
impl SelectPartitions for MockPartitionSelector {
    async fn get_live_partitions(&self) -> Result<Vec<(PartitionId, Partition)>, GenericError> {
        let id = PartitionId::MIN;
        let partition = Partition::new(id, KeyRange::FULL);
        Ok(vec![(id, partition)])
    }
}

#[allow(dead_code)]
pub(crate) struct MockQueryEngine(
    Arc<PartitionStoreManager>,
    PartitionStore,
    Arc<QueryEngine>,
    SourceRegistry,
);

struct AlwaysLocalPartitionLocator;

impl PartitionLocator for AlwaysLocalPartitionLocator {
    fn get_partition_target_node(
        &self,
        _partition_id: PartitionId,
        _placement: crate::placement::PartitionPlacement,
    ) -> anyhow::Result<PartitionLocation> {
        Ok(PartitionLocation::Local)
    }
}

impl MockQueryEngine {
    pub async fn create_with(schemas: MockSchemas) -> Self {
        Self::create_with_catalog(schemas, |sources| {
            UserTables::new(MockPartitionSelector, sources).with_metadata()
        })
        .await
    }

    async fn create_with_catalog<K: RegisterTable>(
        schemas: MockSchemas,
        catalog: impl FnOnce(SourceRegistry) -> K,
    ) -> Self {
        let env = DataFusionEnv::from_options(&QueryEngineOptions::default())
            .unwrap()
            .with_mock_clock(MockClock::new())
            .unwrap();
        Self::create_with_catalog_and_env(schemas, catalog, env).await
    }

    /// Uses caller-supplied session defaults for differential execution tests.
    pub async fn create_with_env(env: DataFusionEnv) -> Self {
        Self::create_with_catalog_and_env(
            MockSchemas::default(),
            |sources| UserTables::new(MockPartitionSelector, sources),
            env,
        )
        .await
    }

    async fn create_with_catalog_and_env<K: RegisterTable>(
        schemas: MockSchemas,
        catalog: impl FnOnce(SourceRegistry) -> K,
        env: DataFusionEnv,
    ) -> Self {
        // Prepare Rocksdb
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true)
            .await
            .expect("DB creation succeeds");
        let partition_store = manager
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap();

        // A single node: local partition reads, and unsharded reads resolve to it.
        let metadata_builder = restate_core::MetadataBuilder::default();
        let metadata = metadata_builder.to_metadata();
        restate_core::MetadataManager::new(metadata_builder, MetadataStoreClient::new_in_memory())
            .writer()
            .set_my_node_id(GenerationalNodeId::new(1, 1));
        let sources = SourceRegistry::new(
            Arc::new(AlwaysLocalPartitionLocator) as Arc<dyn PartitionLocator>,
            metadata,
            Default::default(),
        );
        register_partition_scanners(Arc::clone(&manager), crate::mocks::query_io(), &sources);
        register_live_scanners(&sources);
        register_metadata_scanners(
            Live::from_value(schemas),
            MetadataStoreClient::new_in_memory(),
            None,
            &sources,
        );
        env.register_tables(catalog(sources.clone())).await.unwrap();

        // Matches MockPartitionSelector's single partition
        Self(
            manager.clone(),
            partition_store,
            Arc::new(DataFusionQueryEngine::from_env(env, None)),
            sources,
        )
    }

    pub async fn create() -> Self {
        Self::create_with(MockSchemas::default()).await
    }

    pub fn partition_store(&mut self) -> &mut PartitionStore {
        &mut self.1
    }

    pub fn sources(&self) -> &SourceRegistry {
        &self.3
    }

    pub async fn execute(
        &self,
        sql: impl AsRef<str> + Send,
    ) -> Result<QueryResult, QueryExecutionError> {
        self.2
            .create_session(SessionOptions::default())
            .expect("mock session initializes")
            .execute(sql.as_ref(), QueryOptions {})
            .await
    }
}

/// One full-range partition on this node, for engines that read the same store.
#[derive(Debug, Clone)]
pub(crate) struct LocalPartition;

#[async_trait]
impl SelectPartitions for LocalPartition {
    async fn get_live_partitions(&self) -> Result<Vec<(PartitionId, Partition)>, GenericError> {
        Ok(vec![(
            PartitionId::MIN,
            Partition::new(PartitionId::MIN, KeyRange::FULL),
        )])
    }
}

#[async_trait]
impl v1::context::SelectPartitions for LocalPartition {
    async fn get_live_partitions(&self) -> Result<Vec<(PartitionId, Partition)>, GenericError> {
        SelectPartitions::get_live_partitions(self).await
    }
}

impl PartitionLocator for LocalPartition {
    fn get_partition_target_node(
        &self,
        _: PartitionId,
        _: crate::placement::PartitionPlacement,
    ) -> anyhow::Result<PartitionLocation> {
        Ok(PartitionLocation::Local)
    }
}

/// V1 and V2 sessions over the same partition store, both with batch size 1 so
/// results cross batch boundaries.
pub(crate) async fn differential_sessions(
    manager: &Arc<PartitionStoreManager>,
) -> [Arc<dyn QuerySession>; 2] {
    differential_sessions_over(
        manager,
        vec![(
            PartitionId::MIN,
            Partition::new(PartitionId::MIN, KeyRange::FULL),
        )],
    )
    .await
}

/// Some partitions of a store, all of them local.
#[derive(Clone, Debug)]
struct Partitions(Vec<(PartitionId, Partition)>);

#[async_trait]
impl SelectPartitions for Partitions {
    async fn get_live_partitions(&self) -> Result<Vec<(PartitionId, Partition)>, GenericError> {
        Ok(self.0.clone())
    }
}

#[async_trait]
impl v1::context::SelectPartitions for Partitions {
    async fn get_live_partitions(&self) -> Result<Vec<(PartitionId, Partition)>, GenericError> {
        Ok(self.0.clone())
    }
}

/// [`differential_sessions`] over `partitions` of `manager`.
pub(crate) async fn differential_sessions_over(
    manager: &Arc<PartitionStoreManager>,
    partitions: Vec<(PartitionId, Partition)>,
) -> [Arc<dyn QuerySession>; 2] {
    let partitions = Partitions(partitions);
    let metadata = restate_core::MetadataBuilder::default().to_metadata();
    let options = HashMap::from([("datafusion.execution.batch_size".to_owned(), "1".to_owned())]);
    let old = v1::DataFusionEnv::new(64 * 1024 * 1024, None, Some(2), &options)
        .unwrap()
        .with_mock_clock(MockClock::new())
        .unwrap();
    let old_sources =
        v1::remote_query_scanner_manager::RemoteScannerManager::local_only(metadata.clone());
    v1::local_scanners::register_partition_scanners(
        Arc::clone(manager),
        crate::mocks::query_io(),
        &old_sources,
    );
    v1::local_scanners::register_live_scanners(
        Arc::new(restate_worker_api::OfflinePartitionQueryAccess::new(
            partitions
                .0
                .iter()
                .map(|(id, partition)| (*id, partition.key_range)),
        )),
        &old_sources,
    );
    old.register_tables(v1::UserTables::new(partitions.clone(), old_sources))
        .await
        .unwrap();
    let new = DataFusionEnv::new(64 * 1024 * 1024, None, Some(2), &options)
        .unwrap()
        .with_mock_clock(MockClock::new())
        .unwrap();
    let new_sources = SourceRegistry::new(Arc::new(LocalPartition), metadata, Default::default());
    register_partition_scanners(Arc::clone(manager), crate::mocks::query_io(), &new_sources);
    register_live_scanners(&new_sources);
    new.register_tables(UserTables::new(partitions, new_sources))
        .await
        .unwrap();
    [
        v1::context::DataFusionQueryEngine::from_env(old, None)
            .create_session(SessionOptions::default())
            .unwrap(),
        DataFusionQueryEngine::from_env(new, None)
            .create_session(SessionOptions::default())
            .unwrap(),
    ]
}

/// A V2 session over `partitions` of `manager`, all of them local, reading
/// with `parallelism` lanes.
pub(crate) async fn v2_session(
    manager: &Arc<PartitionStoreManager>,
    partitions: Vec<(PartitionId, Partition)>,
    parallelism: usize,
) -> Arc<dyn QuerySession> {
    let metadata = restate_core::MetadataBuilder::default().to_metadata();
    let env = DataFusionEnv::new(64 * 1024 * 1024, None, Some(parallelism), &HashMap::new())
        .unwrap()
        .with_mock_clock(MockClock::new())
        .unwrap();
    let sources = SourceRegistry::new(Arc::new(LocalPartition), metadata, Default::default());
    register_partition_scanners(Arc::clone(manager), crate::mocks::query_io(), &sources);
    register_live_scanners(&sources);
    env.register_tables(UserTables::new(Partitions(partitions), sources))
        .await
        .unwrap();
    DataFusionQueryEngine::from_env(env, None)
        .create_session(SessionOptions::default())
        .unwrap()
}

/// All rows, each column rendered as text.
pub(crate) async fn rows(session: &dyn QuerySession, sql: &str) -> Vec<Vec<String>> {
    let batches: Vec<_> = session
        .execute(sql, QueryOptions {})
        .await
        .unwrap()
        .stream
        .try_collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| array_value_to_string(column, row).unwrap())
                    .collect()
            })
        })
        .collect()
}

// --- Matchers for rows
struct RecordBatchRowNamedColumnMatcher<InnerMatcher, F, T> {
    row: usize,
    column: String,
    f: F,
    t_data: PhantomData<T>,
    inner: InnerMatcher,
}

impl<InnerMatcher, F, T> Matcher for RecordBatchRowNamedColumnMatcher<InnerMatcher, F, T>
where
    F: Fn(&ArrayRef, usize) -> Option<T>,
    InnerMatcher: Matcher<ActualT = T>,
{
    type ActualT = RecordBatch;

    fn matches(&self, actual: &Self::ActualT) -> MatcherResult {
        let column = actual.column_by_name(&self.column);
        if column.is_none() {
            return MatcherResult::NoMatch;
        }

        if let Some(val) = (self.f)(column.unwrap(), self.row) {
            self.inner.matches(&val)
        } else {
            MatcherResult::NoMatch
        }
    }

    fn describe(&self, matcher_result: MatcherResult) -> String {
        match matcher_result {
            MatcherResult::Match => format!(
                "contains row {} and column '{}' which {:?}",
                self.row,
                self.column,
                self.inner.describe(MatcherResult::Match)
            ),
            MatcherResult::NoMatch => format!(
                "doesn't contain row {} and column '{}' which {:?}",
                self.row,
                self.column,
                self.inner.describe(MatcherResult::NoMatch)
            ),
        }
    }
}

pub fn row_column_matcher<T>(
    row: usize,
    column: &str,
    extractor: impl Fn(&ArrayRef, usize) -> Option<T>,
    inner: impl Matcher<ActualT = T>,
) -> impl Matcher<ActualT = RecordBatch> {
    RecordBatchRowNamedColumnMatcher {
        row,
        column: column.to_string(),
        f: extractor,
        inner,
        t_data: Default::default(),
    }
}

#[macro_export]
macro_rules! row {
    ($idx:expr, {$($column:literal => $arrayty:ty: $matcher:expr),* $(,)?}) => {
        googletest::prelude::all!(
            $(
                $crate::mocks::row_column_matcher($idx, $column, |column, row| {
                    use datafusion::arrow::array::Array;

                    let column = column.as_any().downcast_ref::<$arrayty>()
                        .expect(concat!("Downcast ref to ", stringify!($arrayty)));
                    if (column.len() <= row) {
                        return None
                    }

                    Some(column.value(row).to_owned())
                }, $matcher)
            ),*
        )
    };
}
