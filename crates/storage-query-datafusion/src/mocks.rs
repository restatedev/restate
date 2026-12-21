// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Debug;
use std::marker::PhantomData;
use std::ops::RangeBounds;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::DataFusionError;
use futures::{StreamExt, stream};

use googletest::matcher::{Matcher, MatcherResult};
use serde_json::Value;

use restate_clock::MockClock;
use restate_metadata_store::MetadataStoreClient;
use restate_partition_store::{PartitionStore, PartitionStoreManager};
use restate_rocksdb::RocksDbManager;
use restate_storage_query_api::errors::QueryExecutionError;
use restate_storage_query_api::{QueryEngine, QueryOptions, QueryResult, SessionOptions};
use restate_types::config::QueryEngineOptions;
use restate_types::deployment::{DeploymentAddress, Headers};
use restate_types::errors::GenericError;
use restate_types::identifiers::WithPartitionKey;
use restate_types::identifiers::{DeploymentId, PartitionId, ServiceRevision};
use restate_types::live::Live;
use restate_types::net::address::{AdvertisedAddress, HttpIngressPort};
use restate_types::net::remote_query_scanner::RemoteQueryScannerOpen;
use restate_types::partition_table::{Partition, PartitionTable};
use restate_types::schema::deployment::test_util::MockDeploymentMetadataRegistry;
use restate_types::schema::deployment::{Deployment, DeploymentIdOrVersionId, DeploymentResolver};
use restate_types::schema::service::test_util::MockServiceMetadataResolver;
use restate_types::schema::service::{ServiceMetadata, ServiceMetadataResolver};
use restate_types::sharding::KeyRange;
use restate_types::{NodeId, Version};
use restate_worker_api::invoker::InvocationStatusReport;
use restate_worker_api::{
    MostActiveTargetEntry, OfflinePartitionQueryAccess, PartitionQueryAccess, PartitionQueryStream,
    SchedulerStatusEntry, UserLimitCounterEntry,
};

use super::context::DataFusionQueryEngine;
use crate::catalog::RegisterTable;
use crate::context::SelectPartitions;
use crate::local_scanners::{register_live_scanners, register_partition_scanners};
use crate::remote_query_scanner_client::{RemoteScanner, RemoteScannerService};
use crate::remote_query_scanner_manager::{
    PartitionLocation, PartitionLocator, RemoteScannerManager,
};
use crate::{DataFusionEnv, MetadataTables, UserTables};

#[derive(Debug, Clone, Default)]
pub struct MockStatusHandle {
    invoker_status: Vec<InvocationStatusReport>,
    most_active_targets: Vec<MostActiveTargetEntry>,
}

impl MockStatusHandle {
    pub fn with(mut self, invocation_status_report: InvocationStatusReport) -> Self {
        self.invoker_status.push(invocation_status_report);
        self
    }

    pub fn with_most_active_target(mut self, entry: MostActiveTargetEntry) -> Self {
        self.most_active_targets.push(entry);
        self
    }
}

impl PartitionQueryAccess for MockStatusHandle {
    fn scan_invoker_status(
        &self,
        partition_id: PartitionId,
        keys: KeyRange,
    ) -> PartitionQueryStream<InvocationStatusReport> {
        assert_eq!(partition_id, PartitionId::MIN);
        let mut rows: Vec<_> = self
            .invoker_status
            .iter()
            .filter(|row| keys.contains(&row.invocation_id().partition_key()))
            .cloned()
            .collect();
        rows.sort_by(|a, b| a.invocation_id().cmp(b.invocation_id()));
        stream::iter(rows.into_iter().map(Ok)).boxed()
    }

    fn scan_scheduler_status(
        &self,
        _partition_id: PartitionId,
        _keys: KeyRange,
    ) -> PartitionQueryStream<SchedulerStatusEntry> {
        stream::empty().boxed()
    }

    fn scan_user_limit_counters(
        &self,
        _partition_id: PartitionId,
        _keys: KeyRange,
    ) -> PartitionQueryStream<UserLimitCounterEntry> {
        stream::empty().boxed()
    }

    fn scan_most_active_targets(
        &self,
        partition_id: PartitionId,
        keys: KeyRange,
    ) -> PartitionQueryStream<MostActiveTargetEntry> {
        assert_eq!(partition_id, PartitionId::MIN);
        let mut rows: Vec<_> = self
            .most_active_targets
            .iter()
            .filter(|row| keys.contains(&row.partition_key))
            .cloned()
            .collect();
        rows.sort_by_key(|row| row.partition_key);
        stream::iter(rows.into_iter().map(Ok)).boxed()
    }
}

#[derive(Default, Clone, Debug)]
pub(crate) struct MockSchemas(
    pub(crate) MockServiceMetadataResolver,
    pub(crate) MockDeploymentMetadataRegistry,
);

impl ServiceMetadataResolver for MockSchemas {
    fn resolve_latest_service(&self, service_name: impl AsRef<str>) -> Option<ServiceMetadata> {
        self.0.resolve_latest_service(service_name)
    }

    fn resolve_latest_service_openapi(
        &self,
        _: impl AsRef<str>,
        _ingress_address: AdvertisedAddress<HttpIngressPort>,
    ) -> Option<Value> {
        todo!()
    }

    fn list_services(&self) -> Vec<ServiceMetadata> {
        self.0.list_services()
    }

    fn list_service_names(&self) -> Vec<String> {
        self.0.list_service_names()
    }
}

impl DeploymentResolver for MockSchemas {
    fn resolve_latest_deployment_for_service(
        &self,
        service_name: impl AsRef<str>,
    ) -> Option<Deployment> {
        self.1.resolve_latest_deployment_for_service(service_name)
    }

    fn find_deployment(
        &self,
        deployment_address: &DeploymentAddress,
        additional_headers: &Headers,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
        self.1
            .find_deployment(deployment_address, additional_headers)
    }

    fn get_deployment(&self, deployment_id: &DeploymentId) -> Option<Deployment> {
        self.1.get_deployment(deployment_id)
    }

    fn get_deployment_if_has_handler(
        &self,
        deployment_id: &DeploymentId,
        service_name: impl AsRef<str>,
        handler_name: impl AsRef<str>,
    ) -> Option<Deployment> {
        self.1
            .get_deployment_if_has_handler(deployment_id, service_name, handler_name)
    }

    fn get_deployment_and_services(
        &self,
        deployment_id: &DeploymentId,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
        self.1.get_deployment_and_services(deployment_id)
    }

    fn get_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)> {
        self.1.get_deployments()
    }
    fn resolve_deployment_id(&self, deployment: &DeploymentIdOrVersionId) -> Option<DeploymentId> {
        self.1.resolve_deployment_id(deployment)
    }
}

#[derive(Clone, Debug)]
struct MockPartitionSelector(PartitionTable);

#[async_trait]
impl SelectPartitions for MockPartitionSelector {
    async fn get_live_partitions(&self) -> Result<Vec<(PartitionId, Partition)>, GenericError> {
        Ok(self
            .0
            .iter()
            .map(|(id, partition)| (*id, partition.clone()))
            .collect())
    }
}

#[allow(dead_code)]
pub(crate) struct MockQueryEngine(
    Arc<PartitionStoreManager>,
    Vec<PartitionStore>,
    Arc<QueryEngine>,
    PartitionTable,
    RemoteScannerManager,
    DataFusionEnv,
);

#[tokio::test]
async fn query_fixture_shutdown_waits_for_native_close() -> anyhow::Result<()> {
    use std::future::Future;
    use std::task::{Context, Waker};
    use std::time::Duration;

    use restate_core::{TaskCenterBuilder, TaskCenterFutureExt};

    let task_center = TaskCenterBuilder::default()
        .default_runtime_handle(tokio::runtime::Handle::current())
        .build()?;
    let handle = task_center.to_handle();
    let engine = MockQueryEngine::create().in_tc(&handle).await;
    let mut closed = Box::pin(engine.1[0].partition_db().rocksdb().closed());
    let paused = RocksDbManager::get().pause_lifecycle().await;
    drop(engine);
    let mut shutdown = Box::pin(handle.shutdown_for_test());
    assert!(
        shutdown
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(
        closed
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    drop(paused);
    tokio::time::timeout(Duration::from_secs(10), shutdown).await?;
    assert!(
        closed
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_ready(),
        "returning from fixture shutdown must include native destruction"
    );
    Ok(())
}

#[derive(Debug)]
pub(crate) struct NoopSvc;

#[async_trait]
impl RemoteScannerService for NoopSvc {
    async fn open(
        &self,
        _peer: NodeId,
        _req: RemoteQueryScannerOpen,
    ) -> Result<RemoteScanner, DataFusionError> {
        panic!("remote service should not be used")
    }
}

pub(crate) struct AlwaysLocalPartitionLocator;

impl PartitionLocator for AlwaysLocalPartitionLocator {
    fn get_partition_target_node(
        &self,
        _partition_id: PartitionId,
    ) -> anyhow::Result<PartitionLocation> {
        Ok(PartitionLocation::Local)
    }
}

impl MockQueryEngine {
    pub async fn create_with(
        status: impl PartitionQueryAccess,
        schemas: impl DeploymentResolver
        + ServiceMetadataResolver
        + Send
        + Sync
        + Debug
        + Clone
        + 'static,
    ) -> Self {
        Self::create_with_partitioning(
            status,
            schemas,
            PartitionTable::with_equally_sized_partitions(Version::MIN, 1),
            &QueryEngineOptions::default(),
        )
        .await
    }

    pub async fn create_with_partitioning(
        status: impl PartitionQueryAccess,
        schemas: impl DeploymentResolver
        + ServiceMetadataResolver
        + Send
        + Sync
        + Debug
        + Clone
        + 'static,
        partitions: PartitionTable,
        options: &QueryEngineOptions,
    ) -> Self {
        Self::create_with_catalog(status, partitions, options, |manager, partitions| {
            UserTables::new(MockPartitionSelector(partitions), manager).with_metadata(
                MetadataTables::new(
                    Live::from_value(schemas),
                    MetadataStoreClient::new_in_memory(),
                    None,
                ),
            )
        })
        .await
    }

    pub async fn create_offline() -> Self {
        Self::create_with_catalog(
            OfflinePartitionQueryAccess::new([(PartitionId::MIN, KeyRange::FULL)]),
            PartitionTable::with_equally_sized_partitions(Version::MIN, 1),
            &QueryEngineOptions::default(),
            |manager, partitions| UserTables::new(MockPartitionSelector(partitions), manager),
        )
        .await
    }

    async fn create_with_catalog<K: RegisterTable>(
        status: impl PartitionQueryAccess,
        partitions: PartitionTable,
        options: &QueryEngineOptions,
        catalog: impl FnOnce(RemoteScannerManager, PartitionTable) -> K,
    ) -> Self {
        // Prepare Rocksdb
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true)
            .await
            .expect("DB creation succeeds");
        let mut stores = Vec::with_capacity(partitions.len());
        for (_, partition) in partitions.iter() {
            stores.push(manager.open(partition, None).await.unwrap());
        }

        let remote_scanner_manager = RemoteScannerManager::new(
            Arc::new(NoopSvc),
            Arc::new(AlwaysLocalPartitionLocator) as Arc<dyn PartitionLocator>,
            // The mock locator always returns `Local`, so the manager
            // never invokes `allocate_scanner_id` and never reads
            // `my_node_id`. A blank Metadata is sufficient here.
            restate_core::MetadataBuilder::default().to_metadata(),
        );
        let env = DataFusionEnv::from_options(options)
            .unwrap()
            .with_mock_clock(MockClock::new())
            .unwrap();
        register_partition_scanners(
            Arc::clone(&manager),
            env.io_executor().clone(),
            &remote_scanner_manager,
        );
        register_live_scanners(Arc::new(status), &remote_scanner_manager);
        env.register_tables(catalog(remote_scanner_manager.clone(), partitions.clone()))
            .await
            .unwrap();

        Self(
            manager.clone(),
            stores,
            Arc::new(DataFusionQueryEngine::from_env(env.clone(), None)),
            partitions,
            remote_scanner_manager,
            env,
        )
    }

    pub async fn create() -> Self {
        Self::create_with(MockStatusHandle::default(), MockSchemas::default()).await
    }

    pub fn partition_store(&mut self) -> &mut PartitionStore {
        &mut self.1[0]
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
