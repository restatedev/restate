// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;
use std::time::Duration;

use codederror::CodedError;
use tracing::debug;

use restate_admin::StorageAccountingTask;
use restate_admin::cluster_controller;
use restate_admin::cluster_controller::cluster_state_refresher::ClusterStateRefresher;
use restate_admin::schema_registry_integration::{MetadataService, TelemetryClient};
use restate_admin::service::AdminService;
use restate_bifrost::Bifrost;
use restate_core::network::NetworkServerBuilder;
use restate_core::network::Networking;
use restate_core::network::TransportConnect;
use restate_core::partitions::PartitionRouting;
use restate_core::{
    Metadata, MetadataKind, MetadataWriter, TaskCenter, TaskKind, cancellation_watcher,
};
use restate_ingestion_client::IngestionClient;
use restate_limiter::rule_book::RuleBookObserver;
use restate_metadata_store::WriteError;
use restate_service_client::{AssumeRoleCacheMode, HttpClient, ServiceClient};
use restate_service_protocol_v4::discovery::ServiceDiscovery;
use restate_service_protocol_v4::serdes::SerdesClient;
use restate_storage_query_api::QueryEngine;
use restate_types::config::Configuration;
use restate_types::health::HealthStatus;
use restate_types::live::Live;
use restate_types::live::LiveLoadExt;
use restate_types::metadata::Precondition;
use restate_types::metadata_store::keys::SCHEMA_INFORMATION_KEY;
use restate_types::net::address::AdminPort;
use restate_types::net::listener::AddressBook;
use restate_types::partition_table::PartitionTable;
use restate_types::partitions::state::PartitionReplicaSetStates;
use restate_types::protobuf::common::AdminStatus;
use restate_types::retries::RetryPolicy;
use restate_types::schema::Schema;
use restate_types::{Version, Versioned};
use restate_wal_protocol::v2::Envelope;
use restate_wal_protocol::v2::Raw;
use restate_worker_api::PartitionProcessorRpcClient;

#[derive(Debug, thiserror::Error, CodedError)]
pub enum AdminRoleBuildError {
    #[error("unknown")]
    #[code(unknown)]
    Unknown,
    #[error("failed building the admin service: {0}")]
    #[code(unknown)]
    AdminService(#[from] restate_admin::service::BuildError),
    #[error("failed building the service client: {0}")]
    #[code(unknown)]
    ServiceClient(#[from] restate_service_client::BuildError),
}

pub struct AdminRole<T> {
    updateable_config: Live<Configuration>,
    controller: Option<cluster_controller::Service<T>>,
    admin: AdminService<
        MetadataService,
        ServiceDiscovery,
        TelemetryClient,
        PartitionProcessorRpcClient<T>,
        T,
    >,
    metadata_writer: MetadataWriter,
    storage_accounting_task: Option<StorageAccountingTask>,
}

impl<T: TransportConnect> AdminRole<T> {
    #[allow(clippy::too_many_arguments)]
    pub async fn create(
        health_status: HealthStatus<AdminStatus>,
        bifrost: Bifrost,
        ingestion_client: IngestionClient<T, Envelope<Raw>>,
        updateable_config: Live<Configuration>,
        partition_routing: PartitionRouting,
        partition_table: Live<PartitionTable>,
        replica_set_states: PartitionReplicaSetStates,
        networking: Networking<T>,
        metadata_writer: MetadataWriter,
        server_builder: &mut NetworkServerBuilder,
        address_book: &mut AddressBook,
        query_engine: Arc<QueryEngine>,
        cluster_state_refresher: Option<ClusterStateRefresher<T>>,
        local_rule_book_observer: Option<Arc<dyn RuleBookObserver>>,
    ) -> Result<Self, AdminRoleBuildError> {
        health_status.update(AdminStatus::StartingUp);
        let config = updateable_config.pinned();

        // Total duration roughly 1s
        let retry_policy = RetryPolicy::exponential(Duration::from_millis(100), 2.0, Some(4), None);
        let service_client = ServiceClient::from_options(
            &config.worker.invoker.service_client,
            AssumeRoleCacheMode::None,
        )?;
        let serdes_client = SerdesClient::new(service_client.clone());
        let service_discovery = ServiceDiscovery::new(retry_policy, service_client);

        let telemetry_http_client = if config.common.disable_telemetry {
            None
        } else {
            Some(HttpClient::from_options(
                &config.worker.invoker.service_client.http,
            ))
        };

        let listeners = address_book.take_listeners::<AdminPort>();
        let mut admin = AdminService::new(
            listeners,
            metadata_writer.clone(),
            ingestion_client,
            PartitionProcessorRpcClient::new(
                networking.clone(),
                partition_table,
                partition_routing,
            ),
            serdes_client,
            service_discovery,
            telemetry_http_client,
            Arc::clone(&query_engine),
        );

        if let Some(observer) = local_rule_book_observer {
            admin = admin.with_rule_book_observer(observer);
        }
        admin = admin.with_replica_sets(replica_set_states.clone());

        let controller = cluster_state_refresher.map(|refresher| {
            cluster_controller::Service::create(
                updateable_config.clone(),
                health_status,
                replica_set_states,
                bifrost,
                networking,
                server_builder,
                metadata_writer.clone(),
                refresher,
                Arc::clone(&query_engine),
            )
        });

        let storage_accounting_task = config
            .admin
            .storage_accounting_update_interval
            .map(|interval| StorageAccountingTask::new(query_engine, interval.into()));

        Ok(AdminRole {
            updateable_config,
            controller,
            admin,
            metadata_writer,
            storage_accounting_task,
        })
    }

    pub fn start(self) -> Result<(), anyhow::Error> {
        TaskCenter::spawn(
            TaskKind::Background,
            "ensure-initial-schema",
            ensure_initial_schema(
                self.metadata_writer,
                RetryPolicy::exponential(
                    Duration::from_secs(1),
                    1.5,
                    None,
                    Some(Duration::from_secs(10)),
                ),
            ),
        )?;

        if let Some(cluster_controller) = self.controller {
            TaskCenter::spawn(
                TaskKind::ClusterController,
                "cluster-controller-service",
                cluster_controller.run(),
            )?;
        }

        if let Some(storage_accounting) = self.storage_accounting_task {
            TaskCenter::spawn(
                TaskKind::Background,
                "storage-accounting",
                storage_accounting.run(),
            )?;
        };

        TaskCenter::spawn(
            TaskKind::AdminApiServer,
            "admin-api-server",
            self.admin.run(self.updateable_config.map(|c| &c.admin)),
        )?;

        Ok(())
    }
}

/// Backfills an empty [`Schema::initial`] for clusters provisioned before provisioning started
/// writing one, so `schema.valid()` becomes true without blocking node start-up.
///
/// Waits for one retry interval so normal startup fetches win without an extra read, then confirms
/// the key is absent via `get_version` before issuing a conditional `put`. Provisioned clusters
/// therefore never receive a backfill write, even on slow restarts or store hiccups.
async fn ensure_initial_schema(
    metadata_writer: MetadataWriter,
    retry_policy: RetryPolicy,
) -> anyhow::Result<()> {
    let metadata = Metadata::current();
    if metadata.schema().valid() {
        return Ok(());
    }

    let initial = Arc::new(Schema::initial());
    let mut retry_iter = retry_policy.into_iter();
    let store = metadata_writer.raw_metadata_store_client();
    let global_metadata = metadata_writer.global_metadata();

    loop {
        let delay = retry_iter.next().expect("the retry policy is infinite");
        tokio::select! {
            _ = cancellation_watcher() => return Ok(()),
            // A schema loaded from the store or a peer means there is nothing to backfill.
            _ = metadata.wait_for_version(MetadataKind::Schema, Version::MIN) => return Ok(()),
            _ = tokio::time::sleep(delay) => {
                let version = tokio::select! {
                    _ = cancellation_watcher() => return Ok(()),
                    res = store.get_version(SCHEMA_INFORMATION_KEY.clone()) => res,
                };
                match version {
                    // A schema already exists in the store; let the normal updater fetch it.
                    Ok(Some(_)) => return Ok(()),
                    Ok(None) => {}
                    Err(err) => {
                        debug!("Failed to check for existing schema before backfill: {err}");
                        continue;
                    }
                }

                let res = tokio::select! {
                    _ = cancellation_watcher() => return Ok(()),
                    res = global_metadata.put(Arc::clone(&initial), Precondition::DoesNotExist) => res,
                };
                match res {
                    Ok(_) | Err(WriteError::FailedPrecondition(_)) => return Ok(()),
                    Err(err) => {
                        debug!("Failed to backfill initial schema: {err}");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use googletest::prelude::*;

    use restate_core::TestCoreEnv;

    use super::*;

    fn fast_retry_policy() -> RetryPolicy {
        RetryPolicy::exponential(
            Duration::from_millis(1),
            1.5,
            None,
            Some(Duration::from_millis(5)),
        )
    }

    #[restate_core::test]
    async fn ensure_initial_schema_backfills_empty_store() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        assert_that!(env.metadata.schema().valid(), eq(false));
        ensure_initial_schema(env.metadata_writer.clone(), fast_retry_policy()).await?;
        assert_that!(env.metadata.schema_version(), eq(Version::MIN));
        assert_that!(
            env.metadata_writer
                .raw_metadata_store_client()
                .get_version(SCHEMA_INFORMATION_KEY.clone())
                .await?,
            some(eq(Version::MIN))
        );
        Ok(())
    }

    #[restate_core::test]
    async fn ensure_initial_schema_does_not_overwrite_existing_schema() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        let mut existing = Schema::initial();
        existing.touch();
        let store = env.metadata_writer.raw_metadata_store_client().clone();
        store
            .put(
                SCHEMA_INFORMATION_KEY.clone(),
                &existing,
                Precondition::DoesNotExist,
            )
            .await?;

        ensure_initial_schema(env.metadata_writer.clone(), fast_retry_policy()).await?;
        assert_that!(
            store.get_version(SCHEMA_INFORMATION_KEY.clone()).await?,
            some(eq(existing.version()))
        );
        Ok(())
    }

    #[restate_core::test]
    async fn ensure_initial_schema_skips_write_when_schema_loads_during_wait() -> anyhow::Result<()>
    {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        let store = env.metadata_writer.raw_metadata_store_client().clone();
        let long_wait = RetryPolicy::exponential(
            Duration::from_secs(60),
            1.5,
            None,
            Some(Duration::from_secs(60)),
        );

        let backfill = TaskCenter::spawn_unmanaged(
            TaskKind::Background,
            "test-ensure-initial-schema",
            ensure_initial_schema(env.metadata_writer.clone(), long_wait),
        )?;
        // Simulate a valid schema arriving from the metadata store or a peer before the delay.
        env.metadata_writer
            .update(Arc::new(Schema::initial()))
            .await?;

        tokio::time::timeout(Duration::from_secs(5), backfill)
            .await
            .expect("backfill exits once schema becomes valid")??;
        assert_that!(
            store.get_version(SCHEMA_INFORMATION_KEY.clone()).await?,
            none()
        );
        Ok(())
    }
}
