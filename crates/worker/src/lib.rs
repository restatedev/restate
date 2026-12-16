// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

extern crate core;

mod canary;
mod error;
mod handle;
mod metric_definitions;
#[cfg(feature = "expose-internals")]
pub mod partition;
#[cfg(not(feature = "expose-internals"))]
mod partition;
mod partition_processor_manager;
mod rule_book_cache;
mod subscription_controller;
mod subscription_integration;

use std::sync::Arc;

use codederror::CodedError;
use tracing::{info, warn};

use restate_bifrost::Bifrost;
use restate_core::MetadataKind;
use restate_core::cancellation_watcher;
use restate_core::network::MessageRouterBuilder;
use restate_core::network::Networking;
use restate_core::network::Swimlane;
use restate_core::network::TransportConnect;
use restate_core::partitions::PartitionRouting;
use restate_core::{Metadata, TaskKind};
use restate_core::{MetadataWriter, TaskCenter};
use restate_ingestion_client::IngestionClient;
use restate_ingestion_client::SessionOptions;
use restate_ingress_kafka::Service as IngressKafkaService;
use restate_partition_store::PartitionStoreManager;
use restate_partition_store::snapshots::SnapshotRepository;
use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
use restate_storage_api::StorageError;
use restate_storage_api::blob_table::{BlobDecoder, Header, ReadBlobTable};
use restate_storage_api::invocation_status_table::{CompletedResult, ResponseResultRef};
use restate_types::Version;
use restate_types::Versioned;
use restate_types::config::{AutomaticSnapshots, Configuration};
use restate_types::health::HealthStatus;
use restate_types::invocation::ResponseResult;
use restate_types::journal_v2::raw::RawCommandSpecificMetadata;
use restate_types::journal_v2::{Command, CommandType};
use restate_types::net::connect_opts::GrpcConnectionOptions;
use restate_types::partitions::state::PartitionReplicaSetStates;
use restate_types::protobuf::common::WorkerStatus;
use restate_types::schema::Redaction;
use restate_types::schema::kafka::KafkaClusterResolver;
use restate_types::schema::subscriptions::SubscriptionResolver;
use restate_wal_protocol::v2::{Envelope, Raw};
use restate_worker_api::ProcessorsManagerHandle;

use crate::canary::CanaryTask;
use crate::partition_processor_manager::PartitionProcessorManager;

pub use self::error::*;
pub use self::handle::*;
pub use crate::rule_book_cache::RuleBookCacheHandle;
pub use crate::subscription_controller::SubscriptionController;
pub use crate::subscription_integration::SubscriptionControllerHandle;

type PartitionProcessorBuilder = partition::PartitionProcessorBuilder;

#[derive(Debug, thiserror::Error, CodedError)]
#[error("failed creating worker: {0}")]
pub enum BuildError {
    DataFusion(
        #[from]
        #[code]
        restate_storage_query_datafusion::BuildError,
    ),
    #[error("failed creating worker: {0}")]
    PartitionStore(
        #[from]
        #[code]
        restate_partition_store::BuildError,
    ),
    #[error("failed opening partition store: {0}")]
    RocksDb(
        #[from]
        #[code]
        restate_rocksdb::RocksError,
    ),
    #[code(unknown)]
    Invoker(#[from] restate_invoker_impl::BuildError),
    #[error("failed constructing partition snapshot repository: {0}")]
    #[code(unknown)]
    SnapshotRepository(#[from] anyhow::Error),
}

pub struct Worker<T> {
    canary: Option<CanaryTask<T>>,
    ingress_kafka: IngressKafkaService<T>,
    subscription_controller_handle: SubscriptionControllerHandle,
    partition_processor_manager: PartitionProcessorManager<T>,
}

impl<T> Worker<T>
where
    T: TransportConnect,
{
    #[allow(clippy::too_many_arguments)]
    pub async fn create(
        health_status: HealthStatus<WorkerStatus>,
        replica_set_states: PartitionReplicaSetStates,
        partition_store_manager: Arc<PartitionStoreManager>,
        networking: Networking<T>,
        bifrost: Bifrost,
        ingestion_client: IngestionClient<T, Envelope<Raw>>,
        router_builder: &mut MessageRouterBuilder,
        metadata_writer: MetadataWriter,
    ) -> Result<Self, BuildError> {
        metric_definitions::describe_metrics();
        restate_vqueues::describe_metrics();
        health_status.update(WorkerStatus::StartingUp);

        let partition_routing =
            PartitionRouting::new(replica_set_states.clone(), TaskCenter::current());

        let config = Configuration::pinned();
        let metadata = Metadata::current();

        let schema = metadata.updateable_schema();

        // ingress_kafka
        let ingress_kafka = IngressKafkaService::new(ingestion_client, schema.clone());

        let subscription_controller_handle =
            SubscriptionControllerHandle::new(ingress_kafka.create_command_sender());

        let snapshots_options = &config.worker.snapshots;
        if (snapshots_options
            .snapshot_interval
            .is_some_and(|interval| !interval.is_zero())
            || snapshots_options.snapshot_interval_num_records.is_some())
            && snapshots_options.destination.is_none()
        {
            return Err(BuildError::SnapshotRepository(anyhow::anyhow!(
                "Periodic snapshot interval set without a specified snapshot destination"
            )));
        }
        match snapshots_options.automatic_snapshots() {
            Some(AutomaticSnapshots {
                interval,
                min_records,
            }) => info!(
                ?interval,
                ?min_records,
                "Automatic partition snapshots enabled"
            ),
            None if snapshots_options.destination.is_some() => warn!(
                "Automatic partition snapshots are disabled because snapshot-interval is 0. In a \
                multi-node cluster, the log is only trimmed up to snapshots created with \
                `restatectl snapshots create`"
            ),
            None => {}
        }

        let canary = config.common.canary_interval().map(|interval| {
            CanaryTask::new(networking.clone(), replica_set_states.clone(), interval)
        });

        // A dedicated ingestion client for PPM that uses
        // BifrostData swimlane
        let ppm_ingestion_client = IngestionClient::new(
            "shuffler",
            networking.clone(),
            Metadata::with_current(|m| m.updateable_partition_table()),
            partition_routing,
            config
                .worker
                .shuffle
                .inflight_memory_budget
                .as_non_zero_usize(),
            SessionOptions::builder()
                .batch_size(config.worker.shuffle.request_batch_size.as_non_zero_usize())
                .connection_retry_policy(config.worker.shuffle.connection_retry_policy.clone())
                .record_size_limit(config.networking.message_size_limit())
                .swimlane(Swimlane::IngressData)
                .build()
                .expect("Ingestion session options to build"),
        );

        let partition_processor_manager = PartitionProcessorManager::new(
            health_status,
            Configuration::live(),
            metadata_writer,
            partition_store_manager.clone(),
            replica_set_states,
            router_builder,
            bifrost,
            SnapshotRepository::new_from_config(
                snapshots_options,
                config.worker.storage.snapshots_staging_dir(),
            )
            .await
            .map_err(BuildError::SnapshotRepository)?,
            ppm_ingestion_client,
        );

        Ok(Self {
            canary,
            ingress_kafka,
            subscription_controller_handle,
            partition_processor_manager,
        })
    }

    pub fn partition_processor_manager_handle(&self) -> ProcessorsManagerHandle {
        self.partition_processor_manager.handle()
    }

    pub async fn run(self) -> anyhow::Result<()> {
        TaskCenter::spawn_child(
            TaskKind::MetadataBackgroundSync,
            "subscription_controller",
            Self::watch_subscriptions(self.subscription_controller_handle.clone()),
        )?;

        // Kafka Ingress
        TaskCenter::spawn_child(
            TaskKind::SystemService,
            "kafka-ingress",
            self.ingress_kafka.run(),
        )?;

        if let Some(canary) = self.canary {
            TaskCenter::spawn_child(TaskKind::Disposable, "canary", canary.run())?;
        }

        self.partition_processor_manager.run().await?;
        info!("Worker role has stopped");

        Ok(())
    }

    async fn watch_subscriptions<SC>(subscription_controller: SC) -> anyhow::Result<()>
    where
        SC: SubscriptionController + Clone + Send + Sync,
    {
        let metadata = Metadata::current();
        let mut updateable_schema = metadata.updateable_schema();
        let mut next_version = Version::MIN;
        let mut cancellation_watcher = std::pin::pin!(cancellation_watcher());

        loop {
            tokio::select! {
                _ = &mut cancellation_watcher => {
                    break;
                },
                version = metadata.wait_for_version(MetadataKind::Schema, next_version) => {
                    let _ = version?;
                    let schema = updateable_schema.live_load();
                    let kafka_clusters = schema.list_kafka_clusters(Redaction::No);
                    let subscriptions = schema.list_subscriptions(&[], Redaction::No);
                    subscription_controller
                        .update_subscriptions(kafka_clusters, subscriptions)
                        .await?;

                    next_version = schema.version().next();
                }
            }
        }

        Ok(())
    }
}

pub(crate) trait ResolveResponseResult {
    /// The full result, read from the output blob if needed. `None` if the blob is gone.
    fn resolve<S: ReadBlobTable>(
        &self,
        storage: &mut S,
    ) -> impl Future<Output = Result<Option<ResponseResult>, StorageError>>;
}

impl ResolveResponseResult for ResponseResultRef {
    async fn resolve<S: ReadBlobTable>(
        &self,
        storage: &mut S,
    ) -> Result<Option<ResponseResult>, StorageError> {
        match self {
            Self::Success(bytes) => Ok(Some(ResponseResult::Success(bytes.clone()))),
            Self::Failure(err) => Ok(Some(ResponseResult::Failure(err.clone()))),
            Self::Completed(CompletedResult { blob_id, .. }) => {
                storage.get_blob::<OutputBlob>(*blob_id).await
            }
        }
    }
}

/// The output blob holds the content of the Output entry, shared with the journal.
struct OutputBlob;

impl BlobDecoder for OutputBlob {
    type Type = ResponseResult;

    fn decode_blob(_header: impl Header, raw: &[u8]) -> Result<Self::Type, StorageError> {
        let command = ServiceProtocolV4Codec::decode_command(
            CommandType::Output,
            &RawCommandSpecificMetadata::None,
            raw,
        )
        .map_err(|err| StorageError::Conversion(err.into()))?;
        let Command::Output(output) = command else {
            unreachable!("decoding an Output command type yields an Output command");
        };
        Ok(output.result.into())
    }
}
