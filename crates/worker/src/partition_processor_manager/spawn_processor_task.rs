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

use tokio::sync::{mpsc, watch};
use tracing::{debug, info, instrument, warn};

use restate_core::network::{ShardSender, TransportConnect};
use restate_core::{MetadataWriter, RuntimeTaskHandle, TaskCenter, TaskKind, cancellation_token};
use restate_ingestion_client::IngestionClient;
use restate_partition_store::start_progress::{StartPhase, StartProgress};
use restate_partition_store::{MigrationError, PartitionStoreManager};
use restate_platform::prelude::ReString;
use restate_types::cluster::cluster_state::PartitionProcessorStatus;
use restate_types::logs::Lsn;
use restate_types::partitions::{Partition, REQUIRED_PARTITION_FEATURES};
use restate_wal_protocol::v2::{Envelope, Raw};

use crate::PartitionProcessorBuilder;
use crate::partition::NodeContext;
use crate::partition::restore::restore_cluster_metadata;
use crate::partition::{ProcessorError, QueryReadiness, TargetLeaderState};
use crate::partition_processor_manager::processor_state::{QueryAdmission, StartedProcessor};

/// Query reads waiting for one processor's admission at most; more get `Busy`.
const QUERY_ADMISSION_QUEUE: usize = 32;

/// The commit fence sender of a processor that started.
#[cfg(test)]
pub(super) type FenceSender = (
    restate_types::identifiers::PartitionId,
    mpsc::Sender<restate_partition_store::snapshots::CommitFenceRequest>,
);

/// Receives the commit fence sender of every processor that starts, so that tests
/// can hold a real processor's commits back as a snapshot export does.
#[cfg(test)]
pub(super) static FENCE_TAP: parking_lot::Mutex<
    Option<tokio::sync::mpsc::UnboundedSender<FenceSender>>,
> = parking_lot::Mutex::new(None);

/// The query readiness of a processor the manager recorded as started.
#[cfg(test)]
pub(super) type StartedSender = (
    restate_types::identifiers::PartitionId,
    watch::Receiver<QueryReadiness>,
);

/// Receives the query readiness of every processor once the manager recorded it
/// as started, so that tests can wait until it admits reads, without polling.
#[cfg(test)]
pub(super) static STARTED_TAP: parking_lot::Mutex<
    Option<tokio::sync::mpsc::UnboundedSender<StartedSender>>,
> = parking_lot::Mutex::new(None);

pub struct SpawnPartitionProcessorTask<T> {
    node_ctx: NodeContext,
    task_name: ReString,
    partition: Partition,
    partition_store_manager: Arc<PartitionStoreManager>,
    fast_forward_lsn: Option<Lsn>,
    ingestion_client: IngestionClient<T, Envelope<Raw>>,
    metadata_writer: MetadataWriter,
}

impl<T> SpawnPartitionProcessorTask<T>
where
    T: TransportConnect,
{
    pub fn new(
        node_ctx: NodeContext,
        task_name: ReString,
        partition: Partition,
        partition_store_manager: Arc<PartitionStoreManager>,
        fast_forward_lsn: Option<Lsn>,
        ingestion_client: IngestionClient<T, Envelope<Raw>>,
        metadata_writer: MetadataWriter,
    ) -> Self {
        Self {
            node_ctx,
            task_name,
            partition,
            partition_store_manager,
            fast_forward_lsn,
            ingestion_client,
            metadata_writer,
        }
    }

    /// Start the spawn processor task. The task is delayed by the given `delay`.
    #[instrument(
        level = "error",
        skip_all,
        fields(
            partition_id=%self.partition.partition_id,
        )
    )]
    pub fn run(
        self,
        delay: Option<Duration>,
    ) -> anyhow::Result<(
        StartedProcessor,
        RuntimeTaskHandle<Result<(), ProcessorError>>,
    )> {
        let Self {
            mut node_ctx,
            task_name,
            partition,
            partition_store_manager,
            fast_forward_lsn,
            ingestion_client,
            metadata_writer,
        } = self;

        let (control_tx, control_rx) = watch::channel(TargetLeaderState::Follower);
        let (net_tx, net_rx) = ShardSender::new();
        let (watch_tx, watch_rx) = watch::channel(PartitionProcessorStatus::default());
        // One snapshot export runs per partition at a time.
        let (commit_fence_tx, commit_fence_rx) = mpsc::channel(1);
        #[cfg(test)]
        if let Some(tap) = FENCE_TAP.lock().as_ref() {
            let _ = tap.send((partition.partition_id, commit_fence_tx.clone()));
        }
        let (query_tx, query_rx) = mpsc::channel(QUERY_ADMISSION_QUEUE);
        let (query_ready_tx, query_ready_rx) = watch::channel(QueryReadiness::Initializing);
        let start_progress = StartProgress::default();

        let key_range = partition.key_range;

        let root_task_handle = TaskCenter::current().start_runtime(
            TaskKind::PartitionProcessor,
            task_name,
            Some(partition.partition_id),
            {
                let start_progress = start_progress.clone();
                move || async move {
                    let cancellation = cancellation_token();
                    let wait_for_delay = async {
                        if let Some(delay) = delay {
                            start_progress.enter(StartPhase::WaitingToRetry);
                            tokio::time::sleep(delay).await;
                        }
                    };

                    if cancellation
                        .run_until_cancelled(wait_for_delay)
                        .await
                        .is_none()
                    {
                        info!(
                            partition_id = %partition.partition_id,
                            "Partition processor stopped due to cancellation signal"
                        );
                        return Ok(());
                    }

                    // RocksDB operations continue on the storage pool if their awaiting future is
                    // dropped. Once opening starts, drain it before honoring cancellation so a
                    // replacement processor cannot race the abandoned open. Snapshot downloads
                    // observe the cancellation token and stop early.
                    let partition_store = partition_store_manager
                        .open_cancellable(
                            &partition,
                            fast_forward_lsn,
                            REQUIRED_PARTITION_FEATURES,
                            &cancellation,
                            &start_progress,
                        )
                        .await;

                    if cancellation.is_cancelled() {
                        info!(
                            partition_id = %partition.partition_id,
                            "Partition processor stopped due to cancellation signal"
                        );
                        return Ok(());
                    }

                    let mut partition_store = partition_store.map_err(ProcessorError::from)?;

                    // verify that this partition store is not sealed
                    if let Some(seal) = partition_store.get_seal_marker().await? {
                        warn!("Local partition store for partition {} is sealed due to {}. The \
                        partition store is not safe to use by this node and will need to be replaced \
                        by a safe snapshot before continuing!",
                        partition.partition_id,
                        seal,
                        );
                        return Err(ProcessorError::from(seal));
                    }

                    start_progress.enter(StartPhase::MigratingStore);
                    // Verify local feature compatibility before decoding the FSM and finish any
                    // physical migration before its table-specific caches are constructed. Only
                    // this local partition copy is migrated; inactive replicas can remain on an
                    // older physical layout until they are started.
                    let config = node_ctx.config.live_load().clone();
                    match partition_store
                        .verify_and_run_migrations(cancellation.clone(), &config)
                        .await
                    {
                        Ok(()) => {}
                        Err(MigrationError::MigrationCancelled) => {
                            debug!(
                                "Shutting partition processor during data migration because it was cancelled."
                            );
                            return Ok(());
                        }
                        Err(MigrationError::MigrationBarrier(reason)) => {
                            return Err(ProcessorError::MigrationBarrier { reason });
                        }
                        Err(MigrationError::VersionBarrier {
                            required_min_version,
                        }) => {
                            return Err(ProcessorError::VersionBarrier {
                                required_min_version,
                                barrier_reason: String::new(),
                                feature_changes: Vec::new(),
                                storage_features: Vec::new(),
                            });
                        }
                        Err(MigrationError::StorageFeatureVersionBarrier {
                            required_min_version,
                            storage_features,
                        }) => {
                            return Err(ProcessorError::VersionBarrier {
                                required_min_version,
                                barrier_reason: "enabled storage features".to_owned(),
                                feature_changes: Vec::new(),
                                storage_features,
                            });
                        }
                        Err(MigrationError::StorageError(err)) => {
                            warn!(
                                "Shutting partition processor during data migration down because of error: {err}"
                            );
                            return Err(err.into());
                        }
                    }

                    start_progress.enter(StartPhase::StartingProcessor);
                    // A cluster that was restored from partition snapshots gets its schema and
                    // rule book back from the partitions.
                    if partition.restore_point().is_some() {
                        restore_cluster_metadata(
                            &mut partition_store,
                            &metadata_writer,
                            &node_ctx.rule_book_cache,
                        )
                        .await?;
                    }

                    let db = partition_store.into_inner();
                    let pp_builder = PartitionProcessorBuilder::new(
                        control_rx,
                        net_rx,
                        watch_tx,
                        commit_fence_rx,
                        node_ctx,
                        query_rx,
                        query_ready_tx,
                    );

                    let run_result = async move {
                        let pp = pp_builder
                            .build(ingestion_client, db).await?;
                        pp.run().await
                    }
                    .await;

                    info!(
                        partition_id = %partition.partition_id,
                        "Partition processor stopped"
                    );
                    run_result
                }
            },
        )?;

        let state = StartedProcessor::new(
            root_task_handle.cancellation_token().clone(),
            key_range,
            control_tx,
            net_tx,
            watch_rx,
            commit_fence_tx,
            QueryAdmission {
                requests: query_tx,
                ready: query_ready_rx,
            },
        )
        .with_start_progress(start_progress);

        Ok((state, root_task_handle))
    }
}
