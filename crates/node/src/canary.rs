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
use std::time::Duration;

use metrics::{SharedString, counter, gauge};
use restate_util_time::DurationExt;
use tokio::time::{Instant, MissedTickBehavior};
use tracing::{debug, trace};

use restate_core::network::TransportConnect;
use restate_core::task_center::TaskGuard;
use restate_core::{Metadata, MetadataKind, TaskCenter, TaskKind, cancellation_watcher};
use restate_types::identifiers::{PartitionId, PartitionKey, PartitionProcessorRpcRequestId};
use restate_types::net::partition_processor::CanaryRpcResponse;
use restate_types::partition_processor::requests::Canary;
use restate_worker_api::PartitionProcessorRpcClient;

use crate::metric_definitions::{
    CANARY_COMMIT, CANARY_ERRORS, CANARY_ROUND_TRIP, CANARY_RPC_DEQUEUE, CANARY_TOTAL,
    CANARY_WRITE_TO_READ, ERROR_KIND_DISABLED, ERROR_KIND_INTERNAL, ERROR_KIND_NOT_LEADER,
    ERROR_KIND_TIMEOUT,
};

/// Sends a canary to the leader of every partition each `interval`, and exports what it measures
/// as metrics labeled by partition.
pub struct CanaryTask<T> {
    client: PartitionProcessorRpcClient<T>,
    interval: Duration,
}

impl<T: TransportConnect> CanaryTask<T> {
    pub fn new(client: PartitionProcessorRpcClient<T>, interval: Duration) -> Self {
        Self { client, interval }
    }

    pub async fn run(self) -> anyhow::Result<()> {
        let mut cancellation = std::pin::pin!(cancellation_watcher());
        let mut partition_table_watcher =
            Metadata::with_current(|m| m.watch(MetadataKind::PartitionTable));
        // Dropping a guard cancels the canaries of its partition.
        let mut canaries: HashMap<PartitionId, TaskGuard<()>> = HashMap::new();

        loop {
            let partitions: HashMap<PartitionId, PartitionKey> = Metadata::with_current(|m| {
                m.partition_table_ref()
                    .iter()
                    .map(|(id, partition)| (*id, partition.key_range.start()))
                    .collect()
            });
            canaries.retain(|id, _| partitions.contains_key(id));
            for (partition_id, partition_key) in partitions {
                if canaries.contains_key(&partition_id) {
                    continue;
                }
                let canary = self.canary_partition(partition_id, partition_key);
                let handle = TaskCenter::spawn_unmanaged_child(
                    TaskKind::Disposable,
                    "canary-partition",
                    async move {
                        tokio::select! {
                            _ = cancellation_watcher() => {}
                            _ = canary => {}
                        }
                    },
                )?;
                canaries.insert(partition_id, handle.into_guard());
            }

            tokio::select! {
                _ = &mut cancellation => {
                    debug!("Stopping canaries");
                    return Ok(());
                }
                Ok(_) = partition_table_watcher.changed() => {}
            }
        }
    }

    fn canary_partition(
        &self,
        partition_id: PartitionId,
        partition_key: PartitionKey,
    ) -> impl Future<Output = ()> + Send + 'static {
        let client = self.client.clone();
        let interval = self.interval;
        let partition_label = SharedString::from(partition_id.to_string());
        let rpc_dequeue = gauge!(CANARY_RPC_DEQUEUE, "partition_id" => partition_label.clone());
        let write_to_read = gauge!(CANARY_WRITE_TO_READ, "partition_id" => partition_label.clone());
        let commit = gauge!(CANARY_COMMIT, "partition_id" => partition_label.clone());
        let total = gauge!(CANARY_TOTAL, "partition_id" => partition_label.clone());
        let round_trip = gauge!(CANARY_ROUND_TRIP, "partition_id" => partition_label.clone());

        async move {
            let mut ticker = tokio::time::interval(interval.add_jitter(0.2));
            ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let canary = Canary {
                    partition_id,
                    partition_key,
                };
                // No retries: the next tick is the retry. A fresh request id per canary keeps the
                // leader from answering it with the reply of an earlier one.
                let sent_at = Instant::now();
                let result = tokio::time::timeout(
                    interval,
                    client.send_to_partition(
                        PartitionProcessorRpcRequestId::new(),
                        partition_id,
                        canary,
                    ),
                )
                .await;
                let elapsed_us = micros(sent_at.elapsed());

                let error_kind = match result {
                    Ok(Ok(CanaryRpcResponse::Applied(result))) => {
                        rpc_dequeue.set(result.rpc_dequeue_us as f64);
                        write_to_read.set(result.write_to_read_us as f64);
                        commit.set(result.commit_us as f64);
                        total.set(result.total_us as f64);
                        round_trip.set(elapsed_us as f64);
                        continue;
                    }
                    Ok(Ok(CanaryRpcResponse::Disabled)) => ERROR_KIND_DISABLED,
                    Ok(Ok(CanaryRpcResponse::Unknown)) => ERROR_KIND_INTERNAL,
                    Ok(Err(err)) if err.is_not_leader() => ERROR_KIND_NOT_LEADER,
                    Ok(Err(err)) => {
                        trace!(%partition_id, "Canary failed: {err}");
                        ERROR_KIND_INTERNAL
                    }
                    Err(_) => ERROR_KIND_TIMEOUT,
                };
                counter!(
                    CANARY_ERRORS,
                    "partition_id" => partition_label.clone(),
                    "error_kind" => error_kind,
                )
                .increment(1);
            }
        }
    }
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}
