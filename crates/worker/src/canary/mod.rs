// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod client;

use std::collections::{HashMap, HashSet};
use std::pin::pin;
use std::time::Duration;

use metrics::{SharedString, counter, histogram};
use tokio::time::MissedTickBehavior;
use tracing::{debug, trace};

use restate_core::network::{Networking, TransportConnect};
use restate_core::task_center::TaskGuard;
use restate_core::{TaskCenter, TaskKind, cancellation_watcher, my_node_id};
use restate_types::identifiers::PartitionId;
use restate_types::partitions::state::PartitionReplicaSetStates;
use restate_util_time::DurationExt;

use self::client::{CanaryError, LocalCanaryClient};
use crate::metric_definitions::{
    CANARY_COMMIT, CANARY_ERRORS, CANARY_RPC_DEQUEUE, CANARY_TOTAL, CANARY_WRITE_TO_READ,
    ERROR_KIND_DISABLED, ERROR_KIND_INTERNAL, ERROR_KIND_NOT_LEADER, ERROR_KIND_TIMEOUT,
};

/// Sends a canary to every partition this node leads each `interval`, and records what it
/// measures as metrics labeled by partition.
pub struct CanaryTask<T> {
    client: LocalCanaryClient<T>,
    replica_set_states: PartitionReplicaSetStates,
    interval: Duration,
}

impl<T: TransportConnect> CanaryTask<T> {
    pub fn new(
        networking: Networking<T>,
        replica_set_states: PartitionReplicaSetStates,
        interval: Duration,
    ) -> Self {
        Self {
            client: LocalCanaryClient::new(networking),
            replica_set_states,
            interval,
        }
    }

    pub async fn run(self) -> anyhow::Result<()> {
        let mut cancellation = pin!(cancellation_watcher());
        // Dropping a guard cancels the canaries of its partition.
        let mut canaries: HashMap<PartitionId, TaskGuard<()>> = HashMap::new();

        loop {
            // Enabled before reading the states so that no change is missed.
            let mut changed = pin!(self.replica_set_states.changed());
            changed.as_mut().enable();

            let me = my_node_id();
            let led: HashSet<PartitionId> = self
                .replica_set_states
                .iter()
                .filter(|(_, state)| state.current_leader().current_leader == me)
                .map(|(partition_id, _)| partition_id)
                .collect();
            canaries.retain(|partition_id, _| led.contains(partition_id));
            for partition_id in led {
                if canaries.contains_key(&partition_id) {
                    continue;
                }
                let canary = self.canary_partition(partition_id);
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
                _ = changed => {}
            }
        }
    }

    fn canary_partition(
        &self,
        partition_id: PartitionId,
    ) -> impl Future<Output = ()> + Send + 'static {
        let client = self.client.clone();
        let interval = self.interval;
        let partition_label = SharedString::from(partition_id.to_string());
        let rpc_dequeue = histogram!(CANARY_RPC_DEQUEUE, "partition_id" => partition_label.clone());
        let write_to_read =
            histogram!(CANARY_WRITE_TO_READ, "partition_id" => partition_label.clone());
        let commit = histogram!(CANARY_COMMIT, "partition_id" => partition_label.clone());
        let total = histogram!(CANARY_TOTAL, "partition_id" => partition_label.clone());

        async move {
            let mut ticker = tokio::time::interval(interval.add_jitter(0.2));
            ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                // No retries: the next tick is the retry.
                let result = tokio::time::timeout(interval, client.send(partition_id)).await;

                let error_kind = match result {
                    Ok(Ok(result)) => {
                        rpc_dequeue.record(result.rpc_dequeue_us as f64);
                        write_to_read.record(result.write_to_read_us as f64);
                        commit.record(result.commit_us as f64);
                        total.record(result.total_us as f64);
                        continue;
                    }
                    Ok(Err(CanaryError::NotLeader)) => ERROR_KIND_NOT_LEADER,
                    Ok(Err(CanaryError::Disabled)) => ERROR_KIND_DISABLED,
                    Ok(Err(CanaryError::Internal(err))) => {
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
