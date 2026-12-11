// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tracing::{Instrument, debug, error, info, warn};

use restate_core::network::{NetworkSender, Networking, RpcError, Swimlane, TransportConnect};
use restate_core::{Metadata, ShutdownError, TaskCenterFutureExt};
use restate_types::PlainNodeId;
use restate_types::logs::{KeyFilter, LogletOffset, RecordCache, TailOffsetWatch};
use restate_types::net::log_server::{Digest, GetDigest, LogServerRequestHeader};
use restate_types::replicated_loglet::{LogNodeSetExt, ReplicatedLogletParams};

use crate::loglet::OperationError;
use crate::providers::replicated_loglet::read_path::{ReadAheadEntry, ReadStreamTask};

use super::digests::Digests;

/// # Overview
///
/// The primary reason for why we need such a procedure is because the sequencer node marks the record as
/// released _before_ it sends out a Release message to log-servers. In other words, we don't require a
/// quorum of nodes to acknowledge the `Release` message to consider a record committed. This is an important
/// design optimization to reduce latency of the write path. The sequencer needs 1-RTT (store wave) to commit
/// a record rather than 2-RTT (store+release).
///
/// The tradeoff is the speed at which we can determine the last global committed tail if the sequencer is not
/// available. There is a number of optimizations that can be added to improve the efficiency of this operation,
/// those include but are not limited to:
/// 1. Log-servers persisting the last known_global_tail periodically/async and using this value as known_global_tail on startup.
/// 2. Sequencer-driven seal. If the sequencer is alive, it can send a special value with the seal message to
///    indicate what is the ultimate known-global-tail that nodes should repair to instead of relying on the observed max-tail.
/// 3. Limit `from_offset` to repair from to max(min(local_tails), max(known_global_tails), known_archived, trim_point)
/// 4. Archiving records to the external object-store instead of re-replication, although, this
///    doesn't improve the efficiency of the repair operation itself.
///
/// The repair process must be reentrant, fault-tolerant, and yields correct immutable state of the
/// tail even with concurrent runs.
///
/// # Details
///
/// ## Digest Phase (where are my records?)
/// Given the input range [max(known_global_tails)..max-local-tail], determine the biggest offset at which we can
/// find evidence of a write-quorum of a record, including unauthoritative nodes (`StorageState::DataLoss`).
/// Let's call this `max_known_durable_offset`. We narrow down the repair range to [max_known_durable_offset+1..max-local-tail).
/// If len()=0, we have no work to do. max-local-tail is fully replicated.
///
/// Ask nodes to send a digest first before reading the records? Who has what.
/// - For a digest request [start_offset, max-tail-requested]
/// - Node sends a list that looks like this:
///   FROM           TO  -> STATUS
///   [start_offset..t1] -> A (Archived)                      Good to know. (A = Archived)
///   [t2..t10]          -> X (Exists)                        len = t10-t1 = 9 records exists on this node
///   [t11..t11]         -> X
///   this implies [t12..max-tail-requested-1) has no records.
///
/// ## Replication Phase (restore replication)
///
/// Starting from the beginning of the range, we create a special read-stream to read records up to
/// the target tail.
/// Then we send a store wave to fixup the replication of this record while ignoring the seal flag to achieve write-quorum.
/// We use knowledge obtained from digests to decide which nodes to replicate to, if insufficient nodes are writeable.
/// [Future] Batch the set of records and upload to object-store. Update the archived pointer a write-quorum of nodes after upload.
/// The write-quorum is not strictly required in the case where the object-store allows a cheap query to ask if an offset is archived or not.
///
/// Update the known_global_tail to allow nodes to move their local-tail during repair. This also allows them to persist this value.
///
/// ## todo: Completion Phase (try to avoid same-range repair in future runs)
/// Once max-tail is reached. Send a Release message with special flag (repair) to update log-servers with the newly agreed-upon
/// known_global_tail. This is a best-effort phase and it should not block the completion of the repair task.
pub struct RepairTail<T> {
    my_params: ReplicatedLogletParams,
    networking: Networking<T>,
    record_cache: RecordCache,
    known_global_tail: TailOffsetWatch,
    digests: Digests,
}

pub enum RepairTailResult {
    Completed,
    DigestFailed,
    ReplicationFailed,
    // Due to system shutdown
    Shutdown(ShutdownError),
}

impl<T: TransportConnect> RepairTail<T> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        my_params: ReplicatedLogletParams,
        networking: Networking<T>,
        record_cache: RecordCache,
        known_global_tail: TailOffsetWatch,
        start_offset: LogletOffset,
        target_tail: LogletOffset,
    ) -> Self {
        let digests = Digests::new(&my_params, start_offset, target_tail);
        RepairTail {
            my_params,
            networking,
            record_cache,
            known_global_tail,
            digests,
        }
    }

    pub async fn run(mut self) -> RepairTailResult {
        let metadata = Metadata::current();
        // The last offset to repair. The target tail never moves, so this holds for the
        // whole task.
        let Some(last_offset) = self.digests.under_repair().last() else {
            debug_assert!(self.digests.is_finished());
            debug!(
                loglet_id = %self.my_params.loglet_id,
                known_global_tail = %self.known_global_tail.latest_offset(),
                target_tail = %self.digests.target_tail(),
                "Repair task completed, no records required repairing"
            );
            return RepairTailResult::Completed;
        };
        let start = Instant::now();
        info!(
            loglet_id = %self.my_params.loglet_id,
            start_offset = %self.digests.start_offset(),
            target_tail = %self.digests.target_tail(),
            "Tail records are under-replicated, starting a repair tail task",
        );
        let mut get_digest_requests = JoinSet::new();
        let effective_nodeset = self
            .my_params
            .nodeset
            .to_effective(&metadata.nodes_config_ref());

        // Dispatch GetDigest to all readable nodes
        for node in effective_nodeset.iter() {
            let msg = GetDigest {
                header: LogServerRequestHeader::new(
                    self.my_params.loglet_id,
                    self.known_global_tail.latest_offset(),
                ),
                from_offset: self.digests.start_offset(),
                to_offset: last_offset,
            };
            get_digest_requests
                .build_task()
                .name("get-digest")
                .spawn({
                    let networking = self.networking.clone();
                    let peer = *node;
                    async move {
                        networking
                            .call_rpc(
                                peer,
                                Swimlane::default(),
                                msg.clone(),
                                Some(self.my_params.loglet_id.into()),
                                None,
                            )
                            .await
                            .map(|reply| (peer, reply))
                    }
                    .in_current_tc()
                    .in_current_span()
                })
                .expect("to spawn get digest task");
        }

        // # Digest Phase
        while let Some(Ok(response)) = get_digest_requests.join_next().await {
            let Ok((peer_node, digest_message)) = response else {
                // ignore nodes that we can't get digest from
                continue;
            };
            self.digests
                .on_digest_message(peer_node, digest_message, &self.known_global_tail);
            debug!(loglet_id = %self.my_params.loglet_id, "Received digest from {}", peer_node);
            if self.digests.advance(&metadata.nodes_config_ref()) {
                break;
                // can we start repair, but continue to accept digest responses as repair is on-going.
            }
            debug!(
                loglet_id = %self.my_params.loglet_id,
                "Still need more nodes to chime in for offsets between {} and {}. We already heard from nodes {}",
                self.digests.start_offset(),
                self.digests.target_tail(),
                self.digests.known_nodes()
            );
        }
        debug!(
            loglet_id = %self.my_params.loglet_id,
            start_offset = %self.digests.start_offset(),
            target_tail = %self.digests.target_tail(),
            elapsed = ?start.elapsed(),
            "Digest phase completed."
        );

        if self.digests.is_finished() {
            debug!(
                loglet_id = %self.my_params.loglet_id,
                known_global_tail = %self.known_global_tail.latest_offset(),
                target_tail = %self.digests.target_tail(),
                elapsed = ?start.elapsed(),
                "Repair task completed, no records required repairing"
            );
            return RepairTailResult::Completed;
        }

        // No enough nodes responded to be able to repair
        if !self.digests.can_repair(&metadata.nodes_config_ref()) {
            error!(
                loglet_id = %self.my_params.loglet_id,
                start_offset = %self.digests.start_offset(),
                target_tail = %self.digests.target_tail(),
                nodeset = %self.my_params.nodeset,
                nodes_responded = %self.digests.known_nodes(),
                replication = %self.my_params.replication,
                elapsed = ?start.elapsed(),
                "Couldn't repair the tail! We have records to repair but not enough writeable nodes \
                have responded to our digest request. We'll not be able to re-replicate the missing records until \
                they are online and responsive",
            );
            return RepairTailResult::DigestFailed;
        }

        // we have enough nodes to form write quorum, but we cannot repair because no nodes have
        // reported any copies for the oldest record within the repair range.
        // couldn't find any node with copies
        if !self.digests.advance(&metadata.nodes_config_ref()) {
            error!(
                loglet_id = %self.my_params.loglet_id,
                start_offset = %self.digests.start_offset(),
                target_tail = %self.digests.target_tail(),
                nodeset = %self.my_params.nodeset,
                nodes_responded = %self.digests.known_nodes(),
                replication = %self.my_params.replication,
                elapsed = ?start.elapsed(),
                "Couldn't repair the tail! We have records to repair **and** enough nodes to repair, but \
                 we couldn't find any node with copies for the oldest record within the repair range. \
                 We'll not be able to re-replicate the missing records until we can read back this \
                 record",
            );
            return RepairTailResult::DigestFailed;
        }

        // Keep reading responses from digest requests since it can assist moving the start_offset
        // during repair. In this case, we'll fast-forward and ignore replication for the updated
        // range, this might lead to some over-replication and that's fine.
        // For every record from start_offset to last_offset we need to replicate enough
        // copies to satisfy the write-quorum.
        //
        // Replication goes in the direction of "start_offset" towards the tail, one record at a
        // a time.
        let Ok((mut rx, read_stream_task)) = ReadStreamTask::start(
            self.my_params.clone(),
            self.networking.clone(),
            KeyFilter::Any,
            self.digests.start_offset(),
            Some(last_offset),
            self.known_global_tail.clone(),
            self.record_cache.clone(),
            /* move-beyond-global-tail = */ true,
        )
        .await
        else {
            return RepairTailResult::Shutdown(ShutdownError);
        };

        self.replicate(&mut rx, &mut get_digest_requests).await;

        read_stream_task.abort();
        get_digest_requests.abort_all();

        // Are we complete?
        if self.digests.is_finished() {
            info!(
                loglet_id = %self.my_params.loglet_id,
                known_global_tail = %self.known_global_tail.latest_offset(),
                elapsed = ?start.elapsed(),
                "Repair task completed, {} record(s) have been repaired",
                self.digests.num_fixups(),
            );
            return RepairTailResult::Completed;
        }

        warn!(
            loglet_id = %self.my_params.loglet_id,
            nodeset = %self.my_params.nodeset,
            nodes_responded = %self.digests.known_nodes(),
            replication = %self.my_params.replication,
            elapsed = ?start.elapsed(),
            "Failed to repair the tail. The under-replicated region is from {} to {} [inclusive]. \
             {} records have been repaired during the process",
            self.digests.start_offset(),
            last_offset,
            self.digests.num_fixups(),
        );
        RepairTailResult::ReplicationFailed
    }

    /// Replicates the records that the read stream delivers, while still applying digests that
    /// arrive late, until the repair finishes or can no longer make progress.
    async fn replicate(
        &mut self,
        rx: &mut mpsc::Receiver<Result<ReadAheadEntry, OperationError>>,
        get_digest_requests: &mut JoinSet<Result<(PlainNodeId, Digest), RpcError>>,
    ) {
        let metadata = Metadata::current();
        let mut read_stream_open = true;
        while !self.digests.is_finished() {
            if !read_stream_open && get_digest_requests.is_empty() {
                // Neither records nor digests can arrive anymore.
                warn!(
                    loglet_id = %self.my_params.loglet_id,
                    "Read stream ended before the tail repair finished",
                );
                return;
            }
            tokio::select! {
                entry = rx.recv(), if read_stream_open => match entry {
                    Some(Ok((entry, _memory))) => {
                        // we received a record. Should we replicate it?
                        if let Err(e) = self.digests.replicate_record_and_advance(
                            entry,
                            self.my_params.sequencer,
                            &self.networking,
                        ).await {
                            warn!(error=%e, "Failed to replicate record while repairing the tail");
                            return;
                        }
                    }
                    Some(Err(e)) => {
                        warn!(
                            loglet_id = %self.my_params.loglet_id,
                            error = %e,
                            "Read stream failed while repairing the tail",
                        );
                        return;
                    }
                    // The read stream closes after the last offset under repair, or earlier if it
                    // fails. A pending digest can still finish the repair.
                    None => read_stream_open = false,
                },
                // Disabled while no digest request is pending.
                Some(response) = get_digest_requests.join_next() => {
                    // ignore nodes that we can't get digest from
                    if let Ok(Ok((peer_node, digest_message))) = response {
                        self.digests.on_digest_message(
                            peer_node,
                            digest_message,
                            &self.known_global_tail,
                        );
                        self.digests.advance(&metadata.nodes_config_ref());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU8;
    use std::time::Duration;

    use restate_core::TestCoreEnvBuilder;
    use restate_memory::MemoryLease;
    use restate_types::GenerationalNodeId;
    use restate_types::logs::{LogletId, SequenceNumber, TailState};
    use restate_types::replication::{NodeSet, ReplicationProperty};

    use crate::LogEntry;

    use super::*;

    /// A successful digest from a node with no records, which knows the given global tail.
    fn digest(known_global_tail: LogletOffset) -> Digest {
        Digest::new(
            TailState::Open(LogletOffset::new(8)),
            LogletOffset::INVALID,
            known_global_tail,
            Vec::new(),
        )
    }

    /// A repair of `[3, 8)` on a single-node loglet.
    fn repair_3_to_8<T: TransportConnect>(
        networking: &Networking<T>,
        known_global_tail: &TailOffsetWatch,
    ) -> RepairTail<T> {
        let params = ReplicatedLogletParams {
            loglet_id: LogletId::new_unchecked(1),
            sequencer: GenerationalNodeId::new(1, 1),
            replication: ReplicationProperty::new(NonZeroU8::new(1).unwrap()),
            nodeset: NodeSet::from_single(PlainNodeId::new(1)),
        };
        RepairTail::new(
            params,
            networking.clone(),
            RecordCache::new(0),
            known_global_tail.clone(),
            LogletOffset::new(3),
            LogletOffset::new(8),
        )
    }

    #[restate_core::test(start_paused = true)]
    async fn replication_after_read_stream_ends() {
        let env = TestCoreEnvBuilder::with_incoming_only_connector()
            .add_mock_nodes_config()
            .build()
            .await;
        let known_global_tail = TailOffsetWatch::new(TailState::Open(LogletOffset::new(3)));

        // The read stream ends without delivering anything, and no digests are pending: the
        // repair stops unfinished instead of waiting forever.
        let mut repair = repair_3_to_8(&env.networking, &known_global_tail);
        let (_, mut rx) = mpsc::channel(1);
        repair.replicate(&mut rx, &mut JoinSet::new()).await;
        assert_eq!(LogletOffset::new(3), repair.digests.start_offset());
        assert!(!repair.digests.is_finished());

        // A digest that arrives after the read stream ended still counts: its known global tail
        // of 8 covers the whole range under repair.
        let mut repair = repair_3_to_8(&env.networking, &known_global_tail);
        let (_, mut rx) = mpsc::channel(1);
        let mut digests = JoinSet::new();
        digests.spawn(async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok((PlainNodeId::new(1), digest(LogletOffset::new(8))))
        });
        repair.replicate(&mut rx, &mut digests).await;
        assert!(repair.digests.is_finished());
    }

    /// The read stream starts at 3, the start of the repair. A digest then moves the repair start
    /// to 5 before the read stream delivers a trim gap `[3, 7]` and ends. The gap starts before
    /// the repair start, but still covers the rest of the range under repair, `[5, 8)`.
    #[restate_core::test(start_paused = true)]
    async fn trim_gap_that_starts_before_the_repair_start() {
        let env = TestCoreEnvBuilder::with_incoming_only_connector()
            .add_mock_nodes_config()
            .build()
            .await;
        let known_global_tail = TailOffsetWatch::new(TailState::Open(LogletOffset::new(3)));
        let mut repair = repair_3_to_8(&env.networking, &known_global_tail);

        let mut digests = JoinSet::new();
        digests.spawn(async { Ok((PlainNodeId::new(1), digest(LogletOffset::new(5)))) });
        let (tx, mut rx) = mpsc::channel(1);
        let read_stream = async move {
            // Deliver the gap only once the repair applied the digest, which moves both the
            // known global tail and the repair start to 5.
            known_global_tail
                .wait_for_offset(LogletOffset::new(5))
                .await
                .unwrap();
            let trim_gap = LogEntry::new_trim_gap(LogletOffset::new(3), LogletOffset::new(7));
            tx.send(Ok((trim_gap, MemoryLease::unlinked())))
                .await
                .unwrap();
        };
        tokio::join!(repair.replicate(&mut rx, &mut digests), read_stream);

        assert_eq!(LogletOffset::new(8), repair.digests.start_offset());
        assert!(repair.digests.is_finished());
    }
}
