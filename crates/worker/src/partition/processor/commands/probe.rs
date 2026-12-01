// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_bifrost::DataRecord;
use restate_partition_store::PartitionStoreTransaction;
use restate_storage_api::fsm_table::WriteFsmTable;
use restate_types::GenerationalNodeId;
use restate_types::identifiers::LeaderEpoch;
use restate_types::net::partition_processor::{MAX_PROBE_PAYLOAD_SIZE, ProbeResult};
use restate_types::time::NanosSinceEpoch;
use restate_wal_protocol::v2::commands::ProbeCommand;
use restate_wal_protocol::v2::{CommandScope, Dedup, Envelope};

use super::{ApplyPartitionCommand, NextStep};
use crate::partition::ProcessorError;
use crate::partition::state_machine::{Action, ActionCollector, ProbeReply, RpcReply};

pub struct ProbeContext<'a, 'b> {
    pub txn: &'a mut PartitionStoreTransaction<'b>,
    pub my_node_id: GenerationalNodeId,
    pub action_collector: &'a mut ActionCollector,
}

impl ApplyPartitionCommand<ProbeCommand> for ProbeContext<'_, '_> {
    async fn apply(
        &mut self,
        record: DataRecord<Envelope<ProbeCommand>>,
    ) -> Result<NextStep, ProcessorError> {
        let applied_at = NanosSinceEpoch::from_system_now();
        let lsn = record.seq();
        let (header, probe) = record.into_inner().split()?;

        // Every replica writes the same payload, derived from the record's LSN.
        let payload_size = probe.payload_size.min(MAX_PROBE_PAYLOAD_SIZE) as usize;
        self.txn
            .put_probe_payload(&probe_payload(u64::from(lsn), payload_size))?;

        let leader_epoch = match header.dedup() {
            Dedup::SelfProposal { leader_epoch, .. } => *leader_epoch,
            _ => LeaderEpoch::INVALID,
        };
        // Only the leader replies; the timestamps never reach the partition store.
        self.action_collector.push(Action::ReplyRpc {
            request_id: probe.request_id,
            reply: RpcReply::Probe(ProbeReply {
                result: ProbeResult {
                    leader: Some(self.my_node_id),
                    leader_epoch,
                    lsn,
                    rpc_transit_us: micros(probe.rpc_received_at.duration_since(probe.rpc_sent_at)),
                    rpc_dequeue_us: micros(probe.proposed_at.duration_since(probe.rpc_received_at)),
                    write_to_read_us: micros(applied_at.duration_since(probe.proposed_at)),
                    commit_us: 0,
                    total_us: 0,
                },
                rpc_received_at: probe.rpc_received_at,
                applied_at,
            }),
        });

        Ok(NextStep::AdvanceLastAppliedLsn {
            lsn,
            dedup: header.into_dedup(),
            scope: CommandScope::PartitionScoped,
        })
    }
}

pub(crate) fn micros(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// `len` pseudo-random bytes derived from `seed` with splitmix64, the same on every platform.
fn probe_payload(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed;
    let mut payload = Vec::with_capacity(len.next_multiple_of(8));
    while payload.len() < len {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        payload.extend_from_slice(&(z ^ (z >> 31)).to_le_bytes());
    }
    payload.truncate(len);
    payload
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use restate_partition_store::PartitionStoreManager;
    use restate_rocksdb::RocksDbManager;
    use restate_storage_api::Transaction;
    use restate_types::identifiers::PartitionProcessorRpcRequestId;
    use restate_types::logs::{Keys, Lsn};
    use restate_types::partitions::Partition;
    use restate_types::sharding::{KeyRange, PartitionId};
    use restate_wal_protocol::v2::{self, Command};

    use super::*;

    /// Applying a probe writes its payload, the same on every replica, and replies with the
    /// latencies measured up to the apply.
    #[restate_core::test]
    async fn apply_writes_payload_and_replies() {
        RocksDbManager::init();
        let mut storage = PartitionStoreManager::create(true)
            .await
            .unwrap()
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap();

        let request_id = PartitionProcessorRpcRequestId::new();
        // Fixed timestamps in the past, so the latencies they span are exact.
        let rpc_sent_at = NanosSinceEpoch::new(
            NanosSinceEpoch::from_system_now()
                .as_u64()
                .saturating_sub(10_000_000),
        );
        let rpc_received_at = NanosSinceEpoch::new(rpc_sent_at.as_u64() + 300_000);
        let proposed_at = NanosSinceEpoch::new(rpc_received_at.as_u64() + 200_000);
        let probe = ProbeCommand {
            request_id,
            rpc_sent_at,
            rpc_received_at,
            proposed_at,
            payload_size: 100,
        };
        let lsn = Lsn::from(7);
        let record = DataRecord::new(
            NanosSinceEpoch::now(),
            Keys::None,
            lsn,
            ProbeCommand::test_envelope(probe),
        );

        let mut action_collector = ActionCollector::default();
        let mut txn = storage.transaction();
        let next_step = ProbeContext {
            txn: &mut txn,
            my_node_id: GenerationalNodeId::new(1, 2),
            action_collector: &mut action_collector,
        }
        .apply(record.map(v2::Envelope::into_typed))
        .await
        .unwrap();
        txn.commit().await.unwrap();

        assert_matches!(next_step, NextStep::AdvanceLastAppliedLsn { lsn: l, .. } if l == lsn);
        let [
            Action::ReplyRpc {
                request_id: replied_to,
                reply: RpcReply::Probe(reply),
            },
        ] = action_collector.as_slice()
        else {
            panic!("expected a single probe reply, got {action_collector:?}");
        };
        assert_eq!(*replied_to, request_id);
        assert_eq!(reply.result.leader, Some(GenerationalNodeId::new(1, 2)));
        assert_eq!(reply.result.lsn, lsn);
        assert_eq!(reply.result.rpc_transit_us, 300);
        assert_eq!(reply.result.rpc_dequeue_us, 200);
        assert_eq!(
            reply.result.write_to_read_us,
            micros(reply.applied_at.duration_since(proposed_at))
        );
        assert!(reply.result.write_to_read_us >= 10_000 - 500);
        assert_eq!(reply.rpc_received_at, rpc_received_at);

        let payload = probe_payload(u64::from(lsn), 100);
        assert_eq!(payload.len(), 100);
        assert_eq!(payload, probe_payload(u64::from(lsn), 100));
        assert_ne!(payload, probe_payload(u64::from(lsn) + 1, 100));
    }
}
