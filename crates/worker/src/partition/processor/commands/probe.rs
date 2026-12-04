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
use restate_clock::WallClock;
use restate_types::GenerationalNodeId;
use restate_types::identifiers::LeaderEpoch;
use restate_types::net::partition_processor::ProbeResult;
use restate_types::time::NanosSinceEpoch;
use restate_wal_protocol::v2::commands::ProbeCommand;
use restate_wal_protocol::v2::{CommandScope, Dedup, Envelope};

use super::{ApplyPartitionCommand, NextStep};
use crate::partition::ProcessorError;
use crate::partition::state_machine::{Action, ActionCollector, ProbeReply, RpcReply};

pub struct ProbeContext<'a> {
    pub my_node_id: GenerationalNodeId,
    pub action_collector: &'a mut ActionCollector,
}

impl ApplyPartitionCommand<ProbeCommand> for ProbeContext<'_> {
    async fn apply(
        &mut self,
        record: DataRecord<Envelope<ProbeCommand>>,
    ) -> Result<NextStep, ProcessorError> {
        let applied_at = probe_now();
        let lsn = record.seq();
        let (header, probe) = record.into_inner().split()?;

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

/// The current time to the microsecond, read from the system clock on every call. Only for
/// probe timestamps: they measure sub-millisecond latencies, which `NanosSinceEpoch::now()`,
/// up to ~1ms stale, would skew. Everything else uses `NanosSinceEpoch::now()`, which avoids
/// reading the system clock on every call.
pub(crate) fn probe_now() -> NanosSinceEpoch {
    NanosSinceEpoch::new(WallClock::now_us() * 1_000)
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use restate_types::identifiers::PartitionProcessorRpcRequestId;
    use restate_types::logs::{Keys, Lsn};
    use restate_wal_protocol::v2::{self, Command};

    use super::*;

    /// Applying a probe replies with the latencies measured up to the apply.
    #[restate_core::test]
    async fn apply_replies() {
        let request_id = PartitionProcessorRpcRequestId::new();
        // Fixed timestamps in the past, so the latencies they span are exact.
        let rpc_received_at = NanosSinceEpoch::new(probe_now().as_u64().saturating_sub(10_000_000));
        let proposed_at = NanosSinceEpoch::new(rpc_received_at.as_u64() + 200_000);
        let probe = ProbeCommand {
            request_id,
            rpc_received_at,
            proposed_at,
        };
        let lsn = Lsn::from(7);
        let record = DataRecord::new(
            NanosSinceEpoch::now(),
            Keys::None,
            lsn,
            ProbeCommand::test_envelope(probe),
        );

        let mut action_collector = ActionCollector::default();
        let next_step = ProbeContext {
            my_node_id: GenerationalNodeId::new(1, 2),
            action_collector: &mut action_collector,
        }
        .apply(record.map(v2::Envelope::into_typed))
        .await
        .unwrap();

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
        assert_eq!(reply.result.rpc_dequeue_us, 200);
        assert_eq!(
            reply.result.write_to_read_us,
            micros(reply.applied_at.duration_since(proposed_at))
        );
        assert!(reply.result.write_to_read_us >= 10_000 - 500);
        assert_eq!(reply.rpc_received_at, rpc_received_at);
    }
}
