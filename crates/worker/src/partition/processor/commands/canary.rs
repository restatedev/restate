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
use restate_types::GenerationalNodeId;
use restate_types::identifiers::LeaderEpoch;
use restate_types::net::partition_processor::CanaryResult;
use restate_types::time::NanosSinceEpoch;
use restate_wal_protocol::v2::commands::CanaryCommand;
use restate_wal_protocol::v2::{CommandScope, Dedup, Envelope};

use super::{ApplyPartitionCommand, NextStep};
use crate::partition::ProcessorError;
use crate::partition::state_machine::{Action, ActionCollector, CanaryReply, RpcReply};

pub struct CanaryContext<'a> {
    pub my_node_id: GenerationalNodeId,
    pub action_collector: &'a mut ActionCollector,
}

impl ApplyPartitionCommand<CanaryCommand> for CanaryContext<'_> {
    async fn apply(
        &mut self,
        record: DataRecord<Envelope<CanaryCommand>>,
    ) -> Result<NextStep, ProcessorError> {
        let applied_at = canary_now();
        let lsn = record.seq();
        let (header, canary) = record.into_inner().split()?;

        let leader_epoch = match header.dedup() {
            Dedup::SelfProposal { leader_epoch, .. } => *leader_epoch,
            _ => LeaderEpoch::INVALID,
        };
        // Only the leader replies; the timestamps never reach the partition store.
        self.action_collector.push(Action::ReplyRpc {
            request_id: canary.request_id,
            reply: RpcReply::Canary(CanaryReply {
                result: CanaryResult {
                    leader: Some(self.my_node_id),
                    leader_epoch,
                    lsn,
                    rpc_dequeue_us: micros(
                        canary.proposed_at.duration_since(canary.rpc_received_at),
                    ),
                    write_to_read_us: micros(applied_at.duration_since(canary.proposed_at)),
                    commit_us: 0,
                    total_us: 0,
                },
                rpc_received_at: canary.rpc_received_at,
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

/// The current time for canary timestamps: the one place canaries read the clock.
///
/// It reads the cached wall clock, which is refreshed every 1ms, so each reading can be up to
/// ~1ms stale. Canary latencies are reported in microseconds, but they are only accurate to about
/// ±1ms: enough to spot slow partitions, not to time fast ones. To time sub-millisecond
/// latencies, read the system clock here instead (`WallClock::now_us()`); nothing else needs to
/// change.
pub(crate) fn canary_now() -> NanosSinceEpoch {
    NanosSinceEpoch::now()
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use restate_types::identifiers::PartitionProcessorRpcRequestId;
    use restate_types::logs::{Keys, Lsn};
    use restate_wal_protocol::v2::{self, Command};

    use super::*;

    /// Applying a canary replies with the latencies measured up to the apply.
    #[restate_core::test]
    async fn apply_replies() {
        let request_id = PartitionProcessorRpcRequestId::new();
        // Fixed timestamps in the past, so the latencies between them are known exactly.
        let rpc_received_at =
            NanosSinceEpoch::new(canary_now().as_u64().saturating_sub(10_000_000));
        let proposed_at = NanosSinceEpoch::new(rpc_received_at.as_u64() + 200_000);
        let canary = CanaryCommand {
            request_id,
            rpc_received_at,
            proposed_at,
        };
        let lsn = Lsn::from(7);
        let record = DataRecord::new(
            NanosSinceEpoch::now(),
            Keys::None,
            lsn,
            CanaryCommand::test_envelope(canary),
        );

        let mut action_collector = ActionCollector::default();
        let next_step = CanaryContext {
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
                reply: RpcReply::Canary(reply),
            },
        ] = action_collector.as_slice()
        else {
            panic!("expected a single canary reply, got {action_collector:?}");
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
