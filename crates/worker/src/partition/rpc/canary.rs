// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use tokio::time::Instant;

use restate_types::net::partition_processor::{CanaryRpcRequest, CanaryRpcResponse};
use restate_types::time::NanosSinceEpoch;
use restate_wal_protocol::v2::commands::CanaryCommand;

use super::*;
use crate::partition::processor::commands::canary_now;

/// Decides how the processor of `partition_id` answers a canary that its node received at
/// `received_at`. Only the leader of the targeted partition accepts it, once the partition has
/// enabled canaries.
pub(crate) fn decide(
    CanaryRpcRequest {
        header,
        partition_id: canary_partition,
    }: CanaryRpcRequest,
    is_leader: bool,
    partition_id: PartitionId,
    canary_enabled: bool,
    received_at: Instant,
) -> Decision<CanaryRpcResponse> {
    if !is_leader {
        return Decision::Reply(Err(PartitionProcessorRpcError::NotLeader(partition_id)));
    }
    if canary_partition != partition_id {
        return Decision::Reply(Err(PartitionProcessorRpcError::Internal(format!(
            "canary for partition {canary_partition} reached partition {partition_id}"
        ))));
    }
    if !canary_enabled {
        return Decision::Reply(Ok(CanaryRpcResponse::Disabled));
    }

    let proposed_at = canary_now();
    let request_id = header.request_id;
    Decision::Propose(RpcProposal::new(
        CanaryCommand {
            request_id,
            // `received_at` is a monotonic `Instant`, taken by the message router as the RPC
            // arrived, and has no wall-clock value to carry in the command. So we step back from
            // `proposed_at` by the time elapsed since then.
            rpc_received_at: NanosSinceEpoch::new(
                proposed_at
                    .as_u64()
                    .saturating_sub(received_at.elapsed().as_nanos() as u64),
            ),
            proposed_at,
        },
        ReplyOn::Apply { request_id },
    ))
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    /// Only the leader of the targeted partition proposes a canary, and only once canaries are
    /// enabled; the command carries the request and the leader's timestamps.
    #[test]
    fn proposes_canary_only_on_enabled_leader_of_canary_partition() {
        let partition_id = PartitionId::from(3);
        let request_id = PartitionProcessorRpcRequestId::new();
        let request = |partition_id| CanaryRpcRequest {
            header: PartitionProcessorRpcRequestHeader::new(request_id),
            partition_id,
        };
        let received_at = Instant::now();

        assert_matches!(
            decide(
                request(partition_id),
                false,
                partition_id,
                true,
                received_at
            ),
            Decision::Reply(Err(PartitionProcessorRpcError::NotLeader(_)))
        );
        assert_matches!(
            decide(
                request(PartitionId::from(4)),
                true,
                partition_id,
                true,
                received_at
            ),
            Decision::Reply(Err(PartitionProcessorRpcError::Internal(_)))
        );
        assert_matches!(
            decide(
                request(partition_id),
                true,
                partition_id,
                false,
                received_at
            ),
            Decision::Reply(Ok(CanaryRpcResponse::Disabled))
        );

        let (keys, canary, reply_on) =
            decide(request(partition_id), true, partition_id, true, received_at)
                .extract_as_rpc_proposal::<CanaryCommand>();
        assert_matches!(keys, Keys::None);
        assert_matches!(reply_on, ReplyOn::Apply { request_id: id } if id == request_id);
        assert_eq!(canary.request_id, request_id);
        assert!(canary.rpc_received_at <= canary.proposed_at);
    }
}
