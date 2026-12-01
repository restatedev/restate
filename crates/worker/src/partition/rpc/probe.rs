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

use restate_types::net::partition_processor::{
    MAX_PROBE_PAYLOAD_SIZE, ProbeRpcRequest, ProbeRpcResponse,
};
use restate_types::time::NanosSinceEpoch;
use restate_wal_protocol::v2::commands::ProbeCommand;

use super::*;

/// Decides how the processor of `partition_id` answers a probe that its node received at
/// `received_at`. Only the leader of the probed partition accepts it, once the partition has
/// enabled probes.
pub(crate) fn decide(
    ProbeRpcRequest {
        header,
        partition_id: probed_partition,
        payload_size,
        sent_at,
    }: ProbeRpcRequest,
    is_leader: bool,
    partition_id: PartitionId,
    probe_enabled: bool,
    received_at: Instant,
) -> Decision<ProbeRpcResponse> {
    if !is_leader {
        return Decision::Reply(Err(PartitionProcessorRpcError::NotLeader(partition_id)));
    }
    if probed_partition != partition_id {
        return Decision::Reply(Err(PartitionProcessorRpcError::Internal(format!(
            "probe for partition {probed_partition} reached partition {partition_id}"
        ))));
    }
    if payload_size > MAX_PROBE_PAYLOAD_SIZE {
        return Decision::Reply(Err(PartitionProcessorRpcError::Internal(format!(
            "probe payload size {payload_size} exceeds the maximum of {MAX_PROBE_PAYLOAD_SIZE}"
        ))));
    }
    if !probe_enabled {
        return Decision::Reply(Ok(ProbeRpcResponse::Disabled));
    }

    let proposed_at = NanosSinceEpoch::from_system_now();
    let request_id = header.request_id;
    Decision::Propose(RpcProposal::new(
        ProbeCommand {
            request_id,
            rpc_sent_at: sent_at,
            rpc_received_at: NanosSinceEpoch::new(
                proposed_at
                    .as_u64()
                    .saturating_sub(received_at.elapsed().as_nanos() as u64),
            ),
            proposed_at,
            payload_size,
        },
        ReplyOn::Apply { request_id },
    ))
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    /// Only the leader of the probed partition proposes a probe, and only once probes are
    /// enabled; the command carries the request and the leader's timestamps.
    #[test]
    fn proposes_probe_only_on_enabled_leader_of_probed_partition() {
        let partition_id = PartitionId::from(3);
        let request_id = PartitionProcessorRpcRequestId::new();
        let sent_at = NanosSinceEpoch::from_system_now();
        let request = |partition_id, payload_size| ProbeRpcRequest {
            header: PartitionProcessorRpcRequestHeader::new(request_id),
            partition_id,
            payload_size,
            sent_at,
        };
        let received_at = Instant::now();

        assert_matches!(
            decide(
                request(partition_id, 10),
                false,
                partition_id,
                true,
                received_at
            ),
            Decision::Reply(Err(PartitionProcessorRpcError::NotLeader(_)))
        );
        assert_matches!(
            decide(
                request(PartitionId::from(4), 10),
                true,
                partition_id,
                true,
                received_at
            ),
            Decision::Reply(Err(PartitionProcessorRpcError::Internal(_)))
        );
        assert_matches!(
            decide(
                request(partition_id, MAX_PROBE_PAYLOAD_SIZE + 1),
                true,
                partition_id,
                true,
                received_at
            ),
            Decision::Reply(Err(PartitionProcessorRpcError::Internal(_)))
        );
        assert_matches!(
            decide(
                request(partition_id, 10),
                true,
                partition_id,
                false,
                received_at
            ),
            Decision::Reply(Ok(ProbeRpcResponse::Disabled))
        );

        let (keys, probe, reply_on) = decide(
            request(partition_id, 10),
            true,
            partition_id,
            true,
            received_at,
        )
        .extract_as_rpc_proposal::<ProbeCommand>();
        assert_matches!(keys, Keys::None);
        assert_matches!(reply_on, ReplyOn::Apply { request_id: id } if id == request_id);
        assert_eq!(probe.request_id, request_id);
        assert_eq!(probe.payload_size, 10);
        assert!(probe.rpc_sent_at <= probe.rpc_received_at);
        assert!(probe.rpc_received_at <= probe.proposed_at);
    }
}
