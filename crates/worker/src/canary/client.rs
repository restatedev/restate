// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use anyhow::anyhow;

use restate_core::my_node_id;
use restate_core::network::{NetworkSender, Networking, RpcReplyError, Swimlane, TransportConnect};
use restate_types::identifiers::{PartitionId, PartitionProcessorRpcRequestId};
use restate_types::net::partition_processor::{
    CanaryResult, CanaryRpcRequest, CanaryRpcResponse, PartitionProcessorRpcError,
    PartitionProcessorRpcRequestHeader, PartitionProcessorWireRpc,
};
use restate_types::partition_processor::client::WireResponseError;

#[derive(Debug, thiserror::Error)]
pub enum CanaryError {
    #[error("this node doesn't lead the partition")]
    NotLeader,
    #[error("the partition doesn't accept canaries")]
    Disabled,
    #[error(transparent)]
    Internal(anyhow::Error),
}

/// Sends canaries to the partition processors of this node.
#[derive(Clone)]
pub struct LocalCanaryClient<T> {
    networking: Networking<T>,
}

impl<T: TransportConnect> LocalCanaryClient<T> {
    pub fn new(networking: Networking<T>) -> Self {
        Self { networking }
    }

    pub async fn send(&self, partition_id: PartitionId) -> Result<CanaryResult, CanaryError> {
        let connection = self
            .networking
            .get_connection(my_node_id(), Swimlane::IngressData)
            .await
            .map_err(|err| CanaryError::Internal(err.into()))?;
        let permit = connection
            .reserve()
            .await
            .ok_or_else(|| CanaryError::Internal(anyhow!("connection closed before sending")))?;

        // A fresh request id per canary keeps the leader from answering it with the reply of an
        // earlier one.
        let request = CanaryRpcRequest {
            header: PartitionProcessorRpcRequestHeader::new(PartitionProcessorRpcRequestId::new()),
            partition_id,
        };
        let response = permit
            .send_rpc(request, Some(*partition_id as u64))
            .map_err(|err| CanaryError::Internal(err.into()))?
            .await
            .map_err(|err| match err {
                RpcReplyError::ServiceNotFound
                | RpcReplyError::SortCodeNotFound
                | RpcReplyError::ServiceStopped => CanaryError::NotLeader,
                err => CanaryError::Internal(err.into()),
            })?;

        match CanaryRpcRequest::unwrap_response(response) {
            Ok(CanaryRpcResponse::Applied(result)) => Ok(result),
            Ok(CanaryRpcResponse::Disabled) => Err(CanaryError::Disabled),
            Ok(CanaryRpcResponse::Unknown) => {
                Err(CanaryError::Internal(anyhow!("unknown canary response")))
            }
            Err(WireResponseError::Processor(
                PartitionProcessorRpcError::NotLeader(_)
                | PartitionProcessorRpcError::LostLeadership(_),
            )) => Err(CanaryError::NotLeader),
            Err(err) => Err(CanaryError::Internal(err.into())),
        }
    }
}
