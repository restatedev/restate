// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Instant;

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use serde::{Deserialize, Serialize};

use restate_core::Metadata;
use restate_types::errors::GenericError;
use restate_types::identifiers::{LeaderEpoch, PartitionId};
use restate_types::net::partition_processor::{
    MAX_PROBE_PAYLOAD_SIZE, ProbeResult, ProbeRpcResponse,
};
use restate_types::partition_processor::requests::Probe;
use restate_util_time::FriendlyDuration;

use super::{APPLICATION_JSON, Handler, HandlerError};
use crate::{ProbeOutcome, RequestDispatcher};

const DEFAULT_MAX_RETRIES: u32 = 3;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProbeRequest {
    partition: PartitionId,
    #[serde(default = "default_max_retries")]
    max_retries: u32,
    /// The deadline for all attempts together.
    timeout: Option<FriendlyDuration>,
    #[serde(default)]
    payload_size: u32,
}

fn default_max_retries() -> u32 {
    DEFAULT_MAX_RETRIES
}

#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(Deserialize))]
#[serde(rename_all = "camelCase")]
pub(super) struct ProbeResponse {
    pub(super) partition: PartitionId,
    pub(super) leader: Option<String>,
    pub(super) leader_epoch: LeaderEpoch,
    pub(super) lsn: u64,
    pub(super) attempts: u32,
    pub(super) ingress: IngressLatencies,
    pub(super) processor: ProcessorLatencies,
}

/// Latencies measured by the ingress, in microseconds.
#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(Deserialize))]
#[serde(rename_all = "camelCase")]
pub(super) struct IngressLatencies {
    pub(super) total_us: u64,
}

/// Latencies measured by the partition processor leader, in microseconds.
#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(Deserialize))]
#[serde(rename_all = "camelCase")]
pub(super) struct ProcessorLatencies {
    pub(super) rpc_transit_us: Option<u64>,
    pub(super) rpc_dequeue_us: u64,
    pub(super) propose_us: u64,
    pub(super) write_to_read_us: u64,
    pub(super) commit_us: u64,
    pub(super) total_us: u64,
}

impl<Schemas, Dispatcher> Handler<Schemas, Dispatcher>
where
    Dispatcher: RequestDispatcher,
{
    pub(crate) async fn handle_probe<B: http_body::Body>(
        self,
        req: Request<B>,
    ) -> Result<Response<Full<Bytes>>, HandlerError>
    where
        <B as http_body::Body>::Error: Into<GenericError>,
    {
        if req.method() != Method::POST {
            return Err(HandlerError::MethodNotAllowed);
        }
        let started_at = Instant::now();

        let body_bytes = req
            .into_body()
            .collect()
            .await
            .map_err(|e| HandlerError::Body(e.into()))?
            .to_bytes();
        let request: ProbeRequest =
            serde_json::from_slice(&body_bytes).map_err(HandlerError::BadRequestBody)?;
        if request.payload_size > MAX_PROBE_PAYLOAD_SIZE {
            return Err(HandlerError::ProbePayloadTooLarge(request.payload_size));
        }
        let partition_key = Metadata::with_current(|m| {
            m.partition_table_ref()
                .get(&request.partition)
                .map(|partition| partition.key_range.start())
        })
        .ok_or(HandlerError::PartitionNotFound(request.partition))?;

        let probe = self.dispatcher.probe(
            Probe {
                partition_id: request.partition,
                partition_key,
                payload_size: request.payload_size,
            },
            request.max_retries,
        );
        let ProbeOutcome { attempts, result } = match request.timeout {
            Some(timeout) => tokio::time::timeout(timeout.to_std(), probe)
                .await
                .map_err(|_| HandlerError::ProbeTimeout(timeout))?,
            None => probe.await,
        };
        let result = match result.map_err(|e| HandlerError::ProbeFailed(attempts, e))? {
            ProbeRpcResponse::Applied(result) => result,
            ProbeRpcResponse::Disabled => {
                return Err(HandlerError::ProbeDisabled(request.partition));
            }
            ProbeRpcResponse::Unknown => {
                return Err(HandlerError::ProbeFailed(
                    attempts,
                    anyhow::anyhow!("unexpected response from partition processor").into(),
                ));
            }
        };
        let ProbeResult {
            leader,
            leader_epoch,
            lsn,
            rpc_transit_us,
            rpc_dequeue_us,
            propose_us,
            write_to_read_us,
            commit_us,
            total_us,
        } = result;

        let body = serde_json::to_vec(&ProbeResponse {
            partition: request.partition,
            leader: leader.map(|leader| leader.to_string()),
            leader_epoch,
            lsn: lsn.into(),
            attempts,
            ingress: IngressLatencies {
                total_us: u64::try_from(started_at.elapsed().as_micros()).unwrap_or(u64::MAX),
            },
            processor: ProcessorLatencies {
                rpc_transit_us,
                rpc_dequeue_us,
                propose_us,
                write_to_read_us,
                commit_us,
                total_us,
            },
        })
        .expect("ProbeResponse serialization cannot fail");

        Ok(Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, APPLICATION_JSON)
            .body(Full::new(body.into()))
            .unwrap())
    }
}
