// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use serde::{Deserialize, Serialize};

use restate_core::Metadata;
use restate_types::errors::GenericError;
use restate_types::identifiers::{LeaderEpoch, PartitionId};
use restate_types::net::partition_processor::{CanaryResult, CanaryRpcResponse};
use restate_types::partition_processor::requests::Canary;
use restate_util_time::FriendlyDuration;

use super::{APPLICATION_JSON, Handler, HandlerError};
use crate::{CanaryOutcome, RequestDispatcher};

const DEFAULT_MAX_RETRIES: u32 = 3;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CanaryRequest {
    partition: PartitionId,
    #[serde(default = "default_max_retries")]
    max_retries: u32,
    /// The deadline for all attempts together.
    timeout: Option<FriendlyDuration>,
}

fn default_max_retries() -> u32 {
    DEFAULT_MAX_RETRIES
}

#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(Deserialize))]
#[serde(rename_all = "camelCase")]
pub(super) struct CanaryResponse {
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
    /// The whole canary: from the handler receiving the HTTP request to building the response,
    /// retries and backoff included. Measured exactly, on the ingress's monotonic clock.
    pub(super) total_us: u64,
    /// The time the last attempt spent getting to the leader and back: the attempt's duration,
    /// from sending the RPC to receiving its reply, minus the leader's
    /// [`ProcessorLatencies::total_us`]. It covers the network in both directions and the RPC
    /// handling on both nodes outside what the leader measures: partition routing, connection
    /// handling, encoding and decoding. So it is an upper bound on the network time.
    ///
    /// Each duration is measured on a single clock (the ingress's and the leader's), so clock
    /// skew between the nodes doesn't enter it. The ingress times the attempt exactly, but the
    /// leader's `total_us` is only accurate to about ±1ms, and so is this. It excludes the
    /// handler's own work before and after the attempt, such as parsing the request, which is
    /// why `transport_us` plus the leader's `total_us` can fall short of `total_us`.
    pub(super) transport_us: u64,
}

/// Latencies measured by the partition processor leader, in microseconds, each accurate to about
/// ±1ms (see [`CanaryResult`]).
#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(Deserialize))]
#[serde(rename_all = "camelCase")]
pub(super) struct ProcessorLatencies {
    pub(super) rpc_dequeue_us: u64,
    pub(super) write_to_read_us: u64,
    pub(super) commit_us: u64,
    pub(super) total_us: u64,
}

impl<Schemas, Dispatcher> Handler<Schemas, Dispatcher>
where
    Dispatcher: RequestDispatcher,
{
    pub(crate) async fn handle_canary<B: http_body::Body>(
        self,
        req: Request<B>,
    ) -> Result<Response<Full<Bytes>>, HandlerError>
    where
        <B as http_body::Body>::Error: Into<GenericError>,
    {
        if req.method() != Method::POST {
            return Err(HandlerError::MethodNotAllowed);
        }

        let body_bytes = req
            .into_body()
            .collect()
            .await
            .map_err(|e| HandlerError::Body(e.into()))?
            .to_bytes();
        let request: CanaryRequest =
            serde_json::from_slice(&body_bytes).map_err(HandlerError::BadRequestBody)?;
        let partition_key = Metadata::with_current(|m| {
            m.partition_table_ref()
                .get(&request.partition)
                .map(|partition| partition.key_range.start())
        })
        .ok_or(HandlerError::PartitionNotFound(request.partition))?;

        let started_at = Instant::now();
        let canary = self.dispatcher.canary(
            Canary {
                partition_id: request.partition,
                partition_key,
            },
            request.max_retries,
        );
        let CanaryOutcome {
            attempts,
            last_attempt,
            result,
        } = match request.timeout {
            Some(timeout) => tokio::time::timeout(timeout.to_std(), canary)
                .await
                .map_err(|_| HandlerError::CanaryTimeout(timeout))?,
            None => canary.await,
        };
        let result = match result.map_err(|e| HandlerError::CanaryFailed(attempts, e))? {
            CanaryRpcResponse::Applied(result) => result,
            CanaryRpcResponse::Disabled => {
                return Err(HandlerError::CanaryDisabled(request.partition));
            }
            CanaryRpcResponse::Unknown => {
                return Err(HandlerError::CanaryFailed(
                    attempts,
                    anyhow::anyhow!("unexpected response from partition processor").into(),
                ));
            }
        };
        let CanaryResult {
            leader,
            leader_epoch,
            lsn,
            rpc_dequeue_us,
            write_to_read_us,
            commit_us,
            total_us,
        } = result;

        let body = serde_json::to_vec(&CanaryResponse {
            partition: request.partition,
            leader: leader.map(|leader| leader.to_string()),
            leader_epoch,
            lsn: lsn.into(),
            attempts,
            ingress: IngressLatencies {
                total_us: micros(started_at.elapsed()),
                transport_us: micros(last_attempt).saturating_sub(total_us),
            },
            processor: ProcessorLatencies {
                rpc_dequeue_us,
                write_to_read_us,
                commit_us,
                total_us,
            },
        })
        .expect("CanaryResponse serialization cannot fail");

        Ok(Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, APPLICATION_JSON)
            .body(Full::new(body.into()))
            .unwrap())
    }
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}
