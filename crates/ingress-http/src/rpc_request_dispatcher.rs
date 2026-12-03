// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use tracing::{Instrument, debug_span, trace};

use restate_types::identifiers::{InvocationId, PartitionProcessorRpcRequestId, WithInvocationId};
use restate_types::invocation::client::{
    AttachInvocationResponse, GetInvocationOutputResponse, GetInvocationStatusResponse,
    InvocationClient, InvocationOutput, SubmittedInvocationNotification,
};
use restate_types::invocation::{InvocationQuery, InvocationRequest, InvocationResponse};
use restate_types::journal_v2::Signal;
use restate_types::partition_processor::client::PartitionProcessorClientError;
use restate_types::partition_processor::requests::Canary;
use restate_types::retries::RetryPolicy;

use super::{CanaryOutcome, RequestDispatcher, RequestDispatcherError};

pub struct InvocationClientRequestDispatcher<IC> {
    invocation_client: IC,
    retry_policy: RetryPolicy,
}

impl<IC: Clone> Clone for InvocationClientRequestDispatcher<IC> {
    fn clone(&self) -> Self {
        InvocationClientRequestDispatcher {
            invocation_client: self.invocation_client.clone(),
            retry_policy: self.retry_policy.clone(),
        }
    }
}

impl<IC> InvocationClientRequestDispatcher<IC> {
    pub fn new(invocation_client: IC) -> Self {
        Self {
            invocation_client,
            retry_policy: RetryPolicy::exponential(
                Duration::from_millis(50),
                2.0,
                None,                         // max attempts
                Some(Duration::from_secs(1)), // max interval
            ),
        }
    }

    async fn execute_rpc<Fn, Fut, T>(
        &self,
        is_idempotent: bool,
        operation: Fn,
    ) -> Result<T, RequestDispatcherError>
    where
        Fn: FnMut() -> Fut,
        Fut: Future<Output = Result<T, PartitionProcessorClientError>>,
    {
        Ok(self
            .retry_policy
            .clone()
            .retry_if(operation, |e| {
                let retry = is_idempotent || e.is_safe_to_retry();

                if retry {
                    trace!("Retrying rpc because of error: {e}.");
                } else {
                    trace!("Rpc failed: {e}");
                }

                retry
            })
            .await
            .map_err(|e| e.into_inner())?)
    }
}

impl<IC> RequestDispatcher for InvocationClientRequestDispatcher<IC>
where
    IC: InvocationClient + Clone + Send + Sync + 'static,
{
    async fn send(
        &self,
        invocation_request: Arc<InvocationRequest>,
    ) -> Result<SubmittedInvocationNotification, RequestDispatcherError> {
        let request_id = PartitionProcessorRpcRequestId::default();
        let is_idempotent = invocation_request.is_idempotent();
        self.execute_rpc(is_idempotent, || {
            self.invocation_client
                .append_invocation_and_wait_submit_notification(
                    request_id,
                    invocation_request.clone(),
                )
        })
        .instrument(debug_span!("send invocation", %request_id, invocation_id = %invocation_request.invocation_id()))
        .await
    }

    async fn call(
        &self,
        invocation_request: Arc<InvocationRequest>,
    ) -> Result<InvocationOutput, RequestDispatcherError> {
        let request_id = PartitionProcessorRpcRequestId::default();
        let is_idempotent = invocation_request.is_idempotent();
        self.execute_rpc(is_idempotent, || {
            self.invocation_client
                .append_invocation_and_wait_output(request_id, invocation_request.clone())
        })
        .instrument(debug_span!("call invocation", %request_id, invocation_id = %invocation_request.invocation_id()))
        .await
    }

    async fn attach_invocation(
        &self,
        invocation_query: InvocationQuery,
    ) -> Result<AttachInvocationResponse, RequestDispatcherError> {
        let request_id = PartitionProcessorRpcRequestId::default();
        self.execute_rpc(true, || {
            self.invocation_client
                .attach_invocation(request_id, invocation_query.clone())
        })
        .instrument(debug_span!("attach to invocation", %request_id, invocation_id = %invocation_query.to_invocation_id()))
        .await
    }

    async fn get_invocation_output(
        &self,
        invocation_query: InvocationQuery,
    ) -> Result<GetInvocationOutputResponse, RequestDispatcherError> {
        let request_id = PartitionProcessorRpcRequestId::default();
        self.execute_rpc(true, || {
            self.invocation_client
                .get_invocation_output(request_id, invocation_query.clone())
        })
        .instrument(debug_span!("get invocation output", %request_id, invocation_id = %invocation_query.to_invocation_id()))
        .await
    }

    async fn get_invocation_status(
        &self,
        invocation_id: InvocationId,
    ) -> Result<GetInvocationStatusResponse, RequestDispatcherError> {
        let request_id = PartitionProcessorRpcRequestId::default();
        self.execute_rpc(true, || {
            self.invocation_client
                .get_invocation_status(request_id, invocation_id)
        })
        .instrument(debug_span!("get invocation status", %request_id, %invocation_id))
        .await
    }

    async fn send_invocation_response(
        &self,
        invocation_response: InvocationResponse,
    ) -> Result<(), RequestDispatcherError> {
        let request_id = PartitionProcessorRpcRequestId::default();
        self.execute_rpc(true, || {
            self.invocation_client
                .append_invocation_response(request_id, invocation_response.clone())
        })
        .instrument(debug_span!("send invocation response", %request_id, invocation_id = %invocation_response.target.caller_id))
        .await
    }

    async fn send_signal(
        &self,
        target_invocation: InvocationId,
        signal: Signal,
    ) -> Result<(), RequestDispatcherError> {
        let request_id = PartitionProcessorRpcRequestId::default();
        self.execute_rpc(true, || {
            self.invocation_client
                .append_signal(request_id, target_invocation, signal.clone())
        })
            .instrument(debug_span!("send invocation response", %request_id, invocation_id = %target_invocation))
            .await
    }

    async fn canary(&self, canary: Canary, max_retries: u32) -> CanaryOutcome {
        let partition_id = canary.partition_id;
        let mut backoff = self.retry_policy.iter();
        let mut attempts = 0;
        async {
            loop {
                attempts += 1;
                // A fresh request id per attempt: a retry that reused it would get the reply of
                // the attempt the leader proposed first, whose latencies don't match the attempt
                // timed here. Canaries change no state, so proposing one twice is harmless.
                let request_id = PartitionProcessorRpcRequestId::default();
                let sent_at = Instant::now();
                let result = self
                    .invocation_client
                    .send(request_id, canary.clone())
                    .instrument(debug_span!("canary attempt", %request_id))
                    .await;
                let last_attempt = sent_at.elapsed();
                match result {
                    Ok(response) => {
                        return CanaryOutcome {
                            attempts,
                            last_attempt,
                            result: Ok(response),
                        };
                    }
                    Err(e) if attempts <= max_retries => {
                        trace!("Retrying canary because of error: {e}.");
                        // The policy has no attempt limit.
                        tokio::time::sleep(backoff.next().unwrap_or_default()).await;
                    }
                    Err(e) => {
                        return CanaryOutcome {
                            attempts,
                            last_attempt,
                            result: Err(e.into_inner().into()),
                        };
                    }
                }
            }
        }
        .instrument(debug_span!("canary partition", %partition_id))
        .await
    }
}
