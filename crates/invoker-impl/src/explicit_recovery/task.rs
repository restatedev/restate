// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! One attempt: resolves the deployment and the version, records the start, reads the
//! snapshot, opens the stream and runs the runner.

use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use futures::{Stream, StreamExt};
use http::uri::PathAndQuery;
use http::{HeaderMap, HeaderName, HeaderValue};
use tokio::sync::mpsc;
use tracing::{debug, instrument};

use restate_memory::{LendableMemoryPool, LocalMemoryLease, LocalMemoryPool, NonZeroByteCount};
use restate_service_client::{Endpoint, Method, Parts, Request, ServiceClient};
use restate_service_protocol_explicit_recovery::codec::{Decoder, Message, encode};
use restate_service_protocol_explicit_recovery::proto::{self, StateScope, start_message};
use restate_service_protocol_explicit_recovery::{CONTENT_TYPE_V1, MAX_VERSION, MIN_VERSION};
use restate_types::identifiers::{InvocationId, ServiceId};
use restate_types::invocation::InvocationTarget;
use restate_types::journal_v2::SignalResult;
use restate_types::live::Live;
use restate_types::schema::deployment::{DeploymentResolver, DeploymentType, ProtocolType};
use restate_types::schema::invocation_target::InvocationTargetResolver;
use restate_types::service_protocol::ProtocolFamily;
use restate_util_string::ReString;
use restate_worker_api::invoker::ErStateScope;
use restate_worker_api::invoker::invocation_reader::{
    InvocationReader, InvocationReaderTransaction,
};

use super::actions::ActionContext;
use super::book::AttemptBook;
use super::runner::{ErReads, Runner};
use super::{EffectSink, ErNotification, ErTaskOutput, InputItem, MAX_IDLE_RESTARTS};
use crate::error::InvokerError;
use crate::invocation_task::{
    ResponseChunk, ResponseStream, collect_eager_state, leased_frame, new_invoker_body,
};

#[allow(clippy::declare_interior_mutable_const)]
const INVOCATION_ID_HEADER_NAME: HeaderName = HeaderName::from_static("x-restate-invocation-id");
#[allow(clippy::declare_interior_mutable_const)]
const SERVICE_KEY_HEADER_NAME: HeaderName = HeaderName::from_static("x-restate-service-key");

/// How long to wait for the SDK to close its side after the attempt ended.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct ErTask<Schemas> {
    pub client: ServiceClient,
    pub schemas: Live<Schemas>,
    pub invocation_id: InvocationId,
    pub invocation_target: InvocationTarget,
    pub attempt: u32,
    pub limit_key: Option<ReString>,
    pub idempotency_key: Option<ReString>,
    pub default_inactivity_timeout: Duration,
    pub shutdown_timeout: Duration,
    pub eager_state_size_limit: usize,
    pub message_size_limit: usize,
    pub effects: EffectSink,
    pub notifications: mpsc::UnboundedReceiver<ErNotification>,
}

impl<Schemas> ErTask<Schemas>
where
    Schemas: DeploymentResolver + InvocationTargetResolver,
{
    /// `budget` is the memory of what the attempt reads from storage and sends to the SDK.
    #[instrument(
        level = "info",
        name = "invoker_explicit_recovery_task",
        fields(
            restate.invocation.id = %self.invocation_id,
            restate.invocation.target = %self.invocation_target,
            restate.invocation.attempt = self.attempt,
        ),
        skip_all,
    )]
    pub(crate) async fn run<R>(mut self, reader: R, budget: LocalMemoryPool)
    where
        R: InvocationReader + Clone,
    {
        // What the invocation needs at least to run again, should it yield for memory.
        let min_reserved = budget.min_reserved();
        if let Err(mut error) = self.run_inner(reader, budget).await {
            if let InvokerError::OutOfMemory(oom) = &mut error
                && min_reserved > oom.needed
                && let Some(needed) = std::num::NonZeroUsize::new(min_reserved.as_usize())
            {
                oom.needed = NonZeroByteCount::new(needed);
            }
            debug!(%error, "Explicit recovery attempt failed");
            self.effects.terminal(ErTaskOutput::Failed(error));
        }
    }

    /// Runs the attempt, and reports how it ended unless it fails.
    async fn run_inner<R>(
        &mut self,
        mut reader: R,
        budget: LocalMemoryPool,
    ) -> Result<(), InvokerError>
    where
        R: InvocationReader + Clone,
    {
        let service_name = self.invocation_target.service_name().clone();
        let handler_name = self.invocation_target.handler_name().clone();
        let mut budget = LendableMemoryPool::new(budget);

        // The snapshot the attempt starts from.
        let mut txn = reader
            .transaction()
            .map_err(InvokerError::from_journal_reader)?;
        let metadata = txn
            .read_er_metadata(&self.invocation_id)
            .await
            .map_err(InvokerError::from_journal_reader)?
            .filter(|m| m.attempt == self.attempt)
            .ok_or(InvokerError::NotInvoked)?;

        // The deployment: pinned by the first attempt (D7), else the latest.
        let schemas = self.schemas.live_load();
        let deployment = match metadata.pinned_deployment_id {
            Some(id) => schemas
                .get_deployment(&id)
                .ok_or(InvokerError::UnknownDeployment(id))?,
            None => schemas
                .resolve_latest_deployment_for_service(&service_name)
                .ok_or(InvokerError::NoDeploymentForService)?,
        };
        let options = schemas
            .resolve_invocation_attempt_options(&deployment.id, &service_name, &handler_name)
            .ok_or(InvokerError::NoDeploymentForService)?;
        // D36: the family is fixed at creation; the handler must still be on it.
        if options.protocol_family != ProtocolFamily::ExplicitRecovery {
            return Err(InvokerError::WrongProtocolFamily {
                service: service_name.to_string(),
                handler: handler_name.to_string(),
                expected: options.protocol_family,
                actual: ProtocolFamily::ExplicitRecovery,
            });
        }
        let version = deployment
            .explicit_recovery_protocol_versions
            .as_ref()
            .and_then(|range| {
                (MIN_VERSION..=MAX_VERSION)
                    .rev()
                    .find(|v| range.contains(v))
            })
            .ok_or_else(|| {
                InvokerError::ErNoCommonVersion(
                    deployment.id,
                    deployment.explicit_recovery_protocol_versions.clone(),
                )
            })?;
        let DeploymentType::Http {
            address,
            protocol_type: ProtocolType::BidiStream,
            http_version: http::Version::HTTP_2,
            auth,
        } = &deployment.ty
        else {
            return Err(InvokerError::ErNeedsHttp2Bidi(deployment.id));
        };
        let inactivity_timeout = options
            .inactivity_timeout
            .unwrap_or(self.default_inactivity_timeout);

        self.effects
            .attempt_started(deployment.id, u16::try_from(version).unwrap_or(u16::MAX));

        // The input and the preloaded state: invocation scope first, then object scope, in one
        // size limit. Each read takes its memory from the budget before it copies anything.
        let (headers, input, mut start_lease) = txn
            .read_er_input_budgeted(&self.invocation_id, budget.claim().await.into_mut())
            .await
            .map_err(InvokerError::from_journal_reader)?
            .ok_or(InvokerError::ErMissingInput)?;
        let limit = self.eager_state_size_limit.min(self.message_size_limit);
        let entry = |scope: StateScope| {
            move |(key, value): (Bytes, Bytes)| start_message::StateEntry {
                scope: scope.into(),
                key,
                value: Some(proto::Value { content: value }),
            }
        };
        let invocation_state =
            if limit > 0 && options.invocation_state_preload_policy.preload_any_state() {
                Some(
                    txn.read_er_invocation_state_budgeted(
                        &self.invocation_id,
                        &options.invocation_state_preload_policy,
                        budget.claim().await,
                    )
                    .map_err(InvokerError::from_state_reader)?,
                )
            } else {
                None
            };
        let (invocation_partial, mut state_map, lease) =
            collect_eager_state(invocation_state, limit, entry(StateScope::Invocation)).await?;
        merge(&mut start_lease, lease);
        let used: usize = state_map
            .iter()
            .map(|e| e.key.len() + e.value.as_ref().map_or(0, |v| v.content.len()))
            .sum();
        let service_id = self.invocation_target.as_keyed_service_id();
        let object_limit = limit.saturating_sub(used);
        // D59: no key, no object state.
        let object_state = if let Some(service_id) = &service_id
            && object_limit > 0
            && options.state_preload_policy.preload_any_state()
        {
            Some(
                txn.read_state_budgeted(
                    service_id,
                    &options.state_preload_policy,
                    budget.claim().await,
                )
                .map_err(InvokerError::from_state_reader)?,
            )
        } else {
            None
        };
        let (object_partial, object_entries, lease) =
            collect_eager_state(object_state, object_limit, entry(StateScope::Object)).await?;
        merge(&mut start_lease, lease);
        state_map.extend(object_entries);
        drop(txn);

        // Nothing lends the budget after the start. Give back what the start took in excess.
        let mut budget = budget.into_inner().await;
        budget.release_excess();

        let start = proto::StartMessage {
            id: Bytes::copy_from_slice(&self.invocation_id.to_bytes()),
            debug_id: self.invocation_id.to_string(),
            key: self
                .invocation_target
                .key()
                .map(|k| k.to_string())
                .unwrap_or_default(),
            headers: headers
                .into_iter()
                .map(|h| proto::Header {
                    key: h.name.to_string(),
                    value: h.value.to_string(),
                })
                .collect(),
            input: Some(proto::Value { content: input }),
            scope: self.invocation_target.scope().map(|s| s.to_string()),
            limit_key: self.limit_key.as_ref().map(|k| k.to_string()),
            idempotency_key: self.idempotency_key.as_ref().map(|k| k.to_string()),
            attempt: self.attempt,
            next_result_id: metadata.next_result_id.get(),
            cancelled: metadata.cancelled,
            state_map,
            is_object_scope_partial_state: object_partial,
            is_invocation_scope_partial_state: invocation_partial,
            features: vec![],
        };

        // Open the stream.
        let path: PathAndQuery = format!("/invoke/{service_name}/{handler_name}")
            .try_into()
            .expect("valid invocation path");
        let content_type = HeaderValue::from_static(CONTENT_TYPE_V1);
        let mut request_headers = HeaderMap::from_iter([
            (http::header::CONTENT_TYPE, content_type.clone()),
            (http::header::ACCEPT, content_type),
            (
                INVOCATION_ID_HEADER_NAME,
                HeaderValue::try_from(self.invocation_id.to_string())
                    .expect("invocation id is a valid header"),
            ),
        ]);
        if let Some(key) = self.invocation_target.key()
            && let Ok(value) = HeaderValue::from_str(urlencoding::encode(key).as_ref())
        {
            request_headers.insert(SERVICE_KEY_HEADER_NAME, value);
        }
        request_headers.extend(deployment.additional_headers.clone());
        let mut parts = Parts::new(
            Method::Post,
            Endpoint::Http(address.clone(), Some(http::Version::HTTP_2), auth.clone()),
            path,
            request_headers,
        );
        if let Some(key) = self.invocation_target.key() {
            parts = parts.with_request_identity_sub_field(key.clone());
        }
        let (body_tx, body_rx) = mpsc::unbounded_channel();
        let request = Request::new(parts, new_invoker_body(body_rx));
        let response = ResponseStream::new(Box::pin(self.client.call(request)));
        let input_stream = ErDecoderStream::new(response, self.message_size_limit);

        // The start's memory is released once its bytes are on the wire.
        body_tx
            .send(Ok(leased_frame(
                encode(&Message::Start(start)),
                Some(start_lease),
            )))
            .map_err(|_| InvokerError::UnexpectedClosedRequestStream)?;

        let book = AttemptBook::new(metadata.next_result_id.get(), metadata.cancelled);
        let reads = StoreReads {
            reader,
            budget,
            invocation_id: self.invocation_id,
            service_id,
        };
        let runner = Runner::new(
            ActionContext {
                invocation_id: self.invocation_id,
                invocation_target: &self.invocation_target,
                span_context: &metadata.span_context,
                attempt: self.attempt,
            },
            schemas,
            reads,
            book,
            self.effects.clone(),
            body_tx,
            inactivity_timeout,
            self.shutdown_timeout,
        );
        let notifications = std::mem::replace(&mut self.notifications, mpsc::unbounded_channel().1);
        let mut input_stream = Box::pin(input_stream);
        let output = bound_idle_restarts(
            runner.run(&mut input_stream, notifications).await,
            metadata.idle_restart_streak,
        );
        debug!(?output, "Explicit recovery attempt ended");
        self.effects.terminal(output);
        // The runtime closed its side; the SDK closes after it (D35). Drain what is left, so the
        // stream ends cleanly instead of being reset.
        let _ = tokio::time::timeout(DRAIN_TIMEOUT, async {
            while let Some(Ok(_)) = input_stream.next().await {}
        })
        .await;
        Ok(())
    }
}

fn merge(into: &mut LocalMemoryLease, lease: Option<LocalMemoryLease>) {
    if let Some(lease) = lease {
        into.merge(lease);
    }
}

/// D63: an attempt that was restarted without applying any action, after
/// [`MAX_IDLE_RESTARTS`] of those in a row, is a failure. `idle_restart_streak` is how many came
/// before this attempt.
fn bound_idle_restarts(output: ErTaskOutput, idle_restart_streak: u32) -> ErTaskOutput {
    match output {
        ErTaskOutput::Restart { idle: true } if idle_restart_streak >= MAX_IDLE_RESTARTS => {
            ErTaskOutput::Failed(InvokerError::ErIdleRestartLoop(
                idle_restart_streak.saturating_add(1),
            ))
        }
        output => output,
    }
}

/// Reads of the latest committed state, through the partition's storage. Each takes its memory
/// from the attempt's budget.
struct StoreReads<R> {
    reader: R,
    budget: LocalMemoryPool,
    invocation_id: InvocationId,
    service_id: Option<ServiceId>,
}

impl<R: InvocationReader> ErReads for StoreReads<R> {
    async fn get_state(
        &mut self,
        scope: ErStateScope,
        key: &ByteString,
    ) -> Result<Option<(Bytes, LocalMemoryLease)>, InvokerError> {
        match scope {
            ErStateScope::Object => match &self.service_id {
                Some(service_id) => {
                    self.reader
                        .read_state_entry_budgeted(service_id, key, &mut self.budget)
                        .await
                }
                None => return Ok(None),
            },
            ErStateScope::Invocation => {
                self.reader
                    .read_er_invocation_state_entry_budgeted(
                        &self.invocation_id,
                        key,
                        &mut self.budget,
                    )
                    .await
            }
        }
        .map_err(InvokerError::from_state_reader)
    }

    async fn get_state_keys(
        &mut self,
        scope: ErStateScope,
    ) -> Result<(Vec<Bytes>, LocalMemoryLease), InvokerError> {
        match scope {
            ErStateScope::Object => match &self.service_id {
                Some(service_id) => {
                    self.reader
                        .read_er_object_state_keys_budgeted(service_id, &mut self.budget)
                        .await
                }
                None => return Ok((vec![], self.budget.empty_lease())),
            },
            ErStateScope::Invocation => {
                self.reader
                    .read_er_invocation_state_keys_budgeted(&self.invocation_id, &mut self.budget)
                    .await
            }
        }
        .map_err(InvokerError::from_state_reader)
    }

    async fn read_signal(
        &mut self,
        name: &str,
        index: u32,
    ) -> Result<Option<(SignalResult, LocalMemoryLease)>, InvokerError> {
        self.reader
            .read_er_signal_budgeted(&self.invocation_id, name, index, &mut self.budget)
            .await
            .map_err(InvokerError::from_state_reader)
    }
}

pin_project_lite::pin_project! {
    /// The SDK's side of the stream: the response headers, then messages, and `Partial` for the
    /// chunks that complete no message.
    struct ErDecoderStream<S> {
        #[pin]
        inner: S,
        decoder: Decoder,
    }
}

impl<S> ErDecoderStream<S> {
    fn new(inner: S, message_size_limit: usize) -> Self {
        Self {
            inner,
            decoder: Decoder::new(message_size_limit),
        }
    }
}

impl<S> Stream for ErDecoderStream<S>
where
    S: Stream<Item = Result<ResponseChunk, InvokerError>>,
{
    type Item = Result<InputItem, InvokerError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        match this.decoder.consume_next() {
            Ok(Some(message)) => return Poll::Ready(Some(Ok(InputItem::Message(message)))),
            Ok(None) => {}
            Err(e) => return Poll::Ready(Some(Err(e.into()))),
        }
        match ready!(this.inner.as_mut().poll_next(cx)) {
            Some(Ok(ResponseChunk::Parts(parts))) => {
                Poll::Ready(Some(Ok(InputItem::Headers(parts))))
            }
            Some(Ok(ResponseChunk::Data(buf))) => {
                this.decoder.push(buf);
                Poll::Ready(Some(match this.decoder.consume_next() {
                    Ok(Some(message)) => Ok(InputItem::Message(message)),
                    Ok(None) => Ok(InputItem::Partial),
                    Err(e) => Err(e.into()),
                }))
            }
            Some(Err(e)) => Poll::Ready(Some(Err(e))),
            None => Poll::Ready(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_restarts_are_bounded() {
        let restart = |idle| ErTaskOutput::Restart { idle };
        // Up to the bound, and whenever the attempt did something, a restart stays one.
        assert!(matches!(
            bound_idle_restarts(restart(true), MAX_IDLE_RESTARTS - 1),
            ErTaskOutput::Restart { idle: true }
        ));
        assert!(matches!(
            bound_idle_restarts(restart(false), MAX_IDLE_RESTARTS + 5),
            ErTaskOutput::Restart { idle: false }
        ));
        // One idle restart too many is a failure, which the retry policy then handles.
        assert!(matches!(
            bound_idle_restarts(restart(true), MAX_IDLE_RESTARTS),
            ErTaskOutput::Failed(InvokerError::ErIdleRestartLoop(n)) if n == MAX_IDLE_RESTARTS + 1
        ));
        // Other endings are not touched.
        assert!(matches!(
            bound_idle_restarts(
                ErTaskOutput::Suspend {
                    received_notifications: 0
                },
                MAX_IDLE_RESTARTS
            ),
            ErTaskOutput::Suspend { .. }
        ));
    }
}
