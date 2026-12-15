// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! One attempt, in three steps:
//!
//! * Preflight: reads the status of the invocation, picks the deployment and the protocol
//!   version, prepares the request and records the start of the attempt.
//! * Handshake: reads the input and the state to preload, opens the stream and sends the
//!   `StartMessage`.
//! * Loop: reads the SDK's messages, proposes actions, serves reads after the barrier, writes
//!   results and the cancel signal, closes on silence, and decides between restart and suspend.

use std::convert::Infallible;
use std::future::Future;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use futures::stream::LocalBoxStream;
use futures::{Stream, StreamExt};
use http::uri::PathAndQuery;
use http::{HeaderMap, HeaderName, HeaderValue};
use http_body::Frame;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until};
use tracing::{debug, instrument, trace};

use restate_memory::{
    LendableMemoryPool, LocalMemoryLease, LocalMemoryPool, NonZeroByteCount, PinnableMemoryStream,
};
use restate_service_client::{Endpoint, Method, Parts, Request, ServiceClient};
use restate_service_protocol_explicit_recovery::codec::{Decoder, Message, encode};
use restate_service_protocol_explicit_recovery::proto::{
    self, BuiltInSignal, ResultNotificationMessage, SignalNotificationMessage, StateKeys,
    StateScope, result_notification_message::Result as NotificationResult, start_message,
};
use restate_service_protocol_explicit_recovery::{CONTENT_TYPE_V1, MAX_VERSION, MIN_VERSION};
use restate_types::errors::InvocationError;
use restate_types::identifiers::{InvocationId, ServiceId};
use restate_types::invocation::{InvocationTarget, ResponseResult, ServiceInvocationSpanContext};
use restate_types::journal_events::{Event, RecordLevel, ResultReceivedEvent};
use restate_types::journal_v2::SignalResult;
use restate_types::live::Live;
use restate_types::schema::deployment::{DeploymentResolver, DeploymentType, ProtocolType};
use restate_types::schema::invocation_target::{
    InvocationAttemptOptions, InvocationTargetResolver,
};
use restate_types::service_protocol::ProtocolFamily;
use restate_util_string::ReString;
use restate_worker_api::invoker::invocation_reader::{
    EagerState, ErAttemptMetadata, InvocationReader, InvocationReaderError,
    InvocationReaderTransaction,
};
use restate_worker_api::invoker::{ErStateLocation, ErStateOwner, ErStateScope};

use super::actions::{
    ActionContext, Classified, Read, from_response_result, from_signal_result, recorded_signal,
    to_invocation_error, value, void,
};
use super::attempt_state::AttemptState;
use super::decision::{Decision, ShutdownFacts, decide};
use super::{EffectSink, ErNotification, ErTaskOutput, InputItem};
use crate::error::{InvokerError, RequestedErrorBehavior, SdkInvocationErrorV2};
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
    client: ServiceClient,
    schemas: Live<Schemas>,
    invocation_id: InvocationId,
    invocation_target: InvocationTarget,
    attempt: u32,
    limit_key: Option<ReString>,
    idempotency_key: Option<ReString>,
    /// The default, until the preflight resolves the handler's own.
    inactivity_timeout: Duration,
    shutdown_timeout: Duration,
    eager_state_size_limit: usize,
    message_size_limit: usize,
    /// Non-terminal effects go here, in order.
    effects: EffectSink,
    notifications: mpsc::UnboundedReceiver<ErNotification>,
    /// `Some` for a query of the object's state (`InvokerHandle::er_query`): the input of the
    /// hidden `__query` handler. Not an invocation: nothing of it is in storage, and any action
    /// or signal read fails it.
    query: Option<Bytes>,

    // -- Set by the preflight, from the status of the invocation.
    span_context: ServiceInvocationSpanContext,
    state: AttemptState,

    // -- The stream.
    /// The runtime's side: opened by the handshake, `None` once closed.
    body: Option<BodySender>,
    last_activity: Instant,
    /// The read that waits for every earlier action to be applied. Nothing is read from the SDK
    /// meanwhile.
    blocked: Option<Read>,

    // -- What the restart-or-suspend decision needs.
    closed_at: Option<Instant>,
    crossed: bool,
    notified_after_close: bool,
}

impl<Schemas> ErTask<Schemas> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        client: ServiceClient,
        schemas: Live<Schemas>,
        invocation_id: InvocationId,
        invocation_target: InvocationTarget,
        attempt: u32,
        limit_key: Option<ReString>,
        idempotency_key: Option<ReString>,
        default_inactivity_timeout: Duration,
        shutdown_timeout: Duration,
        eager_state_size_limit: usize,
        message_size_limit: usize,
        effects: EffectSink,
        notifications: mpsc::UnboundedReceiver<ErNotification>,
    ) -> Self {
        Self {
            client,
            schemas,
            invocation_id,
            invocation_target,
            attempt,
            limit_key,
            idempotency_key,
            inactivity_timeout: default_inactivity_timeout,
            shutdown_timeout,
            eager_state_size_limit,
            message_size_limit,
            effects,
            notifications,
            query: None,
            span_context: ServiceInvocationSpanContext::empty(),
            state: AttemptState::new(1, false),
            body: None,
            last_activity: Instant::now(),
            blocked: None,
            closed_at: None,
            crossed: false,
            notified_after_close: false,
        }
    }

    /// Makes the attempt a query of the object's state, with `input` for `__query`.
    pub(crate) fn query(mut self, input: Bytes) -> Self {
        self.query = Some(input);
        self
    }
}

impl<Schemas> ErTask<Schemas>
where
    Schemas: InvocationTargetResolver,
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
        Schemas: DeploymentResolver,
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
            self.effects.ended(ErTaskOutput::Failed(error));
        }
    }

    /// Runs the attempt, and reports how it ended unless it fails: preflight, handshake, loop.
    async fn run_inner<R>(
        &mut self,
        mut reader: R,
        budget: LocalMemoryPool,
    ) -> Result<(), InvokerError>
    where
        Schemas: DeploymentResolver,
        R: InvocationReader + Clone,
    {
        // The snapshot the attempt starts from.
        let mut txn = reader
            .transaction()
            .map_err(InvokerError::from_journal_reader)?;

        let (metadata, options, request) = self.preflight(&mut txn).await?;
        let (mut input_stream, budget) = self
            .handshake(
                txn,
                &metadata,
                &options,
                request,
                LendableMemoryPool::new(budget),
            )
            .await?;

        let mut reads = StoreReads {
            reader,
            budget,
            invocation_id: self.invocation_id,
            service_id: self.invocation_target.as_keyed_service_id(),
        };
        let output = self.bidi_stream_loop(&mut input_stream, &mut reads).await;
        debug!(?output, "Explicit recovery attempt ended");
        self.effects.ended(output);

        // The runtime closed its side; the SDK closes after it (D35). Drain what is left, so the
        // stream ends cleanly instead of being reset.
        let _ = tokio::time::timeout(DRAIN_TIMEOUT, async {
            while let Some(Ok(_)) = input_stream.next().await {}
        })
        .await;
        Ok(())
    }

    // --- Preflight

    /// Before anything is read or sent: reads the status of the invocation, picks the deployment
    /// and the protocol version, prepares the request, and reports the start of the attempt.
    async fn preflight<Txn>(
        &mut self,
        txn: &mut Txn,
    ) -> Result<(ErAttemptMetadata, InvocationAttemptOptions, Parts), InvokerError>
    where
        Schemas: DeploymentResolver,
        Txn: InvocationReaderTransaction,
    {
        let service_name = self.invocation_target.service_name();
        let handler_name = self.invocation_target.handler_name();

        let schemas = self.schemas.live_load();
        let (metadata, deployment, options) = if self.query.is_some() {
            // A query is in no storage nor schema: the latest deployment, the service's options.
            let (deployment_id, options) = schemas
                .resolve_er_query_target(service_name)
                .ok_or(InvokerError::NoDeploymentForService)?;
            let deployment = schemas
                .get_deployment(&deployment_id)
                .ok_or(InvokerError::UnknownDeployment(deployment_id))?;
            let metadata = ErAttemptMetadata {
                attempt: self.attempt,
                pinned_deployment_id: None,
                next_result_id: NonZeroU32::MIN,
                cancelled: false,
                span_context: ServiceInvocationSpanContext::empty(),
            };
            (metadata, deployment, options)
        } else {
            let metadata = txn
                .read_er_metadata(&self.invocation_id)
                .await
                .map_err(InvokerError::from_journal_reader)?
                .filter(|m| m.attempt == self.attempt)
                .ok_or(InvokerError::NotInvoked)?;

            // The deployment: pinned by the first attempt (D7), else the latest.
            let deployment = match metadata.pinned_deployment_id {
                Some(id) => schemas
                    .get_deployment(&id)
                    .ok_or(InvokerError::UnknownDeployment(id))?,
                None => schemas
                    .resolve_latest_deployment_for_service(service_name)
                    .ok_or(InvokerError::NoDeploymentForService)?,
            };
            let options = schemas
                .resolve_invocation_attempt_options(&deployment.id, service_name, handler_name)
                .ok_or(InvokerError::NoDeploymentForService)?;
            (metadata, deployment, options)
        };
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

        // The request.
        let path: PathAndQuery = format!("/invoke/{service_name}/{handler_name}")
            .try_into()
            .expect("valid invocation path");
        let content_type = HeaderValue::from_static(CONTENT_TYPE_V1);
        let mut headers = HeaderMap::from_iter([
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
            headers.insert(SERVICE_KEY_HEADER_NAME, value);
        }
        headers.extend(deployment.additional_headers.clone());
        let mut request = Parts::new(
            Method::Post,
            Endpoint::Http(address.clone(), Some(http::Version::HTTP_2), auth.clone()),
            path,
            headers,
        );
        if let Some(key) = self.invocation_target.key() {
            request = request.with_request_identity_sub_field(key.clone());
        }

        if let Some(inactivity_timeout) = options.inactivity_timeout {
            self.inactivity_timeout = inactivity_timeout;
        }
        self.span_context = metadata.span_context.clone();
        self.state = AttemptState::new(metadata.next_result_id.get(), metadata.cancelled);

        self.effects
            .attempt_started(deployment.id, u16::try_from(version).unwrap_or(u16::MAX));

        Ok((metadata, options, request))
    }

    // --- Handshake

    /// Reads the input and the state to preload, opens the stream and sends the `StartMessage`.
    /// Returns the SDK's side of the stream, and the budget for the reads of the loop. The
    /// response headers are checked by the loop, when they arrive.
    async fn handshake<Txn>(
        &mut self,
        mut txn: Txn,
        metadata: &ErAttemptMetadata,
        options: &InvocationAttemptOptions,
        request: Parts,
        mut budget: LendableMemoryPool,
    ) -> Result<
        (
            LocalBoxStream<'static, Result<InputItem, InvokerError>>,
            LocalMemoryPool,
        ),
        InvokerError,
    >
    where
        Txn: InvocationReaderTransaction,
    {
        // The input, then the preloaded state. Each read takes its memory from the budget before
        // it copies anything.
        let (headers, input, mut start_lease) = match &self.query {
            Some(input) => (
                Vec::new(),
                input.clone(),
                budget.claim().await.empty_lease(),
            ),
            None => txn
                .read_er_input_budgeted(&self.invocation_id, budget.claim().await.into_mut())
                .await
                .map_err(InvokerError::from_journal_reader)?
                .ok_or(InvokerError::ErMissingInput)?,
        };
        // The state to preload, in one size limit: the invocation's scopes first, then the
        // object's, the system scope before the user one in each. A query runs with an
        // invocation id of its own: it has no invocation state. D59: no key, no object state.
        let mut preload = Preload::new(self.eager_state_size_limit.min(self.message_size_limit));
        let invocation_policy = &options.invocation_state_preload_policy;
        let object_policy = &options.state_preload_policy;
        let service_id = self.invocation_target.as_keyed_service_id();
        let mut er_scopes = Vec::with_capacity(3);
        if self.query.is_none() {
            er_scopes.extend([
                (
                    StateScope::SystemInvocation,
                    ErStateOwner::SystemInvocation(self.invocation_id),
                    invocation_policy,
                ),
                (
                    StateScope::UserInvocation,
                    ErStateOwner::UserInvocation(self.invocation_id),
                    invocation_policy,
                ),
            ]);
        }
        if let Some(service_id) = &service_id {
            er_scopes.push((
                StateScope::SystemObject,
                ErStateOwner::SystemObject(service_id.clone()),
                object_policy,
            ));
        }
        for (scope, owner, policy) in er_scopes {
            let state = if preload.remaining > 0 && policy.preload_any_state() {
                Some(
                    txn.read_er_state_budgeted(&owner, policy, budget.claim().await)
                        .map_err(InvokerError::from_state_reader)?,
                )
            } else {
                None
            };
            preload.add(scope, state, &mut start_lease).await?;
        }
        let state = if let Some(service_id) = &service_id
            && preload.remaining > 0
            && object_policy.preload_any_state()
        {
            Some(
                txn.read_state_budgeted(service_id, object_policy, budget.claim().await)
                    .map_err(InvokerError::from_state_reader)?,
            )
        } else {
            None
        };
        preload
            .add(StateScope::UserObject, state, &mut start_lease)
            .await?;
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
            is_user_object_scope_partial_state: preload.is_partial(StateScope::UserObject),
            is_system_object_scope_partial_state: preload.is_partial(StateScope::SystemObject),
            is_user_invocation_scope_partial_state: preload.is_partial(StateScope::UserInvocation),
            is_system_invocation_scope_partial_state: preload
                .is_partial(StateScope::SystemInvocation),
            state_map: preload.state_map,
            features: vec![],
        };

        // Open the stream.
        let (body_tx, body_rx) = mpsc::unbounded_channel();
        let request = Request::new(request, new_invoker_body(body_rx));
        let response = ResponseStream::new(Box::pin(self.client.call(request)));
        let input_stream: LocalBoxStream<'static, _> =
            Box::pin(ErDecoderStream::new(response, self.message_size_limit));
        self.body = Some(body_tx);

        // The start's memory is released once its bytes are on the wire.
        if !self.write(Message::Start(start), Some(start_lease)) {
            return Err(InvokerError::UnexpectedClosedRequestStream);
        }

        Ok((input_stream, budget))
    }

    /// Runs the attempt until it ends. `input` is the SDK's side of the stream.
    async fn bidi_stream_loop<S>(&mut self, input: &mut S, reads: &mut impl ErReads) -> ErTaskOutput
    where
        S: Stream<Item = Result<InputItem, InvokerError>> + Unpin,
    {
        // The main loop holds the sender while the attempt runs; once it is gone nothing more
        // arrives, and the task is about to be aborted.
        let mut notifications_open = true;
        let mut was_full = false;
        loop {
            // Stop reading from the SDK while the main loop hasn't caught up with the effects.
            let has_capacity = self.effects.has_capacity();
            if was_full && has_capacity {
                // Not reading while the queue was full is neither silence nor a missing answer.
                let now = Instant::now();
                self.last_activity = now;
                if self.closed_at.is_some() {
                    self.closed_at = Some(now);
                }
            }
            was_full = !has_capacity;
            let silence_deadline = (has_capacity
                && self.closed_at.is_none()
                && !self.state.owes()
                && self.blocked.is_none())
            .then(|| self.last_activity + self.inactivity_timeout);
            let shutdown_deadline = self
                .closed_at
                .filter(|_| has_capacity)
                .map(|at| at + self.shutdown_timeout);

            tokio::select! {
                biased;
                notification = self.notifications.recv(), if notifications_open => {
                    let Some(notification) = notification else {
                        notifications_open = false;
                        continue;
                    };
                    if let Err(output) = self.on_notification(notification, reads).await {
                        return output;
                    }
                }
                _ = self.effects.capacity(), if !has_capacity => {}
                item = input.next(), if self.blocked.is_none() && has_capacity => {
                    match item {
                        Some(Ok(InputItem::Headers(parts))) => {
                            if let Err(e) = Self::check_headers(parts) {
                                return ErTaskOutput::Failed(e);
                            }
                        }
                        Some(Ok(InputItem::Partial)) => {
                            // The bytes of a message not complete yet end the silence (D56).
                            self.last_activity = Instant::now();
                        }
                        Some(Ok(InputItem::Message(message))) => {
                            self.last_activity = Instant::now();
                            if let Some(output) = self.on_message(message, reads).await {
                                return output;
                            }
                        }
                        // Before or after the close: an end without a last message is a failure.
                        Some(Err(e)) => {
                            return ErTaskOutput::Failed(e);
                        }
                        None => {
                            return ErTaskOutput::Failed(InvokerError::ErProtocolViolation(
                                "the stream ended without a last message".to_owned(),
                            ));
                        }
                    }
                }
                _ = sleep_until(silence_deadline.unwrap_or_else(Instant::now)), if silence_deadline.is_some() => {
                    self.close();
                }
                _ = sleep_until(shutdown_deadline.unwrap_or_else(Instant::now)), if shutdown_deadline.is_some() => {
                    // No last message in the shutdown window: a failure.
                    return ErTaskOutput::Failed(InvokerError::ErShutdownNotAnswered(
                        self.shutdown_timeout,
                    ));
                }
                else => {
                    // Nothing can make progress any more.
                    return ErTaskOutput::Failed(InvokerError::UnexpectedClosedRequestStream);
                }
            }
        }
    }

    fn check_headers(mut parts: http::response::Parts) -> Result<(), InvokerError> {
        if !parts.status.is_success() {
            return Err(InvokerError::UnexpectedResponse(parts.status));
        }
        let expected = HeaderValue::from_static(CONTENT_TYPE_V1);
        match parts.headers.remove(http::header::CONTENT_TYPE) {
            Some(ct) if ct == expected => Ok(()),
            other => Err(InvokerError::UnexpectedContentType(other, expected)),
        }
    }

    /// Handles one message of the SDK. `Some` ends the attempt.
    async fn on_message(
        &mut self,
        message: Message,
        reads: &mut impl ErReads,
    ) -> Option<ErTaskOutput> {
        let closed = self.closed_at.is_some();
        match message {
            Message::Shutdown(m) => {
                // The last message: the runtime closes its side as well.
                self.body = None;
                if !closed {
                    // Unasked: a shutdown not for inactivity (D51).
                    return Some(ErTaskOutput::Restart);
                }
                Some(self.decided(m.processed_notifications))
            }
            Message::End(m) => {
                // D35: the runtime closes as soon as it has the last message.
                self.body = None;
                Some(match m.output {
                    Some(proto::end_message::Output::Value(v)) => {
                        ErTaskOutput::End(ResponseResult::Success(v.content))
                    }
                    Some(proto::end_message::Output::Failure(f)) => {
                        ErTaskOutput::End(ResponseResult::Failure(to_invocation_error(f)))
                    }
                    None => ErTaskOutput::Failed(InvokerError::ErProtocolViolation(
                        "EndMessage without an output".to_owned(),
                    )),
                })
            }
            Message::Error(m) => {
                self.body = None;
                let behavior = match proto::ErrorBehavior::try_from(m.behavior)
                    .unwrap_or(proto::ErrorBehavior::Retry)
                {
                    proto::ErrorBehavior::Retry => {
                        RequestedErrorBehavior::retry(m.next_retry_delay.map(Duration::from_millis))
                    }
                    proto::ErrorBehavior::Pause => RequestedErrorBehavior::Pause,
                    proto::ErrorBehavior::Fail => RequestedErrorBehavior::Fail,
                };
                let mut error =
                    InvocationError::new(u16::try_from(m.code).unwrap_or(500), m.message)
                        .with_metadata_vec(
                            m.metadata.into_iter().map(|m| (m.key, m.value)).collect(),
                        );
                if !m.stacktrace.is_empty() {
                    error = error.with_stacktrace(m.stacktrace);
                }
                Some(ErTaskOutput::Failed(InvokerError::SdkV2(
                    SdkInvocationErrorV2 {
                        related_command: None,
                        requested_error_behavior: behavior,
                        error: error.into(),
                    },
                )))
            }
            Message::Heartbeat(_) => {
                if closed {
                    self.crossed = true;
                }
                None
            }
            Message::Start(_) | Message::ResultNotification(_) | Message::SignalNotification(_) => {
                Some(ErTaskOutput::Failed(InvokerError::ErProtocolViolation(
                    format!("message {:?} sent in the wrong direction", message.ty()),
                )))
            }
            action => {
                if closed {
                    // D39: the action crossed the shutdown. It is still applied.
                    self.crossed = true;
                }
                let classified = ActionContext {
                    invocation_id: self.invocation_id,
                    invocation_target: &self.invocation_target,
                    span_context: &self.span_context,
                    attempt: self.attempt,
                }
                .classify(action, &mut self.state, self.schemas.live_load());
                match classified {
                    Err(v) => Some(ErTaskOutput::Failed(InvokerError::ErProtocolViolation(v.0))),
                    Ok(Classified::Propose { .. }) if self.query.is_some() => Some(
                        ErTaskOutput::Failed(InvokerError::ErQueryRefused("an action")),
                    ),
                    Ok(Classified::Read {
                        read: Read::Signal { .. },
                        ..
                    }) if self.query.is_some() => Some(ErTaskOutput::Failed(
                        InvokerError::ErQueryRefused("a signal read"),
                    )),
                    Ok(Classified::Propose {
                        action,
                        internal,
                        external,
                        events,
                    }) => {
                        for event in events {
                            self.effects.journal_event(event);
                        }
                        self.state.propose(internal, external);
                        self.effects.action(action);
                        None
                    }
                    Ok(Classified::Events { events, internal }) => {
                        for event in events {
                            self.effects.journal_event(event);
                        }
                        // Nothing to apply: what it owes waits only for what came before.
                        for (result_id, result) in self.state.owe(internal) {
                            self.write_result(result_id, result, None);
                        }
                        None
                    }
                    Ok(Classified::Answer(results)) => {
                        for (result_id, result) in results {
                            self.write_result(result_id, result, None);
                        }
                        None
                    }
                    Ok(Classified::Read { read, event }) => {
                        if let Some(event) = event {
                            self.effects.journal_event(event);
                        }
                        if self.state.all_applied() {
                            self.serve(read, reads)
                                .await
                                .err()
                                .map(ErTaskOutput::Failed)
                        } else {
                            // Stop reading until every earlier action is applied (G6).
                            self.blocked = Some(read);
                            None
                        }
                    }
                }
            }
        }
    }

    /// Handles what the partition processor forwards to the attempt. `Err` ends the attempt.
    async fn on_notification(
        &mut self,
        notification: ErNotification,
        reads: &mut impl ErReads,
    ) -> Result<(), ErTaskOutput> {
        match notification {
            ErNotification::Applied => {
                for (result_id, result) in self.state.applied() {
                    self.write_result(result_id, result, None);
                }
                if self.state.all_applied()
                    && let Some(read) = self.blocked.take()
                {
                    self.serve(read, reads)
                        .await
                        .map_err(ErTaskOutput::Failed)?;
                }
            }
            ErNotification::Result { result_id, result } => {
                if self.state.on_result_forward(result_id) {
                    self.write_result(result_id, from_response_result(result), None);
                } else {
                    trace!("Dropping result {result_id}: the attempt does not wait for it");
                }
            }
            ErNotification::Signal { name, index } => {
                // Counted whether or not a read waits for it (D34).
                let waiters = self.state.on_signal_forward(&name, index);
                if waiters.is_empty() {
                    return Ok(());
                }
                if self.body.is_none() {
                    // After the close nothing can be sent: the reads stay unanswered.
                    self.notified_after_close = true;
                    return Ok(());
                }
                // The value is stored before the notification is sent: read it now that a read
                // waits for it.
                let (result, lease) = reads
                    .read_signal(&name, index)
                    .await
                    .map_err(ErTaskOutput::Failed)?
                    .ok_or_else(|| {
                        ErTaskOutput::Failed(InvokerError::ErMissingSignal {
                            name: name.to_string(),
                            index,
                        })
                    })?;
                // The lease goes with the last frame that carries the value.
                let mut lease = Some(lease);
                let last = waiters.len() - 1;
                for (i, (result_id, record)) in waiters.into_iter().enumerate() {
                    let lease = if i == last { lease.take() } else { None };
                    self.deliver_signal(result_id, record, result.clone(), lease);
                }
            }
            ErNotification::Cancel => {
                if self.state.on_cancel_forward() {
                    self.notify(
                        SignalNotificationMessage {
                            signal_id: BuiltInSignal::Cancel.into(),
                        }
                        .into(),
                        None,
                    );
                }
            }
        }
        Ok(())
    }

    /// Serves a read of the latest committed state: every action sent before it is applied.
    async fn serve(&mut self, read: Read, reads: &mut impl ErReads) -> Result<(), InvokerError> {
        trace!(?read, "Serving a read");
        match read {
            Read::GetState {
                scope,
                key,
                result_id,
            } => match reads.get_state(scope, &key).await? {
                Some((content, lease)) => self.write_result(result_id, value(content), Some(lease)),
                None => self.write_result(result_id, void(), None),
            },
            Read::GetStateKeys { scope, result_id } => {
                let (keys, lease) = reads.get_state_keys(scope).await?;
                self.write_result(
                    result_id,
                    NotificationResult::StateKeys(StateKeys { keys }),
                    Some(lease),
                );
            }
            Read::Signal {
                name,
                index,
                result_id,
                record,
            } => match reads.read_signal(&name, index).await? {
                Some((result, lease)) => {
                    self.deliver_signal(result_id, record, result, Some(lease))
                }
                None => self.state.wait_signal(name, index, result_id, record),
            },
            Read::Barrier { result_id } => self.write_result(result_id, void(), None),
        }
        Ok(())
    }

    /// The SDK answered the shutdown with its last message: restart or suspend.
    fn decided(&self, processed: u32) -> ErTaskOutput {
        let facts = ShutdownFacts {
            closed_for_inactivity: self.closed_at.is_some(),
            processed,
            sent: self.state.sent,
            notified_after_close: self.notified_after_close,
            crossed: self.crossed,
            external_outstanding: self.state.has_external(),
            received_forwards: self.state.received_forwards,
        };
        let decision = decide(&facts);
        debug!(?facts, ?decision, "Attempt shut down");
        match decision {
            Decision::Restart(_) => ErTaskOutput::Restart,
            Decision::Suspend {
                received_notifications,
            } => ErTaskOutput::Suspend {
                received_notifications,
            },
            Decision::Violation(v) => ErTaskOutput::Failed(InvokerError::ErProtocolViolation(v)),
        }
    }

    // --- Writes to the SDK

    /// Writes a message to the SDK. `lease` is released once the bytes are on the wire. Returns
    /// false when the runtime's side is closed.
    fn write(&mut self, message: Message, lease: Option<LocalMemoryLease>) -> bool {
        let Some(body) = &self.body else {
            return false;
        };
        if body
            .send(Ok(leased_frame(encode(&message), lease)))
            .is_err()
        {
            // The request body is gone: what the SDK did not get counts as not sent.
            return false;
        }
        self.last_activity = Instant::now();
        true
    }

    /// Writes a notification: counted in `sent`, or, after the close, in `notified_after_close`.
    fn notify(&mut self, message: Message, lease: Option<LocalMemoryLease>) {
        if self.write(message, lease) {
            self.state.sent += 1;
        } else {
            self.notified_after_close = true;
        }
    }

    fn write_result(
        &mut self,
        result_id: u32,
        result: NotificationResult,
        lease: Option<LocalMemoryLease>,
    ) {
        self.notify(
            ResultNotificationMessage {
                result_id,
                result: Some(result),
            }
            .into(),
            lease,
        );
    }

    /// Writes what a signal read gets. The invoker answers it itself, so it also generates the
    /// event of the result, when the read is recorded and the result can still reach the SDK.
    fn deliver_signal(
        &mut self,
        result_id: u32,
        record: Option<RecordLevel>,
        result: SignalResult,
        lease: Option<LocalMemoryLease>,
    ) {
        if let Some(level) = record
            && self.body.is_some()
        {
            self.effects
                .journal_event(Event::ResultReceived(ResultReceivedEvent {
                    attempt: self.attempt,
                    result_id,
                    result: recorded_signal(&result, level),
                }));
        }
        self.write_result(result_id, from_signal_result(result), lease);
    }

    fn close(&mut self) {
        debug!("Closing the runtime's side of the stream: silent for the inactivity timeout");
        self.body = None;
        self.closed_at = Some(Instant::now());
    }
}

fn merge(into: &mut LocalMemoryLease, lease: Option<LocalMemoryLease>) {
    if let Some(lease) = lease {
        into.merge(lease);
    }
}

/// The state the start message preloads, scope by scope, in one size limit.
struct Preload {
    state_map: Vec<start_message::StateEntry>,
    /// What is left of the size limit.
    remaining: usize,
    /// By scope number: whether the scope is partial. A scope that was not read is.
    partial: [bool; 5],
}

impl Preload {
    fn new(limit: usize) -> Self {
        Self {
            state_map: Vec::new(),
            remaining: limit,
            partial: [true; 5],
        }
    }

    /// Adds what `state` holds of `scope`, as far as the rest of the limit lets it, with the
    /// memory it takes in `lease`.
    async fn add<S, E>(
        &mut self,
        scope: StateScope,
        state: Option<EagerState<S>>,
        lease: &mut LocalMemoryLease,
    ) -> Result<(), InvokerError>
    where
        S: PinnableMemoryStream<Item = Result<(Bytes, Bytes, LocalMemoryLease), E>> + Send,
        E: InvocationReaderError,
    {
        let (partial, entries, entries_lease) =
            collect_eager_state(state, self.remaining, |(key, value)| {
                start_message::StateEntry {
                    scope: scope.into(),
                    key,
                    value: Some(proto::Value { content: value }),
                }
            })
            .await?;
        merge(lease, entries_lease);
        let used: usize = entries
            .iter()
            .map(|e| e.key.len() + e.value.as_ref().map_or(0, |v| v.content.len()))
            .sum();
        self.remaining = self.remaining.saturating_sub(used);
        self.state_map.extend(entries);
        self.partial[scope as usize] = partial;
        Ok(())
    }

    fn is_partial(&self, scope: StateScope) -> bool {
        self.partial[scope as usize]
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
        match scope.location(self.invocation_id, || self.service_id.clone()) {
            Some(ErStateLocation::UserObject(service_id)) => {
                self.reader
                    .read_state_entry_budgeted(&service_id, key, &mut self.budget)
                    .await
            }
            Some(ErStateLocation::Er(owner)) => {
                self.reader
                    .read_er_state_entry_budgeted(&owner, key, &mut self.budget)
                    .await
            }
            None => return Ok(None),
        }
        .map_err(InvokerError::from_state_reader)
    }

    async fn get_state_keys(
        &mut self,
        scope: ErStateScope,
    ) -> Result<(Vec<Bytes>, LocalMemoryLease), InvokerError> {
        match scope.location(self.invocation_id, || self.service_id.clone()) {
            Some(ErStateLocation::UserObject(service_id)) => {
                self.reader
                    .read_er_object_state_keys_budgeted(&service_id, &mut self.budget)
                    .await
            }
            Some(ErStateLocation::Er(owner)) => {
                self.reader
                    .read_er_state_keys_budgeted(&owner, &mut self.budget)
                    .await
            }
            None => return Ok((vec![], self.budget.empty_lease())),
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

/// Reads of the latest committed state, served to the attempt after the barrier. What is read
/// comes with the lease of the memory it takes, held until it is written to the stream.
trait ErReads {
    fn get_state(
        &mut self,
        scope: ErStateScope,
        key: &ByteString,
    ) -> impl Future<Output = Result<Option<(Bytes, LocalMemoryLease)>, InvokerError>>;
    fn get_state_keys(
        &mut self,
        scope: ErStateScope,
    ) -> impl Future<Output = Result<(Vec<Bytes>, LocalMemoryLease), InvokerError>>;
    fn read_signal(
        &mut self,
        name: &str,
        index: u32,
    ) -> impl Future<Output = Result<Option<(SignalResult, LocalMemoryLease)>, InvokerError>>;
}

/// Where the attempt writes the frames of the request body.
type BodySender = mpsc::UnboundedSender<Result<Frame<Bytes>, Infallible>>;

#[cfg(test)]
mod tests {
    use super::*;

    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::num::NonZeroUsize;
    use std::rc::Rc;

    use futures::FutureExt;
    use futures::future::join;
    use tokio::sync::mpsc::error::TryRecvError;
    use tokio_stream::wrappers::UnboundedReceiverStream;

    use restate_service_client::AssumeRoleCacheMode;
    use restate_types::config::ServiceClientOptions;
    use restate_types::invocation::{InvocationTargetType, ServiceType, VirtualObjectHandlerType};
    use restate_types::journal_events::{
        ActionRecordedEvent, Payload, RecordedAction, RecordedResult, SpanStartedEvent,
    };
    use restate_types::schema::invocation_target::InvocationTargetMetadata;
    use restate_types::schema::invocation_target::test_util::MockInvocationTargetResolver;

    use crate::explicit_recovery::{ErTaskEffect, ErTaskMessage};
    use crate::fair_channel;

    const TIMEOUT: Duration = Duration::from_secs(10);

    #[tokio::test]
    async fn preload_shares_one_limit_and_flags_each_scope() {
        let pool = LocalMemoryPool::unlimited();
        // A complete scope with these entries, or `None` for a scope that is not read.
        let state = |entries: Option<&[(&'static str, &'static str)]>| {
            entries.map(|entries| {
                let rows: Vec<Result<_, Infallible>> = entries
                    .iter()
                    .map(|(k, v)| {
                        Ok((
                            Bytes::from_static(k.as_bytes()),
                            Bytes::from_static(v.as_bytes()),
                            pool.empty_lease(),
                        ))
                    })
                    .collect();
                EagerState::new_complete(restate_memory::IgnorePinnableMemoryStream::new(
                    futures::stream::iter(rows),
                ))
            })
        };
        let mut lease = pool.empty_lease();
        let mut preload = Preload::new(10);

        // 6 bytes fit, and the scope is complete.
        preload
            .add(
                StateScope::SystemInvocation,
                state(Some(&[("abc", "def")])),
                &mut lease,
            )
            .await
            .unwrap();
        // Not read: partial.
        preload
            .add(StateScope::UserInvocation, state(None), &mut lease)
            .await
            .unwrap();
        // 6 more bytes do not fit in the 4 left: cut, so partial.
        preload
            .add(
                StateScope::SystemObject,
                state(Some(&[("ghi", "jkl")])),
                &mut lease,
            )
            .await
            .unwrap();
        // Empty and complete.
        preload
            .add(StateScope::UserObject, state(Some(&[])), &mut lease)
            .await
            .unwrap();

        assert_eq!(
            [
                StateScope::UserObject,
                StateScope::SystemObject,
                StateScope::UserInvocation,
                StateScope::SystemInvocation
            ]
            .map(|scope| preload.is_partial(scope)),
            [false, true, true, false]
        );
        assert_eq!(preload.remaining, 4);
        assert_eq!(
            preload
                .state_map
                .iter()
                .map(|e| (e.scope, e.key.clone()))
                .collect::<Vec<_>>(),
            vec![(
                StateScope::SystemInvocation as i32,
                Bytes::from_static(b"abc")
            )]
        );
    }

    /// The signals in storage, shared with the test.
    type Signals = Rc<RefCell<HashMap<(String, u32), SignalResult>>>;

    struct FakeReads {
        pool: LocalMemoryPool,
        signals: Signals,
    }

    impl ErReads for FakeReads {
        async fn get_state(
            &mut self,
            _: ErStateScope,
            _: &ByteString,
        ) -> Result<Option<(Bytes, LocalMemoryLease)>, InvokerError> {
            Ok(Some((
                Bytes::from_static(b"stored"),
                self.pool.empty_lease(),
            )))
        }
        async fn get_state_keys(
            &mut self,
            _: ErStateScope,
        ) -> Result<(Vec<Bytes>, LocalMemoryLease), InvokerError> {
            Ok((vec![], self.pool.empty_lease()))
        }
        async fn read_signal(
            &mut self,
            name: &str,
            index: u32,
        ) -> Result<Option<(SignalResult, LocalMemoryLease)>, InvokerError> {
            Ok(self
                .signals
                .borrow()
                .get(&(name.to_owned(), index))
                .cloned()
                .map(|result| (result, self.pool.empty_lease())))
        }
    }

    struct Harness {
        input: mpsc::UnboundedSender<Result<InputItem, InvokerError>>,
        notifications: mpsc::UnboundedSender<ErNotification>,
        effects: fair_channel::Receiver<ErTaskMessage>,
        body: mpsc::UnboundedReceiver<Result<Frame<Bytes>, Infallible>>,
        decoder: Decoder,
        signals: Signals,
    }

    impl Harness {
        fn send(&self, message: impl Into<Message>) {
            self.input
                .send(Ok(InputItem::Message(message.into())))
                .unwrap();
        }

        fn notify(&self, notification: ErNotification) {
            self.notifications.send(notification).unwrap();
        }

        async fn effect(&mut self) -> ErTaskEffect {
            self.effects.recv().await.effect
        }

        /// The next effect, which is a journal event the invoker generated.
        async fn journal_event(&mut self) -> Event {
            match self.effect().await {
                ErTaskEffect::JournalEvent(event) => *event,
                other => panic!("unexpected {other:?}"),
            }
        }

        fn no_effect(&mut self) -> bool {
            self.effects.recv().now_or_never().is_none()
        }

        /// The next message written to the SDK, `None` once the runtime closed its side.
        async fn written(&mut self) -> Option<Message> {
            loop {
                if let Some(message) = self.decoder.consume_next().unwrap() {
                    return Some(message);
                }
                let frame = self.body.recv().await?.unwrap();
                self.decoder.push(frame.into_data().unwrap());
            }
        }

        /// The next message written to the SDK is the result with this id.
        async fn written_result(&mut self) -> (u32, NotificationResult) {
            match self.written().await {
                Some(Message::ResultNotification(ResultNotificationMessage {
                    result_id,
                    result: Some(result),
                })) => (result_id, result),
                other => panic!("unexpected {other:?}"),
            }
        }
    }

    /// Runs `driver` against the loop of attempt 1 of a virtual object's exclusive handler.
    async fn with_attempt<F: Future<Output = ()>>(
        driver: impl FnOnce(Harness) -> F,
    ) -> ErTaskOutput {
        with_attempt_capacity(usize::MAX, driver).await
    }

    /// Like [`with_attempt`], with the given capacity of the effects queue.
    async fn with_attempt_capacity<F: Future<Output = ()>>(
        capacity: usize,
        driver: impl FnOnce(Harness) -> F,
    ) -> ErTaskOutput {
        let target = InvocationTarget::mock_virtual_object();
        let mut resolver = MockInvocationTargetResolver::default();
        resolver.add(
            "callee",
            ServiceType::VirtualObject,
            [(
                "h",
                InvocationTargetMetadata::mock(InvocationTargetType::VirtualObject(
                    VirtualObjectHandlerType::Exclusive,
                )),
            )],
        );
        let invocation_id = InvocationId::mock_generate(&target);
        let (input_tx, input_rx) = mpsc::unbounded_channel();
        let (notifications_tx, notifications_rx) = mpsc::unbounded_channel();
        let effects_rx = fair_channel::Receiver::default();
        let effects_tx = Rc::new(effects_rx.sender(NonZeroUsize::new(capacity).unwrap()));
        let (body_tx, body_rx) = mpsc::unbounded_channel();
        let signals = Signals::default();
        let mut task = ErTask::new(
            // Not used: the loop gets its stream from the test.
            ServiceClient::from_options(
                &ServiceClientOptions::default(),
                AssumeRoleCacheMode::None,
            )
            .unwrap(),
            Live::from_value(resolver),
            invocation_id,
            target,
            1,
            None,
            None,
            TIMEOUT,
            TIMEOUT,
            usize::MAX,
            usize::MAX,
            EffectSink {
                tx: effects_tx,
                invocation_id,
                fencing_token: 0,
            },
            notifications_rx,
        );
        // What the handshake leaves: the runtime's side of the stream, open.
        task.body = Some(body_tx);
        let mut reads = FakeReads {
            pool: LocalMemoryPool::unlimited(),
            signals: Rc::clone(&signals),
        };
        let harness = Harness {
            input: input_tx,
            notifications: notifications_tx,
            effects: effects_rx,
            body: body_rx,
            decoder: Decoder::new(usize::MAX),
            signals,
        };
        let (output, ()) = join(
            async move {
                task.bidi_stream_loop(&mut UnboundedReceiverStream::new(input_rx), &mut reads)
                    .await
            },
            driver(harness),
        )
        .await;
        output
    }

    fn call(service_name: &str, id: u32) -> proto::CallActionMessage {
        proto::CallActionMessage {
            service_name: service_name.into(),
            handler_name: "h".into(),
            key: "k".into(),
            invocation_id_result_id: id,
            result_id: id + 1,
            ..Default::default()
        }
    }

    fn set_state(result_id: u32) -> proto::SetStateActionMessage {
        proto::SetStateActionMessage {
            scope: proto::StateScope::UserInvocation.into(),
            key: Bytes::from_static(b"k"),
            value: Some(proto::Value {
                content: Bytes::from_static(b"v"),
            }),
            result_id,
            ..Default::default()
        }
    }

    fn end() -> proto::EndMessage {
        proto::EndMessage {
            output: Some(proto::end_message::Output::Value(proto::Value::default())),
        }
    }

    /// A call, its id; then silence: the runtime closes, everything was processed, the call's
    /// result is outstanding: suspend, reporting the forwards taken.
    #[tokio::test(start_paused = true)]
    async fn silence_then_suspend() {
        let output = with_attempt(|mut h| async move {
            h.send(call("callee", 1));
            assert!(matches!(h.effect().await, ErTaskEffect::Action(_)));
            h.notify(ErNotification::Applied);
            assert_eq!(h.written_result().await.0, 1);
            // A result for an id the attempt did not send: counted, not delivered.
            h.notify(ErNotification::Result {
                result_id: 99,
                result: ResponseResult::Success(Bytes::new()),
            });
            // Silent for the inactivity timeout: the runtime closes its side.
            assert!(h.written().await.is_none());
            h.send(proto::ShutdownMessage {
                processed_notifications: 1,
            });
        })
        .await;
        assert!(
            matches!(
                output,
                ErTaskOutput::Suspend {
                    received_notifications: 1
                }
            ),
            "{output:?}"
        );
    }

    /// An action after the close crossed the shutdown (rule 4): it is still proposed, then
    /// restart. Then the restarts under rule 5 and rule 1.
    #[tokio::test(start_paused = true)]
    async fn restarts() {
        let output = with_attempt(|mut h| async move {
            h.send(call("callee", 1));
            h.effect().await;
            h.notify(ErNotification::Applied);
            h.written().await.unwrap();
            assert!(h.written().await.is_none());
            h.send(set_state(0));
            assert!(matches!(h.effect().await, ErTaskEffect::Action(_)));
            h.send(proto::ShutdownMessage {
                processed_notifications: 1,
            });
        })
        .await;
        assert!(matches!(output, ErTaskOutput::Restart), "{output:?}");

        // Only a span, then silence with nothing to wait for.
        let output = with_attempt(|mut h| async move {
            h.send(proto::SpanStartActionMessage {
                span_id: 1,
                ..Default::default()
            });
            h.journal_event().await;
            assert!(h.written().await.is_none());
            h.send(proto::ShutdownMessage::default());
        })
        .await;
        assert!(matches!(output, ErTaskOutput::Restart), "{output:?}");

        // A shutdown the runtime did not ask for.
        let output = with_attempt(|h| async move {
            h.send(proto::ShutdownMessage::default());
        })
        .await;
        assert!(matches!(output, ErTaskOutput::Restart), "{output:?}");
    }

    /// While the main loop hasn't taken the queued effects, the attempt reads nothing more from
    /// the SDK, and not reading isn't silence.
    #[tokio::test(start_paused = true)]
    async fn full_queue_pauses_reading() {
        let output = with_attempt_capacity(1, |mut h| async move {
            h.send(set_state(0));
            h.send(set_state(0));
            tokio::time::sleep(TIMEOUT * 2).await;
            h.effect().await;
            assert!(h.no_effect());
            assert!(matches!(h.body.try_recv(), Err(TryRecvError::Empty)));
            h.effect().await;
            h.send(end());
        })
        .await;
        assert!(matches!(output, ErTaskOutput::End(_)), "{output:?}");
    }

    /// A read after a write waits for the write to be applied, and nothing the SDK sent after
    /// the read is proposed before the read's result. Only actions are acked: a span between
    /// them takes no ack.
    #[tokio::test(start_paused = true)]
    async fn read_waits_for_applied() {
        let output = with_attempt(|mut h| async move {
            h.send(set_state(1));
            assert!(matches!(h.effect().await, ErTaskEffect::Action(_)));
            h.send(proto::SpanStartActionMessage {
                span_id: 1,
                name: "thinking".into(),
                ..Default::default()
            });
            assert!(matches!(
                h.journal_event().await,
                Event::SpanStarted(SpanStartedEvent {
                    attempt: 1,
                    span_id: 1,
                    ..
                })
            ));
            h.send(set_state(2));
            assert!(matches!(h.effect().await, ErTaskEffect::Action(_)));
            h.send(proto::GetStateActionMessage {
                scope: proto::StateScope::UserInvocation.into(),
                key: Bytes::from_static(b"k"),
                result_id: 3,
                ..Default::default()
            });
            h.send(set_state(4));
            // Neither a result nor the third write while the first two are not applied.
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(h.no_effect());
            assert!(h.decoder.consume_next().unwrap().is_none());
            assert!(h.body.try_recv().is_err());

            // The first ack is for the first write, the second for the second: then the read.
            h.notify(ErNotification::Applied);
            assert_eq!(h.written_result().await.0, 1);
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(h.no_effect() && h.body.try_recv().is_err());
            h.notify(ErNotification::Applied);
            assert_eq!(h.written_result().await.0, 2);
            assert!(matches!(
                h.written_result().await,
                (3, NotificationResult::Value(_))
            ));
            assert!(matches!(h.effect().await, ErTaskEffect::Action(_)));
            h.send(end());
        })
        .await;
        // The last message wins: the attempt ends with the output.
        assert!(
            matches!(output, ErTaskOutput::End(ResponseResult::Success(_))),
            "{output:?}"
        );
    }

    /// A recorded signal read is proposed for the journal and waits; when the signal arrives its
    /// value is read from storage, delivered, and its result recorded at the read's level. A
    /// call to a target that cannot be invoked is answered by the invoker, once what came
    /// before is applied.
    #[tokio::test(start_paused = true)]
    async fn signals_and_calls_the_invoker_answers() {
        let output = with_attempt(|mut h| async move {
            h.send(proto::ReadSignalActionMessage {
                signal_name: "s".into(),
                result_id: 1,
                record: proto::RecordLevel::RecordSummary.into(),
                ..Default::default()
            });
            assert!(matches!(
                h.journal_event().await,
                Event::ActionRecorded(ActionRecordedEvent {
                    attempt: 1,
                    action: RecordedAction::ReadSignal { result_id: 1, .. }
                })
            ));
            // A signal nobody reads is only counted. The one the read waits for is read from
            // storage when its notification comes.
            h.notify(ErNotification::Signal {
                name: "other".into(),
                index: 0,
            });
            h.signals.borrow_mut().insert(
                ("s".to_owned(), 0),
                SignalResult::Success(Bytes::from_static(b"yes")),
            );
            h.notify(ErNotification::Signal {
                name: "s".into(),
                index: 0,
            });
            assert!(matches!(
                h.journal_event().await,
                Event::ResultReceived(ResultReceivedEvent {
                    attempt: 1,
                    result_id: 1,
                    result: RecordedResult::Value(Payload::Summary { length: 3 }),
                })
            ));
            assert!(matches!(
                h.written_result().await,
                (1, NotificationResult::Value(_))
            ));
            // Already there, and not recorded: served at once, nothing proposed.
            h.send(proto::ReadSignalActionMessage {
                signal_name: "s".into(),
                result_id: 2,
                ..Default::default()
            });
            assert_eq!(h.written_result().await.0, 2);
            assert!(h.no_effect());

            // D22. Recorded: the call's event and its result's, and no action. The id and the
            // failure wait for the write before them.
            h.send(set_state(0));
            assert!(matches!(h.effect().await, ErTaskEffect::Action(_)));
            h.send(call("unknown", 3));
            assert!(matches!(
                h.journal_event().await,
                Event::ActionRecorded(ActionRecordedEvent {
                    action: RecordedAction::Call {
                        result_id: Some(4),
                        ..
                    },
                    ..
                })
            ));
            assert!(matches!(
                h.journal_event().await,
                Event::ResultReceived(ResultReceivedEvent {
                    result_id: 4,
                    result: RecordedResult::Failure(_),
                    ..
                })
            ));
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(h.body.try_recv().is_err());
            h.notify(ErNotification::Applied);
            assert!(matches!(
                h.written_result().await,
                (3, NotificationResult::InvocationId(_))
            ));
            assert!(matches!(
                h.written_result().await,
                (4, NotificationResult::Failure(_))
            ));
            // Not recorded, nothing before it to apply: answered at once, nothing proposed.
            h.send(proto::CallActionMessage {
                record: proto::RecordLevel::RecordNone.into(),
                ..call("unknown", 5)
            });
            assert_eq!(h.written_result().await.0, 5);
            assert_eq!(h.written_result().await.0, 6);
            assert!(h.no_effect());
            h.send(end());
        })
        .await;
        assert!(matches!(output, ErTaskOutput::End(_)), "{output:?}");
    }
}
