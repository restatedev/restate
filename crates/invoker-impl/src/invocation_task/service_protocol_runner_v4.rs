// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::NonZeroUsize;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use futures::{Stream, StreamExt};
use gardal::futures::StreamExt as GardalStreamExt;
use http::uri::PathAndQuery;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use metrics::{Counter, counter};
use opentelemetry::KeyValue;
use opentelemetry::trace::{Span, SpanContext, Status, TraceFlags};
use prost::Message as ProstMessage;
use tokio::sync::mpsc;
use tracing::{debug, trace, warn};

use restate_errors::warn_it;
use restate_memory::{LendableMemoryPool, LocalMemoryLease, LocalMemoryPool, PinnableMemoryStream};
use restate_service_client::{Endpoint, Method, Parts, Request};
use restate_service_protocol::codec::ProtobufRawEntryCodec;
use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
use restate_service_protocol_v4::message_codec::{
    Decoder, Encoder, EncodingError, Message, MessageHeader, MessageType, ServiceWireDecoder,
    StateEntry, proto,
};
use restate_service_protocol_v4::proto_lite;
use restate_tracing_instrumentation::ServiceSpan;
use restate_types::Scope;
use restate_types::errors::{GenericError, InvocationError};
use restate_types::identifiers::{DeploymentId, EntryIndex, InvocationId};
use restate_types::invocation::{
    DeploymentAffinityPolicy, Header, InvocationTarget, InvocationTargetType,
    ServiceInvocationSpanContext, ServiceType, SpanRelation,
};
use restate_types::journal;
use restate_types::journal_v2::command::{CallRequest, InputCommand};
use restate_types::journal_v2::raw::{
    CallOrSendMetadata, RawCommand, RawCommandSpecificMetadata, RawEntry, RawNotification,
};
use restate_types::journal_v2::{
    CommandIndex, CommandType, Entry, EntryMetadata, EntryType, RunCommand, RunCompletion,
    RunResult, SleepCommand, UnresolvedFuture,
};
use restate_types::limit_key::LimitKey;
use restate_types::schema::deployment::{Deployment, DeploymentType, ProtocolType};
use restate_types::schema::invocation_target::{
    DeploymentStatus, InvocationTargetResolver, StatePreloadPolicy,
};
use restate_types::service_protocol::ServiceProtocolVersion;
use restate_util_string::{ReString, RestateString, RestrictedValue, StringLike, ToReString};
use restate_worker_api::invoker::JournalMetadata;
use restate_worker_api::invoker::invocation_reader::{
    EagerState, InvocationReader, InvocationReaderError, InvocationReaderTransaction, JournalEntry,
    JournalKind,
};

use crate::error::{
    CommandPreconditionError, InvocationErrorRelatedCommandV2, InvokerError,
    RequestedErrorBehavior, SdkInvocationErrorV2,
};
use crate::invocation_task::{
    InvocationTask, InvocationTaskOutputInner, InvokerBodySender, InvokerBodyType,
    RequestStreamEnd, ResponseChunk, ResponseStream, TerminalLoopState, X_RESTATE_SERVER,
    collect_eager_state, invocation_id_to_header_value, leased_frame, new_invoker_body,
    retry_after, service_protocol_version_to_header_value,
};
use crate::metric_definitions::{
    INVOKER_CLIENT_REQUESTS, INVOKER_RECEIVED_BYTES, INVOKER_SENT_BYTES,
};
use crate::pending_work::Tracked;
use crate::{Notification, shortcircuit};

///  Provides the value of the invocation id
const INVOCATION_ID_HEADER_NAME: HeaderName = HeaderName::from_static("x-restate-invocation-id");
const SERVICE_KEY_HEADER_NAME: HeaderName = HeaderName::from_static("x-restate-service-key");

const GATEWAY_ERRORS_CODES: [StatusCode; 2] =
    [StatusCode::BAD_GATEWAY, StatusCode::GATEWAY_TIMEOUT];

const RATE_LIMITED_CODES: [StatusCode; 2] = [
    StatusCode::SERVICE_UNAVAILABLE,
    StatusCode::TOO_MANY_REQUESTS,
];

/// Runs the interaction between the server and the service endpoint.
pub struct ServiceProtocolRunner<'a, Schemas> {
    invocation_task: &'a mut InvocationTask<Schemas>,

    service_protocol_version: ServiceProtocolVersion,

    // Encoder/Decoder
    encoder: Encoder,

    // task state
    command_index: CommandIndex,

    /// Deployment running this attempt, used to resolve calls with a deployment affinity.
    deployment_id: DeploymentId,
    deployment_type_str: &'static str,

    max_awaited_future_depth: usize,
}

impl<'a, Schemas> ServiceProtocolRunner<'a, Schemas>
where
    Schemas: InvocationTargetResolver,
{
    pub fn new(
        invocation_task: &'a mut InvocationTask<Schemas>,
        service_protocol_version: ServiceProtocolVersion,
        deployment: &Deployment,
        max_awaited_future_depth: usize,
    ) -> Self {
        let encoder = Encoder::new(service_protocol_version);

        Self {
            invocation_task,
            service_protocol_version,
            encoder,
            command_index: 0,
            deployment_id: deployment.id,
            deployment_type_str: deployment.ty.as_static_str(),
            max_awaited_future_depth,
        }
    }

    /// How often to release excess outbound budget capacity during the bidi-stream phase.
    const BUDGET_RELEASE_INTERVAL: Duration = Duration::from_secs(5);

    /// Run the service protocol interaction. `state_read` is `Some` to preload state upfront per
    /// its config, or `None` for fully lazy state.
    pub async fn run<Txn, IR>(
        mut self,
        txn: Txn,
        journal_metadata: JournalMetadata,
        state_read: Option<StatePreloadPolicy>,
        deployment: Deployment,
        invocation_reader: IR,
        outbound_budget: &mut LendableMemoryPool,
    ) -> TerminalLoopState<()>
    where
        Txn: InvocationReaderTransaction,
        IR: InvocationReader,
    {
        let mut attempt_span = restate_tracing_instrumentation::create_invocation_attempt_span(
            &self.invocation_task.invocation_id,
            &self.invocation_task.invocation_target,
            deployment.id,
            &deployment.address_display(),
            self.service_protocol_version,
            // The attempt span has as parent the invocation start span created by the PP.
            &journal_metadata.span_context,
        );

        // Figure out the protocol type. Force RequestResponse if inactivity_timeout is zero
        let protocol_type = if self.invocation_task.inactivity_timeout.is_zero() {
            ProtocolType::RequestResponse
        } else {
            deployment.ty.protocol_type()
        };

        // Close the invoker_rx in case it's request response, this avoids further buffering of messages in this channel.
        if protocol_type == ProtocolType::RequestResponse {
            self.invocation_task.invoker_rx.close();
        }

        let path: PathAndQuery = format!(
            "/invoke/{}/{}",
            self.invocation_task.invocation_target.service_name(),
            self.invocation_task.invocation_target.handler_name()
        )
        .try_into()
        .expect("must be able to build a valid invocation path");

        debug!(
            restate.invocation.id = %self.invocation_task.invocation_id,
            deployment.address = %deployment.address_display(),
            deployment.service_protocol_version = %self.service_protocol_version.as_repr(),
            path = %path,
            "Executing invocation at deployment"
        );

        let deployment_id = deployment.id;
        let deployment_type_str = deployment.ty.as_static_str();
        // Prepare the request
        let (http_stream_tx, request) = Self::prepare_request(
            path,
            deployment,
            self.service_protocol_version,
            &self.invocation_task.invocation_id,
            attempt_span.span_context(),
            self.invocation_task.invocation_target.key(),
        );

        // Release connection-setup storage when headers arrive instead of retaining
        // space for the large response future throughout body streaming.
        let http_stream_rx =
            ResponseStream::new(Box::pin(self.invocation_task.client.call(request)));

        let mut decoder_stream = std::pin::pin!(
            DecoderStream::new(
                http_stream_rx,
                self.service_protocol_version,
                self.invocation_task.message_size_warning,
                self.invocation_task.message_size_limit,
                deployment_type_str,
            )
            .throttle(self.invocation_task.action_token_bucket.take())
        );

        let result = self
            .run_inner(
                txn,
                protocol_type,
                journal_metadata,
                state_read,
                http_stream_tx,
                &mut decoder_stream,
                invocation_reader,
                outbound_budget,
                &mut attempt_span,
            )
            .await;

        // After successful termination decoder should
        // not have any remaining buffer
        if result.is_closed() || result.is_suspend() {
            // Sanity check of the stream decoder
            if decoder_stream.inner().has_remaining() {
                warn_it!(
                    InvokerError::WriteAfterEndOfStream,
                    restate.invocation.id = %self.invocation_task.invocation_id,
                    deployment.id = %deployment_id,
                    deployment.service_protocol_version = %self.service_protocol_version.as_repr(),
                    "The read buffer is non empty after the stream has been closed."
                );
            }
        }

        let mut inner_stream = decoder_stream.inner_pin_mut().project().inner;

        if tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match inner_stream.next().await {
                    None => break,
                    Some(Ok(_)) => {}
                    Some(Err(err)) => {
                        debug!(%err, "Error while draining invocation response stream");
                        break;
                    }
                }
            }
        })
        .await
        .is_err()
        {
            warn!(
                restate.invocation.id = %self.invocation_task.invocation_id,
                deployment.id = %deployment_id,
                deployment.service_protocol_version = %self.service_protocol_version.as_repr(),
                "Response stream draining timeout!"
            );
        }

        // End attempt span
        match &result {
            TerminalLoopState::Closed => {
                attempt_span.set_status(Status::Ok);
            }

            TerminalLoopState::SuspendedV2(_) | TerminalLoopState::SuspendedV3(_) => {
                attempt_span.add_event(
                    restate_tracing_instrumentation::semconv::event::RESTATE_INVOCATION_LIFECYCLE_SUSPENDED,
                    vec![],
                );
                attempt_span.set_status(Status::Unset);
            }
            TerminalLoopState::Failed(_) => {
                attempt_span.set_status(Status::Error {
                    description: "transient failure".into(),
                });
            }
            TerminalLoopState::ShouldYield(_) => {
                attempt_span.add_event(
                    restate_tracing_instrumentation::semconv::event::RESTATE_INVOCATION_LIFECYCLE_YIELDED,
                    vec![],
                );
                attempt_span.set_status(Status::Unset);
            }
            _ => {}
        }

        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_inner<Txn, S, IR>(
        &mut self,
        mut txn: Txn,
        protocol_type: ProtocolType,
        journal_metadata: JournalMetadata,
        state_read: Option<StatePreloadPolicy>,
        mut http_stream_tx: InvokerBodySender,
        decoder_stream: &mut S,
        mut invocation_reader: IR,
        outbound_budget: &mut LendableMemoryPool,
        attempt_span: &mut ServiceSpan,
    ) -> TerminalLoopState<()>
    where
        Txn: InvocationReaderTransaction,
        S: Stream<Item = Result<DecoderStreamItem, InvokerError>> + Unpin,
        IR: InvocationReader,
    {
        let journal_size = journal_metadata.length;
        // === Replay phase (transaction alive) ===
        // The transaction holds a storage snapshot, and a long-lived snapshot keeps compaction
        // from dropping obsolete data. How long the replay takes depends on the deployment
        // reading the request body, so the phase needs an upper bound.
        let replay_timeout = self.invocation_task.replay_timeout;
        let replay_phase = async {
            // Read state for the START message. `Eager` preloads the full state; a lazy default with
            // a whitelist preloads only those keys. Both return the same `EagerState` stream type, so
            // the collection (inside `write_start`) is uniform.
            // Budget-gated: each entry takes a lease from the outbound budget.
            // Only keyed targets have state to preload; resolve (and clone) the ServiceId here, and
            // skip the read entirely when the target is not keyed.
            let state = if let Some(policy) = &state_read
                && let Some(service_id) =
                    self.invocation_task.invocation_target.as_keyed_service_id()
            {
                let budget = outbound_budget.claim().await;
                Some(shortcircuit!(
                    txn.read_state_budgeted(&service_id, policy, budget)
                        .map_err(InvokerError::from_state_reader)
                ))
            } else {
                None
            };

            // Send start message with the collected state (its merged lease travels with the frame)
            shortcircuit!(
                self.write_start(
                    &mut http_stream_tx,
                    journal_size,
                    state,
                    self.invocation_task.retry_count_since_last_stored_entry,
                    journal_metadata.last_modification_date.elapsed(),
                    journal_metadata.random_seed
                )
                .await
            );

            // Read journal stream from storage and execute the replay.
            // Budget-gated: each entry acquires a lease before it's sent.
            // Claimed first: the transaction can't be borrowed across the wait.
            let budget = outbound_budget.claim().await;
            let journal_stream = shortcircuit!(
                txn.read_journal_budgeted(
                    &self.invocation_task.invocation_id,
                    journal_size,
                    journal_metadata.journal_kind,
                    budget,
                )
                .map_err(InvokerError::from_journal_reader)
            );
            shortcircuit!(
                self.replay_loop(
                    &mut http_stream_tx,
                    decoder_stream,
                    journal_stream,
                    journal_metadata.length
                )
                .await
            );
            TerminalLoopState::Continue(())
        };
        match tokio::time::timeout(replay_timeout, replay_phase).await {
            Ok(replay_result) => shortcircuit!(replay_result),
            Err(_) => {
                warn!("Replay timeout fired, going to fail the invocation attempt");
                return TerminalLoopState::Failed(InvokerError::ReplayTimeoutFired(
                    replay_timeout.into(),
                ));
            }
        }
        // === End replay phase - streams dropped, transaction can be dropped ===

        // Transaction dropped - RocksDB snapshot released!
        drop(txn);

        // Nothing lends the budget after the replay phase.
        let outbound_budget = outbound_budget.claim().await.into_mut();

        // Release excess local capacity accumulated during replay back to the
        // global pool before entering the bidi stream phase.
        outbound_budget.release_excess();

        // If we have the invoker_rx and the protocol type is bidi stream,
        // then we can use the bidi_stream loop reading the invoker_rx and the http_stream_rx
        if protocol_type == ProtocolType::BidiStream {
            trace!("Protocol is in bidi stream mode, will now start the send/receive loop");
            shortcircuit!(
                self.bidi_stream_loop(
                    http_stream_tx,
                    decoder_stream,
                    &mut invocation_reader,
                    // The bidi stream loop will never read from a journal v1 as it will be migrated
                    // by the time the bidi stream loop needs to read notifications from it.
                    // todo remove once we drop support for journal v1
                    JournalKind::V2,
                    journal_size,
                    outbound_budget,
                    attempt_span
                )
                .await
            );
        } else {
            trace!(
                "Protocol is not in bidi stream mode, will now drop the sender side of the request"
            );
            self.invocation_task.request_stream_end = RequestStreamEnd::RequestResponse;
            // Drop the http_stream_tx.
            // This is required in HTTP/1.1 to let the deployment send the headers back
            drop(http_stream_tx)
        }

        // We don't have the invoker_rx, so we simply consume the response
        trace!("Sender side of the request has been dropped, now processing the response");

        self.response_stream_loop(
            decoder_stream,
            &mut invocation_reader,
            outbound_budget,
            attempt_span,
        )
        .await
    }

    fn prepare_request(
        path: PathAndQuery,
        deployment_metadata: Deployment,
        service_protocol_version: ServiceProtocolVersion,
        invocation_id: &InvocationId,
        parent_span_context: &SpanContext,
        service_key: Option<&ByteString>,
    ) -> (InvokerBodySender, Request<InvokerBodyType>) {
        // Use an unbounded channel: backpressure is provided by the memory budget
        // (each frame's Bytes embeds a LocalMemoryLease via from_owner) rather than
        // channel capacity.
        let (http_stream_tx, http_stream_rx) = mpsc::unbounded_channel();
        let req_body = new_invoker_body(http_stream_rx);

        let service_protocol_header_value =
            service_protocol_version_to_header_value(service_protocol_version);

        let invocation_id_header_value = invocation_id_to_header_value(invocation_id);

        let mut headers = HeaderMap::from_iter([
            (
                http::header::CONTENT_TYPE,
                service_protocol_header_value.clone(),
            ),
            (http::header::ACCEPT, service_protocol_header_value),
            (INVOCATION_ID_HEADER_NAME, invocation_id_header_value),
        ]);
        if let Some(service_key) = service_key
            && let Ok(service_key_header) =
                HeaderValue::from_str(urlencoding::encode(service_key.as_str()).as_str())
        {
            headers.insert(SERVICE_KEY_HEADER_NAME, service_key_header);
        }

        // Inject OpenTelemetry context into the headers so the SDK sees the
        // per-attempt span as its parent.
        if parent_span_context.is_valid() {
            const SUPPORTED_VERSION: u8 = 0;
            let header_value = format!(
                "{:02x}-{}-{}-{:02x}",
                SUPPORTED_VERSION,
                parent_span_context.trace_id(),
                parent_span_context.span_id(),
                parent_span_context.trace_flags() & TraceFlags::SAMPLED
            );
            if let Ok(header_value) = HeaderValue::try_from(header_value) {
                headers.insert("traceparent", header_value);
            }
            if let Ok(tracestate) =
                HeaderValue::from_str(parent_span_context.trace_state().header().as_ref())
            {
                headers.insert("tracestate", tracestate);
            }
        }

        let address = match deployment_metadata.ty {
            DeploymentType::Lambda {
                arn,
                assume_role_arn,
                compression,
            } => Endpoint::Lambda(arn, assume_role_arn, compression),
            DeploymentType::Http {
                address,
                http_version,
                auth,
                ..
            } => Endpoint::Http(address, Some(http_version), auth),
        };

        headers.extend(deployment_metadata.additional_headers);

        let mut request_parts = Parts::new(Method::Post, address, path, headers);
        if let Some(service_key) = service_key {
            request_parts = request_parts.with_request_identity_sub_field(service_key.clone());
        }

        (http_stream_tx, Request::new(request_parts, req_body))
    }

    // --- Loops

    /// This loop concurrently pushes journal entries and waits for the response headers and end of replay.
    async fn replay_loop<JournalStream, S, E>(
        &mut self,
        http_stream_tx: &mut InvokerBodySender,
        http_stream_rx: &mut S,
        journal_stream: JournalStream,
        expected_entries_count: u32,
    ) -> TerminalLoopState<()>
    where
        JournalStream: Stream<Item = Result<(JournalEntry, LocalMemoryLease), E>> + Unpin,
        S: Stream<Item = Result<DecoderStreamItem, InvokerError>> + Unpin,
        E: InvocationReaderError,
    {
        let mut journal_stream = journal_stream.fuse();
        let mut got_headers = false;
        let mut sent_entries = 0;

        loop {
            tokio::select! {
                got_headers_res = http_stream_rx.next(), if !got_headers => {
                    // The reason we want to poll headers in this function is
                    // to exit early in case an error is returned during replays.
                    got_headers = true;
                    match shortcircuit!(got_headers_res.transpose()) {
                        None => {
                            return TerminalLoopState::Failed(InvokerError::SdkV2(SdkInvocationErrorV2::unknown()))
                        },
                        Some(DecoderStreamItem::Parts(headers)) => {
                            shortcircuit!(self.handle_response_headers(headers));
                        }
                        Some(DecoderStreamItem::Message(_, _)) => {
                            panic!("Unexpected poll after the headers have been resolved already")
                        }
                    }
                },
                opt_je = journal_stream.next() => {
                    match opt_je {
                        Some(Ok((JournalEntry::JournalV2(entry), lease))) => {
                            sent_entries += 1;
                            shortcircuit!(self.write_entry_with_lease(http_stream_tx, entry.inner, Some(lease)));
                        }
                        Some(Ok((JournalEntry::JournalV1(old_entry), lease))) => {
                            sent_entries += 1;
                            if let journal::Entry::Input(input_entry) = shortcircuit!(old_entry.deserialize_entry::<ProtobufRawEntryCodec>()) {
                                shortcircuit!(self.write_entry_with_lease(
                                    http_stream_tx,
                                    Entry::Command(InputCommand {
                                        headers: input_entry.headers,
                                        payload: input_entry.value,
                                        name: Default::default()
                                    }.into()).encode::<ServiceProtocolV4Codec>(),
                                    Some(lease),
                                ));
                            } else {
                                panic!("This is unexpected, when an entry is stored with journal v1, only input entry is allowed!")
                            }
                        },
                        Some(Ok((JournalEntry::JournalV1Completion(_), _))) => {
                            panic!("Unexpected JournalV1Completion during replay: completion arrived before entry was stored")
                        }
                        Some(Err(e)) => {
                            return TerminalLoopState::from(
                                Err::<(), _>(InvokerError::from_journal_reader(e)),
                            );
                        }
                        None => {
                            // Let's verify if we sent all the entries we promised, otherwise the stream will hang in a bad way!
                            if sent_entries < expected_entries_count {
                                return TerminalLoopState::Failed(InvokerError::UnexpectedEntryCount {
                                    actual: sent_entries,
                                    expected: expected_entries_count,
                                })
                            }

                            // No need to wait for the headers to continue
                            trace!("Finished to replay the journal");
                            return TerminalLoopState::Continue(())
                        }
                    }
                }
            }
        }
    }

    /// This loop concurrently reads the http response stream and journal completions from the invoker.
    #[allow(clippy::too_many_arguments)]
    async fn bidi_stream_loop<S, IR>(
        &mut self,
        mut http_stream_tx: InvokerBodySender,
        http_stream_rx: &mut S,
        invocation_reader: &mut IR,
        journal_kind: JournalKind,
        replayed_journal_length: EntryIndex,
        outbound_budget: &mut LocalMemoryPool,
        attempt_span: &mut ServiceSpan,
    ) -> TerminalLoopState<()>
    where
        S: Stream<Item = Result<DecoderStreamItem, InvokerError>> + Unpin,
        IR: InvocationReader,
    {
        let mut release_interval = tokio::time::interval(Self::BUDGET_RELEASE_INTERVAL);
        release_interval.tick().await; // consume initial immediate tick
        let mut inactivity_timeout =
            std::pin::pin!(tokio::time::sleep(self.invocation_task.inactivity_timeout));
        let mut was_full = false;
        loop {
            // Stop reading from the deployment while the invoker hasn't caught up.
            let has_capacity = self.invocation_task.invoker_tx.has_capacity();
            if was_full && has_capacity {
                // Give the deployment a full inactivity window once we can read again.
                inactivity_timeout
                    .as_mut()
                    .reset(tokio::time::Instant::now() + self.invocation_task.inactivity_timeout);
            }
            was_full = !has_capacity;

            tokio::select! {
                opt_completion = self.invocation_task.invoker_rx.recv() => {
                    let Some(Tracked { value: notification, _guard }) = opt_completion else {
                        // The invoker stopped forwarding notifications. Close the request stream.
                        self.invocation_task.request_stream_end = RequestStreamEnd::ClosedByInvoker;
                        return TerminalLoopState::Continue(());
                    };
                    match notification {
                        Notification::Entry(entry_index) if entry_index < replayed_journal_length => {
                            // The entry was already part of the replayed journal prefix, sending it
                            // again would deliver the same notification twice to the SDK.
                            //
                            // This happens because the invocation state machine starts forwarding
                            // notifications as soon as the attempt is started, while this task reads
                            // the journal metadata (and thus fixes the replay prefix) a bit later.
                            // Any entry appended in between is both replayed and forwarded.
                            debug!(
                                restate.journal.index = entry_index,
                                "Ignoring notification for an entry that was already replayed"
                            );
                        }
                        Notification::Entry(entry_index) => {
                            trace!(restate.journal.index = entry_index, "Reading entry from storage");
                            let (journal_entry, lease) = shortcircuit!(
                                invocation_reader
                                    .read_journal_entry_budgeted(
                                        &self.invocation_task.invocation_id,
                                        entry_index,
                                        journal_kind,
                                        outbound_budget,
                                    )
                                    .await
                                    .map_err(InvokerError::from_journal_reader)
                                    .and_then(|opt| opt.ok_or_else(|| InvokerError::JournalReader(
                                        anyhow::anyhow!(
                                            "journal entry {entry_index} not found for notification read"
                                        ),
                                    )))
                            );
                            let raw_entry = match journal_entry {
                                JournalEntry::JournalV2(stored) => stored.inner,
                                other => {
                                    panic!("v4+ protocol runner expected JournalV2 entry but got {other:?}")
                                }
                            };
                            trace!("Sending the entry to the wire");
                            shortcircuit!(self.write_entry_with_lease(&mut http_stream_tx, raw_entry, Some(lease)));
                        }
                        Notification::CommandAck(entry_index) => {
                            trace!("Sending the ack to the wire");
                            shortcircuit!(self.write(&mut http_stream_tx, Message::new_command_ack(entry_index)));
                        },
                        Notification::ProposeRunCompletionAck(completion_id) => {
                            trace!("Sending ProposeRunCompletionAck to the wire");
                            shortcircuit!(self.write(&mut http_stream_tx, Message::new_propose_run_completion_ack(completion_id)));
                        },
                    }

                    inactivity_timeout.as_mut().reset(tokio::time::Instant::now() + self.invocation_task.inactivity_timeout);
                },
                chunk = http_stream_rx.next(), if has_capacity => {
                    match shortcircuit!(chunk.transpose()) {
                        None => {
                            return TerminalLoopState::Failed(InvokerError::SdkV2(SdkInvocationErrorV2::unknown()));
                        }
                        Some(DecoderStreamItem::Parts(parts)) => shortcircuit!(self.handle_response_headers(parts)),
                        Some(DecoderStreamItem::Message(message_header, message)) => {
                            shortcircuit!(self.handle_message(
                                message_header,
                                message,
                                Some(&mut http_stream_tx),
                                invocation_reader,
                                outbound_budget,
                                attempt_span,
                            ).await);
                        }
                    }

                    inactivity_timeout.as_mut().reset(tokio::time::Instant::now() + self.invocation_task.inactivity_timeout);
                },
                _ = self.invocation_task.invoker_tx.capacity(), if !has_capacity => {},
                _ = release_interval.tick() => {
                    outbound_budget.release_excess();
                },
                // If this select started with a full queue, let the capacity branch
                // return to the loop and reset the timer before checking expiry.
                _ = &mut inactivity_timeout, if has_capacity => {
                    if self.invocation_task.pending_work.any() {
                        trace!("Restate is behind the deployment, deferring the inactivity timeout");
                        inactivity_timeout.as_mut().reset(tokio::time::Instant::now() + self.invocation_task.inactivity_timeout);
                    } else {
                        debug!("Inactivity detected, going to suspend invocation");
                        self.invocation_task.request_stream_end = RequestStreamEnd::InactivityTimeout;
                        // Dropping the request sender lets the deployment suspend.
                        return TerminalLoopState::Continue(())
                    }
                },
            }
        }
    }

    async fn response_stream_loop<S, IR>(
        &mut self,
        http_stream_rx: &mut S,
        invocation_reader: &mut IR,
        outbound_budget: &mut LocalMemoryPool,
        attempt_span: &mut ServiceSpan,
    ) -> TerminalLoopState<()>
    where
        S: Stream<Item = Result<DecoderStreamItem, InvokerError>> + Unpin,
        IR: InvocationReader,
    {
        loop {
            // Stop reading from the deployment while the invoker hasn't caught up.
            let has_capacity = self.invocation_task.invoker_tx.has_capacity();
            tokio::select! {
                chunk = http_stream_rx.next(), if has_capacity => {
                    match shortcircuit!(chunk.transpose()) {
                        None => {
                            return TerminalLoopState::Failed(InvokerError::SdkV2(SdkInvocationErrorV2::unknown()));
                        }
                        Some(DecoderStreamItem::Parts(parts)) => shortcircuit!(self.handle_response_headers(parts)),
                        Some(DecoderStreamItem::Message(message_header, message)) => {
                            shortcircuit!(self.handle_message(
                                message_header,
                                message,
                                None,
                                invocation_reader,
                                outbound_budget,
                                attempt_span,
                            ).await);
                        }
                    }
                },
                _ = self.invocation_task.invoker_tx.capacity(), if !has_capacity => {},
                _ = tokio::time::sleep(self.invocation_task.abort_timeout), if has_capacity => {
                    warn!("Inactivity detected, going to close invocation");
                    return TerminalLoopState::Failed(InvokerError::AbortTimeoutFired(self.invocation_task.abort_timeout.into()))
                },
            }
        }
    }

    // --- Read and write methods

    async fn write_start<S, E>(
        &mut self,
        http_stream_tx: &mut InvokerBodySender,
        journal_size: u32,
        state: Option<EagerState<S>>,
        retry_count_since_last_stored_entry: u32,
        duration_since_last_stored_entry: Duration,
        random_seed: u64,
    ) -> Result<(), InvokerError>
    where
        S: PinnableMemoryStream<Item = Result<(Bytes, Bytes, LocalMemoryLease), E>> + Send,
        E: InvocationReaderError,
    {
        // Collect state entries with size limit
        let (partial_state, state_map, state_lease) = collect_eager_state(
            state,
            self.invocation_task.eager_state_size_limit,
            |(key, value)| StateEntry { key, value },
        )
        .await?;

        let start_message = if self.service_protocol_version >= ServiceProtocolVersion::V7 {
            Message::new_start_message(
                Bytes::copy_from_slice(&self.invocation_task.invocation_id.to_bytes()),
                self.invocation_task.invocation_id.to_string(),
                self.invocation_task
                    .invocation_target
                    .key()
                    .map(|bs| bs.as_bytes().clone()),
                journal_size,
                partial_state,
                state_map,
                retry_count_since_last_stored_entry,
                duration_since_last_stored_entry,
                random_seed,
                self.invocation_task.invocation_target.scope(),
                &self.invocation_task.limit_key,
                self.invocation_task.idempotency_key.as_ref(),
            )
        } else {
            Message::new_start_message(
                Bytes::copy_from_slice(&self.invocation_task.invocation_id.to_bytes()),
                self.invocation_task.invocation_id.to_string(),
                self.invocation_task
                    .invocation_target
                    .key()
                    .map(|bs| bs.as_bytes().clone()),
                journal_size,
                partial_state,
                state_map,
                retry_count_since_last_stored_entry,
                duration_since_last_stored_entry,
                random_seed,
                // those fields were only introduced with service protocol V7
                None,
                &LimitKey::None,
                None,
            )
        };

        // Send the invoke frame with the merged state lease
        self.write_with_lease(http_stream_tx, start_message, state_lease)
    }

    fn write_entry_with_lease(
        &mut self,
        http_stream_tx: &mut InvokerBodySender,
        entry: RawEntry,
        lease: Option<LocalMemoryLease>,
    ) -> Result<(), InvokerError> {
        // TODO(slinkydeveloper) could this code be improved a tad bit more introducing something to our magic macro in message_codec?
        match entry {
            RawEntry::Command(cmd) => {
                self.write_raw_with_lease(
                    http_stream_tx,
                    cmd.command_type().into(),
                    cmd.into_serialized_content(),
                    lease,
                )?;
                self.command_index += 1;
            }
            RawEntry::Notification(notif) => {
                self.write_raw_with_lease(
                    http_stream_tx,
                    notif.ty().into(),
                    notif.into_serialized_content(),
                    lease,
                )?;
            }
        }
        Ok(())
    }

    fn write(
        &mut self,
        http_stream_tx: &mut InvokerBodySender,
        msg: Message,
    ) -> Result<(), InvokerError> {
        self.write_with_lease(http_stream_tx, msg, None)
    }

    fn write_with_lease(
        &mut self,
        http_stream_tx: &mut InvokerBodySender,
        msg: Message,
        lease: Option<LocalMemoryLease>,
    ) -> Result<(), InvokerError> {
        trace!(restate.protocol.message = ?msg, "Sending message");
        let buf = self.encoder.encode(msg);

        let len = buf.len();
        if http_stream_tx.send(Ok(leased_frame(buf, lease))).is_err() {
            return Err(InvokerError::UnexpectedClosedRequestStream);
        };
        counter!(INVOKER_SENT_BYTES, "type" => self.deployment_type_str).increment(len as u64);
        Ok(())
    }

    fn write_raw_with_lease(
        &mut self,
        http_stream_tx: &mut InvokerBodySender,
        ty: MessageType,
        buf: Bytes,
        lease: Option<LocalMemoryLease>,
    ) -> Result<(), InvokerError> {
        trace!(restate.protocol.message = ?ty, "Sending message");
        let buf = self.encoder.encode_raw(ty, buf);
        let len = buf.len();

        if http_stream_tx.send(Ok(leased_frame(buf, lease))).is_err() {
            return Err(InvokerError::UnexpectedClosedRequestStream);
        };
        counter!(INVOKER_SENT_BYTES, "type" => self.deployment_type_str).increment(len as u64);
        Ok(())
    }

    fn handle_response_headers(
        &mut self,
        mut parts: http::response::Parts,
    ) -> Result<(), InvokerError> {
        // if service is running behind a gateway, the service can be down
        // but we still get a response code from the gateway itself. In that
        // case we still need to return the proper error
        counter!(INVOKER_CLIENT_REQUESTS,
            "type" => self.deployment_type_str,
            "status_code" => parts.status.as_str().to_restring())
        .increment(1);
        if GATEWAY_ERRORS_CODES.contains(&parts.status) {
            return Err(InvokerError::ServiceUnavailable(parts.status));
        }

        if RATE_LIMITED_CODES.contains(&parts.status) {
            return Err(InvokerError::RateLimited {
                code: parts.status,
                retry_after: retry_after::parse_retry_after(&parts),
            });
        }

        // otherwise we return generic UnexpectedResponse
        if !parts.status.is_success() {
            // Decorate the error in case of UNSUPPORTED_MEDIA_TYPE, as it probably is the incompatible protocol version
            if parts.status == StatusCode::UNSUPPORTED_MEDIA_TYPE {
                return Err(InvokerError::BadNegotiatedServiceProtocolVersion(
                    self.service_protocol_version,
                ));
            }
            if parts.status == StatusCode::PAYLOAD_TOO_LARGE {
                return Err(InvokerError::ContentTooLarge);
            }

            return Err(InvokerError::UnexpectedResponse(parts.status));
        }

        let content_type = parts.headers.remove(http::header::CONTENT_TYPE);
        let expected_content_type =
            service_protocol_version_to_header_value(self.service_protocol_version);
        match content_type {
            Some(ct) =>
            {
                #[allow(clippy::borrow_interior_mutable_const)]
                if ct != expected_content_type {
                    return Err(InvokerError::UnexpectedContentType(
                        Some(ct),
                        expected_content_type,
                    ));
                }
            }
            None => {
                return Err(InvokerError::UnexpectedContentType(
                    None,
                    expected_content_type,
                ));
            }
        }

        if let Some(hv) = parts.headers.remove(X_RESTATE_SERVER) {
            self.invocation_task
                .send_invoker_tx(InvocationTaskOutputInner::ServerHeaderReceived(
                    hv.to_str()
                        .map_err(|e| InvokerError::BadHeader(X_RESTATE_SERVER, e))?
                        .to_owned(),
                ))
        }

        Ok(())
    }

    fn handle_new_command(
        &mut self,
        mh: MessageHeader,
        command: RawCommand,
        attempt_span: &mut ServiceSpan,
        cmd_name: Option<String>,
    ) {
        if attempt_span.is_recording() {
            let mut attributes = vec![KeyValue::new(
                restate_tracing_instrumentation::semconv::attribute::RESTATE_JOURNAL_COMMAND_TYPE,
                command.ty().prometheus_label(),
            )];
            if let Some(cmd_name) = cmd_name
                && !cmd_name.is_empty()
            {
                attributes.push(KeyValue::new(
                    restate_tracing_instrumentation::semconv::attribute::RESTATE_JOURNAL_COMMAND_NAME,
                    cmd_name,
                ));
            }

            attempt_span.add_event(
                restate_tracing_instrumentation::semconv::event::RESTATE_INVOCATION_LIFECYCLE_NEW_COMMAND,
                attributes
            );
        }
        self.invocation_task
            .send_invoker_tx(InvocationTaskOutputInner::NewCommand {
                command_index: self.command_index,
                requested_ack: mh
                    .requested_ack()
                    .expect("All command messages support requested_ack"),
                command,
            });
        self.command_index += 1;
    }

    /// `http_stream_tx` is `None` once the request stream is closed.
    async fn handle_message<IR: InvocationReader>(
        &mut self,
        mh: MessageHeader,
        message: Message,
        http_stream_tx: Option<&mut InvokerBodySender>,
        invocation_reader: &mut IR,
        outbound_budget: &mut LocalMemoryPool,
        attempt_span: &mut ServiceSpan,
    ) -> TerminalLoopState<()> {
        trace!(
            restate.protocol.message_header = ?mh,
            restate.protocol.message = ?message.proto_debug(),
            "Received message"
        );
        match message {
            // Control messages
            Message::Start { .. } => {
                TerminalLoopState::Failed(InvokerError::UnexpectedMessageV4(MessageType::Start))
            }
            // These we are only supposed to send from the runtime
            m @ Message::CommandAck(_)
            | m @ Message::ProposeRunCompletionAck(_)
            | m @ Message::GetStateEphemeralNotification(_) => {
                TerminalLoopState::Failed(InvokerError::UnexpectedMessageV4(m.ty()))
            }
            Message::GetStateEphemeralCommand(command) => {
                // Answered right here, without involving the invoker: neither this command nor
                // its reply clears the invocation's suspendable mark, see `SuspendableMark`.
                let Some(http_stream_tx) = http_stream_tx else {
                    // The request stream is closed already, so we can't answer anymore:
                    // the SDK will notice the request stream closed and will fail the attempt on its own if it really needs this value to make progress.
                    debug!(
                        "Ignoring GetStateEphemeralCommandMessage, the request stream is closed"
                    );
                    return TerminalLoopState::Continue(());
                };
                let service_id = shortcircuit!(
                    self.invocation_task
                        .invocation_target
                        .as_keyed_service_id()
                        .ok_or(InvokerError::GetStateEphemeralCommandWithoutStateAccess)
                );
                let state_key = shortcircuit!(
                    ByteString::try_from(command.key)
                        .map_err(InvokerError::MalformedGetStateEphemeralCommand)
                );

                // Execute the read
                let (value, lease) = match shortcircuit!(
                    invocation_reader
                        .read_state_entry_budgeted(&service_id, &state_key, outbound_budget)
                        .await
                        .map_err(InvokerError::from_state_reader)
                ) {
                    Some((value, lease)) => (Some(value), Some(lease)),
                    None => (None, None),
                };

                // Write result back
                shortcircuit!(self.write_with_lease(
                    http_stream_tx,
                    Message::new_get_state_ephemeral_notification(
                        command.ephemeral_completion_id,
                        value
                    ),
                    lease,
                ));

                TerminalLoopState::Continue(())
            }
            Message::Suspension(suspension) => self.handle_suspension_message(suspension),
            Message::AwaitingOn(awaiting_on) => {
                self.handle_awaiting_on_message(awaiting_on, mh.frame_length() as usize)
            }
            Message::Error(e) => self.handle_error_message(e),
            Message::End(_) => TerminalLoopState::Closed,

            // Run completion proposal
            Message::ProposeRunCompletion(run_completion) => {
                let notification: Entry = RunCompletion {
                    completion_id: run_completion.result_completion_id,
                    result: match shortcircuit!(
                        run_completion
                            .result
                            .ok_or(InvokerError::MalformedProposeRunCompletion)
                    ) {
                        proto::propose_run_completion_message::Result::Value(b) => {
                            RunResult::Success(b)
                        }
                        proto::propose_run_completion_message::Result::Failure(f) => {
                            RunResult::Failure(f.into())
                        }
                    },
                }
                .into();

                let raw_notification: RawNotification = notification
                    .encode::<ServiceProtocolV4Codec>()
                    .try_into()
                    .expect("a raw notification");
                attempt_span.add_event(
                    restate_tracing_instrumentation::semconv::event::RESTATE_INVOCATION_LIFECYCLE_RUN_ENDED,
                    vec![KeyValue::new(
                        restate_tracing_instrumentation::semconv::attribute::RESTATE_JOURNAL_NOTIFICATION_ID,
                        raw_notification.id().to_string(),
                    )],
                );

                self.invocation_task.send_invoker_tx(
                    InvocationTaskOutputInner::NewNotificationProposal {
                        notification: raw_notification,
                        requested_ack: mh
                            .requested_ack()
                            .expect("ProposeRunCompletion message supports requested_ack"),
                    },
                );

                TerminalLoopState::Continue(())
            }

            // Commands
            Message::OutputCommand(cmd) => {
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::Output, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::InputCommand(cmd) => {
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::Input, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::GetInvocationOutputCommand(cmd) => {
                // The macro registers `GetInvocationOutput Command` as `noparse`, so `cmd` is
                // the raw bytes from the wire. We decode a lite shadow type that only
                // covers the fields we actually validate (target/scope) and forward the
                // original bytes downstream to avoid a re-encode round trip.
                let parsed = crate::shortcircuit!(
                    proto_lite::GetInvocationOutputCommandMessageLite::decode(cmd.as_ref())
                        .map_err(|err| InvokerError::Encoding(GenericError::from(err).into()))
                );
                if let Some(target) = parsed.target.as_ref() {
                    shortcircuit!(Self::validate_target(target).map_err(|err| {
                        InvokerError::CommandPrecondition(
                            self.command_index,
                            EntryType::Command(CommandType::GetInvocationOutput),
                            err,
                        )
                    }));
                }
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::GetInvocationOutput, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::AttachInvocationCommand(cmd) => {
                // See `Message::GetInvocationOutputCommand` above for why we decode-then-forward.
                let parsed = shortcircuit!(
                    proto_lite::AttachInvocationCommandMessageLite::decode(cmd.as_ref())
                        .map_err(|err| InvokerError::Encoding(GenericError::from(err).into()))
                );
                if let Some(target) = parsed.target.as_ref() {
                    shortcircuit!(Self::validate_target(target).map_err(|err| {
                        InvokerError::CommandPrecondition(
                            self.command_index,
                            EntryType::Command(CommandType::AttachInvocation),
                            err,
                        )
                    }));
                }
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::AttachInvocation, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::RunCommand(cmd) => {
                let raw = RawCommand::new(CommandType::Run, cmd);
                let run_cmd: RunCommand = shortcircuit!(raw.decode::<ServiceProtocolV4Codec, _>());
                self.handle_new_command(mh, raw, attempt_span, Some(run_cmd.name.to_string()));
                TerminalLoopState::Continue(())
            }
            Message::SendSignalCommand(cmd) => {
                // Verify the provided InvocationId is valid
                let raw = RawCommand::new(CommandType::SendSignal, cmd);
                let _: Entry = shortcircuit!(raw.decode::<ServiceProtocolV4Codec, _>());
                self.handle_new_command(mh, raw, attempt_span, None);
                TerminalLoopState::Continue(())
            }
            Message::OneWayCallCommand(raw) => {
                // Registered as `noparse`: decode to resolve the request, then forward the
                // original bytes downstream to avoid a re-encode round trip.
                let cmd = shortcircuit!(
                    <proto::OneWayCallCommandMessage as ServiceWireDecoder>::decode(
                        raw.clone(),
                        self.service_protocol_version
                    )
                    .map_err(|err| InvokerError::Encoder(
                        EncodingError::MessageEncoding(MessageType::OneWayCallCommand, err)
                    ))
                );
                let deployment_affinity_policy = cmd.affinity().into_policy();
                let request = shortcircuit!(
                    resolve_call_request(
                        self.invocation_task.schemas.live_load(),
                        &self.deployment_id,
                        InvokeRequest {
                            service_name: cmd.service_name.into(),
                            handler_name: cmd.handler_name.into(),
                            parameter: cmd.parameter,
                            headers: cmd.headers.into_iter().map(Into::into).collect(),
                            key: cmd.key.into(),
                            idempotency_key: cmd.idempotency_key.map(|s| s.into()),
                            scope: cmd.scope,
                            limit_key: cmd.limit_key,
                            deployment_affinity_policy,
                            span_relation: SpanRelation::Linked(
                                attempt_span.span_context().clone().into()
                            )
                        }
                    )
                    .map_err(|e| InvokerError::CommandPrecondition(
                        self.command_index,
                        EntryType::Command(CommandType::OneWayCall),
                        e
                    ))
                );
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::OneWayCall, raw).with_command_specific_metadata(
                        RawCommandSpecificMetadata::CallOrSend(Arc::new(CallOrSendMetadata {
                            invocation_id: request.invocation_id,
                            invocation_target: request.invocation_target,
                            span_context: request.span_context,
                            completion_retention_duration: request.completion_retention_duration,
                            journal_retention_duration: request.journal_retention_duration,
                        })),
                    ),
                    attempt_span,
                    Some(cmd.name),
                );
                TerminalLoopState::Continue(())
            }
            Message::CallCommand(raw) => {
                let cmd = shortcircuit!(
                    <proto::CallCommandMessage as ServiceWireDecoder>::decode(
                        raw.clone(),
                        self.service_protocol_version
                    )
                    .map_err(|err| InvokerError::Encoder(
                        EncodingError::MessageEncoding(MessageType::CallCommand, err)
                    ))
                );
                let deployment_affinity_policy = cmd.affinity().into_policy();
                let request = shortcircuit!(
                    resolve_call_request(
                        self.invocation_task.schemas.live_load(),
                        &self.deployment_id,
                        InvokeRequest {
                            service_name: cmd.service_name.into(),
                            handler_name: cmd.handler_name.into(),
                            parameter: cmd.parameter,
                            headers: cmd.headers.into_iter().map(Into::into).collect(),
                            key: cmd.key.into(),
                            idempotency_key: cmd.idempotency_key.map(|s| s.into()),
                            scope: cmd.scope,
                            limit_key: cmd.limit_key,
                            deployment_affinity_policy,
                            span_relation: SpanRelation::Parent(
                                attempt_span.span_context().clone().into()
                            )
                        }
                    )
                    .map_err(|e| InvokerError::CommandPrecondition(
                        self.command_index,
                        EntryType::Command(CommandType::Call),
                        e
                    ))
                );
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::Call, raw).with_command_specific_metadata(
                        RawCommandSpecificMetadata::CallOrSend(Arc::new(CallOrSendMetadata {
                            invocation_id: request.invocation_id,
                            invocation_target: request.invocation_target,
                            span_context: request.span_context,
                            completion_retention_duration: request.completion_retention_duration,
                            journal_retention_duration: request.journal_retention_duration,
                        })),
                    ),
                    attempt_span,
                    Some(cmd.name),
                );
                TerminalLoopState::Continue(())
            }
            Message::SleepCommand(cmd) => {
                let raw = RawCommand::new(CommandType::Sleep, cmd);
                let sleep_cmd: SleepCommand =
                    shortcircuit!(raw.decode::<ServiceProtocolV4Codec, _>());
                self.handle_new_command(mh, raw, attempt_span, Some(sleep_cmd.name.to_string()));
                TerminalLoopState::Continue(())
            }
            Message::CompletePromiseCommand(cmd) => {
                shortcircuit!(check_workflow_type(
                    self.command_index,
                    &EntryType::Command(CommandType::CompletePromise),
                    &self.invocation_task.invocation_target.service_ty(),
                ));
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::CompletePromise, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::PeekPromiseCommand(cmd) => {
                shortcircuit!(check_workflow_type(
                    self.command_index,
                    &EntryType::Command(CommandType::PeekPromise),
                    &self.invocation_task.invocation_target.service_ty(),
                ));
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::PeekPromise, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::GetPromiseCommand(cmd) => {
                shortcircuit!(check_workflow_type(
                    self.command_index,
                    &EntryType::Command(CommandType::GetPromise),
                    &self.invocation_task.invocation_target.service_ty(),
                ));
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::GetPromise, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::GetEagerStateKeysCommand(cmd) => {
                shortcircuit!(can_read_state(
                    self.command_index,
                    &EntryType::Command(CommandType::GetEagerStateKeys),
                    &self
                        .invocation_task
                        .invocation_target
                        .invocation_target_ty(),
                ));
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::GetEagerStateKeys, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::GetEagerStateCommand(cmd) => {
                shortcircuit!(can_read_state(
                    self.command_index,
                    &EntryType::Command(CommandType::GetEagerState),
                    &self
                        .invocation_task
                        .invocation_target
                        .invocation_target_ty(),
                ));
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::GetEagerState, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::GetLazyStateKeysCommand(cmd) => {
                shortcircuit!(can_read_state(
                    self.command_index,
                    &EntryType::Command(CommandType::GetLazyStateKeys),
                    &self
                        .invocation_task
                        .invocation_target
                        .invocation_target_ty(),
                ));
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::GetLazyStateKeys, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::ClearAllStateCommand(cmd) => {
                shortcircuit!(can_write_state(
                    self.command_index,
                    &EntryType::Command(CommandType::ClearAllState),
                    &self
                        .invocation_task
                        .invocation_target
                        .invocation_target_ty(),
                ));
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::ClearAllState, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::ClearStateCommand(cmd) => {
                shortcircuit!(can_write_state(
                    self.command_index,
                    &EntryType::Command(CommandType::ClearState),
                    &self
                        .invocation_task
                        .invocation_target
                        .invocation_target_ty(),
                ));
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::ClearState, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::SetStateCommand(cmd) => {
                shortcircuit!(can_write_state(
                    self.command_index,
                    &EntryType::Command(CommandType::SetState),
                    &self
                        .invocation_task
                        .invocation_target
                        .invocation_target_ty(),
                ));
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::SetState, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::GetLazyStateCommand(cmd) => {
                shortcircuit!(can_read_state(
                    self.command_index,
                    &EntryType::Command(CommandType::GetLazyState),
                    &self
                        .invocation_task
                        .invocation_target
                        .invocation_target_ty(),
                ));
                self.handle_new_command(
                    mh,
                    RawCommand::new(CommandType::GetLazyState, cmd),
                    attempt_span,
                    None,
                );
                TerminalLoopState::Continue(())
            }
            Message::CompleteAwakeableCommand(cmd) => {
                // Verify the provided InvocationId is valid
                let raw = RawCommand::new(CommandType::CompleteAwakeable, cmd);
                let _: Entry = shortcircuit!(raw.decode::<ServiceProtocolV4Codec, _>());
                self.handle_new_command(mh, raw, attempt_span, None);
                TerminalLoopState::Continue(())
            }
            Message::SignalNotification(_) => TerminalLoopState::Failed(
                InvokerError::UnexpectedMessageV4(MessageType::SignalNotification),
            ),
            Message::GetInvocationOutputCompletionNotification(_) => {
                TerminalLoopState::Failed(InvokerError::UnexpectedMessageV4(
                    MessageType::GetInvocationOutputCompletionNotification,
                ))
            }
            Message::AttachInvocationCompletionNotification(_) => {
                TerminalLoopState::Failed(InvokerError::UnexpectedMessageV4(
                    MessageType::AttachInvocationCompletionNotification,
                ))
            }
            Message::RunCompletionNotification(_) => TerminalLoopState::Failed(
                InvokerError::UnexpectedMessageV4(MessageType::RunCompletionNotification),
            ),
            Message::CallCompletionNotification(_) => TerminalLoopState::Failed(
                InvokerError::UnexpectedMessageV4(MessageType::CallCompletionNotification),
            ),
            Message::CallInvocationIdCompletionNotification(_) => {
                TerminalLoopState::Failed(InvokerError::UnexpectedMessageV4(
                    MessageType::CallInvocationIdCompletionNotification,
                ))
            }
            Message::SleepCompletionNotification(_) => TerminalLoopState::Failed(
                InvokerError::UnexpectedMessageV4(MessageType::SleepCompletionNotification),
            ),
            Message::CompletePromiseCompletionNotification(_) => {
                TerminalLoopState::Failed(InvokerError::UnexpectedMessageV4(
                    MessageType::CompletePromiseCompletionNotification,
                ))
            }
            Message::PeekPromiseCompletionNotification(_) => TerminalLoopState::Failed(
                InvokerError::UnexpectedMessageV4(MessageType::PeekPromiseCompletionNotification),
            ),
            Message::GetPromiseCompletionNotification(_) => TerminalLoopState::Failed(
                InvokerError::UnexpectedMessageV4(MessageType::GetPromiseCompletionNotification),
            ),
            Message::GetLazyStateKeysCompletionNotification(_) => {
                TerminalLoopState::Failed(InvokerError::UnexpectedMessageV4(
                    MessageType::GetLazyStateKeysCompletionNotification,
                ))
            }
            Message::GetLazyStateCompletionNotification(_) => TerminalLoopState::Failed(
                InvokerError::UnexpectedMessageV4(MessageType::GetLazyStateCompletionNotification),
            ),
            // Custom messages are not supported yet. Fail the attempt instead of panicking,
            // so a deployment sending one can't take down the partition processor.
            Message::Custom(ty, _) => TerminalLoopState::Failed(InvokerError::UnexpectedMessageV4(
                MessageType::Custom(ty),
            )),
        }
    }

    fn handle_awaiting_on_message(
        &mut self,
        awaiting_on: proto::AwaitingOnMessage,
        encoded_length: usize,
    ) -> TerminalLoopState<()> {
        // The invoker uses this message to mark the invocation as eagerly suspendable, unless
        // the SDK reports that it is executing side effects or the handler is non-preemptable.
        let suspendable = self.invocation_task.preemptable && !awaiting_on.executing_side_effects;
        let Some(awaiting_on) = awaiting_on.awaiting_on else {
            return TerminalLoopState::Failed(InvokerError::EmptyAwaitingOnMessage);
        };

        if awaiting_on.is_too_deep(self.max_awaited_future_depth) {
            return TerminalLoopState::Failed(InvokerError::MaxFutureDepthReached {
                limit: self.max_awaited_future_depth,
            });
        }

        let unresolved_future: UnresolvedFuture = shortcircuit!(
            awaiting_on
                .try_into()
                .map_err(|e| InvokerError::Encoding(GenericError::from(e).into()))
        );
        self.invocation_task
            .send_invoker_tx(InvocationTaskOutputInner::AwaitingOn {
                unresolved_future,
                encoded_length,
                suspendable,
            });

        TerminalLoopState::Continue(())
    }

    fn handle_suspension_message(
        &mut self,
        suspension: proto::SuspensionMessage,
    ) -> TerminalLoopState<()> {
        let Some(awaiting_on) = suspension.awaiting_on else {
            return TerminalLoopState::Failed(InvokerError::EmptySuspensionMessage);
        };

        if awaiting_on.is_too_deep(self.max_awaited_future_depth) {
            return TerminalLoopState::Failed(InvokerError::MaxFutureDepthReached {
                limit: self.max_awaited_future_depth,
            });
        }

        let future: UnresolvedFuture = shortcircuit!(
            awaiting_on
                .try_into()
                .map_err(|e| InvokerError::Encoding(GenericError::from(e).into()))
        );

        // We currently don't support empty future set
        if future.is_empty() {
            return TerminalLoopState::Failed(InvokerError::EmptySuspensionMessage);
        }

        match self.service_protocol_version {
            ServiceProtocolVersion::Unspecified => unreachable!(),
            ServiceProtocolVersion::V1
            | ServiceProtocolVersion::V2
            | ServiceProtocolVersion::V3
            | ServiceProtocolVersion::V4
            | ServiceProtocolVersion::V5
            | ServiceProtocolVersion::V6 => TerminalLoopState::SuspendedV2(future.flatten()),
            ServiceProtocolVersion::V7
            | ServiceProtocolVersion::V8
            | ServiceProtocolVersion::V9 => TerminalLoopState::SuspendedV3(future),
        }
    }

    fn handle_error_message(&mut self, error: proto::ErrorMessage) -> TerminalLoopState<()> {
        let requested_error_behavior = match proto::ErrorBehavior::try_from(error.behavior)
            .unwrap_or(proto::ErrorBehavior::Retry)
        {
            proto::ErrorBehavior::Retry => {
                RequestedErrorBehavior::retry(error.next_retry_delay.map(Duration::from_millis))
            }
            proto::ErrorBehavior::Pause => RequestedErrorBehavior::Pause,
            proto::ErrorBehavior::Fail => RequestedErrorBehavior::Fail,
        };
        TerminalLoopState::Failed(InvokerError::SdkV2(SdkInvocationErrorV2 {
            related_command: Some(InvocationErrorRelatedCommandV2 {
                related_command_index: error.related_command_index,
                related_command_name: error.related_command_name.clone(),
                related_entry_type: error
                    .related_command_type
                    .and_then(|t| u16::try_from(t).ok())
                    .and_then(|idx| MessageType::try_from(idx).ok())
                    .and_then(|mt| mt.entry_type()),
                command_was_committed: error
                    .related_command_index
                    .is_some_and(|entry_idx| entry_idx < self.command_index),
            }),
            requested_error_behavior,
            error: InvocationError::from(error).into(),
        }))
    }

    /// Validates the target of a `GetInvocationOutput` command.
    ///
    /// We only validate the syntactic shape of the target (invocation id parses, scope is a
    /// valid `RestrictedValue`). We do not check that the service/handler/workflow currently
    /// exists in the schema, because the user may legitimately query the output of an invocation
    /// whose service has since been removed from the registry.
    fn validate_target(target: &proto_lite::TargetLite) -> Result<(), CommandPreconditionError> {
        match target {
            proto_lite::TargetLite::InvocationId(invocation_id) => {
                invocation_id.parse::<InvocationId>().map_err(|err| {
                    CommandPreconditionError::InvalidInvocationId(invocation_id.clone(), err)
                })?;
            }
            proto_lite::TargetLite::IdempotentRequestTarget(idempotent_request_target) => {
                if let Some(scope) = idempotent_request_target.scope.as_ref() {
                    let _ = RestrictedValue::new(scope.as_str()).map_err(|e| {
                        CommandPreconditionError::InvalidScope(scope.to_string(), e)
                    })?;
                }
            }
            proto_lite::TargetLite::WorkflowTarget(workflow_target) => {
                if let Some(scope) = workflow_target.scope.as_ref() {
                    let _ = RestrictedValue::new(scope.as_str()).map_err(|e| {
                        CommandPreconditionError::InvalidScope(scope.to_string(), e)
                    })?;
                }
            }
        }

        Ok(())
    }
}

pub struct InvokeRequest {
    service_name: ByteString,
    handler_name: ByteString,
    headers: Vec<Header>,
    /// Empty if service call.
    /// The reason this is not Option<ByteString> is that it cannot be distinguished purely from the message
    /// whether the key is none or empty.
    key: ByteString,
    idempotency_key: Option<ByteString>,
    scope: Option<String>,
    limit_key: Option<String>,
    deployment_affinity_policy: Option<DeploymentAffinityPolicy>,
    span_relation: SpanRelation,
    parameter: Bytes,
}

fn resolve_call_request(
    invocation_target_resolver: &impl InvocationTargetResolver,
    caller_deployment_id: &DeploymentId,
    request: InvokeRequest,
) -> Result<CallRequest, CommandPreconditionError> {
    // With a deployment affinity, the callee runs on the caller's deployment when it serves the
    // handler, so validate the call against that revision. Same fallback rules as when picking the
    // deployment to run the callee on.
    let affine_meta = request.deployment_affinity_policy.and_then(|_| {
        invocation_target_resolver.resolve_invocation_target_for_deployment(
            caller_deployment_id,
            &request.service_name,
            &request.handler_name,
        )
    });
    let meta = match (affine_meta, request.deployment_affinity_policy) {
        (Some(meta), _) => meta,
        (None, Some(DeploymentAffinityPolicy::Required)) => {
            return Err(CommandPreconditionError::ServiceHandlerNotInDeployment(
                request.service_name.to_string(),
                request.handler_name.to_string(),
                *caller_deployment_id,
            ));
        }
        (None, _) => invocation_target_resolver
            .resolve_latest_invocation_target(&request.service_name, &request.handler_name)
            .ok_or_else(|| {
                CommandPreconditionError::ServiceHandlerNotFound(
                    request.service_name.to_string(),
                    request.handler_name.to_string(),
                )
            })?,
    };

    if let DeploymentStatus::Deprecated(dp_id) = meta.deployment_status {
        return Err(CommandPreconditionError::DeploymentDeprecated(
            request.service_name.to_string(),
            dp_id,
        ));
    }

    if !request.key.is_empty() && !meta.target_ty.is_keyed() {
        return Err(CommandPreconditionError::UnexpectedKey(
            request.service_name.to_string(),
        ));
    }

    let invocation_target = match meta.target_ty {
        InvocationTargetType::Service => {
            InvocationTarget::service(request.service_name, request.handler_name)
        }
        InvocationTargetType::VirtualObject(h_ty) => InvocationTarget::virtual_object(
            request.service_name.clone(),
            request.key.clone(),
            request.handler_name,
            h_ty,
        ),
        InvocationTargetType::Workflow(h_ty) => InvocationTarget::workflow(
            request.service_name.clone(),
            request.key.clone(),
            request.handler_name,
            h_ty,
        ),
    }
    .with_scope(
        if let Some(scope) = request.scope
            && !scope.is_empty()
        {
            Some(
                Scope::try_new(&scope)
                    .map_err(|e| CommandPreconditionError::InvalidScope(scope, e))?,
            )
        } else {
            None
        },
    );

    let idempotency_key = if let Some(idempotency_key) = &request.idempotency_key {
        if idempotency_key.is_empty() {
            return Err(CommandPreconditionError::EmptyIdempotencyKey);
        }
        Some(idempotency_key.deref())
    } else {
        None
    };
    let limit_key: LimitKey<ReString> = if let Some(limit_key) = request.limit_key {
        limit_key
            .parse()
            .map_err(|e| CommandPreconditionError::InvalidLimitKey(limit_key, e))?
    } else {
        LimitKey::None
    };

    // Validate invariant: limit_key requires scope
    if !limit_key.is_empty() && invocation_target.scope().is_none() {
        return Err(CommandPreconditionError::LimitKeyWithoutScope);
    }

    let invocation_retention = meta.compute_retention(idempotency_key.is_some());
    let invocation_id = InvocationId::generate(&invocation_target, idempotency_key);

    // Create the span context
    let span_context = ServiceInvocationSpanContext::start(&invocation_id, request.span_relation);

    Ok(CallRequest {
        invocation_id,
        invocation_target,
        span_context,
        parameter: request.parameter,
        headers: request.headers,
        idempotency_key: request.idempotency_key,
        completion_retention_duration: invocation_retention.completion_retention,
        journal_retention_duration: invocation_retention.journal_retention,
        limit_key,
        deployment_affinity_policy: request.deployment_affinity_policy,
    })
}

#[inline]
fn check_workflow_type(
    command_index: CommandIndex,
    entry_type: &EntryType,
    service_type: &ServiceType,
) -> Result<(), InvokerError> {
    if *service_type != ServiceType::Workflow {
        return Err(InvokerError::CommandPrecondition(
            command_index,
            *entry_type,
            CommandPreconditionError::NoWorkflowOperations,
        ));
    }
    Ok(())
}

#[inline]
fn can_read_state(
    command_index: CommandIndex,
    entry_type: &EntryType,
    invocation_target_type: &InvocationTargetType,
) -> Result<(), InvokerError> {
    if !invocation_target_type.can_read_state() {
        return Err(InvokerError::CommandPrecondition(
            command_index,
            *entry_type,
            CommandPreconditionError::NoStateOperations,
        ));
    }
    Ok(())
}

#[inline]
fn can_write_state(
    command_index: CommandIndex,
    entry_type: &EntryType,
    invocation_target_type: &InvocationTargetType,
) -> Result<(), InvokerError> {
    can_read_state(command_index, entry_type, invocation_target_type)?;
    if !invocation_target_type.can_write_state() {
        return Err(InvokerError::CommandPrecondition(
            command_index,
            *entry_type,
            CommandPreconditionError::NoWriteStateOperations,
        ));
    }
    Ok(())
}

enum DecoderStreamItem {
    Message(MessageHeader, Message),
    Parts(http::response::Parts),
}

pin_project_lite::pin_project! {
    struct DecoderStream<S> {
        #[pin]
        inner: S,
        decoder: Decoder,
        rx_counter: Counter,
    }
}

impl<S> DecoderStream<S> {
    fn new(
        inner: S,
        service_protocol_version: ServiceProtocolVersion,
        message_size_warning: NonZeroUsize,
        message_size_limit: NonZeroUsize,
        deployment_type_str: &'static str,
    ) -> Self {
        Self {
            inner,
            decoder: Decoder::new(
                service_protocol_version,
                message_size_warning,
                message_size_limit,
            ),
            rx_counter: counter!(INVOKER_RECEIVED_BYTES, "type" => deployment_type_str),
        }
    }

    fn has_remaining(&self) -> bool {
        self.decoder.has_remaining()
    }
}

impl<S> Stream for DecoderStream<S>
where
    S: Stream<Item = Result<ResponseChunk, InvokerError>>,
{
    type Item = Result<DecoderStreamItem, InvokerError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        loop {
            match this.decoder.consume_next() {
                Ok(Some((frame_header, frame))) => {
                    return Poll::Ready(Some(Ok(DecoderStreamItem::Message(frame_header, frame))));
                }
                Ok(None) => match ready!(this.inner.as_mut().poll_next(cx)) {
                    Some(Ok(chunk)) => match chunk {
                        ResponseChunk::Parts(parts) => {
                            return Poll::Ready(Some(Ok(DecoderStreamItem::Parts(parts))));
                        }
                        ResponseChunk::Data(buf) => {
                            this.rx_counter.increment(buf.len() as u64);
                            this.decoder.push(buf);
                        }
                    },
                    Some(Err(e)) => return Poll::Ready(Some(Err(e))),
                    None => return Poll::Ready(None),
                },
                Err(e) => return Poll::Ready(Some(Err(e.into()))),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use restate_memory::{ClaimedMemoryPool, IgnorePinnableMemoryStream};
    use restate_service_client::{AssumeRoleCacheMode, ServiceClient};
    use restate_types::config::ServiceClientOptions;
    use restate_types::identifiers::ServiceId;
    use restate_types::invocation::{FencingToken, VirtualObjectHandlerType};
    use restate_types::live::Live;
    use restate_types::schema::invocation_target::InvocationTargetMetadata;
    use restate_types::schema::invocation_target::test_util::MockInvocationTargetResolver;
    use restate_types::time::MillisSinceEpoch;

    use super::*;
    use crate::fair_channel;
    use crate::invocation_state_machine::tests::create_test_invocation_state_machine;
    use crate::invocation_task::InvocationTaskOutput;
    use crate::pending_work::PendingWork;
    use crate::test_util::EmptyStorageReader;
    use crate::tests::MockSchemas;

    /// A transaction whose journal read never yields an entry, like a replay that waits for
    /// the deployment to consume the request body.
    struct StalledJournalTransaction;

    impl InvocationReaderTransaction for StalledJournalTransaction {
        type LocalMemoryPooledJournalStream<'a> =
            futures::stream::Pending<Result<(JournalEntry, LocalMemoryLease), Self::Error>>;
        type LocalMemoryPooledStateStream<'a> = IgnorePinnableMemoryStream<
            futures::stream::Empty<Result<(Bytes, Bytes, LocalMemoryLease), Self::Error>>,
        >;
        type Error = Infallible;

        async fn read_journal_metadata(
            &mut self,
            _invocation_id: &InvocationId,
        ) -> Result<Option<JournalMetadata>, Self::Error> {
            Ok(None)
        }

        fn read_journal_budgeted<'a>(
            &'a self,
            _invocation_id: &InvocationId,
            _length: EntryIndex,
            _journal_kind: JournalKind,
            _budget: ClaimedMemoryPool<'a>,
        ) -> Result<Self::LocalMemoryPooledJournalStream<'a>, Self::Error> {
            Ok(futures::stream::pending())
        }

        fn read_state_budgeted<'a>(
            &'a mut self,
            _service_id: &ServiceId,
            _eager_state_config: &StatePreloadPolicy,
            _budget: ClaimedMemoryPool<'a>,
        ) -> Result<EagerState<Self::LocalMemoryPooledStateStream<'a>>, Self::Error> {
            Ok(EagerState::new_complete(IgnorePinnableMemoryStream::new(
                futures::stream::empty(),
            )))
        }
    }

    /// An invocation task, with its output receiver, its notification sender (closing it ends the
    /// bidi stream loop) and its journal tracker.
    fn silent_invocation_task(
        inactivity_and_abort_timeout: Duration,
        replay_timeout: Duration,
        output_capacity: NonZeroUsize,
    ) -> (
        InvocationTask<MockSchemas>,
        fair_channel::Receiver<InvocationTaskOutput>,
        mpsc::UnboundedSender<Tracked<Notification>>,
        PendingWork,
    ) {
        let invocation_target = InvocationTarget::mock_service();
        let invoker_output_rx = fair_channel::Receiver::default();
        let invoker_tx = invoker_output_rx.sender(output_capacity);
        let (notification_tx, invoker_rx) = mpsc::unbounded_channel();
        let pending_work = PendingWork::default();
        let invocation_task = InvocationTask::new(
            ServiceClient::from_options(
                &ServiceClientOptions::default(),
                AssumeRoleCacheMode::None,
            )
            .unwrap(),
            InvocationId::mock_generate(&invocation_target),
            FencingToken::default(),
            invocation_target,
            inactivity_and_abort_timeout,
            inactivity_and_abort_timeout,
            replay_timeout,
            usize::MAX,
            NonZeroUsize::MAX,
            NonZeroUsize::MAX,
            0,
            Live::from_value(MockSchemas::default()),
            invoker_tx,
            invoker_rx,
            pending_work.clone(),
            None,
            LimitKey::None,
            None,
            1000,
            restate_types::service_protocol::ServiceProtocolVersion::V7,
        );
        (
            invocation_task,
            invoker_output_rx,
            notification_tx,
            pending_work,
        )
    }

    /// The bidi stream loop records why it closed the request stream, which is why the SDK
    /// suspends afterwards.
    #[tokio::test(start_paused = true)]
    async fn bidi_stream_loop_records_why_the_request_stream_closed() {
        let inactivity_timeout = Duration::from_secs(5);
        let (mut invocation_task, _invoker_output_rx, notification_tx, _) = silent_invocation_task(
            inactivity_timeout,
            Duration::from_secs(60),
            NonZeroUsize::MAX,
        );

        // Nothing is exchanged with the deployment: the inactivity timeout closes the stream.
        let started = tokio::time::Instant::now();
        let result = bidi_stream_loop(&mut invocation_task).await;
        assert!(matches!(result, TerminalLoopState::Continue(())));
        assert_eq!(started.elapsed(), inactivity_timeout);
        assert_eq!(
            invocation_task.request_stream_end,
            RequestStreamEnd::InactivityTimeout
        );

        // The invoker closes the notification channel to pause or to suspend eagerly.
        drop(notification_tx);
        let started = tokio::time::Instant::now();
        let result = bidi_stream_loop(&mut invocation_task).await;
        assert!(matches!(result, TerminalLoopState::Continue(())));
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(
            invocation_task.request_stream_end,
            RequestStreamEnd::ClosedByInvoker
        );
    }

    async fn bidi_stream_loop(
        invocation_task: &mut InvocationTask<MockSchemas>,
    ) -> TerminalLoopState<()> {
        let mut runner = ServiceProtocolRunner::new(
            invocation_task,
            ServiceProtocolVersion::V5,
            &Deployment::mock(),
            1000,
        );
        let (http_stream_tx, _http_stream_rx) = mpsc::unbounded_channel();
        runner
            .bidi_stream_loop(
                http_stream_tx,
                &mut futures::stream::pending(),
                &mut EmptyStorageReader,
                JournalKind::V2,
                1,
                &mut LocalMemoryPool::unlimited(),
                &mut ServiceSpan::noop(),
            )
            .await
    }

    #[tokio::test(start_paused = true)]
    async fn inactivity_timeout_waits_for_restate_to_catch_up() {
        let inactivity_timeout = Duration::from_secs(10);
        let (mut invocation_task, invoker_output_rx, notification_tx, pending_work) =
            silent_invocation_task(inactivity_timeout, inactivity_timeout, NonZeroUsize::MAX);
        let mut state_machine = create_test_invocation_state_machine();
        state_machine.start(
            tokio::spawn(async {}).abort_handle(),
            notification_tx,
            pending_work.clone(),
        );
        // An output the invoker hasn't received yet, as when its main loop lags behind.
        invocation_task.send_invoker_tx(InvocationTaskOutputInner::Closed);
        let mut runner = ServiceProtocolRunner::new(
            &mut invocation_task,
            ServiceProtocolVersion::V5,
            &Deployment::mock(),
            1000,
        );
        let (http_stream_tx, mut http_stream_rx) = mpsc::unbounded_channel();
        let mut decoder_stream = futures::stream::pending();
        let mut outbound_budget = LocalMemoryPool::unlimited();
        let mut attempt_span = ServiceSpan::noop();
        let mut storage_reader = EmptyStorageReader;
        let mut bidi_stream_loop = std::pin::pin!(runner.bidi_stream_loop(
            http_stream_tx,
            &mut decoder_stream,
            &mut storage_reader,
            JournalKind::V2,
            0,
            &mut outbound_budget,
            &mut attempt_span,
        ));
        // The invoker hasn't received everything the deployment sent.
        let waiting = 3 * inactivity_timeout;
        assert!(
            tokio::time::timeout(waiting, &mut bidi_stream_loop)
                .await
                .is_err()
        );

        // The queue is empty, but the invoker has yet to handle the dequeued output.
        let output = invoker_output_rx.recv().await;
        assert!(
            tokio::time::timeout(waiting, &mut bidi_stream_loop)
                .await
                .is_err()
        );

        // The partition processor hasn't stored everything the deployment sent.
        state_machine.notify_new_command(1, true);
        drop(output);
        assert!(
            tokio::time::timeout(waiting, &mut bidi_stream_loop)
                .await
                .is_err()
        );

        // Make the timer and the command ack ready before polling the runner again.
        tokio::time::advance(2 * inactivity_timeout).await;
        state_machine.notify_stored_ack(1);
        assert!(
            pending_work.any(),
            "the queued ack must count as pending work"
        );
        assert!(futures::poll!(bidi_stream_loop.as_mut()).is_pending());
        assert!(http_stream_rx.try_recv().unwrap().is_ok());
        assert!(
            !pending_work.any(),
            "forwarding the ack must release its guard"
        );

        assert!(
            tokio::time::timeout(inactivity_timeout / 2, &mut bidi_stream_loop)
                .await
                .is_err(),
            "forwarding the ack must restart the inactivity timeout"
        );
        assert!(matches!(
            tokio::time::timeout(inactivity_timeout, &mut bidi_stream_loop).await,
            Ok(TerminalLoopState::Continue(()))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn inactivity_timeout_restarts_after_output_backpressure() {
        let inactivity_timeout = Duration::from_secs(10);
        let (mut invocation_task, invoker_output_rx, _notification_tx, _) =
            silent_invocation_task(inactivity_timeout, inactivity_timeout, NonZeroUsize::MIN);
        invocation_task.send_invoker_tx(InvocationTaskOutputInner::Closed);
        let mut runner = ServiceProtocolRunner::new(
            &mut invocation_task,
            ServiceProtocolVersion::V5,
            &Deployment::mock(),
            1000,
        );
        let (http_stream_tx, _http_stream_rx) = mpsc::unbounded_channel();
        let mut decoder_stream = futures::stream::pending();
        let mut outbound_budget = LocalMemoryPool::unlimited();
        let mut attempt_span = ServiceSpan::noop();
        let mut storage_reader = EmptyStorageReader;
        let mut bidi_stream_loop = std::pin::pin!(runner.bidi_stream_loop(
            http_stream_tx,
            &mut decoder_stream,
            &mut storage_reader,
            JournalKind::V2,
            0,
            &mut outbound_budget,
            &mut attempt_span,
        ));

        assert!(
            tokio::time::timeout(inactivity_timeout / 2, &mut bidi_stream_loop)
                .await
                .is_err()
        );
        // Expire the original timer and free capacity before the runner next polls.
        tokio::time::advance(inactivity_timeout).await;
        invoker_output_rx.recv().await;
        assert!(
            tokio::time::timeout(3 * inactivity_timeout / 4, &mut bidi_stream_loop)
                .await
                .is_err(),
            "the original deadline must not expire after reads resume"
        );
        assert!(matches!(
            tokio::time::timeout(inactivity_timeout / 2, &mut bidi_stream_loop).await,
            Ok(TerminalLoopState::Continue(()))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_replay_fails_after_replay_timeout() {
        let replay_timeout = Duration::from_secs(30);
        // Longer than the replay timeout, and it would let the handler override them.
        let handler_timeout = Duration::from_secs(3600);

        let (mut invocation_task, _invoker_output_rx, _notification_tx, _) =
            silent_invocation_task(handler_timeout, replay_timeout, NonZeroUsize::MAX);
        let mut runner = ServiceProtocolRunner::new(
            &mut invocation_task,
            ServiceProtocolVersion::V5,
            &Deployment::mock(),
            1000,
        );

        // Keep the body receiver alive, the deployment just never reads from it.
        let (http_stream_tx, _http_stream_rx) = mpsc::unbounded_channel();
        let mut decoder_stream = futures::stream::pending();
        let mut outbound_budget = LendableMemoryPool::new(LocalMemoryPool::unlimited());
        let mut attempt_span = ServiceSpan::noop();

        let started = tokio::time::Instant::now();
        let result = runner
            .run_inner(
                StalledJournalTransaction,
                ProtocolType::BidiStream,
                JournalMetadata::new(
                    1,
                    ServiceInvocationSpanContext::empty(),
                    None,
                    None,
                    MillisSinceEpoch::UNIX_EPOCH,
                    0,
                    JournalKind::V2,
                ),
                None,
                http_stream_tx,
                &mut decoder_stream,
                EmptyStorageReader,
                &mut outbound_budget,
                &mut attempt_span,
            )
            .await;

        assert!(
            matches!(
                result,
                TerminalLoopState::Failed(InvokerError::ReplayTimeoutFired(timeout))
                    if Duration::from(timeout) == replay_timeout
            ),
            "the attempt should fail with the replay timeout"
        );
        assert_eq!(started.elapsed(), replay_timeout);
    }

    #[test]
    fn call_with_deployment_affinity_resolves_target_on_caller_deployment() {
        let caller_deployment_id = DeploymentId::new();
        let mut resolver = MockInvocationTargetResolver::default();
        // Latest revision: `handler` is exclusive, `old_handler` was removed.
        resolver.add(
            "Greeter",
            ServiceType::VirtualObject,
            [(
                "handler",
                InvocationTargetMetadata::mock(InvocationTargetType::VirtualObject(
                    VirtualObjectHandlerType::Exclusive,
                )),
            )],
        );
        // Caller's revision: `handler` is shared, `old_handler` still exists.
        let shared = InvocationTargetMetadata::mock(InvocationTargetType::VirtualObject(
            VirtualObjectHandlerType::Shared,
        ));
        resolver.add_for_deployment(
            caller_deployment_id,
            "Greeter",
            ServiceType::VirtualObject,
            [("handler", shared.clone()), ("old_handler", shared)],
        );

        let other_deployment_id = DeploymentId::new();
        let resolve = |deployment_id: &DeploymentId, handler: &str, policy| {
            resolve_call_request(
                &resolver,
                deployment_id,
                InvokeRequest {
                    service_name: "Greeter".into(),
                    handler_name: handler.to_owned().into(),
                    headers: vec![],
                    key: "key".into(),
                    idempotency_key: None,
                    scope: None,
                    limit_key: None,
                    deployment_affinity_policy: policy,
                    span_relation: SpanRelation::None,
                    parameter: Bytes::new(),
                },
            )
        };
        let target_ty = |deployment_id, handler, policy| {
            resolve(deployment_id, handler, policy)
                .unwrap()
                .invocation_target
                .invocation_target_ty()
        };
        let exclusive = InvocationTargetType::VirtualObject(VirtualObjectHandlerType::Exclusive);
        let shared = InvocationTargetType::VirtualObject(VirtualObjectHandlerType::Shared);

        // Without affinity, the latest revision is used.
        assert_eq!(target_ty(&caller_deployment_id, "handler", None), exclusive);
        assert!(matches!(
            resolve(&caller_deployment_id, "old_handler", None),
            Err(CommandPreconditionError::ServiceHandlerNotFound(..))
        ));

        // With affinity, the caller's revision is used.
        for policy in [
            DeploymentAffinityPolicy::Preferred,
            DeploymentAffinityPolicy::Required,
        ] {
            assert_eq!(
                target_ty(&caller_deployment_id, "handler", Some(policy)),
                shared
            );
            assert_eq!(
                target_ty(&caller_deployment_id, "old_handler", Some(policy)),
                shared
            );
        }

        // When the caller's deployment doesn't serve the handler, `Preferred` falls back to the
        // latest revision and `Required` rejects the call.
        assert_eq!(
            target_ty(
                &other_deployment_id,
                "handler",
                Some(DeploymentAffinityPolicy::Preferred)
            ),
            exclusive
        );
        assert!(matches!(
            resolve(
                &other_deployment_id,
                "handler",
                Some(DeploymentAffinityPolicy::Required)
            ),
            Err(CommandPreconditionError::ServiceHandlerNotInDeployment(_, _, id))
                if id == other_deployment_id
        ));
    }
}
