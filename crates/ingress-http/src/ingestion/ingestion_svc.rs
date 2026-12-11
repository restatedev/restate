// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The `IngestionSvc` gRPC service and its streaming ingestion logic.
//!
//! ## The `Ingest` stream
//!
//! `Ingest` is a bidirectional gRPC stream. The client sends a sequence of
//! [`IngestionRequest`] frames and the server replies with [`IngestionResponse`]
//! frames. The request stream must begin with a `Start` frame; afterwards the
//! client sends `IngestionDefaults` frames (updating the per-record defaults) and
//! `IngestionInvocation` frames (the actual records to ingest). The wire contract is
//! defined in `protobuf/ingestion_svc.proto`.
//!
//! Each request stream is driven by an [`IngestionStream`] state machine, unfolded
//! into the response stream via [`IngestionStream::step`]. The machine moves
//! through [`State::WaitingStart`] → [`State::Processing`] → [`State::Terminated`].
//!
//! ## Flow control (send window)
//!
//! Ingestion is flow-controlled with a byte-based send window, mirroring the
//! `WindowUpdate` frame in the proto. The server tracks
//! [`ProcessorState::current_window_size`]: receiving an `Invocation` subtracts its
//! encoded size, and those bytes are handed back to the client once that record
//! commits.
//!
//! A [`WindowUpdate`] does one thing only: it replenishes the window by
//! `increment_bytes`. It is not an ack; acking is carried by the enclosing
//! [`IngestionResponse`] (see below), independently of which variant it holds.
//!
//! A client starts on an implicit [`MIN_WINDOW_SIZE`] it is never told about, so the
//! first `WindowUpdate` of a stream only tops that floor up to the configured
//! maximum. To avoid a response per commit, reclaimed bytes are then accumulated and
//! released in a single update once they reach [`RECLAIM_WINDOW_THRESHOLD`] percent
//! of the maximum window, or once there is nothing left to wait for (no inflight
//! commit and no invocation already readable on the inbound stream). The client may
//! let the window go negative for a single oversized invocation, but sending more
//! once it is depleted is a protocol violation and results in a `GO_AWAY` error.
//!
//! ## Committing and acking records
//!
//! For each `Invocation` the server resolves the invocation target against the
//! schema, builds a WAL [`Envelope`] (see [`IngestionStream::build_envelope`]) and
//! hands it to the [`IngestionClient`]. The returned [`RecordCommit`] future is
//! pushed onto [`ProcessorState::inflight`] and awaited in order, so
//! `last_committed` advances monotonically and back-pressure from the log flows back
//! to the client through the window. Invocation offsets must strictly increase; a
//! repeated or out-of-order offset is a `GO_AWAY` violation.
//!
//! Every [`IngestionResponse`] carries the current `last_committed`, and when it is
//! set it acks every record up to and including that offset. This holds for
//! responses carrying an error just as much as for those carrying a `WindowUpdate`,
//! so a client whose stream is torn down can always resume from the offset on the
//! last response it saw. It is left unset only when nothing has been committed yet
//! on the stream, for example when the `Start` frame itself is rejected. That is why
//! the field is optional: offsets are 0-based, so "offset 0 committed" has to stay
//! distinguishable from "nothing committed".

use std::collections::VecDeque;
use std::hash::Hash;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::time::Duration;

use futures::future::OptionFuture;
use futures::stream::{BoxStream, Peekable};
use futures::{FutureExt, Stream, StreamExt};
use opentelemetry::global::ObjectSafeSpan;
use opentelemetry::propagation::{Extractor, TextMapPropagator};
use opentelemetry::trace::{SpanContext, TraceContextExt};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use prost::Message;
use tokio_util::time::FutureExt as TokioFutureExt;
use tonic::{Request, Response, Status, Streaming};

use restate_core::network::TransportConnect;
use restate_ingestion_client::{Ingestion, IngestionClient, IngestionError, RecordCommit};
use restate_types::config::Configuration;
use restate_types::errors::GenericError;
use restate_types::identifiers::{
    DeploymentId, InvocationId, PartitionProcessorRpcRequestId,
    UNSCOPED_SERVICE_PARTITION_KEY_FANOUT, unscoped_service_partition_key,
};
use restate_types::invocation::{
    Header, InvocationTarget, InvocationTargetType, ServiceInvocation, Source, SpanRelation,
    WorkflowHandlerType,
};
use restate_types::limit_key::parse_limit_key;
use restate_types::live::Live;
use restate_types::logs::{BodyWithKeys, Keys};
use restate_types::schema::deployment::{TagFallback, validate_deployment_tag};
use restate_types::schema::invocation_target::{DeploymentStatus, InvocationTargetResolver};
use restate_types::sharding::{PartitionKey, WithPartitionKey};
use restate_types::time::MillisSinceEpoch;
use restate_types::{Scope, Versioned, limit_key};
use restate_util_string::{ReString, RestrictedValue, RestrictedValueError};
use restate_wal_protocol::v2::commands::InvokeCommand;
use restate_wal_protocol::v2::{Dedup, Envelope, Raw};

/// Generated protobuf bindings for `dev.restate.ingress.ingestion`
/// (see `protobuf/ingestion_svc.proto`).
pub mod proto {
    tonic::include_proto!("dev.restate.ingress.ingestion.v1");
}

use proto::ingestion_svc_server::{IngestionSvc, IngestionSvcServer};
use proto::{
    IngestionDefaults, IngestionInvocation, IngestionRequest, IngestionResponse, WindowUpdate,
    ingestion_request, ingestion_request::Kind, ingestion_response,
};
use tracing::debug;

use crate::handler::is_reserved_header_name;
use crate::ingestion::ingestion_svc::Error::BadRequestWithOffset;
use crate::ingestion::ingestion_svc::proto::DeduplicationMode;
use crate::metric_definitions::{
    INGESTION_AWAITING_PERMITS_BYTES, INGESTION_COMMITTED_BYTES, INGESTION_COMMITTED_RECORDS,
    INGESTION_INFLIGHT_BYTES,
};

/// Builds the tonic server that serves [`IngestionSvc`], wrapping a fresh
/// [`IngestionService`] configured with the given ingestion client, schema
/// resolver and maximum send-window size.
pub(crate) fn ingestion_server<T, Schemas>(
    ingestion_client: IngestionClient<T, Envelope<Raw>>,
    schemas: Live<Schemas>,
    max_window_size: NonZeroU32,
    max_message_size: usize,
) -> IngestionSvcServer<IngestionService<T, Schemas>>
where
    Schemas: InvocationTargetResolver + Versioned + Clone + Send + Sync + 'static,
{
    IngestionSvcServer::new(IngestionService::new(
        ingestion_client,
        schemas,
        max_window_size,
    ))
    .max_decoding_message_size(max_message_size)
    .max_encoding_message_size(max_message_size)
}

/// The initial send window every client may assume before it has seen any
/// `WindowUpdate`. This is the floor of the protocol: the server never
/// advertises less than this, but it can grow the window beyond it by
/// sending `WindowUpdate` messages.
pub const MIN_WINDOW_SIZE: NonZeroU32 = NonZeroU32::new(32 * 1024).expect("non-zero"); // 32KiB according to specs
/// Maximum supported producer id length
pub const MAX_PRODUCER_ID_LEN: usize = 256;
/// Maximum supported integration string length
pub const MAX_INTEGRATION_STRING_LEN: usize = 64;
/// Maximum supported header size
pub const HEADERS_SIZE_LIMIT: usize = 2 * 1024; //2KiB

/// Percentage of the maximum window size that must be reclaimed before a
/// `WindowUpdate` is sent to the client.
///
/// Sending an update for every committed record would be wasteful, so updates
/// are batched: reclaimed credit is withheld until it reaches this percentage
/// of the maximum window size, then handed back in a single `WindowUpdate`.
///
/// The scheme is modelled on HTTP/2 flow control. The h2 spec deliberately
/// leaves the update algorithm to implementations; the Rust `h2` crate uses a
/// single 50% threshold on reclaimed bytes, and we follow that here. It may
/// become configurable later.
///
/// The two knobs that trade memory against stalls are the maximum window size
/// and this threshold. A larger window with a lower threshold (more frequent
/// updates) reduces stalls on high-latency connections at the cost of more
/// memory held per stream.
pub(super) const RECLAIM_WINDOW_THRESHOLD: u32 = 50; // 50% of max window size

/// The [`IngestionSvc`] implementation.
///
/// Cheaply cloneable: tonic clones the service per connection, so every field is
/// shared/handle-like. It holds the [`IngestionClient`] used to append envelopes to
/// Bifrost, a [`Live`] handle to the schema (re-pinned per use to pick up updates)
/// and the configured maximum send-window size handed to each stream.
#[derive(Clone)]
pub(crate) struct IngestionService<T, Schemas> {
    ingestion_client: IngestionClient<T, Envelope<Raw>>,
    schemas: Live<Schemas>,
    max_window_size: NonZeroU32,
}

impl<T, Schemas> IngestionService<T, Schemas> {
    fn new(
        ingestion_client: IngestionClient<T, Envelope<Raw>>,
        schemas: Live<Schemas>,
        max_window_size: NonZeroU32,
    ) -> Self {
        Self {
            ingestion_client,
            schemas,
            max_window_size,
        }
    }
}

#[tonic::async_trait]
impl<T, Schemas> IngestionSvc for IngestionService<T, Schemas>
where
    T: TransportConnect,
    Schemas: InvocationTargetResolver + Versioned + Clone + Send + Sync + 'static,
{
    type IngestStream = BoxStream<'static, Result<IngestionResponse, Status>>;

    async fn ingest(
        &self,
        request: Request<Streaming<IngestionRequest>>,
    ) -> Result<Response<Self::IngestStream>, Status> {
        let stream = IngestionStream::new(
            request.into_inner(),
            self.ingestion_client.clone(),
            self.schemas.clone(),
            self.max_window_size,
        );
        // todo(azmy): Handle shutdown signal and send the client proper shuting down error
        let response = futures::stream::unfold(stream, IngestionStream::step);

        Ok(Response::new(response.boxed()))
    }
}

pub(super) struct IngestionStream<I, S, Schemas>
where
    S: Stream,
{
    inbound: Peekable<S>,
    ingestion_client: I,
    schemas: Live<Schemas>,
    state: State,
    max_window_size: NonZeroU32,

    /// Don't yield until the reclaimed window size is greater than
    /// this reclaim threshold.
    reclaim_threshold: u32,
}

/// The lifecycle state of an [`IngestionStream`].
enum State {
    /// Initial state: no `Start` frame has been received yet. The next step
    /// reads and validates the mandatory `Start` frame.
    WaitingStart,
    /// A `Start` frame was accepted; the boxed [`ProcessorState`] holds the
    /// per-stream context (settings, window size, inflight commits) while
    /// records are being ingested. Boxed to keep the enum (and the future that
    /// holds it) small, since this is the large variant.
    Processing { state: Box<ProcessorState> },
    /// Terminal state: the stream has ended (client drained, fatal error, or a
    /// duplicate `Start`). No further frames are produced.
    Terminated,
}

impl<I, S, Schemas> IngestionStream<I, S, Schemas>
where
    I: Ingestion<Envelope<Raw>>,
    S: Stream<Item = Result<IngestionRequest, Status>> + Unpin,
    Schemas: InvocationTargetResolver + Versioned + Clone + Send + Sync + 'static,
{
    pub(super) fn new(
        inbound: S,
        ingestion_client: I,
        schemas: Live<Schemas>,
        max_window_size: NonZeroU32,
    ) -> Self {
        // the protocol floor: a client may always spend `MIN_WINDOW_SIZE`, so a
        // stream can never operate on a smaller window than that.
        let max_window_size = max_window_size.max(MIN_WINDOW_SIZE);

        Self {
            inbound: inbound.peekable(),
            ingestion_client,
            schemas,
            state: State::WaitingStart,
            max_window_size,
            reclaim_threshold: (max_window_size
                .get()
                .saturating_mul(RECLAIM_WINDOW_THRESHOLD)
                / 100),
        }
    }

    /// Advances the state machine by one step, returning the next response frame
    pub(super) async fn step(mut self) -> Option<(Result<IngestionResponse, Status>, Self)> {
        loop {
            let state = std::mem::replace(&mut self.state, State::Terminated);

            match state {
                State::Terminated => return None,
                State::WaitingStart => {
                    let state = match self.wait_start().await {
                        Ok(settings) => settings,
                        Err(err) => {
                            debug!(
                                error=%err,
                                "Error encountered while waiting for ingestion start message"
                            );

                            let response = IngestionResponse {
                                last_committed: None,
                                response: Some(ingestion_response::Response::Error(err.into())),
                            };

                            self.state = State::Terminated;
                            return Some((Ok(response), self));
                        }
                    };

                    self.state = State::Processing {
                        state: Box::new(state),
                    };
                }
                State::Processing { mut state } => {
                    let response = match self.process(&mut state).await {
                        Ok(result) => {
                            let last_committed = state.last_committed;
                            let (increment_bytes, state) = match result {
                                ProcessorResult::Continue(increment_bytes) => {
                                    // Credit granted here is exactly the credit the client
                                    // is told about, keeping both sides in sync. It cannot
                                    // push the window past `max_window_size`: the bytes
                                    // consumed by an invocation are only ever returned once
                                    // its record commits, and the one grant that is not a
                                    // replenishment (the initial window in `process`) is
                                    // reachable only before any credit has been handed out.
                                    state.current_window_size += increment_bytes as i64;
                                    (increment_bytes, State::Processing { state })
                                }
                                ProcessorResult::Terminate => (0, State::Terminated),
                            };

                            self.state = state;

                            IngestionResponse {
                                last_committed,
                                response: Some(ingestion_response::Response::WindowUpdate(
                                    WindowUpdate { increment_bytes },
                                )),
                            }
                        }
                        Err(err) => {
                            debug!(
                                producer=%state.producer,
                                integration=%state.integration,
                                error=%err,
                                "Error encountered while processing ingestion messages"
                            );

                            IngestionResponse {
                                last_committed: state.last_committed,
                                response: Some(ingestion_response::Response::Error(err.into())),
                            }
                        }
                    };

                    return Some((Ok(response), self));
                }
            }
        }
    }

    fn validate_defaults(&self, settings: &mut IngestionDefaults) -> Result<(), Error> {
        let schemas = self.schemas.pinned();

        let service = settings.service.as_deref();
        let handler = settings.handler.as_deref();
        let deployment_tag =
            parse_deployment_tag(settings.deployment_tag.as_deref()).map_err(Error::BadRequest)?;

        match (service, handler) {
            (None, None) => Ok(()),
            (Some(service), None) => schemas
                .resolve_service_type_with_tag(service, deployment_tag, TagFallback::None)
                .map(|_| ())
                .ok_or_else(|| not_found(&*schemas, service, None, deployment_tag)),
            (None, Some(_)) => return Err(Error::BadRequest(BadRequestError::MissingService)),
            (Some(service), Some(handler)) => schemas
                .resolve_latest_invocation_target_with_tag(
                    service,
                    handler,
                    deployment_tag,
                    TagFallback::None,
                )
                .map(|_| ())
                .ok_or_else(|| not_found(&*schemas, service, Some(handler), deployment_tag)),
        }
        .map_err(|err| {
            // A lookup miss is only conclusive once the schema has been loaded.
            if schemas.valid() {
                Error::NotFound(err)
            } else {
                Error::SchemaNotReady
            }
        })?;

        // filter out headers reserved by the ingress
        settings.headers.retain(|k, _| !is_reserved_header_name(k));

        let headers_size = settings
            .headers
            .iter()
            .fold(0, |size, (k, v)| size + k.len() + v.len());

        if headers_size > HEADERS_SIZE_LIMIT {
            return Err(Error::BadRequest(BadRequestError::HeadersMaxSizeReached));
        }
        // scope extraction
        // todo: Store the parsed scope and limit key on the setting objects
        // and save few cycles in case invocations don't have their own scope/limit-key
        _ = settings
            .scope
            .as_deref()
            .map(|scope| RestrictedValue::new(ReString::from(scope)).map(Scope::new))
            .transpose()
            .map_err(|err| Error::BadRequest(BadRequestError::InvalidScope(err)))?;

        settings
            .limit_key
            .as_deref()
            .map(parse_limit_key::<ReString>)
            .transpose()
            .map_err(|err| Error::BadRequest(BadRequestError::InvalidLimitKey(err)))?
            .unwrap_or_default();

        Ok(())
    }

    /// Reads the first inbound frame and requires it to be a valid `Start`.
    async fn wait_start(&mut self) -> Result<ProcessorState, Error> {
        let first = self
            .inbound
            .next()
            .timeout(Duration::from_secs(2))
            .await
            .map_err(|_| Error::GoAway(GoAwayError::Timeout))?
            .ok_or_else(|| Error::GoAway(GoAwayError::ExpectingStartMessage))?
            .map_err(|status| {
                Error::GoAway(GoAwayError::Unknown(
                    format!("Received status: {status}").into(),
                ))
            })?;

        let payload = first
            .kind
            .ok_or_else(|| Error::GoAway(GoAwayError::MissingRequestKind))?;

        let ingestion_request::Kind::Start(start) = payload else {
            return Err(Error::GoAway(GoAwayError::ExpectingStartMessage));
        };

        if start.producer_id.len() > MAX_PRODUCER_ID_LEN {
            return Err(Error::GoAway(GoAwayError::InvalidProducer(
                "exceeds maximum length",
            )));
        }

        if start.integration.len() > MAX_INTEGRATION_STRING_LEN {
            return Err(Error::GoAway(GoAwayError::InvalidIntegration(
                "exceeds maximum length",
            )));
        }

        let mut defaults = start.defaults;
        if let Some(ref mut defaults) = defaults {
            self.validate_defaults(defaults)?;
        }

        debug!(
            producer = start.producer_id,
            integration = start.integration,
            "Start processing ingestion stream"
        );

        let dedup_mode = DedupMode::create(
            proto::DeduplicationMode::try_from(start.deduplication_mode)
                .map_err(|_| BadRequestError::UnknownDeduplicationMode)?,
            &start.producer_id,
        )?;

        Ok(ProcessorState::new(
            start.producer_id,
            start.integration,
            dedup_mode,
            defaults.unwrap_or_default(),
        ))
    }

    /// Runs one processing burst and returns when it is time to emit a response.
    ///
    /// The client starts out on the implicit [`MIN_WINDOW_SIZE`] and is never told
    /// about it, so nothing is emitted up front. The credit the server is willing
    /// to grant on top of that floor is instead seeded into `replenish_size` before
    /// any work is done, and rides along with the next `WindowUpdate` this burst
    /// produces.
    ///
    /// It drives a `select!` loop that concurrently:
    /// * pulls the next inbound frame and applies it via [`Self::handle_incoming`]
    ///   (buffering the resulting commit future in `inflight`), and
    /// * awaits the oldest inflight commit; on completion it pops it, advances
    ///   `last_committed`, bumps the ingested counter and accumulates the bytes to
    ///   `replenish_size`.
    ///
    /// It returns `Continue(replenish_size)` (asking the server to send a
    /// `WindowUpdate`) once nothing is left in flight, or once `replenish_size`
    /// has reached `reclaim_threshold`. When the inbound stream ends it drains the
    /// remaining inflight commits in order and returns `Terminate`.
    async fn process(&mut self, state: &mut ProcessorState) -> Result<ProcessorResult, Error> {
        let mut replenish_size: u32 = 0;

        // Start of the stream: nothing has been sent yet and the window is still
        // at the minimum the client assumed, so top it up to the maximum window.
        if state.inflight.is_empty() && state.current_window_size == MIN_WINDOW_SIZE.get() as i64 {
            replenish_size = self.max_window_size.get() - MIN_WINDOW_SIZE.get();
        }

        loop {
            let head = OptionFuture::from(state.inflight.front_mut());
            let mut inbound = Pin::new(&mut self.inbound);

            tokio::select! {
                incoming = inbound.next() => {
                    let Some(incoming) = incoming else {
                        // drain.
                        break;
                    };

                    self.handle_incoming(state, incoming).await?;
                }
                Some(committed) = head => {
                    // a record has been committed. It's now safe to
                    state.inflight.pop_front();
                    let (offset, invocation_size) = committed.map_err(|_| Error::Shutdown)?;

                    metrics::counter!(INGESTION_COMMITTED_RECORDS).increment(1);
                    metrics::counter!(INGESTION_COMMITTED_BYTES).increment(invocation_size as u64);

                    state.last_committed = Some(offset);
                    replenish_size = replenish_size.saturating_add(invocation_size);

                    // Note: Peeking will actually try to fetch the next item from the stream
                    // and hence consume memory that is not (yet) counted against the
                    // inflight window.
                    let has_pending_invocation = matches!(
                        inbound.peek().now_or_never(),
                        Some(Some(Ok(IngestionRequest { kind: Some(Kind::Invocation(_)) })))
                    );
                    if (state.inflight.is_empty() && !has_pending_invocation)
                        || replenish_size >= self.reclaim_threshold
                    {
                        // yielding now will force the stream to send a
                        // window update message to restore the window size
                        // and also update the last committed offset.
                        return Ok(ProcessorResult::Continue(replenish_size));
                    }
                }
            }
        }

        debug!(
            integration = %state.integration,
            producer = %state.producer,
            "Draining inflight records"
        );

        // draining of inflight commits
        for commit in state.inflight.drain(..) {
            let (offset, invocation_size) = commit.await.map_err(|_| Error::Shutdown)?;
            state.last_committed = Some(offset);
            metrics::counter!(INGESTION_COMMITTED_RECORDS).increment(1);
            metrics::counter!(INGESTION_COMMITTED_BYTES).increment(invocation_size as u64);
        }

        Ok(ProcessorResult::Terminate)
    }

    /// Applies a single inbound frame to `state`.
    async fn handle_incoming(
        &mut self,
        state: &mut ProcessorState,
        request: Result<IngestionRequest, Status>,
    ) -> Result<(), Error> {
        let request = request.map_err(|status| Error::GoAway(GoAwayError::unknown(status)))?;

        let Some(payload) = request.kind else {
            return Err(Error::GoAway(GoAwayError::MissingRequestKind));
        };

        match payload {
            Kind::Start(_) => {
                return Err(Error::GoAway(GoAwayError::UnexpectedStartMessage));
            }
            Kind::Defaults(mut defaults) => {
                self.validate_defaults(&mut defaults)?;
                state.defaults = defaults;
            }
            Kind::Invocation(invocation) => {
                if state.current_window_size <= 0 {
                    return Err(Error::GoAway(GoAwayError::WindowSizeViolation));
                }

                // it's okay if window size goes below zero for a single message
                // but the client should not send more unless it receives a
                // window update.
                let invocation_size = u32::try_from(invocation.encoded_len())
                    .map_err(|_| Error::GoAway(GoAwayError::WindowSizeViolation))?;

                metrics::counter!(INGESTION_AWAITING_PERMITS_BYTES)
                    .increment(invocation_size as u64);
                state.current_window_size -= invocation_size as i64;
                let offset = invocation.offset;
                if state
                    .last_inflight
                    .is_some_and(|last_inflight| last_inflight >= offset)
                {
                    return Err(Error::GoAway(GoAwayError::OffsetViolation));
                }

                let (partition_key, envelope) = self.build_envelope(state, invocation)?;

                let commit = self
                    .ingestion_client
                    .ingest(
                        partition_key,
                        BodyWithKeys::new(envelope.into_raw(), Keys::Single(partition_key)),
                    )
                    .await
                    .map_err(|err| Error::Ingestion(offset, err))?
                    .map(|_| (offset, invocation_size));

                metrics::counter!(INGESTION_INFLIGHT_BYTES).increment(invocation_size as u64);
                state.last_inflight = Some(offset);
                state.inflight.push_back(commit);
            }
        }

        Ok(())
    }

    /// Builds the WAL [`Envelope`] for one record, mirroring
    /// `restate-ingress-kafka`'s `EnvelopeBuilder`.
    fn build_envelope(
        &self,
        state: &ProcessorState,
        record: IngestionInvocation,
    ) -> Result<(PartitionKey, Envelope<InvokeCommand>), Error>
    where
        Schemas: InvocationTargetResolver + Versioned,
    {
        let execution_time = record.invoke_time_ts_ms.map(MillisSinceEpoch::from);

        let service = record
            .service
            .as_deref()
            .or(state.defaults.service.as_deref())
            .ok_or(Error::BadRequestWithOffset(
                record.offset,
                BadRequestError::MissingService,
            ))?;
        let handler = record
            .handler
            .as_deref()
            .or(state.defaults.handler.as_deref())
            .ok_or(Error::BadRequestWithOffset(
                record.offset,
                BadRequestError::MissingHandler,
            ))?;

        let deployment_tag = parse_deployment_tag(
            record
                .deployment_tag
                .as_deref()
                .or(state.defaults.deployment_tag.as_deref()),
        )
        .map_err(|err| Error::BadRequestWithOffset(record.offset, err))?;

        let schemas = self.schemas.pinned();
        // A tag routes the invocation strictly: it never falls back to the routes without a tag.
        let target_meta = schemas
            .resolve_latest_invocation_target_with_tag(
                service,
                handler,
                deployment_tag,
                TagFallback::None,
            )
            .ok_or_else(|| {
                if !schemas.valid() {
                    Error::SchemaNotReadyWithOffset(record.offset)
                } else {
                    Error::NotFoundWithOffset(
                        record.offset,
                        not_found(&*schemas, service, Some(handler), deployment_tag),
                    )
                }
            })?;

        drop(schemas);

        if let DeploymentStatus::Deprecated(id) = target_meta.deployment_status {
            return Err(BadRequestWithOffset(
                record.offset,
                BadRequestError::DeprecatedDeployment(id),
            ));
        }

        if !target_meta.public {
            return Err(BadRequestWithOffset(
                record.offset,
                BadRequestError::PrivateService,
            ));
        }

        // Scope extraction
        // todo: If we parse and store scope and limit-keys
        // from settings, we can save few cpu cycles here
        let scope = record
            .scope
            .as_deref()
            .or(state.defaults.scope.as_deref())
            .map(|scope| RestrictedValue::new(ReString::from(scope)).map(Scope::new))
            .transpose()
            .map_err(|err| {
                Error::BadRequestWithOffset(record.offset, BadRequestError::InvalidScope(err))
            })?;

        let limit_key = record
            .limit_key
            .as_deref()
            .or(state.defaults.limit_key.as_deref())
            .map(parse_limit_key::<ReString>)
            .transpose()
            .map_err(|err| {
                Error::BadRequestWithOffset(record.offset, BadRequestError::InvalidLimitKey(err))
            })?
            .unwrap_or_default();

        if scope.is_none() && !limit_key.is_empty() {
            return Err(Error::BadRequestWithOffset(
                record.offset,
                BadRequestError::UnexpectedLimitKey,
            ));
        }

        let invocation_target = match target_meta.target_ty {
            InvocationTargetType::Service => {
                if record
                    .key
                    .as_deref()
                    .or(state.defaults.key.as_deref())
                    .is_some()
                {
                    return Err(Error::BadRequestWithOffset(
                        record.offset,
                        BadRequestError::UnexpectedKey,
                    ));
                }

                match scope {
                    Some(scope) => InvocationTarget::scoped_service(service, handler, scope),
                    None => InvocationTarget::service(service, handler),
                }
            }
            InvocationTargetType::VirtualObject(handler_ty) => {
                let key = record
                    .key
                    .as_deref()
                    .or(state.defaults.key.as_deref())
                    .ok_or_else(|| {
                        Error::BadRequestWithOffset(record.offset, BadRequestError::MissingKey)
                    })?;

                match scope {
                    Some(scope) => InvocationTarget::scoped_virtual_object(
                        service, key, handler, handler_ty, scope,
                    ),
                    None => InvocationTarget::virtual_object(service, key, handler, handler_ty),
                }
            }
            InvocationTargetType::Workflow(handler_ty) => {
                let key = record
                    .key
                    .as_deref()
                    .or(state.defaults.key.as_deref())
                    .ok_or_else(|| {
                        Error::BadRequestWithOffset(record.offset, BadRequestError::MissingKey)
                    })?;

                match scope {
                    Some(scope) => {
                        InvocationTarget::scoped_workflow(service, key, handler, handler_ty, scope)
                    }
                    None => InvocationTarget::workflow(service, key, handler, handler_ty),
                }
            }
        };

        let idempotency_key = record.idempotency_key.as_deref();

        if idempotency_key.is_some()
            && target_meta.target_ty
                == InvocationTargetType::Workflow(WorkflowHandlerType::Workflow)
        {
            return Err(Error::BadRequestWithOffset(
                record.offset,
                BadRequestError::UnexpectedIdempotencyKey,
            ));
        }

        let invocation_retention = target_meta.compute_retention(idempotency_key.is_some());

        // merge headers Defaults + Record headers
        let mut headers = state.defaults.headers.clone();

        for (name, value) in record.additional_headers {
            if !is_reserved_header_name(&name) {
                headers.insert(name, value);
            }
        }

        let headers_size = headers
            .iter()
            .fold(0, |size, (k, v)| size + k.len() + v.len());

        if headers_size > HEADERS_SIZE_LIMIT {
            return Err(Error::BadRequest(BadRequestError::HeadersMaxSizeReached));
        }

        let invocation_id =
            InvocationId::generate_or_else(&invocation_target, idempotency_key, || {
                // Deterministically generate a partition key for non-idempotent non-keyed
                // services respecting key fanout.
                unscoped_service_partition_key(
                    invocation_target.service_name(),
                    state.producer_hash.wrapping_add(record.offset)
                        % UNSCOPED_SERVICE_PARTITION_KEY_FANOUT,
                )
            });

        let span_context = prepare_tracing_span(
            &invocation_id,
            &invocation_target,
            &state.integration,
            &state.producer,
            TraceContextExtractor {
                trace_parent: record.traceparent.as_deref(),
                trace_state: record.tracestate.as_deref(),
            },
            record.offset,
        );

        let source = if Configuration::pinned()
            .common
            .experimental
            .is_invocation_source_ingestion_enabled()
        {
            Source::Ingestion
        } else {
            restate_types::invocation::Source::Ingress(PartitionProcessorRpcRequestId::default())
        };

        let mut invocation =
            ServiceInvocation::initialize(invocation_id, invocation_target, source);

        invocation.with_related_span(SpanRelation::parent(span_context));
        invocation.argument = record.payload;
        invocation.headers = headers
            .into_iter()
            .map(|(k, v)| Header::new(k, v))
            .collect();
        invocation.idempotency_key = idempotency_key.map(Into::into);
        invocation.with_retention(invocation_retention);
        invocation.execution_time = execution_time;
        invocation.limit_key = limit_key;
        invocation.deployment_tag = deployment_tag.map(ReString::from);

        let dedup = match state.dedup_mode {
            DedupMode::None => Dedup::None,
            DedupMode::OffsetBased(producer_id) => Dedup::Arbitrary {
                prefix: None,
                producer_id: producer_id.into(),
                seq: record.offset,
            },
        };

        Ok((
            invocation.partition_key(),
            Envelope::new(dedup, InvokeCommand::from(invocation)),
        ))
    }
}

/// Parses the deployment tag of a record or of the stream's defaults. Empty means no tag.
fn parse_deployment_tag(tag: Option<&str>) -> Result<Option<&str>, BadRequestError> {
    let Some(tag) = tag.filter(|tag| !tag.is_empty()) else {
        return Ok(None);
    };
    if !Configuration::pinned()
        .common
        .experimental
        .is_deployment_tags_enabled()
    {
        return Err(BadRequestError::InvalidDeploymentTag(
            "deployment tags are disabled, enable them with experimental-enable-deployment-tags"
                .to_owned(),
        ));
    }
    validate_deployment_tag(tag)
        .map_err(|err| BadRequestError::InvalidDeploymentTag(err.to_string()))?;
    Ok(Some(tag))
}

/// Why a service or handler can't be resolved with the deployment tag.
fn not_found(
    schemas: &impl InvocationTargetResolver,
    service: &str,
    handler: Option<&str>,
    deployment_tag: Option<&str>,
) -> NotFoundError {
    match (
        schemas.resolve_service_type_with_tag(service, deployment_tag, TagFallback::None),
        handler,
        deployment_tag,
    ) {
        (Some(_), Some(handler), _) => NotFoundError::UnknownHandler {
            service: service.to_owned(),
            handler: handler.to_owned(),
        },
        (None, _, Some(tag)) if schemas.resolve_any_service_type(service).is_some() => {
            NotFoundError::NoDeploymentForTag {
                service: service.to_owned(),
                tag: tag.to_owned(),
            }
        }
        _ => NotFoundError::UnknownService {
            service: service.to_owned(),
        },
    }
}

#[allow(clippy::too_many_arguments)]
fn prepare_tracing_span(
    invocation_id: &InvocationId,
    invocation_target: &InvocationTarget,
    integration: &str,
    producer: &str,
    extractor: TraceContextExtractor<'_>,
    offset: u64,
) -> SpanContext {
    let tracing_context = TraceContextPropagator::new().extract(&extractor);
    let inbound_span = tracing_context.span();

    let relation = if inbound_span.span_context().is_valid() {
        SpanRelation::parent(inbound_span.span_context())
    } else {
        SpanRelation::None
    };

    let span = restate_tracing_instrumentation::info_invocation_span!(
        relation = relation,
        prefix = "ingestion",
        id = invocation_id,
        target = invocation_target,
        tags = (
            messaging.system = "ingestion",
            messaging.operation.type = "process",
            messaging.integration = integration.to_owned(),
            messaging.integration.offset = offset as i64,
            messaging.integration.producer = producer.to_owned()
        )
    );

    span.span_context().clone()
}

struct TraceContextExtractor<'a> {
    trace_parent: Option<&'a str>,
    trace_state: Option<&'a str>,
}

impl<'a> Extractor for TraceContextExtractor<'a> {
    fn get(&self, key: &str) -> Option<&str> {
        match key {
            "traceparent" => self.trace_parent,
            "tracestate" => self.trace_state,
            _ => None,
        }
    }

    fn keys(&self) -> Vec<&str> {
        vec!["traceparent", "tracestate"]
    }
}

/// Outcome of one [`IngestionStream::process`] burst.
enum ProcessorResult {
    /// Keep processing; the payload is the number of bytes to add back to the
    /// window in the emitted `WindowUpdate`.
    Continue(u32),
    /// The inbound stream ended and all inflight records were drained; the
    /// stream should transition to [`State::Terminated`].
    Terminate,
}

/// A committed log offset, as reported back to the client via
/// `Response.last_committed`.
type CommittedOffset = u64;

/// Errors raised while processing a stream. Each maps to a [`proto::Error`]
/// (with an [`proto::ErrorKind`]) via the [`From`] impl below. Variants suffixed
/// with `WithOffset` carry the offset of the record that caused them so the
/// client can associate the error with a specific invocation.
#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("Ingress is shutting down")]
    Shutdown,
    #[error("Protocol violation: {0}")]
    GoAway(#[from] GoAwayError),
    #[error("Invocation target not found: {0}")]
    NotFound(#[from] NotFoundError),
    #[error("Invocation target not found for invocation at offset {0}: {1}")]
    NotFoundWithOffset(u64, NotFoundError),
    #[error("The schema has not been loaded yet, retry later")]
    SchemaNotReady,
    #[error("The schema has not been loaded yet, retry the invocation at offset {0} later")]
    SchemaNotReadyWithOffset(u64),
    #[error("Bad request: {0}")]
    BadRequest(#[from] BadRequestError),
    #[error("Bad request for invocation at offset {0}: {1}")]
    BadRequestWithOffset(u64, BadRequestError),
    #[error("Internal ingestion error as offset {0}: {1}")]
    Ingestion(u64, IngestionError),
}

impl From<Error> for proto::Error {
    fn from(value: Error) -> Self {
        let (invocation_offset, kind) = match value {
            Error::Shutdown => (None, proto::ErrorKind::ShuttingDown),
            Error::GoAway(_) => (None, proto::ErrorKind::GoAway),
            Error::Ingestion(offset, ref err) => {
                let kind = match err {
                    IngestionError::Closed(_) => proto::ErrorKind::ShuttingDown,
                    IngestionError::RecordMaxSizeExceeded { .. } => proto::ErrorKind::BadRequest,
                    IngestionError::PartitionTableError(_) => proto::ErrorKind::Unknown,
                };

                (Some(offset), kind)
            }
            Error::NotFound(_) => (None, proto::ErrorKind::NotFound),
            Error::NotFoundWithOffset(offset, _) => (Some(offset), proto::ErrorKind::NotFound),
            Error::SchemaNotReady => (None, proto::ErrorKind::Unavailable),
            Error::SchemaNotReadyWithOffset(offset) => {
                (Some(offset), proto::ErrorKind::Unavailable)
            }
            Error::BadRequest(_) => (None, proto::ErrorKind::BadRequest),
            Error::BadRequestWithOffset(offset, _) => (Some(offset), proto::ErrorKind::BadRequest),
        };

        Self {
            invocation_offset,
            kind: kind.into(),
            message: value.to_string(),
        }
    }
}

/// A protocol violation by the client. Any of these maps to
/// [`proto::ErrorKind::GoAway`] and tears the stream down: the client is
/// expected to reconnect rather than continue.
#[derive(Debug, thiserror::Error)]
enum GoAwayError {
    #[error("Expecting Start message")]
    ExpectingStartMessage,
    #[error("Required producer id")]
    RequiredProducerID,
    #[error("Unexpected Start message")]
    UnexpectedStartMessage,
    #[error("window size violation")]
    WindowSizeViolation,
    #[error("offset value violation")]
    OffsetViolation,
    #[error("Missing request kind")]
    MissingRequestKind,
    #[error("Timeout")]
    Timeout,
    #[error("Invalid producer string: {0}")]
    InvalidProducer(&'static str),
    #[error("Invalid integration string: {0}")]
    InvalidIntegration(&'static str),
    #[error(transparent)]
    Unknown(#[from] GenericError),
}

impl GoAwayError {
    fn unknown(err: impl Into<GenericError>) -> Self {
        Self::Unknown(err.into())
    }
}

/// A malformed record: a mandatory field could not be resolved from either the
/// record or the stream settings. Maps to [`proto::ErrorKind::BadRequest`].
#[allow(clippy::enum_variant_names)]
#[derive(Debug, thiserror::Error)]
enum BadRequestError {
    #[error("Missing service key")]
    MissingService,
    #[error("Service is private")]
    PrivateService,
    #[error("Missing service handler")]
    MissingHandler,
    #[error("Missing required service key")]
    MissingKey,
    #[error("Unexpected service key")]
    UnexpectedKey,
    #[error("Invalid scope: {0}")]
    InvalidScope(RestrictedValueError),
    #[error("Unexpected limit key without scope")]
    UnexpectedLimitKey,
    #[error("Invalid limit key: {0}")]
    InvalidLimitKey(limit_key::ParseError),
    #[error("Unexpected idempotency key for the handler type")]
    UnexpectedIdempotencyKey,
    #[error("Deployment '{0}' is deprecated")]
    DeprecatedDeployment(DeploymentId),
    #[error("Unknown deduplication mode")]
    UnknownDeduplicationMode,
    #[error("Headers are exceeding maximum allowed size")]
    HeadersMaxSizeReached,
    #[error("Invalid deployment tag: {0}")]
    InvalidDeploymentTag(String),
}

/// The referenced invocation target does not exist in the current schema. Maps
/// to [`proto::ErrorKind::NotFound`].
#[derive(Debug, thiserror::Error)]
enum NotFoundError {
    #[error("Unknown service {service}")]
    UnknownService { service: String },
    #[error("Unknown service handler {service}/{handler}")]
    UnknownHandler { service: String, handler: String },
    #[error("The deployment tag {tag} doesn't route the service {service} to any deployment")]
    NoDeploymentForTag { service: String, tag: String },
}

#[derive(Debug, Clone, Hash)]
enum DedupMode {
    None,
    OffsetBased(u128),
}

impl DedupMode {
    fn create(mode: DeduplicationMode, producer: impl AsRef<str>) -> Result<Self, GoAwayError> {
        let value = match mode {
            DeduplicationMode::Disabled => Self::None,
            DeduplicationMode::OffsetBased => {
                let producer = producer.as_ref();
                if producer.is_empty() {
                    return Err(GoAwayError::RequiredProducerID);
                }
                // NOTE: We cannot change this hasher because this would
                // produce a different producer id.
                let mut hasher = xxhash_rust::xxh3::Xxh3::default();
                producer.hash(&mut hasher);
                Self::OffsetBased(hasher.digest128())
            }
        };

        Ok(value)
    }
}

/// Per-stream context held while in [`State::Processing`].
///
/// Created once the `Start` frame is accepted and carried for the lifetime of the
/// stream. It tracks the current defaults (`settings`), the flow-control window and
/// the queue of records awaiting commit.
struct ProcessorState {
    /// Hash of the producer id used for deduplication, or `None` when the
    /// producer id was empty (deduplication disabled for the stream).
    dedup_mode: DedupMode,
    /// Hash of the producer used to calculate the scatter bucket
    producer_hash: u64,
    /// The raw producer id from the `Start` frame, used for metric labels and
    /// logging.
    producer: ReString,
    /// The `name/version` integration identifier from the `Start` frame.
    integration: ReString,
    /// Current per-record defaults; replaced whenever a `Defaults` frame arrives.
    defaults: IngestionDefaults,
    /// Highest committed offset so far, or `None` if nothing has committed yet.
    /// Offsets are 0-based, hence the `Option`.
    last_committed: Option<CommittedOffset>,
    /// Highest inflight offset. Mainly used to validate
    /// offset monotonicity.
    last_inflight: Option<CommittedOffset>,
    /// Remaining send-window credit in bytes. Debited when an invocation is
    /// received and replenished when it commits; may briefly go negative for a
    /// single oversized invocation.
    current_window_size: i64,
    /// Commit futures for submitted-but-not-yet-committed records, in submission
    /// order. Each resolves to `(offset, encoded_size)`.
    inflight: VecDeque<RecordCommit<(u64, u32)>>,
}

impl ProcessorState {
    fn new(
        producer_id: impl Into<ReString>,
        integration: impl Into<ReString>,
        dedup_mode: DedupMode,
        defaults: IngestionDefaults,
    ) -> Self {
        let producer = producer_id.into();
        let integration = integration.into();
        // NOTE: We cannot change this hasher because this would
        // produce a different bucket.
        let mut hasher = xxhash_rust::xxh3::Xxh3::default();
        producer.hash(&mut hasher);

        Self {
            dedup_mode,
            producer_hash: hasher.digest(),
            producer,
            integration,
            defaults,
            last_committed: None,
            last_inflight: None,
            current_window_size: MIN_WINDOW_SIZE.get() as i64,
            inflight: VecDeque::default(),
        }
    }
}
