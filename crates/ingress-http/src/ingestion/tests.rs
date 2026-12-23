// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Tests for the `Ingest` stream state machine.
//!
//! Both ends of the stream are driven by the test: the request stream is an mpsc
//! channel the test pushes frames into, and the response stream is unfolded by a
//! background task into a second channel (mirroring what tonic does, so the state
//! machine keeps stepping on its own). The ingestion side is a
//! [`MockIngestionClient`], so no cluster environment is needed: either records
//! commit as soon as they are ingested (see [`auto_commit`]) or the test takes
//! control of *when* every single record commits via [`IngestHandler`] and its
//! [`IngestHandlerResolver`].
//!
//! Tests run with a paused clock, so [`TestStream::settle`] can wait until the
//! state machine has consumed everything the test sent before commits are
//! released.

use std::collections::HashMap;
use std::future::Ready;
use std::hash::Hash;
use std::num::NonZeroU32;
use std::time::Duration;

use bytes::Bytes;
use futures::{FutureExt, StreamExt};
use prost::Message;
use restate_wal_protocol::v2::commands::InvokeCommand;
use restate_wal_protocol::v2::{CommandKind, Dedup, Envelope, Raw};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::Status;

use restate_ingestion_client::test::{MockIngestHandler, MockIngestionClient};
use restate_ingestion_client::{CancelledError, IngestionError, RecordCommit};
use restate_test_util::{assert, assert_eq};
use restate_types::identifiers::DeploymentId;
use restate_types::invocation::{InvocationTargetType, ServiceInvocation, WorkflowHandlerType};
use restate_types::live::Live;
use restate_types::logs::Keys;
use restate_types::schema::invocation_target::{DeploymentStatus, InvocationTargetMetadata};
use restate_types::time::MillisSinceEpoch;

use crate::ingestion::ingestion_svc::proto::ingestion_request::Kind;
use crate::ingestion::ingestion_svc::proto::{
    self, DeduplicationMode, ErrorKind, IngestionDefaults, IngestionInvocation, IngestionRequest,
    IngestionResponse, IngestionStart, ingestion_response,
};
use crate::ingestion::ingestion_svc::{IngestionStream, MIN_WINDOW_SIZE, RECLAIM_WINDOW_THRESHOLD};
use crate::mocks::{MockSchemas, mock_schemas};

const PRODUCER: &str = "test-producer";
const INTEGRATION: &str = "test-integration/1.0";
/// A `Service` target, from [`mock_schemas`].
const SERVICE: &str = "greeter.Greeter";
/// An exclusive `VirtualObject` target, from [`mock_schemas`].
const OBJECT: &str = "greeter.GreeterObject";
const WORKFLOW: &str = "greeter.GreeterWorkflow";
const PRIVATE: &str = "greeter.PrivateGreeter";
const DEPRECATED: &str = "greeter.DeprecatedGreeter";
const HANDLER: &str = "greet";

/// Default window for tests that are not about flow control. At exactly the
/// protocol minimum the server has no extra credit to advertise, so every
/// `WindowUpdate` such a test sees is a plain per-commit replenishment.
const TEST_WINDOW_SIZE: u32 = MIN_WINDOW_SIZE.get();

/// Opens a new `Ingest` stream with the given maximum send window, driving its
/// responses in the background.
fn stream<F>(max_window_size: u32, handler: F) -> TestStream
where
    F: MockIngestHandler<Envelope<Raw>> + Send + 'static,
{
    let (request_tx, request_rx) = mpsc::unbounded_channel();

    let stream = IngestionStream::new(
        UnboundedReceiverStream::new(request_rx),
        MockIngestionClient::new(handler),
        Live::from_value(test_schemas()),
        NonZeroU32::new(max_window_size).unwrap(),
    );

    let (response_tx, response_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut stream = std::pin::pin!(futures::stream::unfold(stream, IngestionStream::step));
        while let Some(v) = stream.next().await {
            response_tx.send(v).unwrap();
        }
    });

    TestStream {
        requests: Some(request_tx),
        responses: response_rx,
    }
}

/// The client side of a single `Ingest` stream.
struct TestStream {
    /// `None` once the client half-closed the request stream.
    requests: Option<mpsc::UnboundedSender<Result<IngestionRequest, Status>>>,
    responses: UnboundedReceiver<Result<IngestionResponse, Status>>,
}

impl TestStream {
    fn send(&self, kind: Kind) {
        self.send_request(IngestionRequest { kind: Some(kind) });
    }

    fn send_request(&self, request: IngestionRequest) {
        self.requests
            .as_ref()
            .expect("stream is not half-closed")
            .send(Ok(request))
            .expect("server stream is alive");
    }

    /// Half-closes the request stream, as a client that is done sending does.
    fn half_close(&mut self) {
        self.requests = None;
    }

    async fn next_response(&mut self) -> IngestionResponse {
        self.responses
            .recv()
            .await
            .expect("stream produced a response")
            .expect("responses are never transport errors")
    }

    /// Asserts the next response is a window update, returning
    /// `(increment_bytes, last_committed)`.
    async fn next_window_update(&mut self) -> (u32, Option<u64>) {
        let response = self.next_response().await;
        assert!(let Some(ingestion_response::Response::WindowUpdate(update)) = response.response,);
        (update.increment_bytes, response.last_committed)
    }

    /// Asserts the next response is an error, returning it together with
    /// `last_committed`.
    async fn next_error(&mut self) -> (proto::Error, Option<u64>) {
        let response = self.next_response().await;
        assert!(let Some(ingestion_response::Response::Error(error)) = response.response);
        (error, response.last_committed)
    }

    /// Lets the state machine (and the ingestion sessions) run until they are all
    /// waiting again, so that everything the test has sent so far has been applied.
    async fn settle(&self) {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    fn assert_no_response(&mut self) {
        assert!(self.responses.recv().now_or_never().is_none());
    }

    /// Asserts the server tore the stream down (every error frame is terminal).
    async fn assert_terminated(&mut self) {
        assert!(self.responses.recv().await.is_none());
    }
}

// -- Helpers ------------------------------------------------------------------

/// [`mock_schemas`] plus the targets needed to exercise the rejection paths.
fn test_schemas() -> MockSchemas {
    let mut private = InvocationTargetMetadata::mock(InvocationTargetType::Service);
    private.public = false;

    let mut deprecated = InvocationTargetMetadata::mock(InvocationTargetType::Service);
    deprecated.deployment_status = DeploymentStatus::Deprecated(DeploymentId::default());

    mock_schemas()
        .with_service_and_target(
            WORKFLOW,
            HANDLER,
            InvocationTargetMetadata::mock(InvocationTargetType::Workflow(
                WorkflowHandlerType::Workflow,
            )),
        )
        .with_service_and_target(PRIVATE, HANDLER, private)
        .with_service_and_target(DEPRECATED, HANDLER, deprecated)
}

fn defaults(service: Option<&str>, handler: Option<&str>) -> IngestionDefaults {
    IngestionDefaults {
        service: service.map(str::to_owned),
        handler: handler.map(str::to_owned),
        ..Default::default()
    }
}

fn start(defaults: Option<IngestionDefaults>) -> IngestionStart {
    IngestionStart {
        producer_id: PRODUCER.to_owned(),
        integration: INTEGRATION.to_owned(),
        deduplication_mode: DeduplicationMode::OffsetBased.into(),
        defaults,
    }
}

fn invocation(offset: u64) -> IngestionInvocation {
    IngestionInvocation {
        offset,
        payload: Bytes::from_static(b"payload"),
        ..Default::default()
    }
}

fn invocation_with_payload(offset: u64, payload_len: usize) -> IngestionInvocation {
    IngestionInvocation {
        offset,
        payload: Bytes::from(vec![b'x'; payload_len]),
        ..Default::default()
    }
}

/// Opens a stream and sends `start`. The server does not answer it: the client
/// runs on the implicit [`MIN_WINDOW_SIZE`] until the first `WindowUpdate`
/// arrives, see [`initial_window_is_topped_up_with_the_first_ack`].
fn started_stream<F>(max_window_size: u32, start: IngestionStart, handler: F) -> TestStream
where
    F: MockIngestHandler<Envelope<Raw>> + Send + 'static,
{
    let stream = stream(max_window_size, handler);
    stream.send(Kind::Start(start));
    stream
}

fn single_invoke(envelope: Envelope<Raw>) -> (ServiceInvocation, Dedup) {
    assert_eq!(envelope.kind(), CommandKind::Invoke);
    let envelope = envelope.into_typed::<InvokeCommand>();
    let (header, command) = envelope.split().expect("to decode");
    (command.into(), header.dedup().clone())
}

/// The producer id the server derives for [`PRODUCER`]; pins the hashing that
/// deduplication across streams depends on.
fn expected_producer_id() -> u128 {
    let mut hasher = xxhash_rust::xxh3::Xxh3::default();
    PRODUCER.hash(&mut hasher);
    hasher.digest128()
}

/// Ingestion handler that commits every record right away; for tests that either
/// never get as far as ingesting a record, or that do not care about *when*
/// records commit.
fn auto_commit(_keys: Keys, _record: Envelope<Raw>) -> Ready<Result<RecordCommit, IngestionError>> {
    std::future::ready(Ok(RecordCommit::resolved()))
}

/// One ingested record, together with the resolver of its pending commit.
type IngestedRecord = (
    oneshot::Sender<Result<(), CancelledError>>,
    Keys,
    Envelope<Raw>,
);

/// The test side of an [`IngestHandler`]: every ingested record shows up here and
/// stays uncommitted until the test resolves it.
struct IngestHandlerResolver {
    rx: mpsc::UnboundedReceiver<IngestedRecord>,
}

impl IngestHandlerResolver {
    /// Waits for the next ingested record and resolves its commit with the result
    /// of `f`.
    async fn handle_next<F>(&mut self, f: F)
    where
        F: FnOnce(Keys, Envelope<Raw>) -> Result<(), CancelledError>,
    {
        let (o, keys, envelope) = self.rx.recv().await.unwrap();
        o.send(f(keys, envelope)).unwrap();
    }

    /// Waits for the next ingested record, commits it and returns its envelope.
    async fn commit_next(&mut self) -> Envelope<Raw> {
        let (o, _keys, envelope) = self.rx.recv().await.unwrap();
        o.send(Ok(())).unwrap();
        envelope
    }
}

/// Ingestion handler that hands every record to the test through
/// [`IngestHandlerResolver`] instead of committing it.
struct IngestHandler {
    tx: mpsc::UnboundedSender<IngestedRecord>,
}

impl IngestHandler {
    fn new() -> (IngestHandler, IngestHandlerResolver) {
        let (tx, rx) = mpsc::unbounded_channel();
        (IngestHandler { tx }, IngestHandlerResolver { rx })
    }
}

impl MockIngestHandler<Envelope<Raw>> for IngestHandler {
    fn handle(
        &mut self,
        keys: Keys,
        record: Envelope<Raw>,
    ) -> impl Future<Output = Result<RecordCommit, IngestionError>> + Send + Sync + 'static {
        let (one_tx, one_rx) = oneshot::channel::<Result<(), CancelledError>>();
        self.tx.send((one_tx, keys, record)).unwrap();

        async { Ok(RecordCommit::with_resolver(one_rx)) }
    }
}

// -- Tests --------------------------------------------------------------------

/// Happy path: the stream builds one envelope per record and replenishes the
/// window while advancing `last_committed`. It also
/// pins the ack batching: while records are still in flight and the window is
/// healthy, commits do not each get their own response.
#[tokio::test(start_paused = true)]
async fn ingests_records_and_replenishes_window() {
    let (handler, mut resolver) = IngestHandler::new();

    let mut stream = started_stream(
        TEST_WINDOW_SIZE,
        start(Some(defaults(Some(SERVICE), Some(HANDLER)))),
        handler,
    );

    let first = invocation(0);
    let first_size = first.encoded_len() as u32;
    stream.send(Kind::Invocation(first));

    resolver
        .handle_next(|_keys, envelope| {
            let (invoke, dedup) = single_invoke(envelope);
            assert_eq!(invoke.invocation_target.service_name(), SERVICE);
            assert_eq!(invoke.invocation_target.handler_name(), HANDLER);
            assert_eq!(invoke.argument, Bytes::from_static(b"payload"));
            assert_eq!(
                dedup,
                Dedup::Arbitrary {
                    prefix: None,
                    producer_id: expected_producer_id().into(),
                    seq: 0
                }
            );
            Ok(())
        })
        .await;

    // and received an ack from the ingestion stream and proper window update
    assert_eq!(
        stream.next_window_update().await,
        (first_size, Some(0)),
        "the committed record replenishes exactly its own size"
    );

    // Two more records, committed one after the other. The window stays well above
    // the yield threshold, so the two commits are acked with a single response.
    let second = invocation(1);
    let third = invocation(2);
    let both_sizes = (second.encoded_len() + third.encoded_len()) as u32;
    stream.send(Kind::Invocation(second));
    stream.send(Kind::Invocation(third));

    for i in 1..=2 {
        resolver
            .handle_next(|_keys, envelope| {
                let (invoke, dedup) = single_invoke(envelope);
                assert_eq!(invoke.invocation_target.service_name(), SERVICE);
                assert_eq!(invoke.invocation_target.handler_name(), HANDLER);
                assert_eq!(invoke.argument, Bytes::from_static(b"payload"));
                assert_eq!(
                    dedup,
                    Dedup::Arbitrary {
                        prefix: None,
                        producer_id: expected_producer_id().into(),
                        seq: i
                    }
                );
                Ok(())
            })
            .await;
    }

    assert_eq!(stream.next_window_update().await, (both_sizes, Some(2)));
}

/// While the pipeline stays busy the server does not answer every commit: the
/// reclaimed bytes are accumulated and only handed back once they reach
/// [`RECLAIM_WINDOW_THRESHOLD`] percent of the maximum window. Whatever is left
/// over is returned as soon as the pipeline runs dry.
#[tokio::test(start_paused = true)]
async fn window_updates_are_batched_until_the_reclaim_threshold() {
    // The window is the protocol minimum, so the server has no extra credit to
    // advertise and the client owns the whole window from the first frame.
    let max_window_size = TEST_WINDOW_SIZE;
    let threshold = max_window_size * RECLAIM_WINDOW_THRESHOLD / 100;

    // Offsets 1..=4 so that every record encodes to the same size (offset 0 is the
    // proto3 default and is not encoded at all, which would make the first record
    // shorter than the rest).
    let records: Vec<_> = (1..=4)
        .map(|o| invocation_with_payload(o, 7 * 1024 - 200))
        .collect();
    let record_size = records[0].encoded_len() as u32;
    assert!(
        records
            .iter()
            .all(|r| r.encoded_len() as u32 == record_size)
    );

    // All four records fit in the window, and it takes exactly three commits to
    // reclaim enough bytes to cross the threshold.
    assert!(4 * record_size <= max_window_size);
    assert!(2 * record_size < threshold);
    assert!(3 * record_size >= threshold);

    let (handler, mut resolver) = IngestHandler::new();
    let mut stream = started_stream(
        max_window_size,
        start(Some(defaults(Some(SERVICE), Some(HANDLER)))),
        handler,
    );

    for record in records {
        stream.send(Kind::Invocation(record));
    }
    stream.settle().await;
    stream.assert_no_response();

    // The first two commits reclaim less than the threshold. Records are still in
    // flight, so the credit is withheld instead of being sent right away.
    for _ in 0..2 {
        resolver.commit_next().await;
        stream.settle().await;
        stream.assert_no_response();
    }

    // The third commit takes the reclaimed bytes over the threshold: all three are
    // returned at once, acking the third offset.
    resolver.commit_next().await;
    assert_eq!(
        stream.next_window_update().await,
        (3 * record_size, Some(3))
    );

    // The last commit is below the threshold on its own, but nothing is left in
    // flight and no frame is pending, so the server returns it immediately rather
    // than sitting on the credit.
    resolver.commit_next().await;
    assert_eq!(stream.next_window_update().await, (record_size, Some(4)));
}

/// Until the first `WindowUpdate` arrives the client is bound by
/// [`MIN_WINDOW_SIZE`], not by the (larger) window the server is configured with.
/// A single oversized invocation may take that window negative, but sending
/// anything else before it is replenished is a protocol violation.
#[tokio::test(start_paused = true)]
async fn exceeding_the_send_window_terminates_the_stream() {
    // The resolver is kept alive but never used: nothing commits, so the window is
    // never replenished.
    let (handler, _resolver) = IngestHandler::new();
    let mut stream = started_stream(
        2 * MIN_WINDOW_SIZE.get(),
        start(Some(defaults(Some(SERVICE), Some(HANDLER)))),
        handler,
    );

    // Legal: a single invocation larger than the initial window. It still fits the
    // configured maximum, which the client is not allowed to assume.
    stream.send(Kind::Invocation(invocation_with_payload(
        0,
        MIN_WINDOW_SIZE.get() as usize + 1024,
    )));
    stream.settle().await;
    stream.assert_no_response();

    // Illegal: the window is depleted and nothing has committed yet.
    stream.send(Kind::Invocation(invocation(1)));

    let (error, last_committed) = stream.next_error().await;
    assert_eq!(error.kind(), ErrorKind::GoAway);
    assert_eq!(error.invocation_offset, None);
    assert!(error.message.contains("window size violation"));
    assert_eq!(last_committed, None);
    stream.assert_terminated().await;
}

/// A server configured with more than [`MIN_WINDOW_SIZE`] does not advertise the
/// extra credit up front: the client starts on the implicit minimum and the top-up
/// rides along with the first ack.
#[tokio::test(start_paused = true)]
async fn initial_window_is_topped_up_with_the_first_ack() {
    let max_window_size = 2 * MIN_WINDOW_SIZE.get();

    let (handler, mut resolver) = IngestHandler::new();
    let mut stream = started_stream(
        max_window_size,
        start(Some(defaults(Some(SERVICE), Some(HANDLER)))),
        handler,
    );

    // Nothing is sent in response to `Start`; the client runs on the minimum window.
    stream.settle().await;
    stream.assert_no_response();

    let record = invocation(0);
    let record_size = record.encoded_len() as u32;
    stream.send(Kind::Invocation(record));
    resolver.commit_next().await;

    assert_eq!(
        stream.next_window_update().await,
        (
            max_window_size - MIN_WINDOW_SIZE.get() + record_size,
            Some(0)
        ),
        "the first update carries the credit above the minimum plus the committed record"
    );

    // The client is now at the configured maximum, so later updates only replenish.
    let record = invocation(1);
    let record_size = record.encoded_len() as u32;
    stream.send(Kind::Invocation(record));
    resolver.commit_next().await;

    assert_eq!(
        stream.next_window_update().await,
        (record_size, Some(1)),
        "the top-up is granted exactly once"
    );
}

/// Offsets may skip, but must strictly increase within a stream. The error frame
/// must report the last committed offset so the client knows where to resume.
#[tokio::test(start_paused = true)]
async fn offsets_must_strictly_increase() {
    let (handler, mut resolver) = IngestHandler::new();
    let mut stream = started_stream(
        TEST_WINDOW_SIZE,
        start(Some(defaults(Some(SERVICE), Some(HANDLER)))),
        handler,
    );

    // A gap between 0 and 5 is fine.
    stream.send(Kind::Invocation(invocation(0)));
    resolver.commit_next().await;
    assert_eq!(stream.next_window_update().await.1, Some(0));

    stream.send(Kind::Invocation(invocation(5)));
    resolver.commit_next().await;
    assert_eq!(stream.next_window_update().await.1, Some(5));

    // Replaying an offset that was already submitted is not.
    stream.send(Kind::Invocation(invocation(5)));
    let (error, last_committed) = stream.next_error().await;
    assert_eq!(error.kind(), ErrorKind::GoAway);
    assert_eq!(error.invocation_offset, None);
    assert!(error.message.contains("offset value violation"));
    assert_eq!(
        last_committed,
        Some(5),
        "the error frame must carry the resume point"
    );
    stream.assert_terminated().await;
}

/// The `Start` frame is mandatory, must be first, must be sent only once, and is
/// validated eagerly.
#[tokio::test(start_paused = true)]
async fn start_frame_contract() {
    let cases: Vec<(&str, IngestionRequest, ErrorKind, &str)> = vec![
        (
            "first frame is not a Start",
            IngestionRequest {
                kind: Some(Kind::Defaults(defaults(Some(SERVICE), Some(HANDLER)))),
            },
            ErrorKind::GoAway,
            "Expecting Start message",
        ),
        (
            "first frame has no kind",
            IngestionRequest { kind: None },
            ErrorKind::GoAway,
            "Missing request kind",
        ),
        (
            "offset based deduplication without a producer id",
            IngestionRequest {
                kind: Some(Kind::Start(IngestionStart {
                    producer_id: String::new(),
                    ..start(None)
                })),
            },
            ErrorKind::GoAway,
            "Required producer id",
        ),
        (
            "unknown deduplication mode",
            IngestionRequest {
                kind: Some(Kind::Start(IngestionStart {
                    deduplication_mode: 42,
                    ..start(None)
                })),
            },
            ErrorKind::BadRequest,
            "Unknown deduplication mode",
        ),
        (
            "defaults referencing an unknown service",
            IngestionRequest {
                kind: Some(Kind::Start(start(Some(defaults(
                    Some("unknown.Service"),
                    None,
                ))))),
            },
            ErrorKind::NotFound,
            "Unknown service unknown.Service",
        ),
        (
            "defaults referencing an unknown handler",
            IngestionRequest {
                kind: Some(Kind::Start(start(Some(defaults(
                    Some(SERVICE),
                    Some("unknown"),
                ))))),
            },
            ErrorKind::NotFound,
            "Unknown service handler",
        ),
    ];

    for (case, request, kind, message) in cases {
        let mut stream = stream(TEST_WINDOW_SIZE, auto_commit);
        stream.send_request(request);

        let (error, last_committed) = stream.next_error().await;
        assert_eq!(error.kind(), kind, "case: {case}");
        assert_eq!(error.invocation_offset, None, "case: {case}");
        assert!(error.message.contains(message), "case: {case}");
        assert_eq!(last_committed, None, "case: {case}");
        stream.assert_terminated().await;
    }
}

/// A client that opens a stream and never sends `Start` must not hold the stream
/// open indefinitely.
#[tokio::test(start_paused = true)]
async fn missing_start_frame_times_out() {
    let mut stream = stream(TEST_WINDOW_SIZE, auto_commit);

    let (error, _) = stream.next_error().await;
    assert_eq!(error.kind(), ErrorKind::GoAway);
    assert!(error.message.contains("Timeout"));
    stream.assert_terminated().await;
}

/// Frames that are malformed for an already-started stream.
#[tokio::test(start_paused = true)]
async fn frames_rejected_while_processing() {
    let cases: Vec<(&str, IngestionRequest, &str)> = vec![
        (
            "a second Start frame",
            IngestionRequest {
                kind: Some(Kind::Start(start(None))),
            },
            "Unexpected Start message",
        ),
        (
            "a frame without payload",
            IngestionRequest { kind: None },
            "Missing request kind",
        ),
        (
            "defaults referencing an unknown service",
            IngestionRequest {
                kind: Some(Kind::Defaults(defaults(Some("unknown.Service"), None))),
            },
            "Unknown service unknown.Service",
        ),
    ];

    for (case, request, message) in cases {
        let mut stream = started_stream(
            TEST_WINDOW_SIZE,
            start(Some(defaults(Some(SERVICE), Some(HANDLER)))),
            auto_commit,
        );

        stream.send_request(request);
        let (error, _) = stream.next_error().await;
        assert!(error.message.contains(message), "case: {case}");
        assert_eq!(error.invocation_offset, None, "case: {case}");
        stream.assert_terminated().await;
    }
}

/// Records the server refuses to build an envelope for. All of them are
/// record-scoped: the error must carry the offset of the offending record so the
/// client can skip or fix it, and the stream is still torn down.
#[tokio::test(start_paused = true)]
async fn record_rejections_carry_the_offset() {
    let with_service = |service: &str, mutate: fn(&mut IngestionInvocation)| {
        let mut record = invocation(7);
        record.service = Some(service.to_owned());
        record.handler = Some(HANDLER.to_owned());
        mutate(&mut record);
        record
    };

    let cases: Vec<(&str, IngestionInvocation, ErrorKind, &str)> = vec![
        (
            "unknown service",
            with_service("unknown.Service", |_| {}),
            ErrorKind::NotFound,
            "Unknown service unknown.Service",
        ),
        (
            "unknown handler",
            with_service(SERVICE, |record| {
                record.handler = Some("unknown".to_owned())
            }),
            ErrorKind::NotFound,
            "Unknown service handler",
        ),
        (
            "missing service",
            IngestionInvocation {
                handler: Some(HANDLER.to_owned()),
                ..invocation(7)
            },
            ErrorKind::BadRequest,
            "Missing service key",
        ),
        (
            "missing handler",
            IngestionInvocation {
                service: Some(SERVICE.to_owned()),
                ..invocation(7)
            },
            ErrorKind::BadRequest,
            "Missing service handler",
        ),
        (
            "private service",
            with_service(PRIVATE, |_| {}),
            ErrorKind::BadRequest,
            "Service is private",
        ),
        (
            "deprecated deployment",
            with_service(DEPRECATED, |_| {}),
            ErrorKind::BadRequest,
            "is deprecated",
        ),
        (
            "key on a service target",
            with_service(SERVICE, |record| record.key = Some("key".to_owned())),
            ErrorKind::BadRequest,
            "Unexpected service key",
        ),
        (
            "no key on a virtual object target",
            with_service(OBJECT, |_| {}),
            ErrorKind::BadRequest,
            "Missing required service key",
        ),
        (
            "idempotency key on a workflow handler",
            with_service(WORKFLOW, |record| {
                record.key = Some("key".to_owned());
                record.idempotency_key = Some("idempotency".to_owned());
            }),
            ErrorKind::BadRequest,
            "Unexpected idempotency key",
        ),
        (
            "limit key without a scope",
            with_service(SERVICE, |record| {
                record.limit_key = Some("limit".to_owned())
            }),
            ErrorKind::BadRequest,
            "Unexpected limit key without scope",
        ),
    ];

    for (case, record, kind, message) in cases {
        let mut stream = started_stream(TEST_WINDOW_SIZE, start(None), auto_commit);
        stream.send(Kind::Invocation(record));

        let (error, last_committed) = stream.next_error().await;
        assert_eq!(error.kind(), kind, "case: {case}");
        assert_eq!(error.invocation_offset, Some(7), "case: {case}");
        assert!(error.message.contains(message), "case: {case}");
        assert_eq!(last_committed, None, "case: {case}");
        stream.assert_terminated().await;
    }
}

/// A record the ingestion client refuses to accept (here: its envelope exceeds the
/// client's record size limit) surfaces as a record-scoped bad request.
#[tokio::test(start_paused = true)]
async fn oversized_record_is_rejected_by_the_ingestion_client() {
    let mut stream = started_stream(
        TEST_WINDOW_SIZE,
        start(Some(defaults(Some(SERVICE), Some(HANDLER)))),
        |_keys, _record: Envelope<Raw>| {
            std::future::ready::<Result<RecordCommit, IngestionError>>(Err(
                IngestionError::RecordMaxSizeExceeded {
                    size: 1024,
                    limit: 128,
                },
            ))
        },
    );

    stream.send(Kind::Invocation(invocation_with_payload(3, 1024)));

    let (error, _) = stream.next_error().await;
    assert_eq!(error.kind(), ErrorKind::BadRequest);
    assert_eq!(error.invocation_offset, Some(3));
    assert!(error.message.contains("exceeds maximum allowed size"));
    stream.assert_terminated().await;
}

/// Defaults are replaced wholesale by a later `IngestionDefaults` frame, and any
/// field set on a record wins over the current default. Headers are the exception:
/// they are merged, with the record's headers overriding. Headers whose name is
/// reserved by the ingress are dropped from both, regardless of casing.
#[tokio::test(start_paused = true)]
async fn defaults_are_replaced_and_overridden_per_record() {
    let (handler, mut resolver) = IngestHandler::new();
    let mut stream = started_stream(
        TEST_WINDOW_SIZE,
        start(Some(IngestionDefaults {
            headers: HashMap::from([
                ("a".to_owned(), "1".to_owned()),
                ("b".to_owned(), "2".to_owned()),
                // Reserved for the ingress, dropped even though it is not lowercase.
                ("X-Restate-Ingress-Path".to_owned(), "/spoofed".to_owned()),
            ]),
            ..defaults(Some(SERVICE), Some(HANDLER))
        })),
        handler,
    );

    // Purely default-driven.
    stream.send(Kind::Invocation(invocation(0)));
    let (invoke, _) = single_invoke(resolver.commit_next().await);
    assert_eq!(invoke.invocation_target.service_name(), SERVICE);
    assert_eq!(invoke.invocation_target.handler_name(), HANDLER);
    let mut headers: Vec<_> = invoke
        .headers
        .iter()
        .map(|header| (header.name.to_string(), header.value.to_string()))
        .collect();
    headers.sort();
    assert_eq!(
        headers,
        vec![
            ("a".to_owned(), "1".to_owned()),
            ("b".to_owned(), "2".to_owned())
        ]
    );
    assert_eq!(stream.next_window_update().await.1, Some(0));

    // Record-level overrides win, and its headers extend/override the defaults.
    stream.send(Kind::Invocation(IngestionInvocation {
        service: Some(OBJECT.to_owned()),
        key: Some("object-key".to_owned()),
        idempotency_key: Some("from-record".to_owned()),
        invoke_time_ts_ms: Some(1_700_000_000_000),
        additional_headers: HashMap::from([
            ("b".to_owned(), "overridden".to_owned()),
            ("c".to_owned(), "3".to_owned()),
            ("Idempotency-Key".to_owned(), "spoofed".to_owned()),
            ("Connection".to_owned(), "close".to_owned()),
        ]),
        ..invocation(1)
    }));
    let (invoke, _) = single_invoke(resolver.commit_next().await);
    assert_eq!(invoke.invocation_target.service_name(), OBJECT);
    assert_eq!(
        invoke.invocation_target.key().map(|key| key.to_string()),
        Some("object-key".to_owned())
    );
    assert_eq!(invoke.idempotency_key.as_deref(), Some("from-record"));
    assert_eq!(
        invoke.execution_time,
        Some(MillisSinceEpoch::from(1_700_000_000_000))
    );
    let mut headers: Vec<_> = invoke
        .headers
        .iter()
        .map(|header| (header.name.to_string(), header.value.to_string()))
        .collect();
    headers.sort();
    assert_eq!(
        headers,
        vec![
            ("a".to_owned(), "1".to_owned()),
            ("b".to_owned(), "overridden".to_owned()),
            ("c".to_owned(), "3".to_owned()),
        ]
    );
    assert_eq!(stream.next_window_update().await.1, Some(1));

    // A new defaults frame replaces the previous one instead of merging with it, so
    // the idempotency key and headers established above are gone.
    stream.send(Kind::Defaults(defaults(Some(OBJECT), Some(HANDLER))));
    stream.send(Kind::Invocation(IngestionInvocation {
        key: Some("other-key".to_owned()),
        ..invocation(2)
    }));
    let (invoke, _) = single_invoke(resolver.commit_next().await);
    assert_eq!(invoke.invocation_target.service_name(), OBJECT);
    assert_eq!(invoke.idempotency_key, None);
    assert!(invoke.headers.is_empty());
    assert_eq!(stream.next_window_update().await.1, Some(2));
}

/// With deduplication disabled the envelope carries no dedup information, and an
/// empty producer id is accepted.
#[tokio::test(start_paused = true)]
async fn deduplication_can_be_disabled() {
    let (handler, mut resolver) = IngestHandler::new();
    let mut stream = started_stream(
        TEST_WINDOW_SIZE,
        IngestionStart {
            producer_id: String::new(),
            deduplication_mode: DeduplicationMode::Disabled.into(),
            ..start(Some(defaults(Some(SERVICE), Some(HANDLER))))
        },
        handler,
    );

    stream.send(Kind::Invocation(invocation(0)));
    let (invoke, dedup) = single_invoke(resolver.commit_next().await);
    assert_eq!(dedup, Dedup::None);
    assert_eq!(invoke.invocation_target.service_name(), SERVICE);

    // Offsets are still tracked and reported even without deduplication.
    assert_eq!(stream.next_window_update().await.1, Some(0));
}

/// When the client half-closes, the server drains everything still in flight and
/// reports the final `last_committed` before ending the stream.
#[restate_core::test(start_paused = true)]
async fn half_close_drains_inflight_records() {
    let (handler, mut resolver) = IngestHandler::new();
    let mut stream = started_stream(
        TEST_WINDOW_SIZE,
        start(Some(defaults(Some(SERVICE), Some(HANDLER)))),
        handler,
    );

    stream.send(Kind::Invocation(invocation(0)));
    stream.send(Kind::Invocation(invocation(1)));
    stream.settle().await;

    stream.half_close();
    stream.settle().await;
    stream.assert_no_response();

    resolver.commit_next().await;
    resolver.commit_next().await;

    assert_eq!(
        stream.next_window_update().await,
        (0, Some(1)),
        "the final frame acks the drained records without granting credit"
    );
    stream.assert_terminated().await;
}

/// prost's recursion limit must be enabled. Otherwise a small request of nested groups, an unknown
/// field to us, overflows the stack. Any dependency can turn it off by enabling the
/// `no-recursion-limit` feature of prost.
#[test]
fn deeply_nested_request_is_rejected() {
    let nested_groups = |depth| [vec![0x7b; depth], vec![0x7c; depth]].concat();

    IngestionRequest::decode(nested_groups(50).as_slice()).unwrap();
    IngestionRequest::decode(nested_groups(200).as_slice()).unwrap_err();
}
