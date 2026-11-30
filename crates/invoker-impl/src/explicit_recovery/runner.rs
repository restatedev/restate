// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The loop of one attempt: reads the SDK's messages, proposes actions, serves reads after the
//! barrier, writes results and the cancel signal, closes on silence, and decides between
//! restart and suspend.

use std::convert::Infallible;
use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use futures::{Stream, StreamExt};
use http::HeaderValue;
use http_body::Frame;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until};
use tracing::{debug, trace};

use restate_memory::LocalMemoryLease;
use restate_service_protocol_explicit_recovery::CONTENT_TYPE_V1;
use restate_service_protocol_explicit_recovery::codec::{Message, encode};
use restate_service_protocol_explicit_recovery::proto::{
    self, BuiltInSignal, ResultNotificationMessage, SignalNotificationMessage,
    result_notification_message::Result as NotificationResult,
};
use restate_types::errors::InvocationError;
use restate_types::invocation::ResponseResult;
use restate_types::journal_events::{Event, RecordLevel, ResultReceivedEvent};
use restate_types::journal_v2::SignalResult;
use restate_types::schema::invocation_target::InvocationTargetResolver;
use restate_worker_api::invoker::ErStateScope;

use super::actions::{
    ActionContext, Classified, Read, from_response_result, from_signal_result, recorded_signal,
    state_keys, to_invocation_error, value, void,
};
use super::book::AttemptBook;
use super::decision::{Decision, RestartRule, ShutdownFacts, decide};
use super::{EffectSink, ErNotification, ErTaskOutput, InputItem};
use crate::error::{InvokerError, RequestedErrorBehavior, SdkInvocationErrorV2};
use crate::invocation_task::leased_frame;

/// Reads of the latest committed state, served to the attempt after the barrier. What is read
/// comes with the lease of the memory it takes, held until it is written to the stream.
pub(crate) trait ErReads {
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

/// Where the runner writes the frames of the request body.
pub(crate) type BodySender = mpsc::UnboundedSender<Result<Frame<Bytes>, Infallible>>;

pub(crate) struct Runner<'a, RD, RS> {
    pub ctx: ActionContext<'a>,
    pub resolver: &'a RS,
    pub reads: RD,
    pub book: AttemptBook,
    /// Non-terminal effects go here, in order.
    pub effects: EffectSink,
    pub body: Option<BodySender>,
    pub inactivity_timeout: Duration,
    pub shutdown_timeout: Duration,
    // -- What the decision needs.
    closed_at: Option<Instant>,
    crossed: bool,
    notified_after_close: bool,
    last_activity: Instant,
    blocked: Option<Read>,
}

impl<'a, RD: ErReads, RS: InvocationTargetResolver> Runner<'a, RD, RS> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        ctx: ActionContext<'a>,
        resolver: &'a RS,
        reads: RD,
        book: AttemptBook,
        effects: EffectSink,
        body: BodySender,
        inactivity_timeout: Duration,
        shutdown_timeout: Duration,
    ) -> Self {
        Self {
            ctx,
            resolver,
            reads,
            book,
            effects,
            body: Some(body),
            inactivity_timeout,
            shutdown_timeout,
            closed_at: None,
            crossed: false,
            notified_after_close: false,
            last_activity: Instant::now(),
            blocked: None,
        }
    }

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
            self.book.sent += 1;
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

    fn close(&mut self) {
        debug!("Closing the runtime's side of the stream: silent for the inactivity timeout");
        self.body = None;
        self.closed_at = Some(Instant::now());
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
                    attempt: self.ctx.attempt,
                    result_id,
                    result: recorded_signal(&result, level),
                }));
        }
        self.write_result(result_id, from_signal_result(result), lease);
    }

    async fn serve(&mut self, read: Read) -> Result<(), InvokerError> {
        trace!(?read, "Serving a read");
        match read {
            Read::GetState {
                scope,
                key,
                result_id,
            } => match self.reads.get_state(scope, &key).await? {
                Some((content, lease)) => self.write_result(result_id, value(content), Some(lease)),
                None => self.write_result(result_id, void(), None),
            },
            Read::GetStateKeys { scope, result_id } => {
                let (keys, lease) = self.reads.get_state_keys(scope).await?;
                self.write_result(result_id, state_keys(keys), Some(lease));
            }
            Read::Signal {
                name,
                index,
                result_id,
                record,
            } => match self.reads.read_signal(&name, index).await? {
                Some((result, lease)) => {
                    self.deliver_signal(result_id, record, result, Some(lease))
                }
                None => self.book.wait_signal(name, index, result_id, record),
            },
            Read::Barrier { result_id } => self.write_result(result_id, void(), None),
        }
        Ok(())
    }

    async fn on_notification(&mut self, notification: ErNotification) -> Result<(), ErTaskOutput> {
        match notification {
            ErNotification::Applied => {
                for (result_id, result) in self.book.applied() {
                    self.write_result(result_id, result, None);
                }
                if self.book.all_applied()
                    && let Some(read) = self.blocked.take()
                {
                    self.serve(read).await.map_err(ErTaskOutput::Failed)?;
                }
            }
            ErNotification::Result { result_id, result } => {
                if self.book.on_result_forward(result_id) {
                    self.write_result(result_id, from_response_result(result), None);
                } else {
                    trace!("Dropping result {result_id}: the attempt does not wait for it");
                }
            }
            ErNotification::Signal { name, index } => {
                // Counted whether or not a read waits for it (D34).
                let waiters = self.book.on_signal_forward(&name, index);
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
                let (result, lease) = self
                    .reads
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
                if self.book.on_cancel_forward() {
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

    fn check_headers(&mut self, mut parts: http::response::Parts) -> Result<(), InvokerError> {
        if !parts.status.is_success() {
            return Err(InvokerError::UnexpectedResponse(parts.status));
        }
        let expected = HeaderValue::from_static(CONTENT_TYPE_V1);
        match parts.headers.remove(http::header::CONTENT_TYPE) {
            Some(ct) if ct == expected => Ok(()),
            other => Err(InvokerError::UnexpectedContentType(other, expected)),
        }
    }

    /// A restart is idle when the attempt proposed no action, under a rule that may be idle.
    fn restart(&self, rule: RestartRule) -> ErTaskOutput {
        ErTaskOutput::Restart {
            idle: rule.may_be_idle() && !self.book.proposed_any(),
        }
    }

    fn decided(&self, answered: bool, processed: u32) -> ErTaskOutput {
        let facts = ShutdownFacts {
            closed_for_inactivity: self.closed_at.is_some(),
            answered,
            processed,
            sent: self.book.sent,
            notified_after_close: self.notified_after_close,
            crossed: self.crossed,
            external_outstanding: self.book.has_external(),
            received_forwards: self.book.received_forwards,
        };
        let decision = decide(&facts);
        debug!(?facts, ?decision, "Attempt shut down");
        match decision {
            Decision::Restart(rule) => self.restart(rule),
            Decision::Suspend {
                received_notifications,
            } => ErTaskOutput::Suspend {
                received_notifications,
            },
            Decision::Violation(v) => ErTaskOutput::Failed(InvokerError::ErProtocolViolation(v)),
        }
    }

    /// Handles one message of the SDK. `Some` ends the attempt.
    async fn on_message(&mut self, message: Message) -> Option<ErTaskOutput> {
        let closed = self.closed_at.is_some();
        match message {
            Message::Shutdown(m) => {
                // The last message: the runtime closes its side as well.
                self.body = None;
                if !closed {
                    // Unasked: a shutdown not for inactivity (D51).
                    return Some(self.restart(RestartRule::OwnReason));
                }
                Some(self.decided(true, m.processed_notifications))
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
                match self.ctx.classify(action, &mut self.book, self.resolver) {
                    Err(v) => Some(ErTaskOutput::Failed(InvokerError::ErProtocolViolation(v.0))),
                    Ok(Classified::Propose {
                        action,
                        internal,
                        external,
                        events,
                    }) => {
                        for event in events {
                            self.effects.journal_event(event);
                        }
                        self.book.propose(internal, external);
                        self.effects.action(action);
                        None
                    }
                    Ok(Classified::Events { events, internal }) => {
                        for event in events {
                            self.effects.journal_event(event);
                        }
                        // Nothing to apply: what it owes waits only for what came before.
                        for (result_id, result) in self.book.owe(internal) {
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
                        if self.book.all_applied() {
                            self.serve(read).await.err().map(ErTaskOutput::Failed)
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

    /// Runs the attempt until it ends. `input` is the SDK's side of the stream.
    pub(crate) async fn run<S>(
        mut self,
        input: &mut S,
        mut notifications: mpsc::UnboundedReceiver<ErNotification>,
    ) -> ErTaskOutput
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
                && !self.book.owes()
                && self.blocked.is_none())
            .then(|| self.last_activity + self.inactivity_timeout);
            let shutdown_deadline = self
                .closed_at
                .filter(|_| has_capacity)
                .map(|at| at + self.shutdown_timeout);

            tokio::select! {
                biased;
                notification = notifications.recv(), if notifications_open => {
                    let Some(notification) = notification else {
                        notifications_open = false;
                        continue;
                    };
                    if let Err(output) = self.on_notification(notification).await {
                        return output;
                    }
                }
                _ = self.effects.capacity(), if !has_capacity => {}
                item = input.next(), if self.blocked.is_none() && has_capacity => {
                    match item {
                        Some(Ok(InputItem::Headers(parts))) => {
                            if let Err(e) = self.check_headers(parts) {
                                return ErTaskOutput::Failed(e);
                            }
                        }
                        Some(Ok(InputItem::Partial)) => {
                            // The bytes of a message not complete yet end the silence (D56).
                            self.last_activity = Instant::now();
                        }
                        Some(Ok(InputItem::Message(message))) => {
                            self.last_activity = Instant::now();
                            if let Some(output) = self.on_message(message).await {
                                return output;
                            }
                        }
                        Some(Err(e)) => {
                            if self.closed_at.is_some() {
                                // After the close, every end without a last message is rule 2.
                                return self.decided(false, 0);
                            }
                            return ErTaskOutput::Failed(e);
                        }
                        None => {
                            if self.closed_at.is_some() {
                                return self.decided(false, 0);
                            }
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
                    return self.decided(false, 0);
                }
                else => {
                    // Nothing can make progress any more.
                    return ErTaskOutput::Failed(InvokerError::UnexpectedClosedRequestStream);
                }
            }
        }
    }
}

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

    use restate_memory::LocalMemoryPool;
    use restate_service_protocol_explicit_recovery::codec::Decoder;
    use restate_types::identifiers::InvocationId;
    use restate_types::invocation::{
        InvocationTarget, InvocationTargetType, ServiceInvocationSpanContext, ServiceType,
        VirtualObjectHandlerType,
    };
    use restate_types::journal_events::{
        ActionRecordedEvent, Payload, RecordedAction, RecordedResult, SpanStartedEvent,
    };
    use restate_types::schema::invocation_target::InvocationTargetMetadata;
    use restate_types::schema::invocation_target::test_util::MockInvocationTargetResolver;
    use restate_worker_api::invoker::EffectKind;

    use crate::explicit_recovery::{ErTaskEvent, ErTaskMessage};
    use crate::fair_channel;

    const TIMEOUT: Duration = Duration::from_secs(10);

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

        async fn effect(&mut self) -> EffectKind {
            match self.effects.recv().await.event {
                ErTaskEvent::Effect { effect, .. } => effect.kind,
                other => panic!("unexpected {other:?}"),
            }
        }

        /// The next effect, which is a journal event the invoker generated.
        async fn journal_event(&mut self) -> Event {
            match self.effect().await {
                EffectKind::JournalEvent { event } => event.into_event_or_unknown(),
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

    /// Runs `driver` against a runner of attempt 1 of a virtual object's exclusive handler.
    async fn with_runner<F: Future<Output = ()>>(
        driver: impl FnOnce(Harness) -> F,
    ) -> ErTaskOutput {
        with_runner_capacity(usize::MAX, driver).await
    }

    /// Like [`with_runner`], with the given capacity of the effects queue.
    async fn with_runner_capacity<F: Future<Output = ()>>(
        capacity: usize,
        driver: impl FnOnce(Harness) -> F,
    ) -> ErTaskOutput {
        let target = InvocationTarget::mock_virtual_object();
        let span_context = ServiceInvocationSpanContext::empty();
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
        let runner = Runner::new(
            ActionContext {
                invocation_id,
                invocation_target: &target,
                span_context: &span_context,
                attempt: 1,
            },
            &resolver,
            FakeReads {
                pool: LocalMemoryPool::unlimited(),
                signals: Rc::clone(&signals),
            },
            AttemptBook::new(1, false),
            EffectSink {
                tx: effects_tx,
                invocation_id,
                fencing_token: 0,
            },
            body_tx,
            TIMEOUT,
            TIMEOUT,
        );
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
                runner
                    .run(
                        &mut UnboundedReceiverStream::new(input_rx),
                        notifications_rx,
                    )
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
            scope: proto::StateScope::Invocation.into(),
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
        let output = with_runner(|mut h| async move {
            h.send(call("callee", 1));
            assert!(matches!(h.effect().await, EffectKind::ErAction { .. }));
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
    /// restart. A restart is idle only when the attempt proposed no action, under rules 2 to 5:
    /// here rule 5, then rule 1.
    #[tokio::test(start_paused = true)]
    async fn restarts_and_which_are_idle() {
        let output = with_runner(|mut h| async move {
            h.send(call("callee", 1));
            h.effect().await;
            h.notify(ErNotification::Applied);
            h.written().await.unwrap();
            assert!(h.written().await.is_none());
            h.send(set_state(0));
            assert!(matches!(h.effect().await, EffectKind::ErAction { .. }));
            h.send(proto::ShutdownMessage {
                processed_notifications: 1,
            });
        })
        .await;
        assert!(
            matches!(output, ErTaskOutput::Restart { idle: false }),
            "{output:?}"
        );

        // Only a span, then silence with nothing to wait for: idle.
        let output = with_runner(|mut h| async move {
            h.send(proto::SpanStartActionMessage {
                span_id: 1,
                ..Default::default()
            });
            h.journal_event().await;
            assert!(h.written().await.is_none());
            h.send(proto::ShutdownMessage::default());
        })
        .await;
        assert!(
            matches!(output, ErTaskOutput::Restart { idle: true }),
            "{output:?}"
        );

        // A shutdown the runtime did not ask for is never idle.
        let output = with_runner(|h| async move {
            h.send(proto::ShutdownMessage::default());
        })
        .await;
        assert!(
            matches!(output, ErTaskOutput::Restart { idle: false }),
            "{output:?}"
        );
    }

    /// While the main loop hasn't taken the queued effects, the runner reads nothing more from
    /// the SDK, and not reading isn't silence.
    #[tokio::test(start_paused = true)]
    async fn full_queue_pauses_reading() {
        let output = with_runner_capacity(1, |mut h| async move {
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
        let output = with_runner(|mut h| async move {
            h.send(set_state(1));
            assert!(matches!(h.effect().await, EffectKind::ErAction { .. }));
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
            assert!(matches!(h.effect().await, EffectKind::ErAction { .. }));
            h.send(proto::GetStateActionMessage {
                scope: proto::StateScope::Invocation.into(),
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
            assert!(matches!(h.effect().await, EffectKind::ErAction { .. }));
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
        let output = with_runner(|mut h| async move {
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
            assert!(matches!(h.effect().await, EffectKind::ErAction { .. }));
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
