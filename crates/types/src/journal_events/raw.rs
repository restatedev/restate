// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::errors::GenericError;
use crate::journal_events::{Event, EventType};
use anyhow::Context;
use bytes::Bytes;
use prost::Message;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RawEvent {
    ty: EventType,
    value: Bytes,
}

impl RawEvent {
    pub fn new(ty: EventType, value: Bytes) -> Self {
        RawEvent { ty, value }
    }

    pub fn unknown() -> Self {
        RawEvent {
            ty: EventType::Unknown,
            value: Bytes::default(),
        }
    }

    pub fn ty(&self) -> EventType {
        self.ty
    }

    pub fn into_inner(self) -> (EventType, Bytes) {
        (self.ty, self.value)
    }

    pub fn into_event_or_unknown(self) -> Event {
        Event::try_from(self).unwrap_or(Event::Unknown)
    }
}

// The conversion RawEvent <-> Event is defined at this level directly.

impl TryFrom<RawEvent> for Event {
    type Error = GenericError;

    fn try_from(value: RawEvent) -> Result<Self, Self::Error> {
        decode(value.ty, value.value)
            .context("error when decoding event")
            .map_err(Into::into)
    }
}

impl From<Event> for RawEvent {
    fn from(value: Event) -> Self {
        encode(value)
    }
}

#[derive(Debug, thiserror::Error)]
enum EventDecodingError {
    #[error("decoding error: {0:?}")]
    Protobuf(#[from] prost::DecodeError),
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

fn decode(ty: EventType, value: Bytes) -> Result<Event, EventDecodingError> {
    match ty {
        EventType::TransientError => Ok(Event::TransientError(
            pb::TransientErrorEvent::decode(value)?.try_into()?,
        )),
        EventType::Paused => Ok(Event::Paused(pb::PausedEvent::decode(value)?.try_into()?)),
        EventType::Suspended => Ok(Event::Suspended(
            pb::SuspendedEvent::decode(value)?.try_into()?,
        )),
        EventType::AttemptStarted => Ok(Event::AttemptStarted(
            pb::AttemptStartedEvent::decode(value)?.try_into()?,
        )),
        EventType::AttemptEnded => Ok(Event::AttemptEnded(
            pb::AttemptEndedEvent::decode(value)?.try_into()?,
        )),
        EventType::ActionRecorded => Ok(Event::ActionRecorded(
            pb::ActionRecordedEvent::decode(value)?.try_into()?,
        )),
        EventType::SpanStarted => Ok(Event::SpanStarted(
            pb::SpanStartedEvent::decode(value)?.into(),
        )),
        EventType::SpanEnded => Ok(Event::SpanEnded(
            pb::SpanEndedEvent::decode(value)?.try_into()?,
        )),
        EventType::ResultReceived => Ok(Event::ResultReceived(
            pb::ResultReceivedEvent::decode(value)?.try_into()?,
        )),
        EventType::Unknown => Ok(Event::Unknown),
    }
}

fn encode(event: Event) -> RawEvent {
    match event {
        Event::TransientError(e) => RawEvent::new(
            EventType::TransientError,
            pb::TransientErrorEvent::from(e).encode_to_vec().into(),
        ),
        Event::Paused(e) => RawEvent::new(
            EventType::Paused,
            pb::PausedEvent::from(e).encode_to_vec().into(),
        ),
        Event::Suspended(e) => RawEvent::new(
            EventType::Suspended,
            pb::SuspendedEvent::from(e).encode_to_vec().into(),
        ),
        Event::AttemptStarted(e) => RawEvent::new(
            EventType::AttemptStarted,
            pb::AttemptStartedEvent::from(e).encode_to_vec().into(),
        ),
        Event::AttemptEnded(e) => RawEvent::new(
            EventType::AttemptEnded,
            pb::AttemptEndedEvent::from(e).encode_to_vec().into(),
        ),
        Event::ActionRecorded(e) => RawEvent::new(
            EventType::ActionRecorded,
            pb::ActionRecordedEvent::from(e).encode_to_vec().into(),
        ),
        Event::SpanStarted(e) => RawEvent::new(
            EventType::SpanStarted,
            pb::SpanStartedEvent::from(e).encode_to_vec().into(),
        ),
        Event::SpanEnded(e) => RawEvent::new(
            EventType::SpanEnded,
            pb::SpanEndedEvent::from(e).encode_to_vec().into(),
        ),
        Event::ResultReceived(e) => RawEvent::new(
            EventType::ResultReceived,
            pb::ResultReceivedEvent::from(e).encode_to_vec().into(),
        ),
        Event::Unknown => RawEvent::unknown(),
    }
}

mod pb {
    use crate::errors::InvocationErrorCode;
    use crate::identifiers::InvocationId;
    use crate::journal_events as event;
    use crate::journal_v2;
    use crate::journal_v2::{NotificationId, SignalId, UnresolvedFuture};
    use crate::time::MillisSinceEpoch;
    use anyhow::Context;

    include!(concat!(env!("OUT_DIR"), "/restate.journal.events.rs"));

    impl From<event::TransientErrorEvent> for TransientErrorEvent {
        fn from(
            event::TransientErrorEvent {
                error_code,
                error_message,
                error_stacktrace,
                restate_doc_error_code,
                related_command_index,
                related_command_name,
                related_command_type,
            }: event::TransientErrorEvent,
        ) -> Self {
            TransientErrorEvent {
                error_code: error_code.into(),
                error_message,
                error_stacktrace,
                restate_doc_error_code,
                related_command_index,
                related_command_name,
                related_command_type: related_command_type
                    .map(|ct| transient_error_event::CommandType::from(ct).into()),
            }
        }
    }

    impl TryFrom<TransientErrorEvent> for event::TransientErrorEvent {
        type Error = anyhow::Error;

        fn try_from(
            TransientErrorEvent {
                error_code,
                error_message,
                error_stacktrace,
                restate_doc_error_code,
                related_command_index,
                related_command_name,
                related_command_type,
            }: TransientErrorEvent,
        ) -> Result<Self, Self::Error> {
            Ok(event::TransientErrorEvent {
                error_code: InvocationErrorCode::new(error_code as u16),
                error_message,
                error_stacktrace,
                restate_doc_error_code,
                related_command_index,
                related_command_name,
                related_command_type: related_command_type
                    .map(|ct| {
                        transient_error_event::CommandType::try_from(ct)
                            .context("Unrecognized command type")
                            .map(Into::into)
                    })
                    .transpose()?,
            })
        }
    }

    impl From<journal_v2::CommandType> for transient_error_event::CommandType {
        fn from(value: journal_v2::CommandType) -> Self {
            match value {
                journal_v2::CommandType::Input => Self::Input,
                journal_v2::CommandType::Output => Self::Output,
                journal_v2::CommandType::GetLazyState => Self::GetLazyState,
                journal_v2::CommandType::SetState => Self::SetState,
                journal_v2::CommandType::ClearState => Self::ClearState,
                journal_v2::CommandType::ClearAllState => Self::ClearAllState,
                journal_v2::CommandType::GetLazyStateKeys => Self::GetLazyStateKeys,
                journal_v2::CommandType::GetEagerState => Self::GetEagerState,
                journal_v2::CommandType::GetEagerStateKeys => Self::GetEagerStateKeys,
                journal_v2::CommandType::GetPromise => Self::GetPromise,
                journal_v2::CommandType::PeekPromise => Self::PeekPromise,
                journal_v2::CommandType::CompletePromise => Self::CompletePromise,
                journal_v2::CommandType::Sleep => Self::Sleep,
                journal_v2::CommandType::Call => Self::Call,
                journal_v2::CommandType::OneWayCall => Self::OneWayCall,
                journal_v2::CommandType::SendSignal => Self::SendSignal,
                journal_v2::CommandType::Run => Self::Run,
                journal_v2::CommandType::AttachInvocation => Self::AttachInvocation,
                journal_v2::CommandType::GetInvocationOutput => Self::GetInvocationOutput,
                journal_v2::CommandType::CompleteAwakeable => Self::CompleteAwakeable,
            }
        }
    }

    impl From<transient_error_event::CommandType> for journal_v2::CommandType {
        fn from(value: transient_error_event::CommandType) -> Self {
            match value {
                transient_error_event::CommandType::Input => Self::Input,
                transient_error_event::CommandType::Output => Self::Output,
                transient_error_event::CommandType::GetLazyState => Self::GetLazyState,
                transient_error_event::CommandType::SetState => Self::SetState,
                transient_error_event::CommandType::ClearState => Self::ClearState,
                transient_error_event::CommandType::ClearAllState => Self::ClearAllState,
                transient_error_event::CommandType::GetLazyStateKeys => Self::GetLazyStateKeys,
                transient_error_event::CommandType::GetEagerState => Self::GetEagerState,
                transient_error_event::CommandType::GetEagerStateKeys => Self::GetEagerStateKeys,
                transient_error_event::CommandType::GetPromise => Self::GetPromise,
                transient_error_event::CommandType::PeekPromise => Self::PeekPromise,
                transient_error_event::CommandType::CompletePromise => Self::CompletePromise,
                transient_error_event::CommandType::Sleep => Self::Sleep,
                transient_error_event::CommandType::Call => Self::Call,
                transient_error_event::CommandType::OneWayCall => Self::OneWayCall,
                transient_error_event::CommandType::SendSignal => Self::SendSignal,
                transient_error_event::CommandType::Run => Self::Run,
                transient_error_event::CommandType::AttachInvocation => Self::AttachInvocation,
                transient_error_event::CommandType::GetInvocationOutput => {
                    Self::GetInvocationOutput
                }
                transient_error_event::CommandType::CompleteAwakeable => Self::CompleteAwakeable,
            }
        }
    }

    impl From<event::PausedEvent> for PausedEvent {
        fn from(event::PausedEvent { last_failure }: event::PausedEvent) -> Self {
            PausedEvent {
                last_failure: last_failure.map(Into::into),
            }
        }
    }

    impl TryFrom<PausedEvent> for event::PausedEvent {
        type Error = anyhow::Error;

        fn try_from(PausedEvent { last_failure }: PausedEvent) -> Result<Self, Self::Error> {
            Ok(event::PausedEvent {
                last_failure: last_failure.map(|f| f.try_into()).transpose()?,
            })
        }
    }

    impl From<event::SuspendedEvent> for SuspendedEvent {
        fn from(event::SuspendedEvent { awaiting_on }: event::SuspendedEvent) -> Self {
            SuspendedEvent {
                awaiting_on: Some(awaiting_on.into()),
            }
        }
    }

    impl TryFrom<SuspendedEvent> for event::SuspendedEvent {
        type Error = anyhow::Error;

        fn try_from(SuspendedEvent { awaiting_on }: SuspendedEvent) -> Result<Self, Self::Error> {
            let awaiting_on = awaiting_on
                .context("missing awaiting_on")?
                .try_into()
                .context("invalid awaiting_on")?;
            Ok(event::SuspendedEvent { awaiting_on })
        }
    }

    impl From<journal_v2::CombinatorType> for future::CombinatorType {
        fn from(value: journal_v2::CombinatorType) -> Self {
            match value {
                journal_v2::CombinatorType::Unknown => Self::Unknown,
                journal_v2::CombinatorType::FirstCompleted => Self::FirstCompleted,
                journal_v2::CombinatorType::AllCompleted => Self::AllCompleted,
                journal_v2::CombinatorType::FirstSucceededOrAllFailed => {
                    Self::FirstSucceededOrAllFailed
                }
                journal_v2::CombinatorType::AllSucceededOrFirstFailed => {
                    Self::AllSucceededOrFirstFailed
                }
            }
        }
    }

    impl From<future::CombinatorType> for journal_v2::CombinatorType {
        fn from(value: future::CombinatorType) -> Self {
            match value {
                future::CombinatorType::Unknown => Self::Unknown,
                future::CombinatorType::FirstCompleted => Self::FirstCompleted,
                future::CombinatorType::AllCompleted => Self::AllCompleted,
                future::CombinatorType::FirstSucceededOrAllFailed => {
                    Self::FirstSucceededOrAllFailed
                }
                future::CombinatorType::AllSucceededOrFirstFailed => {
                    Self::AllSucceededOrFirstFailed
                }
            }
        }
    }

    impl From<UnresolvedFuture> for Future {
        fn from(value: UnresolvedFuture) -> Self {
            let (combinator, notifications, nested) = value.split();

            let mut f = Self {
                combinator_type: future::CombinatorType::from(combinator).into(),
                nested_futures: nested.into_iter().map(Into::into).collect(),
                ..Default::default()
            };

            for notif in notifications {
                match notif {
                    NotificationId::CompletionId(v) => f.waiting_completions.push(v),
                    NotificationId::SignalIndex(v) => f.waiting_signals.push(v),
                    NotificationId::SignalName(v) => f.waiting_named_signals.push(v.into()),
                }
            }

            f
        }
    }

    impl TryFrom<Future> for UnresolvedFuture {
        type Error = anyhow::Error;

        fn try_from(value: Future) -> Result<Self, Self::Error> {
            let Future {
                combinator_type,
                nested_futures,
                waiting_completions,
                waiting_named_signals,
                waiting_signals,
            } = value;

            let combinator: journal_v2::CombinatorType =
                future::CombinatorType::try_from(combinator_type)
                    .context("Unrecognized combinator type")?
                    .into();

            let notifications = waiting_completions
                .into_iter()
                .map(NotificationId::for_completion)
                .chain(
                    waiting_signals
                        .into_iter()
                        .map(SignalId::for_index)
                        .map(NotificationId::for_signal),
                )
                .chain(
                    waiting_named_signals
                        .into_iter()
                        .map(|s| SignalId::for_name(s.into()))
                        .map(NotificationId::for_signal),
                );

            let mut builder = UnresolvedFuture::builder(combinator).futures(notifications);

            for fut in nested_futures {
                builder = builder.future(UnresolvedFuture::try_from(fut)?);
            }

            Ok(builder.build())
        }
    }

    // -- The journal of the attempts of an explicit recovery invocation.

    impl From<crate::errors::InvocationError> for InvocationError {
        fn from(e: crate::errors::InvocationError) -> Self {
            InvocationError {
                code: u32::from(u16::from(e.code())),
                message: e.message().to_owned(),
                stacktrace: e.stacktrace().map(str::to_owned),
                metadata: e
                    .metadata()
                    .iter()
                    .map(|(key, value)| invocation_error::Metadata {
                        key: key.clone(),
                        value: value.clone(),
                    })
                    .collect(),
            }
        }
    }

    impl From<InvocationError> for crate::errors::InvocationError {
        fn from(e: InvocationError) -> Self {
            let error = crate::errors::InvocationError::new(e.code as u16, e.message)
                .with_metadata_vec(e.metadata.into_iter().map(|m| (m.key, m.value)).collect());
            match e.stacktrace {
                Some(stacktrace) => error.with_stacktrace(stacktrace),
                None => error,
            }
        }
    }

    impl From<event::WokenBy> for WokenBy {
        fn from(w: event::WokenBy) -> Self {
            WokenBy {
                by: Some(match w {
                    event::WokenBy::Result { result_id } => woken_by::By::ResultId(result_id),
                    event::WokenBy::Signal { signal_name } => woken_by::By::SignalName(signal_name),
                    event::WokenBy::Cancel => woken_by::By::Cancel(Empty {}),
                }),
            }
        }
    }

    impl TryFrom<WokenBy> for event::WokenBy {
        type Error = anyhow::Error;

        fn try_from(w: WokenBy) -> Result<Self, Self::Error> {
            Ok(match w.by.context("missing what woke the invocation")? {
                woken_by::By::ResultId(result_id) => event::WokenBy::Result { result_id },
                woken_by::By::SignalName(signal_name) => event::WokenBy::Signal { signal_name },
                woken_by::By::Cancel(_) => event::WokenBy::Cancel,
            })
        }
    }

    impl From<event::AttemptCause> for AttemptCause {
        fn from(c: event::AttemptCause) -> Self {
            AttemptCause {
                cause: Some(match c {
                    event::AttemptCause::First => attempt_cause::Cause::First(Empty {}),
                    event::AttemptCause::Retry => attempt_cause::Cause::Retry(Empty {}),
                    event::AttemptCause::Restart => attempt_cause::Cause::Restart(Empty {}),
                    event::AttemptCause::WakeUp { woken_by } => {
                        attempt_cause::Cause::WakeUp(woken_by.into())
                    }
                    event::AttemptCause::Resume => attempt_cause::Cause::Resume(Empty {}),
                }),
            }
        }
    }

    impl TryFrom<AttemptCause> for event::AttemptCause {
        type Error = anyhow::Error;

        fn try_from(c: AttemptCause) -> Result<Self, Self::Error> {
            Ok(match c.cause.context("missing attempt cause")? {
                attempt_cause::Cause::First(_) => event::AttemptCause::First,
                attempt_cause::Cause::Retry(_) => event::AttemptCause::Retry,
                attempt_cause::Cause::Restart(_) => event::AttemptCause::Restart,
                attempt_cause::Cause::WakeUp(woken_by) => event::AttemptCause::WakeUp {
                    woken_by: woken_by.try_into()?,
                },
                attempt_cause::Cause::Resume(_) => event::AttemptCause::Resume,
            })
        }
    }

    impl From<event::AttemptStartedEvent> for AttemptStartedEvent {
        fn from(e: event::AttemptStartedEvent) -> Self {
            AttemptStartedEvent {
                attempt: e.attempt,
                deployment_id: e.deployment_id,
                protocol_version: e.protocol_version,
                cause: Some(e.cause.into()),
                scheduled_at: e.scheduled_at.as_u64(),
            }
        }
    }

    impl TryFrom<AttemptStartedEvent> for event::AttemptStartedEvent {
        type Error = anyhow::Error;

        fn try_from(e: AttemptStartedEvent) -> Result<Self, Self::Error> {
            Ok(event::AttemptStartedEvent {
                attempt: e.attempt,
                deployment_id: e.deployment_id,
                protocol_version: e.protocol_version,
                cause: e.cause.context("missing attempt cause")?.try_into()?,
                scheduled_at: MillisSinceEpoch::new(e.scheduled_at),
            })
        }
    }

    impl From<event::AttemptOutcome> for AttemptOutcome {
        fn from(o: event::AttemptOutcome) -> Self {
            use attempt_outcome::Outcome;

            AttemptOutcome {
                outcome: Some(match o {
                    event::AttemptOutcome::Returned { failure } => {
                        Outcome::Returned(attempt_outcome::Returned {
                            failure: failure.map(Into::into),
                        })
                    }
                    event::AttemptOutcome::Failed { failure, retry_at } => {
                        Outcome::Failed(attempt_outcome::Failed {
                            failure: failure.map(Into::into),
                            retry_at: retry_at.map(|t| t.as_u64()),
                        })
                    }
                    event::AttemptOutcome::Restarted => Outcome::Restarted(Empty {}),
                    event::AttemptOutcome::Suspended => Outcome::Suspended(Empty {}),
                    event::AttemptOutcome::Paused { failure } => {
                        Outcome::Paused(attempt_outcome::Paused {
                            failure: failure.map(Into::into),
                        })
                    }
                    event::AttemptOutcome::Killed => Outcome::Killed(Empty {}),
                    event::AttemptOutcome::Lost => Outcome::Lost(Empty {}),
                }),
            }
        }
    }

    impl TryFrom<AttemptOutcome> for event::AttemptOutcome {
        type Error = anyhow::Error;

        fn try_from(o: AttemptOutcome) -> Result<Self, Self::Error> {
            use attempt_outcome::Outcome;

            Ok(match o.outcome.context("missing attempt outcome")? {
                Outcome::Returned(r) => event::AttemptOutcome::Returned {
                    failure: r.failure.map(Into::into),
                },
                Outcome::Failed(f) => event::AttemptOutcome::Failed {
                    failure: f.failure.map(Into::into),
                    retry_at: f.retry_at.map(MillisSinceEpoch::new),
                },
                Outcome::Restarted(_) => event::AttemptOutcome::Restarted,
                Outcome::Suspended(_) => event::AttemptOutcome::Suspended,
                Outcome::Paused(p) => event::AttemptOutcome::Paused {
                    failure: p.failure.map(Into::into),
                },
                Outcome::Killed(_) => event::AttemptOutcome::Killed,
                Outcome::Lost(_) => event::AttemptOutcome::Lost,
            })
        }
    }

    impl From<event::AttemptEndedEvent> for AttemptEndedEvent {
        fn from(e: event::AttemptEndedEvent) -> Self {
            AttemptEndedEvent {
                attempt: e.attempt,
                outcome: Some(e.outcome.into()),
            }
        }
    }

    impl TryFrom<AttemptEndedEvent> for event::AttemptEndedEvent {
        type Error = anyhow::Error;

        fn try_from(e: AttemptEndedEvent) -> Result<Self, Self::Error> {
            Ok(event::AttemptEndedEvent {
                attempt: e.attempt,
                outcome: e.outcome.context("missing attempt outcome")?.try_into()?,
            })
        }
    }

    impl From<event::Payload> for Payload {
        fn from(p: event::Payload) -> Self {
            Payload {
                payload: Some(match p {
                    event::Payload::Summary { length } => payload::Payload::Length(length),
                    event::Payload::Full { payload } => payload::Payload::Full(payload),
                }),
            }
        }
    }

    impl TryFrom<Payload> for event::Payload {
        type Error = anyhow::Error;

        fn try_from(p: Payload) -> Result<Self, Self::Error> {
            Ok(match p.payload.context("missing payload")? {
                payload::Payload::Length(length) => event::Payload::Summary { length },
                payload::Payload::Full(payload) => event::Payload::Full { payload },
            })
        }
    }

    /// A payload field of a message: always set.
    fn payload(p: Option<Payload>) -> anyhow::Result<event::Payload> {
        p.context("missing payload")?.try_into()
    }

    impl From<event::RecordedResult> for RecordedResult {
        fn from(r: event::RecordedResult) -> Self {
            RecordedResult {
                result: Some(match r {
                    event::RecordedResult::Void => recorded_result::Result::Void(Empty {}),
                    event::RecordedResult::Value(p) => recorded_result::Result::Value(p.into()),
                    event::RecordedResult::Failure(e) => recorded_result::Result::Failure(e.into()),
                }),
            }
        }
    }

    impl TryFrom<RecordedResult> for event::RecordedResult {
        type Error = anyhow::Error;

        fn try_from(r: RecordedResult) -> Result<Self, Self::Error> {
            Ok(match r.result.context("missing result")? {
                recorded_result::Result::Void(_) => event::RecordedResult::Void,
                recorded_result::Result::Value(p) => event::RecordedResult::Value(p.try_into()?),
                recorded_result::Result::Failure(e) => event::RecordedResult::Failure(e.into()),
            })
        }
    }

    /// A result field of a message: always set.
    fn result(r: Option<RecordedResult>) -> anyhow::Result<event::RecordedResult> {
        r.context("missing result")?.try_into()
    }

    impl From<event::RecordedScope> for RecordedScope {
        fn from(s: event::RecordedScope) -> Self {
            match s {
                event::RecordedScope::UserObject => RecordedScope::UserObject,
                event::RecordedScope::SystemObject => RecordedScope::SystemObject,
                event::RecordedScope::UserInvocation => RecordedScope::UserInvocation,
                event::RecordedScope::SystemInvocation => RecordedScope::SystemInvocation,
            }
        }
    }

    fn scope(s: i32) -> anyhow::Result<event::RecordedScope> {
        match RecordedScope::try_from(s).context("unrecognized state scope")? {
            RecordedScope::UserObject => Ok(event::RecordedScope::UserObject),
            RecordedScope::SystemObject => Ok(event::RecordedScope::SystemObject),
            RecordedScope::UserInvocation => Ok(event::RecordedScope::UserInvocation),
            RecordedScope::SystemInvocation => Ok(event::RecordedScope::SystemInvocation),
            RecordedScope::Unspecified => anyhow::bail!("unspecified state scope"),
        }
    }

    fn invocation_id(id: &str) -> anyhow::Result<InvocationId> {
        id.parse().context("invalid invocation id")
    }

    impl From<event::RecordedTarget> for RecordedTarget {
        fn from(t: event::RecordedTarget) -> Self {
            RecordedTarget {
                service: t.service,
                handler: t.handler,
                key: t.key,
            }
        }
    }

    impl From<RecordedTarget> for event::RecordedTarget {
        fn from(t: RecordedTarget) -> Self {
            event::RecordedTarget {
                service: t.service,
                handler: t.handler,
                key: t.key,
            }
        }
    }

    impl From<event::RecordedAction> for RecordedAction {
        fn from(a: event::RecordedAction) -> Self {
            use recorded_action::*;

            let scope = |s: event::RecordedScope| RecordedScope::from(s).into();
            let (name, parent_span_id, action) = match a {
                event::RecordedAction::SetState {
                    scope: s,
                    key,
                    value,
                    name,
                    parent_span_id,
                } => (
                    name,
                    parent_span_id,
                    Action::SetState(SetState {
                        scope: scope(s),
                        key,
                        value: Some(value.into()),
                    }),
                ),
                event::RecordedAction::ClearState {
                    scope: s,
                    key,
                    name,
                    parent_span_id,
                } => (
                    name,
                    parent_span_id,
                    Action::ClearState(ClearState {
                        scope: scope(s),
                        key,
                    }),
                ),
                event::RecordedAction::ClearAllState {
                    scope: s,
                    name,
                    parent_span_id,
                } => (
                    name,
                    parent_span_id,
                    Action::ClearAllState(ClearAllState { scope: scope(s) }),
                ),
                event::RecordedAction::Call {
                    target,
                    invocation_id,
                    result_id,
                    invocation_id_result_id,
                    parameter,
                    name,
                    parent_span_id,
                } => (
                    name,
                    parent_span_id,
                    Action::Call(Call {
                        target: Some(target.into()),
                        invocation_id: invocation_id.to_string(),
                        result_id,
                        invocation_id_result_id,
                        parameter: Some(parameter.into()),
                    }),
                ),
                event::RecordedAction::AttachInvocation {
                    invocation_id,
                    result_id,
                    name,
                    parent_span_id,
                } => (
                    name,
                    parent_span_id,
                    Action::AttachInvocation(AttachInvocation {
                        invocation_id: invocation_id.to_string(),
                        result_id,
                    }),
                ),
                event::RecordedAction::CancelInvocation {
                    invocation_id,
                    name,
                    parent_span_id,
                } => (
                    name,
                    parent_span_id,
                    Action::CancelInvocation(CancelInvocation {
                        invocation_id: invocation_id.to_string(),
                    }),
                ),
                event::RecordedAction::SendSignal {
                    invocation_id,
                    signal_name,
                    result,
                    name,
                    parent_span_id,
                } => (
                    name,
                    parent_span_id,
                    Action::SendSignal(SendSignal {
                        invocation_id: invocation_id.to_string(),
                        signal_name,
                        result: Some(result.into()),
                    }),
                ),
                event::RecordedAction::AtomicGroup {
                    members,
                    name,
                    parent_span_id,
                } => (
                    name,
                    parent_span_id,
                    Action::AtomicGroup(AtomicGroup {
                        members: members.into_iter().map(Into::into).collect(),
                    }),
                ),
                event::RecordedAction::GetState {
                    scope: s,
                    key,
                    result_id,
                    name,
                    parent_span_id,
                } => (
                    name,
                    parent_span_id,
                    Action::GetState(GetState {
                        scope: scope(s),
                        key,
                        result_id,
                    }),
                ),
                event::RecordedAction::GetStateKeys {
                    scope: s,
                    result_id,
                    name,
                    parent_span_id,
                } => (
                    name,
                    parent_span_id,
                    Action::GetStateKeys(GetStateKeys {
                        scope: scope(s),
                        result_id,
                    }),
                ),
                event::RecordedAction::ReadSignal {
                    signal_name,
                    signal_index,
                    result_id,
                    name,
                    parent_span_id,
                } => (
                    name,
                    parent_span_id,
                    Action::ReadSignal(ReadSignal {
                        signal_name,
                        signal_index,
                        result_id,
                    }),
                ),
                event::RecordedAction::Flush {
                    result_id,
                    name,
                    parent_span_id,
                } => (name, parent_span_id, Action::Flush(Flush { result_id })),
            };
            RecordedAction {
                name,
                parent_span_id,
                action: Some(action),
            }
        }
    }

    impl TryFrom<RecordedAction> for event::RecordedAction {
        type Error = anyhow::Error;

        fn try_from(a: RecordedAction) -> Result<Self, Self::Error> {
            use recorded_action::Action;

            let RecordedAction {
                name,
                parent_span_id,
                action,
            } = a;
            Ok(match action.context("missing recorded action")? {
                Action::SetState(a) => event::RecordedAction::SetState {
                    scope: scope(a.scope)?,
                    key: a.key,
                    value: payload(a.value)?,
                    name,
                    parent_span_id,
                },
                Action::ClearState(a) => event::RecordedAction::ClearState {
                    scope: scope(a.scope)?,
                    key: a.key,
                    name,
                    parent_span_id,
                },
                Action::ClearAllState(a) => event::RecordedAction::ClearAllState {
                    scope: scope(a.scope)?,
                    name,
                    parent_span_id,
                },
                Action::Call(a) => event::RecordedAction::Call {
                    target: a.target.context("missing call target")?.into(),
                    invocation_id: invocation_id(&a.invocation_id)?,
                    result_id: a.result_id,
                    invocation_id_result_id: a.invocation_id_result_id,
                    parameter: payload(a.parameter)?,
                    name,
                    parent_span_id,
                },
                Action::AttachInvocation(a) => event::RecordedAction::AttachInvocation {
                    invocation_id: invocation_id(&a.invocation_id)?,
                    result_id: a.result_id,
                    name,
                    parent_span_id,
                },
                Action::CancelInvocation(a) => event::RecordedAction::CancelInvocation {
                    invocation_id: invocation_id(&a.invocation_id)?,
                    name,
                    parent_span_id,
                },
                Action::SendSignal(a) => event::RecordedAction::SendSignal {
                    invocation_id: invocation_id(&a.invocation_id)?,
                    signal_name: a.signal_name,
                    result: result(a.result)?,
                    name,
                    parent_span_id,
                },
                Action::AtomicGroup(a) => event::RecordedAction::AtomicGroup {
                    members: a
                        .members
                        .into_iter()
                        .map(TryInto::try_into)
                        .collect::<Result<_, _>>()?,
                    name,
                    parent_span_id,
                },
                Action::GetState(a) => event::RecordedAction::GetState {
                    scope: scope(a.scope)?,
                    key: a.key,
                    result_id: a.result_id,
                    name,
                    parent_span_id,
                },
                Action::GetStateKeys(a) => event::RecordedAction::GetStateKeys {
                    scope: scope(a.scope)?,
                    result_id: a.result_id,
                    name,
                    parent_span_id,
                },
                Action::ReadSignal(a) => event::RecordedAction::ReadSignal {
                    signal_name: a.signal_name,
                    signal_index: a.signal_index,
                    result_id: a.result_id,
                    name,
                    parent_span_id,
                },
                Action::Flush(a) => event::RecordedAction::Flush {
                    result_id: a.result_id,
                    name,
                    parent_span_id,
                },
            })
        }
    }

    impl From<event::ActionRecordedEvent> for ActionRecordedEvent {
        fn from(e: event::ActionRecordedEvent) -> Self {
            ActionRecordedEvent {
                attempt: e.attempt,
                action: Some(e.action.into()),
            }
        }
    }

    impl TryFrom<ActionRecordedEvent> for event::ActionRecordedEvent {
        type Error = anyhow::Error;

        fn try_from(e: ActionRecordedEvent) -> Result<Self, Self::Error> {
            Ok(event::ActionRecordedEvent {
                attempt: e.attempt,
                action: e.action.context("missing recorded action")?.try_into()?,
            })
        }
    }

    impl From<event::SpanStartedEvent> for SpanStartedEvent {
        fn from(e: event::SpanStartedEvent) -> Self {
            SpanStartedEvent {
                attempt: e.attempt,
                span_id: e.span_id,
                parent_span_id: e.parent_span_id,
                name: e.name,
            }
        }
    }

    impl From<SpanStartedEvent> for event::SpanStartedEvent {
        fn from(e: SpanStartedEvent) -> Self {
            event::SpanStartedEvent {
                attempt: e.attempt,
                span_id: e.span_id,
                parent_span_id: e.parent_span_id,
                name: e.name,
            }
        }
    }

    impl From<event::SpanEndedEvent> for SpanEndedEvent {
        fn from(e: event::SpanEndedEvent) -> Self {
            SpanEndedEvent {
                attempt: e.attempt,
                span_id: e.span_id,
                result: Some(e.result.into()),
            }
        }
    }

    impl TryFrom<SpanEndedEvent> for event::SpanEndedEvent {
        type Error = anyhow::Error;

        fn try_from(e: SpanEndedEvent) -> Result<Self, Self::Error> {
            Ok(event::SpanEndedEvent {
                attempt: e.attempt,
                span_id: e.span_id,
                result: result(e.result)?,
            })
        }
    }

    impl From<event::ResultReceivedEvent> for ResultReceivedEvent {
        fn from(e: event::ResultReceivedEvent) -> Self {
            ResultReceivedEvent {
                attempt: e.attempt,
                result_id: e.result_id,
                result: Some(e.result.into()),
            }
        }
    }

    impl TryFrom<ResultReceivedEvent> for event::ResultReceivedEvent {
        type Error = anyhow::Error;

        fn try_from(e: ResultReceivedEvent) -> Result<Self, Self::Error> {
            Ok(event::ResultReceivedEvent {
                attempt: e.attempt,
                result_id: e.result_id,
                result: result(e.result)?,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::json;

    use crate::errors::InvocationError;
    use crate::identifiers::InvocationId;
    use crate::journal_events::{
        ActionRecordedEvent, AttemptCause, AttemptEndedEvent, AttemptOutcome, AttemptStartedEvent,
        Payload, RecordLevel, RecordedAction, RecordedResult, RecordedScope, RecordedTarget,
        ResultReceivedEvent, SpanEndedEvent, SpanStartedEvent, WokenBy,
    };
    use crate::time::MillisSinceEpoch;

    /// Back from JSON (the CLI) and through storage.
    #[track_caller]
    fn round_trip(event: Event) -> serde_json::Value {
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(
            serde_json::from_value::<Event>(value.clone()).unwrap(),
            event
        );
        assert_eq!(RawEvent::from(event.clone()).into_event_or_unknown(), event);
        value
    }

    /// The journal of an attempt as `sys_journal_events.event_json` shows it.
    #[test]
    fn attempt_record_json_and_storage() {
        let callee = InvocationId::mock_random();
        let failure = InvocationError::new(409u16, "conflict")
            .with_stacktrace("at handler")
            .with_metadata_vec(vec![("k".to_owned(), "v".to_owned())]);
        let failure_json = json!({
            "code": 409, "message": "conflict", "stacktrace": "at handler", "metadata": {"k": "v"}
        });

        // An attempt starts: every cause, and what woke the invocation.
        assert_eq!(
            round_trip(Event::AttemptStarted(AttemptStartedEvent {
                attempt: 2,
                deployment_id: "dp_1".to_owned(),
                protocol_version: 1,
                cause: AttemptCause::WakeUp {
                    woken_by: WokenBy::Signal {
                        signal_name: "approval".to_owned(),
                    },
                },
                scheduled_at: MillisSinceEpoch::new(10),
            })),
            json!({
                "ty": "AttemptStarted", "attempt": 2, "deployment_id": "dp_1",
                "protocol_version": 1, "scheduled_at": 10,
                "cause": {
                    "kind": "wake_up",
                    "woken_by": {"kind": "signal", "signal_name": "approval"}
                }
            })
        );
        for cause in [
            AttemptCause::First,
            AttemptCause::Retry,
            AttemptCause::Restart,
            AttemptCause::Resume,
            AttemptCause::WakeUp {
                woken_by: WokenBy::Result { result_id: 3 },
            },
            AttemptCause::WakeUp {
                woken_by: WokenBy::Cancel,
            },
        ] {
            round_trip(Event::AttemptStarted(AttemptStartedEvent {
                attempt: 1,
                deployment_id: "dp_1".to_owned(),
                protocol_version: 1,
                cause,
                scheduled_at: MillisSinceEpoch::new(10),
            }));
        }

        // An attempt ends: every outcome, a failure whole.
        assert_eq!(
            round_trip(Event::AttemptEnded(AttemptEndedEvent {
                attempt: 1,
                outcome: AttemptOutcome::Failed {
                    failure: Some(failure.clone()),
                    retry_at: Some(MillisSinceEpoch::new(20)),
                },
            })),
            json!({
                "ty": "AttemptEnded", "attempt": 1,
                "outcome": {"kind": "failed", "failure": failure_json, "retry_at": 20}
            })
        );
        for outcome in [
            AttemptOutcome::Returned { failure: None },
            AttemptOutcome::Returned {
                failure: Some(failure.clone()),
            },
            AttemptOutcome::Failed {
                failure: None,
                retry_at: None,
            },
            AttemptOutcome::Restarted,
            AttemptOutcome::Suspended,
            AttemptOutcome::Paused { failure: None },
            AttemptOutcome::Paused {
                failure: Some(failure.clone()),
            },
            AttemptOutcome::Killed,
            AttemptOutcome::Lost,
        ] {
            round_trip(Event::AttemptEnded(AttemptEndedEvent {
                attempt: 1,
                outcome,
            }));
        }
        assert_eq!(
            round_trip(Event::AttemptEnded(AttemptEndedEvent {
                attempt: 1,
                outcome: AttemptOutcome::Suspended,
            })),
            json!({"ty": "AttemptEnded", "attempt": 1, "outcome": {"kind": "suspended"}})
        );

        // An action: a group with its members, a full payload as text and as base64, a summary.
        let group = RecordedAction::AtomicGroup {
            members: vec![
                RecordedAction::SetState {
                    scope: RecordedScope::UserObject,
                    key: "k".to_owned(),
                    value: Payload::new(RecordLevel::Full, Bytes::from_static(b"{\"a\":1}")),
                    name: String::new(),
                    parent_span_id: Some(3),
                },
                RecordedAction::SetState {
                    scope: RecordedScope::SystemObject,
                    key: "page".to_owned(),
                    value: Payload::new(RecordLevel::Full, Bytes::from_static(&[0xff, 0x00])),
                    name: String::new(),
                    parent_span_id: None,
                },
                RecordedAction::Call {
                    target: RecordedTarget {
                        service: "S".to_owned(),
                        handler: "h".to_owned(),
                        key: None,
                    },
                    invocation_id: callee,
                    result_id: Some(9),
                    invocation_id_result_id: Some(8),
                    parameter: Payload::new(RecordLevel::Summary, Bytes::from_static(b"hi")),
                    name: "ask".to_owned(),
                    parent_span_id: None,
                },
                RecordedAction::SendSignal {
                    invocation_id: callee,
                    signal_name: "go".to_owned(),
                    result: RecordedResult::Failure(failure.clone()),
                    name: String::new(),
                    parent_span_id: None,
                },
            ],
            name: "commit".to_owned(),
            parent_span_id: None,
        };
        assert_eq!(
            round_trip(Event::ActionRecorded(ActionRecordedEvent {
                attempt: 1,
                action: group,
            })),
            json!({
                "ty": "ActionRecorded", "attempt": 1, "kind": "AtomicGroup", "name": "commit",
                "members": [
                    {
                        "kind": "SetState", "scope": "user_object", "key": "k", "name": "",
                        "parent_span_id": 3,
                        "value": {"level": "full", "payload": {"text": "{\"a\":1}"}}
                    },
                    {
                        "kind": "SetState", "scope": "system_object", "key": "page", "name": "",
                        "value": {"level": "full", "payload": {"base64": "/wA="}}
                    },
                    {
                        "kind": "Call", "target": {"service": "S", "handler": "h"},
                        "invocation_id": callee.to_string(), "result_id": 9,
                        "invocation_id_result_id": 8, "name": "ask",
                        "parameter": {"level": "summary", "length": 2}
                    },
                    {
                        "kind": "SendSignal", "invocation_id": callee.to_string(),
                        "signal_name": "go", "name": "",
                        "result": {
                            "variant": "failure", "code": 409, "message": "conflict",
                            "stacktrace": "at handler", "metadata": {"k": "v"}
                        }
                    }
                ]
            })
        );
        for action in [
            RecordedAction::ClearState {
                scope: RecordedScope::UserObject,
                key: "k".to_owned(),
                name: String::new(),
                parent_span_id: None,
            },
            RecordedAction::ClearAllState {
                scope: RecordedScope::SystemInvocation,
                name: String::new(),
                parent_span_id: None,
            },
            RecordedAction::AttachInvocation {
                invocation_id: callee,
                result_id: 4,
                name: String::new(),
                parent_span_id: None,
            },
            RecordedAction::CancelInvocation {
                invocation_id: callee,
                name: String::new(),
                parent_span_id: None,
            },
            RecordedAction::GetState {
                scope: RecordedScope::UserObject,
                key: "k".to_owned(),
                result_id: 5,
                name: String::new(),
                parent_span_id: None,
            },
            RecordedAction::GetStateKeys {
                scope: RecordedScope::UserObject,
                result_id: 6,
                name: String::new(),
                parent_span_id: None,
            },
            RecordedAction::ReadSignal {
                signal_name: "go".to_owned(),
                signal_index: 1,
                result_id: 7,
                name: String::new(),
                parent_span_id: None,
            },
            RecordedAction::Flush {
                result_id: 8,
                name: "flush".to_owned(),
                parent_span_id: Some(1),
            },
        ] {
            round_trip(Event::ActionRecorded(ActionRecordedEvent {
                attempt: 1,
                action,
            }));
        }

        // Spans and received results: void, a value, a failure.
        assert_eq!(
            round_trip(Event::SpanStarted(SpanStartedEvent {
                attempt: 1,
                span_id: 3,
                parent_span_id: None,
                name: "tx".to_owned(),
            })),
            json!({"ty": "SpanStarted", "attempt": 1, "span_id": 3, "name": "tx"})
        );
        assert_eq!(
            round_trip(Event::SpanEnded(SpanEndedEvent {
                attempt: 1,
                span_id: 3,
                result: RecordedResult::Void,
            })),
            json!({"ty": "SpanEnded", "attempt": 1, "span_id": 3, "result": {"variant": "void"}})
        );
        assert_eq!(
            round_trip(Event::ResultReceived(ResultReceivedEvent {
                attempt: 1,
                result_id: 9,
                result: RecordedResult::Value(Payload::new(
                    RecordLevel::Full,
                    Bytes::from_static(b"42")
                )),
            })),
            json!({
                "ty": "ResultReceived", "attempt": 1, "result_id": 9,
                "result": {"variant": "value", "level": "full", "payload": {"text": "42"}}
            })
        );
        round_trip(Event::ResultReceived(ResultReceivedEvent {
            attempt: 1,
            result_id: 9,
            result: RecordedResult::Failure(failure),
        }));
    }
}
