// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Validates an action message and turns it into what the task does with it: an action to
//! propose with the results it owes, an answer at once, or a read.

use std::num::NonZeroU32;

use bytes::Bytes;
use bytestring::ByteString;

use restate_service_protocol_explicit_recovery::codec::Message;
use restate_service_protocol_explicit_recovery::proto::{
    self, Value, Void, atomic_group_action_message::action::Action as GroupMember,
    attach_invocation_action_message::Target as AttachTarget,
    result_notification_message::Result as NotificationResult,
};
use restate_types::Scope;
use restate_types::errors::{InvocationError, codes};
use restate_types::identifiers::{IdempotencyId, InvocationId, ServiceId};
use restate_types::invocation::{
    Header, InvocationQuery, InvocationTarget, InvocationTargetType, ResponseResult,
    ServiceInvocationSpanContext, SpanRelation,
};
use restate_types::journal_events::{
    ActionRecordedEvent, Event, Payload, RecordLevel, RecordedAction, RecordedResult,
    RecordedScope, RecordedTarget, ResultReceivedEvent, SpanEndedEvent, SpanStartedEvent,
};
use restate_types::journal_v2::{CallRequest, Failure, FailureMetadata, SignalResult};
use restate_types::limit_key::LimitKey;
use restate_types::schema::invocation_target::{DeploymentStatus, InvocationTargetResolver};
use restate_types::time::MillisSinceEpoch;
use restate_util_string::ReString;
use restate_worker_api::invoker::{ErAction, ErStateScope};

use super::attempt_state::{AttemptState, Violation};

/// What the action is about: the invocation that runs it, and its attempt.
pub(crate) struct ActionContext<'a> {
    pub invocation_id: InvocationId,
    pub invocation_target: &'a InvocationTarget,
    pub span_context: &'a ServiceInvocationSpanContext,
    pub attempt: u32,
}

/// A read: served once every action sent before it is applied (G6, G8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Read {
    GetState {
        scope: ErStateScope,
        key: ByteString,
        result_id: u32,
    },
    GetStateKeys {
        scope: ErStateScope,
        result_id: u32,
    },
    /// `record`: how much of the signal the journal of the attempt keeps once it is read.
    Signal {
        name: ByteString,
        index: u32,
        result_id: u32,
        record: Option<RecordLevel>,
    },
    /// `Flush`: a void result once everything before is applied.
    Barrier {
        result_id: u32,
    },
}

#[derive(Debug)]
pub(crate) enum Classified {
    /// An action for the partition processor to apply. `internal` are sent once it is applied;
    /// `external` arrive later. `events` are proposed beside it: those of the members of a
    /// group that are not applied.
    Propose {
        action: ErAction,
        internal: Vec<(u32, NotificationResult)>,
        external: Vec<u32>,
        events: Vec<Event>,
    },
    /// Nothing to apply: a span, or a call to a target that cannot be invoked. `events` are
    /// proposed for the journal of the attempt; `internal` are sent once every action sent
    /// before is applied.
    Events {
        events: Vec<Event>,
        internal: Vec<(u32, NotificationResult)>,
    },
    /// Answered at once, without proposing anything.
    Answer(Vec<(u32, NotificationResult)>),
    /// Served by the attempt. The event of a recorded read is proposed first.
    Read { read: Read, event: Option<Event> },
}

/// The display fields every action has (`ActionTemplate`).
struct Display {
    name: String,
    parent_span_id: Option<NonZeroU32>,
    record: i32,
}

impl Display {
    /// How much of the action is recorded. `RECORD_DEFAULT` records a summary, except of reads
    /// and `Flush` (`recorded_by_default` false).
    fn level(&self, recorded_by_default: bool) -> Option<RecordLevel> {
        match proto::RecordLevel::try_from(self.record).unwrap_or(proto::RecordLevel::RecordDefault)
        {
            proto::RecordLevel::RecordNone => None,
            proto::RecordLevel::RecordSummary => Some(RecordLevel::Summary),
            proto::RecordLevel::RecordFull => Some(RecordLevel::Full),
            proto::RecordLevel::RecordDefault => {
                recorded_by_default.then_some(RecordLevel::Summary)
            }
        }
    }

    fn event_parent_span_id(&self) -> Option<u32> {
        self.parent_span_id.map(NonZeroU32::get)
    }
}

macro_rules! display {
    ($m:expr) => {
        Display {
            name: std::mem::take(&mut $m.name),
            parent_span_id: NonZeroU32::new($m.parent_span_id),
            record: $m.record,
        }
    };
}

/// What the journal of the attempt keeps of a signal, at `level`.
pub(crate) fn recorded_signal(result: &SignalResult, level: RecordLevel) -> RecordedResult {
    match result {
        SignalResult::Void => RecordedResult::Void,
        SignalResult::Success(value) => RecordedResult::Value(Payload::new(level, value.clone())),
        SignalResult::Failure(failure) => RecordedResult::Failure(
            InvocationError::new(failure.code, failure.message.to_string()).with_metadata_vec(
                failure
                    .metadata
                    .iter()
                    .map(|m| (m.key.to_string(), m.value.to_string()))
                    .collect(),
            ),
        ),
    }
}

pub(crate) fn void() -> NotificationResult {
    NotificationResult::Void(Void {})
}

pub(crate) fn value(content: Bytes) -> NotificationResult {
    NotificationResult::Value(Value { content })
}

pub(crate) fn from_response_result(result: ResponseResult) -> NotificationResult {
    match result {
        ResponseResult::Success(content) => value(content),
        ResponseResult::Failure(err) => NotificationResult::Failure(proto::Failure {
            code: u32::from(u16::from(err.code())),
            message: err.message().to_owned(),
            metadata: err
                .metadata()
                .iter()
                .map(|(key, value)| proto::FailureMetadata {
                    key: key.clone(),
                    value: value.clone(),
                })
                .collect(),
        }),
    }
}

pub(crate) fn from_signal_result(result: SignalResult) -> NotificationResult {
    match result {
        SignalResult::Void => void(),
        SignalResult::Success(content) => value(content),
        SignalResult::Failure(failure) => NotificationResult::Failure(proto::Failure {
            code: u32::from(u16::from(failure.code)),
            message: failure.message.to_string(),
            metadata: failure
                .metadata
                .into_iter()
                .map(|m| proto::FailureMetadata {
                    key: m.key.to_string(),
                    value: m.value.to_string(),
                })
                .collect(),
        }),
    }
}

pub(crate) fn to_invocation_error(failure: proto::Failure) -> InvocationError {
    InvocationError::new(clamp_code(failure.code), failure.message).with_metadata_vec(
        failure
            .metadata
            .into_iter()
            .map(|m| (m.key, m.value))
            .collect(),
    )
}

fn clamp_code(code: u32) -> u16 {
    u16::try_from(code).unwrap_or(500)
}

fn to_signal_failure(failure: proto::Failure) -> Failure {
    Failure {
        code: clamp_code(failure.code).into(),
        message: failure.message.into(),
        metadata: failure
            .metadata
            .into_iter()
            .map(|m| FailureMetadata {
                key: m.key.into(),
                value: m.value.into(),
            })
            .collect(),
    }
}

fn content(value: Option<Value>) -> Bytes {
    value.map(|v| v.content).unwrap_or_default()
}

fn scope_of(scope: i32) -> Result<ErStateScope, Violation> {
    match proto::StateScope::try_from(scope) {
        Ok(proto::StateScope::UserObject) => Ok(ErStateScope::UserObject),
        Ok(proto::StateScope::SystemObject) => Ok(ErStateScope::SystemObject),
        Ok(proto::StateScope::UserInvocation) => Ok(ErStateScope::UserInvocation),
        Ok(proto::StateScope::SystemInvocation) => Ok(ErStateScope::SystemInvocation),
        _ => Err(Violation::new(format!(
            "state scope {scope} is not a scope"
        ))),
    }
}

fn parse_invocation_id(id: &str) -> Result<InvocationId, Violation> {
    id.parse()
        .map_err(|e| Violation::new(format!("malformed invocation id '{id}': {e}")))
}

fn required(result_id: u32, what: &str) -> Result<u32, Violation> {
    if result_id == 0 {
        return Err(Violation::new(format!("{what} without its result id")));
    }
    Ok(result_id)
}

/// A state key is valid UTF-8.
fn state_key(key: Bytes) -> Result<ByteString, Violation> {
    ByteString::try_from(key).map_err(|_| Violation::new("a state key that is not valid UTF-8"))
}

/// A call to a target that cannot be invoked: nothing is to apply. It still has an invocation
/// id (D22, step 1), and its result is `error`.
struct Uninvokable {
    invocation_id: InvocationId,
    target: RecordedTarget,
    error: InvocationError,
}

impl ActionContext<'_> {
    fn check_object_scope(&self, scope: ErStateScope, write: bool) -> Result<(), Violation> {
        if !scope.is_object() {
            return Ok(());
        }
        let ty = self.invocation_target.invocation_target_ty();
        if self.invocation_target.key().is_none() {
            return Err(Violation::new(
                "object state used by a handler of a target without a key",
            ));
        }
        if write && !ty.can_write_state() {
            return Err(Violation::new("object state written by a shared handler"));
        }
        Ok(())
    }

    fn recorded(&self, action: RecordedAction) -> Event {
        Event::ActionRecorded(ActionRecordedEvent {
            attempt: self.attempt,
            action,
        })
    }

    /// Classifies an action message. Checks its result ids in wire order, and the spans.
    pub(crate) fn classify(
        &self,
        message: Message,
        state: &mut AttemptState,
        resolver: &impl InvocationTargetResolver,
    ) -> Result<Classified, Violation> {
        Ok(match message {
            Message::GetStateAction(mut m) => {
                state.check_parent_span(m.parent_span_id)?;
                let scope = scope_of(m.scope)?;
                self.check_object_scope(scope, false)?;
                let result_id = required(m.result_id, "GetState")?;
                state.use_id(result_id)?;
                let key = state_key(m.key)?;
                let display = display!(m);
                let event = display.level(false).map(|_| {
                    self.recorded(RecordedAction::GetState {
                        scope: RecordedScope::from(scope),
                        key: key.to_string(),
                        result_id,
                        parent_span_id: display.event_parent_span_id(),
                        name: display.name,
                    })
                });
                Classified::Read {
                    read: Read::GetState {
                        scope,
                        key,
                        result_id,
                    },
                    event,
                }
            }
            Message::GetStateKeysAction(mut m) => {
                state.check_parent_span(m.parent_span_id)?;
                let scope = scope_of(m.scope)?;
                self.check_object_scope(scope, false)?;
                let result_id = required(m.result_id, "GetStateKeys")?;
                state.use_id(result_id)?;
                let display = display!(m);
                let event = display.level(false).map(|_| {
                    self.recorded(RecordedAction::GetStateKeys {
                        scope: RecordedScope::from(scope),
                        result_id,
                        parent_span_id: display.event_parent_span_id(),
                        name: display.name,
                    })
                });
                Classified::Read {
                    read: Read::GetStateKeys { scope, result_id },
                    event,
                }
            }
            Message::ReadSignalAction(mut m) => {
                state.check_parent_span(m.parent_span_id)?;
                let result_id = required(m.result_id, "ReadSignal")?;
                state.use_id(result_id)?;
                let display = display!(m);
                let record = display.level(false);
                let event = record.map(|_| {
                    self.recorded(RecordedAction::ReadSignal {
                        signal_name: m.signal_name.clone(),
                        signal_index: m.signal_index,
                        result_id,
                        parent_span_id: display.event_parent_span_id(),
                        name: display.name,
                    })
                });
                Classified::Read {
                    read: Read::Signal {
                        name: m.signal_name.into(),
                        index: m.signal_index,
                        result_id,
                        record,
                    },
                    event,
                }
            }
            Message::FlushAction(mut m) => {
                state.check_parent_span(m.parent_span_id)?;
                let result_id = required(m.result_id, "Flush")?;
                state.use_id(result_id)?;
                let display = display!(m);
                let event = display.level(false).map(|_| {
                    self.recorded(RecordedAction::Flush {
                        result_id,
                        parent_span_id: display.event_parent_span_id(),
                        name: display.name,
                    })
                });
                Classified::Read {
                    read: Read::Barrier { result_id },
                    event,
                }
            }
            // A span changes nothing but the journal of the attempt, where it always is.
            Message::SpanStartAction(m) => {
                state.check_parent_span(m.parent_span_id)?;
                state.start_span(m.span_id)?;
                Classified::Events {
                    events: vec![Event::SpanStarted(SpanStartedEvent {
                        attempt: self.attempt,
                        span_id: m.span_id,
                        parent_span_id: NonZeroU32::new(m.parent_span_id).map(NonZeroU32::get),
                        name: m.name,
                    })],
                    internal: vec![],
                }
            }
            Message::SpanEndAction(m) => {
                state.check_parent_span(m.parent_span_id)?;
                state.end_span(m.span_id)?;
                let result = match m.result {
                    None | Some(proto::span_end_action_message::Result::Void(_)) => {
                        RecordedResult::Void
                    }
                    Some(proto::span_end_action_message::Result::Value(v)) => {
                        RecordedResult::Value(Payload::Full { payload: v.content })
                    }
                    Some(proto::span_end_action_message::Result::Failure(f)) => {
                        RecordedResult::Failure(to_invocation_error(f))
                    }
                };
                Classified::Events {
                    events: vec![Event::SpanEnded(SpanEndedEvent {
                        attempt: self.attempt,
                        span_id: m.span_id,
                        result,
                    })],
                    internal: vec![],
                }
            }
            Message::AttachInvocationAction(mut m) => {
                state.check_parent_span(m.parent_span_id)?;
                let result_id = required(m.result_id, "AttachInvocation")?;
                state.use_id(result_id)?;
                let display = display!(m);
                // Ids are deterministic: an attach by idempotency key or by workflow is one by
                // invocation id.
                let target = attach_query(m.target)?.to_invocation_id();
                if target == self.invocation_id {
                    // D55: an attach to itself fails at once.
                    return Ok(Classified::Answer(vec![(
                        result_id,
                        NotificationResult::Failure(proto::Failure {
                            code: u32::from(u16::from(codes::BAD_REQUEST)),
                            message: "an invocation cannot attach to itself".to_owned(),
                            metadata: vec![],
                        }),
                    )]));
                }
                Classified::Propose {
                    action: ErAction::Attach {
                        target,
                        result_id: NonZeroU32::new(result_id).expect("checked"),
                        record: display.level(true),
                        name: display.name,
                        parent_span_id: display.parent_span_id,
                    },
                    internal: vec![],
                    external: vec![result_id],
                    events: vec![],
                }
            }
            Message::AtomicGroupAction(mut m) => {
                state.check_parent_span(m.parent_span_id)?;
                if m.actions.is_empty() {
                    return Err(Violation::new("an atomic group with no member"));
                }
                let display = display!(m);
                let mut actions = Vec::with_capacity(m.actions.len());
                let mut internal = vec![];
                let mut external = vec![];
                let mut events = vec![];
                for member in m.actions {
                    let Some(member) = member.action else {
                        return Err(Violation::new("a member of a group with no action set"));
                    };
                    let message = match member {
                        GroupMember::SetState(m) => Message::SetStateAction(m),
                        GroupMember::ClearState(m) => Message::ClearStateAction(m),
                        GroupMember::ClearAllState(m) => Message::ClearAllStateAction(m),
                        GroupMember::Call(m) => Message::CallAction(m),
                        GroupMember::CancelInvocation(m) => Message::CancelInvocationAction(m),
                        GroupMember::SendSignal(m) => Message::SendSignalAction(m),
                    };
                    match self.classify(message, state, resolver)? {
                        Classified::Propose {
                            action,
                            internal: member_internal,
                            external: member_external,
                            events: member_events,
                        } => {
                            actions.push(action);
                            internal.extend(member_internal);
                            external.extend(member_external);
                            events.extend(member_events);
                        }
                        // A call to a target that cannot be invoked: the group still commits
                        // (D22). The member is not in the group that is applied: its event is
                        // proposed beside the group, and its results come with the group's.
                        Classified::Events {
                            events: member_events,
                            internal: member_internal,
                        } => {
                            events.extend(member_events);
                            internal.extend(member_internal);
                        }
                        Classified::Answer(_) | Classified::Read { .. } => {
                            unreachable!("only the members a group may hold are classified")
                        }
                    }
                }
                state.use_id(m.result_id)?;
                if m.result_id != 0 {
                    internal.push((m.result_id, void()));
                }
                Classified::Propose {
                    action: ErAction::Group {
                        actions,
                        record: display.level(true),
                        name: display.name,
                        parent_span_id: display.parent_span_id,
                    },
                    internal,
                    external,
                    events,
                }
            }
            Message::SetStateAction(mut m) => {
                state.check_parent_span(m.parent_span_id)?;
                let scope = scope_of(m.scope)?;
                self.check_object_scope(scope, true)?;
                state.use_id(m.result_id)?;
                let value = content(m.value.take());
                let display = display!(m);
                propose_void(
                    ErAction::SetState {
                        scope,
                        key: state_key(m.key)?,
                        value,
                        record: display.level(true),
                        name: display.name,
                        parent_span_id: display.parent_span_id,
                    },
                    m.result_id,
                )
            }
            Message::ClearStateAction(mut m) => {
                state.check_parent_span(m.parent_span_id)?;
                let scope = scope_of(m.scope)?;
                self.check_object_scope(scope, true)?;
                state.use_id(m.result_id)?;
                let display = display!(m);
                propose_void(
                    ErAction::ClearState {
                        scope,
                        key: state_key(m.key)?,
                        record: display.level(true),
                        name: display.name,
                        parent_span_id: display.parent_span_id,
                    },
                    m.result_id,
                )
            }
            Message::ClearAllStateAction(mut m) => {
                state.check_parent_span(m.parent_span_id)?;
                let scope = scope_of(m.scope)?;
                self.check_object_scope(scope, true)?;
                state.use_id(m.result_id)?;
                let display = display!(m);
                propose_void(
                    ErAction::ClearAllState {
                        scope,
                        record: display.level(true),
                        name: display.name,
                        parent_span_id: display.parent_span_id,
                    },
                    m.result_id,
                )
            }
            Message::CancelInvocationAction(mut m) => {
                state.check_parent_span(m.parent_span_id)?;
                let target = parse_invocation_id(&m.invocation_id)?;
                state.use_id(m.result_id)?;
                let display = display!(m);
                propose_void(
                    ErAction::CancelInvocation {
                        target,
                        record: display.level(true),
                        name: display.name,
                        parent_span_id: display.parent_span_id,
                    },
                    m.result_id,
                )
            }
            Message::SendSignalAction(mut m) => {
                state.check_parent_span(m.parent_span_id)?;
                let target = parse_invocation_id(&m.target_invocation_id)?;
                state.use_id(m.result_id)?;
                let result = match m.result.take() {
                    None | Some(proto::send_signal_action_message::Result::Void(_)) => {
                        SignalResult::Void
                    }
                    Some(proto::send_signal_action_message::Result::Value(v)) => {
                        SignalResult::Success(v.content)
                    }
                    Some(proto::send_signal_action_message::Result::Failure(f)) => {
                        SignalResult::Failure(to_signal_failure(f))
                    }
                };
                let display = display!(m);
                propose_void(
                    ErAction::SendSignal {
                        target,
                        signal_name: m.signal_name.into(),
                        result,
                        record: display.level(true),
                        name: display.name,
                        parent_span_id: display.parent_span_id,
                    },
                    m.result_id,
                )
            }
            Message::CallAction(mut m) => {
                state.check_parent_span(m.parent_span_id)?;
                let id_result_id = required(m.invocation_id_result_id, "Call")?;
                state.use_id_pair(id_result_id, m.result_id)?;
                let result_id = NonZeroU32::new(m.result_id);
                let execution_time =
                    (m.invoke_time != 0).then(|| MillisSinceEpoch::new(m.invoke_time));
                let display = display!(m);
                let record = display.level(true);
                let parameter = content(m.parameter.take());
                match self.resolve_call(resolver, m, parameter.clone()) {
                    Ok(request) => {
                        let internal = vec![(
                            id_result_id,
                            NotificationResult::InvocationId(request.invocation_id.to_string()),
                        )];
                        Classified::Propose {
                            action: ErAction::Call {
                                request: Box::new(request),
                                execution_time,
                                result_id,
                                invocation_id_result_id: NonZeroU32::new(id_result_id),
                                record,
                                name: display.name,
                                parent_span_id: display.parent_span_id,
                            },
                            internal,
                            external: result_id.map(NonZeroU32::get).into_iter().collect(),
                            events: vec![],
                        }
                    }
                    // D22: the target cannot be invoked. The invoker answers the call itself,
                    // with the failure right after the id, and proposes at most its events.
                    Err(uninvokable) => {
                        let Uninvokable {
                            invocation_id,
                            target,
                            error,
                        } = *uninvokable;
                        let mut internal = vec![(
                            id_result_id,
                            NotificationResult::InvocationId(invocation_id.to_string()),
                        )];
                        let mut events = vec![];
                        if let Some(level) = record {
                            events.push(self.recorded(RecordedAction::Call {
                                target,
                                invocation_id,
                                result_id: result_id.map(NonZeroU32::get),
                                invocation_id_result_id: Some(id_result_id),
                                parameter: Payload::new(level, parameter),
                                parent_span_id: display.event_parent_span_id(),
                                name: display.name,
                            }));
                        }
                        if let Some(result_id) = result_id {
                            if record.is_some() {
                                events.push(Event::ResultReceived(ResultReceivedEvent {
                                    attempt: self.attempt,
                                    result_id: result_id.get(),
                                    result: RecordedResult::Failure(error.clone()),
                                }));
                            }
                            internal.push((
                                result_id.get(),
                                from_response_result(ResponseResult::Failure(error)),
                            ));
                        }
                        Classified::Events { events, internal }
                    }
                }
            }
            other => {
                return Err(Violation::new(format!(
                    "unexpected message {:?}",
                    other.ty()
                )));
            }
        })
    }

    /// Resolves the target of a call, as the durable execution protocol does. A target that
    /// cannot be invoked still gets an invocation id (D22, step 1).
    fn resolve_call(
        &self,
        resolver: &impl InvocationTargetResolver,
        m: proto::CallActionMessage,
        parameter: Bytes,
    ) -> Result<CallRequest, Box<Uninvokable>> {
        let headers: Vec<Header> = m
            .headers
            .into_iter()
            .map(|h| Header::new(h.key, h.value))
            .collect();
        let idempotency_key: Option<ByteString> = m.idempotency_key.map(Into::into);
        let service_name: ByteString = m.service_name.into();
        let handler_name: ByteString = m.handler_name.into();
        let key: ByteString = m.key.into();

        let resolved = (|| {
            let meta = resolver
                .resolve_latest_invocation_target(&service_name, &handler_name)
                .ok_or_else(|| {
                    InvocationError::new(
                        codes::NOT_FOUND,
                        format!("the service handler {service_name}/{handler_name} was not found"),
                    )
                })?;
            if let DeploymentStatus::Deprecated(dp_id) = meta.deployment_status {
                return Err(InvocationError::new(
                    codes::NOT_FOUND,
                    format!(
                        "the service {service_name} is exposed by the deprecated deployment {dp_id}"
                    ),
                ));
            }
            if !key.is_empty() && !meta.target_ty.is_keyed() {
                return Err(InvocationError::new(
                    codes::BAD_REQUEST,
                    format!("the service {service_name} has no key, but the call has one"),
                ));
            }
            let scope = match m.scope.as_deref() {
                Some(scope) if !scope.is_empty() => {
                    Some(Scope::try_non_interned(scope).map_err(|e| {
                        InvocationError::new(
                            codes::BAD_REQUEST,
                            format!("invalid scope '{scope}': {e}"),
                        )
                    })?)
                }
                _ => None,
            };
            let target = match meta.target_ty {
                InvocationTargetType::Service => {
                    InvocationTarget::service(service_name.clone(), handler_name.clone())
                }
                InvocationTargetType::VirtualObject(h_ty) => InvocationTarget::virtual_object(
                    service_name.clone(),
                    key.clone(),
                    handler_name.clone(),
                    h_ty,
                ),
                InvocationTargetType::Workflow(h_ty) => InvocationTarget::workflow(
                    service_name.clone(),
                    key.clone(),
                    handler_name.clone(),
                    h_ty,
                ),
            }
            .with_scope(scope);
            if idempotency_key.as_ref().is_some_and(|k| k.is_empty()) {
                return Err(InvocationError::new(
                    codes::BAD_REQUEST,
                    "the idempotency key is empty",
                ));
            }
            let limit_key: LimitKey<ReString> = match &m.limit_key {
                Some(limit_key) => limit_key.parse().map_err(|e| {
                    InvocationError::new(
                        codes::BAD_REQUEST,
                        format!("invalid limit key '{limit_key}': {e}"),
                    )
                })?,
                None => LimitKey::None,
            };
            if !limit_key.is_empty() && target.scope().is_none() {
                return Err(InvocationError::new(
                    codes::BAD_REQUEST,
                    "a limit key needs a scope",
                ));
            }
            Ok((target, meta, limit_key))
        })();

        match resolved {
            Ok((target, meta, limit_key)) => {
                let retention = meta.compute_retention(idempotency_key.is_some());
                let invocation_id = InvocationId::generate(&target, idempotency_key.as_deref());
                let span_context = ServiceInvocationSpanContext::start(
                    &invocation_id,
                    SpanRelation::parent(self.span_context.span_context().clone()),
                );
                Ok(CallRequest {
                    invocation_id,
                    invocation_target: target,
                    span_context,
                    parameter,
                    headers,
                    idempotency_key,
                    completion_retention_duration: retention.completion_retention,
                    journal_retention_duration: retention.journal_retention,
                    limit_key,
                    protocol_family: meta.protocol_family,
                })
            }
            Err(error) => {
                let recorded_target = RecordedTarget {
                    service: service_name.to_string(),
                    handler: handler_name.to_string(),
                    key: (!key.is_empty()).then(|| key.to_string()),
                };
                // Mint the id from the names, so that a key or an idempotency key still gives a
                // deterministic partition.
                let target = if key.is_empty() {
                    InvocationTarget::service(service_name, handler_name)
                } else {
                    InvocationTarget::virtual_object(
                        service_name,
                        key,
                        handler_name,
                        restate_types::invocation::VirtualObjectHandlerType::Exclusive,
                    )
                };
                let invocation_id = InvocationId::generate(
                    &target,
                    idempotency_key.as_deref().filter(|k| !k.is_empty()),
                );
                Err(Box::new(Uninvokable {
                    invocation_id,
                    target: recorded_target,
                    error,
                }))
            }
        }
    }
}

fn propose_void(action: ErAction, result_id: u32) -> Classified {
    Classified::Propose {
        action,
        internal: if result_id != 0 {
            vec![(result_id, void())]
        } else {
            vec![]
        },
        external: vec![],
        events: vec![],
    }
}

fn attach_query(target: Option<AttachTarget>) -> Result<InvocationQuery, Violation> {
    let parse_scope = |scope: Option<String>| -> Result<Option<Scope>, Violation> {
        match scope {
            Some(scope) if !scope.is_empty() => Scope::try_non_interned(&scope)
                .map(Some)
                .map_err(|e| Violation::new(format!("invalid scope '{scope}': {e}"))),
            _ => Ok(None),
        }
    };
    Ok(match target {
        None => return Err(Violation::new("an AttachInvocation with no target")),
        Some(AttachTarget::InvocationId(id)) => {
            InvocationQuery::Invocation(parse_invocation_id(&id)?)
        }
        Some(AttachTarget::IdempotentRequestTarget(t)) => {
            InvocationQuery::IdempotencyId(IdempotencyId::new(
                t.service_name.into(),
                t.service_key.map(Into::into),
                t.handler_name.into(),
                t.idempotency_key.into(),
                parse_scope(t.scope)?,
            ))
        }
        Some(AttachTarget::WorkflowTarget(t)) => InvocationQuery::Workflow(ServiceId::new(
            parse_scope(t.scope)?,
            t.workflow_name,
            t.workflow_key,
        )),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use restate_types::invocation::ServiceType;
    use restate_types::invocation::VirtualObjectHandlerType;
    use restate_types::schema::invocation_target::InvocationTargetMetadata;
    use restate_types::schema::invocation_target::test_util::MockInvocationTargetResolver;

    fn set_state(scope: proto::StateScope, result_id: u32) -> proto::SetStateActionMessage {
        proto::SetStateActionMessage {
            scope: scope.into(),
            key: Bytes::from_static(b"k"),
            value: Some(Value {
                content: Bytes::from_static(b"v"),
            }),
            result_id,
            ..Default::default()
        }
    }

    fn group(
        members: impl IntoIterator<Item = GroupMember>,
        result_id: u32,
    ) -> proto::AtomicGroupActionMessage {
        proto::AtomicGroupActionMessage {
            actions: members
                .into_iter()
                .map(|a| proto::atomic_group_action_message::Action { action: Some(a) })
                .collect(),
            result_id,
            name: "commit".into(),
            ..Default::default()
        }
    }

    #[test]
    fn object_scopes_need_a_key_and_writes_an_exclusive_handler() {
        let span_context = ServiceInvocationSpanContext::empty();
        let resolver = MockInvocationTargetResolver::default();
        let get_state = |scope: proto::StateScope| {
            Message::GetStateAction(proto::GetStateActionMessage {
                scope: scope.into(),
                key: Bytes::from_static(b"k"),
                result_id: 1,
                ..Default::default()
            })
        };
        let set_state = |scope| Message::SetStateAction(set_state(scope, 0));
        let classify = |target: &InvocationTarget, message| {
            ActionContext {
                invocation_id: InvocationId::mock_generate(target),
                invocation_target: target,
                span_context: &span_context,
                attempt: 1,
            }
            .classify(message, &mut AttemptState::new(1, false), &resolver)
            .is_ok()
        };

        // A target without a key has invocation state, user and system, and no object state.
        let service = InvocationTarget::mock_service();
        for scope in [
            proto::StateScope::UserInvocation,
            proto::StateScope::SystemInvocation,
        ] {
            assert!(classify(&service, get_state(scope)));
            assert!(classify(&service, set_state(scope)));
        }
        // A shared handler reads the object's state, user and system, and does not write it.
        let shared =
            InvocationTarget::virtual_object("obj", "key", "h", VirtualObjectHandlerType::Shared);
        for scope in [
            proto::StateScope::UserObject,
            proto::StateScope::SystemObject,
        ] {
            assert!(!classify(&service, get_state(scope)));
            assert!(!classify(&service, set_state(scope)));
            assert!(classify(&shared, get_state(scope)));
            assert!(!classify(&shared, set_state(scope)));
        }
    }

    #[test]
    fn groups_calls_and_violations() {
        let target = InvocationTarget::mock_virtual_object();
        let span_context = ServiceInvocationSpanContext::empty();
        let ctx = ActionContext {
            invocation_id: InvocationId::mock_generate(&target),
            invocation_target: &target,
            span_context: &span_context,
            attempt: 2,
        };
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
        let mut state = AttemptState::new(5, false);

        // A group: a write of each scope and a call; ids in wire order, the group's last. Every
        // member carries its own display fields: the invocation-scope write is not recorded.
        let call = proto::CallActionMessage {
            service_name: "callee".into(),
            handler_name: "h".into(),
            key: "k".into(),
            invocation_id_result_id: 8,
            result_id: 7,
            record: proto::RecordLevel::RecordFull.into(),
            ..Default::default()
        };
        let Classified::Propose {
            action:
                ErAction::Group {
                    actions,
                    name,
                    record,
                    ..
                },
            internal,
            external,
            events,
        } = ctx
            .classify(
                Message::AtomicGroupAction(group(
                    [
                        GroupMember::SetState(set_state(proto::StateScope::UserObject, 5)),
                        GroupMember::SetState(proto::SetStateActionMessage {
                            record: proto::RecordLevel::RecordNone.into(),
                            ..set_state(proto::StateScope::SystemInvocation, 0)
                        }),
                        GroupMember::Call(call.clone()),
                    ],
                    9,
                )),
                &mut state,
                &resolver,
            )
            .unwrap()
        else {
            panic!("a group is proposed");
        };
        assert_eq!(
            (name.as_str(), record),
            ("commit", Some(RecordLevel::Summary))
        );
        assert!(events.is_empty());
        assert!(matches!(
            actions.as_slice(),
            [
                ErAction::SetState { scope: ErStateScope::UserObject, key, record: Some(RecordLevel::Summary), .. },
                ErAction::SetState { scope: ErStateScope::SystemInvocation, record: None, .. },
                ErAction::Call { result_id, invocation_id_result_id, record: Some(RecordLevel::Full), .. },
            ] if key == "k"
                && *result_id == NonZeroU32::new(7)
                && *invocation_id_result_id == NonZeroU32::new(8)
        ));
        // The ids whose result can arrive late are those of the call.
        assert_eq!(
            ErAction::Group {
                actions,
                name,
                parent_span_id: None,
                record
            }
            .highest_result_id(),
            NonZeroU32::new(8)
        );
        assert_eq!(
            internal.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![5, 8, 9]
        );
        assert_eq!(external, vec![7]);

        // A call to a target that cannot be invoked is not an action: its id and its failure,
        // owed once what came before is applied, and at most its events.
        let unknown = proto::CallActionMessage {
            service_name: "unknown".into(),
            invocation_id_result_id: 10,
            result_id: 11,
            parameter: Some(Value {
                content: Bytes::from_static(b"p"),
            }),
            ..call
        };
        let Classified::Events { events, internal } = ctx
            .classify(Message::CallAction(unknown.clone()), &mut state, &resolver)
            .unwrap()
        else {
            panic!("nothing to apply");
        };
        assert!(matches!(
            internal.as_slice(),
            [
                (10, NotificationResult::InvocationId(_)),
                (11, NotificationResult::Failure(_))
            ]
        ));
        assert!(matches!(
            events.as_slice(),
            [
                Event::ActionRecorded(ActionRecordedEvent {
                    attempt: 2,
                    action: RecordedAction::Call {
                        target,
                        result_id: Some(11),
                        invocation_id_result_id: Some(10),
                        parameter: Payload::Full { payload },
                        ..
                    },
                }),
                Event::ResultReceived(ResultReceivedEvent {
                    attempt: 2,
                    result_id: 11,
                    result: RecordedResult::Failure(_),
                }),
            ] if target.service == "unknown" && payload == "p"
        ));
        // Not recorded: no event. In a group: left out of what is applied, its event beside the
        // group, its results with the group's.
        let Classified::Events { events, .. } = ctx
            .classify(
                Message::CallAction(proto::CallActionMessage {
                    invocation_id_result_id: 12,
                    result_id: 13,
                    record: proto::RecordLevel::RecordNone.into(),
                    ..unknown.clone()
                }),
                &mut state,
                &resolver,
            )
            .unwrap()
        else {
            panic!("nothing to apply");
        };
        assert!(events.is_empty());
        let Classified::Propose {
            action: ErAction::Group { actions, .. },
            internal,
            external,
            events,
        } = ctx
            .classify(
                Message::AtomicGroupAction(group(
                    [
                        GroupMember::Call(proto::CallActionMessage {
                            invocation_id_result_id: 14,
                            result_id: 15,
                            ..unknown
                        }),
                        GroupMember::SetState(set_state(proto::StateScope::UserObject, 16)),
                    ],
                    17,
                )),
                &mut state,
                &resolver,
            )
            .unwrap()
        else {
            panic!("a group is proposed");
        };
        assert!(matches!(actions.as_slice(), [ErAction::SetState { .. }]));
        assert_eq!(events.len(), 2);
        assert_eq!(
            internal.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![14, 15, 16, 17]
        );
        assert!(external.is_empty());

        // Violations: an id out of order, a required id missing, an empty group, scope 0, a scope
        // this version does not define, a key that is not UTF-8.
        for message in [
            Message::SetStateAction(set_state(proto::StateScope::UserObject, 11)),
            Message::FlushAction(proto::FlushActionMessage::default()),
            Message::AtomicGroupAction(proto::AtomicGroupActionMessage::default()),
            Message::SetStateAction(set_state(proto::StateScope::Unspecified, 0)),
            Message::SetStateAction(proto::SetStateActionMessage {
                scope: 5,
                ..set_state(proto::StateScope::UserObject, 0)
            }),
            Message::SetStateAction(proto::SetStateActionMessage {
                key: Bytes::from_static(&[0xff]),
                ..set_state(proto::StateScope::UserObject, 0)
            }),
        ] {
            assert!(ctx.classify(message, &mut state, &resolver).is_err());
        }

        // An attach by workflow is an attach to the invocation id; to itself: answered at once
        // with a failure.
        assert!(matches!(
            ctx.classify(
                Message::AttachInvocationAction(proto::AttachInvocationActionMessage {
                    target: Some(AttachTarget::WorkflowTarget(proto::WorkflowTarget {
                        workflow_name: "wf".into(),
                        workflow_key: "k".into(),
                        ..Default::default()
                    })),
                    result_id: 20,
                    ..Default::default()
                }),
                &mut state,
                &resolver
            )
            .unwrap(),
            Classified::Propose {
                action: ErAction::Attach { result_id, record: Some(RecordLevel::Summary), .. },
                ref external,
                ..
            } if result_id.get() == 20 && external == &[20]
        ));
        assert!(matches!(
            ctx.classify(
                Message::AttachInvocationAction(proto::AttachInvocationActionMessage {
                    target: Some(AttachTarget::InvocationId(ctx.invocation_id.to_string())),
                    result_id: 21,
                    ..Default::default()
                }),
                &mut state,
                &resolver
            )
            .unwrap(),
            Classified::Answer(_)
        ));

        // A recorded read: its event. A span: an event, no result.
        assert!(matches!(
            ctx.classify(
                Message::GetStateAction(proto::GetStateActionMessage {
                    scope: proto::StateScope::UserObject.into(),
                    key: Bytes::from_static(b"k"),
                    result_id: 22,
                    record: proto::RecordLevel::RecordSummary.into(),
                    ..Default::default()
                }),
                &mut state,
                &resolver
            )
            .unwrap(),
            Classified::Read {
                read: Read::GetState { result_id: 22, .. },
                event: Some(Event::ActionRecorded(ActionRecordedEvent {
                    action: RecordedAction::GetState { result_id: 22, .. },
                    ..
                })),
            }
        ));
        assert!(matches!(
            ctx.classify(
                Message::SpanStartAction(proto::SpanStartActionMessage {
                    span_id: 1,
                    name: "step".into(),
                    ..Default::default()
                }),
                &mut state,
                &resolver
            )
            .unwrap(),
            Classified::Events { ref events, ref internal }
                if internal.is_empty() && matches!(events.as_slice(), [Event::SpanStarted(_)])
        ));
    }
}
