// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! This module contains the data model of journal events.

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strum::EnumString;

use crate::errors::{InvocationError, InvocationErrorCode};
use crate::identifiers::InvocationId;
use crate::journal_v2::{CommandType, UnresolvedFuture};
use crate::time::MillisSinceEpoch;

pub mod raw;

#[derive(
    Debug,
    Copy,
    Clone,
    PartialEq,
    Eq,
    EnumString,
    strum::Display,
    Serialize,
    Deserialize,
    strum::FromRepr,
)]
#[repr(u8)]
pub enum EventType {
    Unknown = 0,
    TransientError = 1,
    Paused = 2,
    Suspended = 3,
    AttemptStarted = 4,
    AttemptEnded = 5,
    ActionRecorded = 6,
    SpanStarted = 7,
    SpanEnded = 8,
    ResultReceived = 9,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, derive_more::From, strum::EnumTryAs,
)]
#[serde(tag = "ty")]
pub enum Event {
    TransientError(TransientErrorEvent),
    Paused(PausedEvent),
    Suspended(SuspendedEvent),
    /// An attempt of an explicit recovery invocation started.
    AttemptStarted(AttemptStartedEvent),
    /// An attempt of an explicit recovery invocation ended.
    AttemptEnded(AttemptEndedEvent),
    /// An action of an explicit recovery attempt, as its record level asks.
    ActionRecorded(ActionRecordedEvent),
    /// A span of an explicit recovery attempt started.
    SpanStarted(SpanStartedEvent),
    /// A span of an explicit recovery attempt ended.
    SpanEnded(SpanEndedEvent),
    /// An external result reached a running explicit recovery attempt.
    ResultReceived(ResultReceivedEvent),
    /// This is used when it's not possible to parse in this Restate version the event.
    Unknown,
}

// --- The individual events

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransientErrorEvent {
    pub error_code: InvocationErrorCode,
    pub error_message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_stacktrace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restate_doc_error_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub related_command_index: Option<crate::journal_v2::CommandIndex>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub related_command_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub related_command_type: Option<CommandType>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PausedEvent {
    /// This is potentially empty if the service was manually paused
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_failure: Option<TransientErrorEvent>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SuspendedEvent {
    pub awaiting_on: UnresolvedFuture,
}

// --- The record of the attempts of an explicit recovery invocation (docs/14).
//
// Events are ordered by the log position of the record that wrote them, kept in the storage
// key and exposed as the `lsn` column of `sys_journal_events`.

// In JSON, the unions of the attempt record carry their variant as a snake_case name in a tag
// field (`kind`, `variant`, `level`), except [`RecordedAction`], whose `kind` is the name of the
// action's message.

/// Why an attempt started.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AttemptCause {
    /// The first attempt of the invocation.
    First,
    /// The previous attempt failed.
    Retry,
    /// The previous attempt was shut down, or was lost.
    Restart,
    /// The invocation was suspended, or paused, and something woke it.
    WakeUp { woken_by: WokenBy },
    /// The invocation was paused and was resumed.
    Resume,
}

/// What woke a suspended (or paused) invocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WokenBy {
    /// The result of a call or of an attach arrived.
    Result { result_id: u32 },
    /// A signal by name arrived.
    Signal { signal_name: String },
    /// The cancel signal arrived.
    Cancel,
}

/// How an attempt ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AttemptOutcome {
    /// The handler returned and the invocation completed: with a value, or with `failure`.
    Returned {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        failure: Option<InvocationError>,
    },
    /// The attempt failed. `failure` is absent when it repeats the one of the previous attempt.
    /// When the retry is delayed, the next attempt runs not before `retry_at`.
    Failed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        failure: Option<InvocationError>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_at: Option<MillisSinceEpoch>,
    },
    /// The attempt was shut down without an end and without anything to wait for: the
    /// invocation runs again from the start of the handler. Not a failure.
    Restarted,
    /// The attempt was shut down while it waited for a result or a signal.
    Suspended,
    /// The invocation was paused: by hand, or by a failure, then given.
    Paused {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        failure: Option<InvocationError>,
    },
    /// The invocation was killed.
    Killed,
    /// The end of the attempt was never reported: a crash, or a change of leader.
    Lost,
}

/// How much of an action is recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum RecordLevel {
    Summary,
    Full,
}

/// The state scope of a recorded action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::Display, EnumString)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum RecordedScope {
    UserObject,
    SystemObject,
    UserInvocation,
    SystemInvocation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptStartedEvent {
    pub attempt: u32,
    pub deployment_id: String,
    pub protocol_version: u32,
    pub cause: AttemptCause,
    /// When the scheduler ran the attempt (gave it a slot).
    pub scheduled_at: MillisSinceEpoch,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptEndedEvent {
    pub attempt: u32,
    pub outcome: AttemptOutcome,
}

/// A payload as the journal of an attempt keeps it, by the record level of its action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "level", rename_all = "snake_case")]
pub enum Payload {
    /// Only its size, in bytes.
    Summary { length: u64 },
    /// The payload itself, whole. In JSON it is `{"text": ..}` when it is valid UTF-8, and
    /// `{"base64": ..}` otherwise.
    Full {
        #[serde(with = "serde_with::As::<restate_serde_util::TextOrBase64>")]
        payload: Bytes,
    },
}

impl Payload {
    /// What `level` keeps of `payload`.
    pub fn new(level: RecordLevel, payload: Bytes) -> Self {
        match level {
            RecordLevel::Summary => Payload::Summary {
                length: payload.len() as u64,
            },
            RecordLevel::Full => Payload::Full { payload },
        }
    }
}

/// A result as the journal of an attempt keeps it: what a call or an attach returned, what a
/// signal carried, how a span ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "variant", rename_all = "snake_case")]
pub enum RecordedResult {
    Void,
    Value(Payload),
    /// Kept whole at every record level.
    Failure(InvocationError),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionRecordedEvent {
    pub attempt: u32,
    #[serde(flatten)]
    pub action: RecordedAction,
}

/// An action as the journal of an attempt keeps it. A member of an atomic group is one of these
/// too.
///
/// `kind` is the name of the action's message without `Action`. Every action has `name`, its
/// display name, which may be empty, and `parent_span_id`, the span it is inside of. A payload
/// is kept as the record level of the action asks: see [`Payload`].
///
/// The first eight are generated by the partition processor from the action it applies; the
/// last four by the invoker, which serves them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, strum::IntoStaticStr)]
#[serde(tag = "kind")]
pub enum RecordedAction {
    SetState {
        scope: RecordedScope,
        key: String,
        value: Payload,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_span_id: Option<u32>,
    },
    ClearState {
        scope: RecordedScope,
        key: String,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_span_id: Option<u32>,
    },
    ClearAllState {
        scope: RecordedScope,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_span_id: Option<u32>,
    },
    /// A call, or a send when it has no `result_id`.
    Call {
        target: RecordedTarget,
        /// The callee.
        invocation_id: InvocationId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result_id: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        invocation_id_result_id: Option<u32>,
        parameter: Payload,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_span_id: Option<u32>,
    },
    AttachInvocation {
        invocation_id: InvocationId,
        result_id: u32,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_span_id: Option<u32>,
    },
    CancelInvocation {
        invocation_id: InvocationId,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_span_id: Option<u32>,
    },
    SendSignal {
        invocation_id: InvocationId,
        signal_name: String,
        /// What the signal carries.
        result: RecordedResult,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_span_id: Option<u32>,
    },
    /// The recorded members, in order.
    AtomicGroup {
        members: Vec<RecordedAction>,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_span_id: Option<u32>,
    },
    GetState {
        scope: RecordedScope,
        key: String,
        result_id: u32,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_span_id: Option<u32>,
    },
    GetStateKeys {
        scope: RecordedScope,
        result_id: u32,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_span_id: Option<u32>,
    },
    ReadSignal {
        signal_name: String,
        signal_index: u32,
        result_id: u32,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_span_id: Option<u32>,
    },
    Flush {
        result_id: u32,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_span_id: Option<u32>,
    },
}

impl RecordedAction {
    /// The name of the action's message without `Action`, as in JSON.
    pub fn kind(&self) -> &'static str {
        self.into()
    }

    /// The display name of the action, which may be empty.
    pub fn name(&self) -> &str {
        match self {
            RecordedAction::SetState { name, .. }
            | RecordedAction::ClearState { name, .. }
            | RecordedAction::ClearAllState { name, .. }
            | RecordedAction::Call { name, .. }
            | RecordedAction::AttachInvocation { name, .. }
            | RecordedAction::CancelInvocation { name, .. }
            | RecordedAction::SendSignal { name, .. }
            | RecordedAction::AtomicGroup { name, .. }
            | RecordedAction::GetState { name, .. }
            | RecordedAction::GetStateKeys { name, .. }
            | RecordedAction::ReadSignal { name, .. }
            | RecordedAction::Flush { name, .. } => name,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedTarget {
    pub service: String,
    pub handler: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpanStartedEvent {
    pub attempt: u32,
    pub span_id: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_span_id: Option<u32>,
    pub name: String,
}

/// A span is always recorded whole: a value it ended with is a [`Payload::Full`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpanEndedEvent {
    pub attempt: u32,
    pub span_id: u32,
    /// How the span ended.
    pub result: RecordedResult,
}

/// The result of a recorded action reached the invocation while the attempt ran. Nothing is
/// written for an action that is not recorded; a value is kept as the record level of the
/// action asks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultReceivedEvent {
    pub attempt: u32,
    pub result_id: u32,
    pub result: RecordedResult,
}
