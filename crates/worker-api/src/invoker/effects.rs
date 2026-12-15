// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashSet;
use std::num::NonZeroU32;

use bytes::Bytes;
use bytestring::ByteString;

use restate_clock::RoughTimestamp;
use restate_storage_api::explicit_recovery_table::ErStateOwner;
use restate_storage_api::vqueue_table::scheduler::YieldReason;
use restate_types::deployment::PinnedDeployment;
use restate_types::errors::InvocationError;
use restate_types::identifiers::{DeploymentId, InvocationId, ServiceId};
use restate_types::invocation::{FencingToken, ResponseResult};
use restate_types::journal::EntryIndex;
use restate_types::journal::enriched::EnrichedRawEntry;
use restate_types::journal_events::raw::RawEvent;
use restate_types::journal_events::{RecordLevel, RecordedScope};
use restate_types::journal_v2::CommandIndex;
use restate_types::journal_v2::raw::RawEntry;
use restate_types::journal_v2::{self, CallRequest, SignalResult, UnresolvedFuture};
use restate_types::storage::StoredRawEntry;
use restate_types::time::MillisSinceEpoch;

#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Effect {
    pub invocation_id: InvocationId,
    pub kind: EffectKind,
}

/// An [`Effect`] tagged with the fencing token of the invoker-task generation that produced it.
///
/// The fencing token is a leader-local, in-memory fence: the partition processor checks it
/// against its in-memory `fencing_tokens` map *before self-proposing* the wrapped effect, then
/// strips it. Only the inner [`Effect`] is ever written to Bifrost, so the token never reaches
/// the log -- it is deliberately kept out of the invocation lifecycle / storage format.
#[derive(Debug)]
pub struct FencedEffect {
    pub fencing_token: FencingToken,
    pub effect: Box<Effect>,
    /// When the invocation task produced the output behind this effect. Not persisted. `None` for
    /// effects from the invoker's internal control or retry handling.
    pub received_at: Option<tokio::time::Instant>,
}

#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
// todo: fix this and box the large variant (EffectKind is 320 bytes)
#[allow(clippy::large_enum_variant)]
pub enum EffectKind {
    /// This is sent before any new entry is created by the invoker.
    /// This won't be sent if the deployment_id is already set.
    PinnedDeployment(PinnedDeployment),
    JournalEntry {
        entry_index: EntryIndex,
        entry: EnrichedRawEntry,
    },
    Suspended {
        waiting_for_completed_entries: HashSet<EntryIndex>,
    },
    // todo remove once we no longer support Bifrost commands written by <= v1.6
    JournalEntryV2 {
        entry: StoredRawEntry,
        /// This is used by the invoker to establish when it's safe to retry
        command_index_to_ack: Option<CommandIndex>,
    },
    JournalEvent {
        event: RawEvent,
    },
    // TODO stop writing this from >= v1.8, just use SuspendedV3 anyway even with service protocol < 7
    // todo remove once we no longer support Bifrost commands written by <= v1.7
    SuspendedV2 {
        /// Flattened set of notification ids
        /// can be thought of as `UnresolvedFuture::unknown(waiting_for_notifications)`
        waiting_for_notifications: HashSet<journal_v2::NotificationId>,
    },
    // Introduced in Restate v1.7. With the new service-protocol v7
    SuspendedV3 {
        /// Future tree describing the notifications this invocation is waiting on.
        /// Introduced in Restate v1.7 (protocol version V7). `None` for older invocations.
        awaiting_on: UnresolvedFuture,
    },
    Paused {
        paused_event: RawEvent,
    },
    /// The invoker yielded the invocation back to the scheduler. The partition
    /// processor should re-schedule the invocation (via [`YieldReason`] the
    /// scheduler can apply reason-specific strategies in the future).
    Yield {
        reason: YieldReason,
        #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
        error_event: Option<RawEvent>,
        resume_at: Option<RoughTimestamp>,
    },
    /// This is sent always after [`Self::JournalEntry`] with `OutputStreamEntry`(s).
    End,
    /// This is sent when the invoker exhausted all its attempts to make progress on the specific invocation.
    Failed(InvocationError),
    // New journal entry v2 which only carries the raw entry.
    // Introduced in v1.6.0, started being written in v1.7.0.
    JournalEntryV2RawEntry {
        /// This is used by the invoker to establish when it's safe to retry
        command_index_to_ack: Option<CommandIndex>,
        raw_entry: RawEntry,
    },

    // -- Explicit recovery protocol family.
    //
    // Like the other effects, these carry no attempt number: the leader's fencing token and the
    // leader epoch of the proposal keep the effects of an earlier attempt out.
    //
    // The family shares the effects above wherever they say the same thing:
    // * `Yield` with `YieldReason::TransientError` for a failed attempt that is retried,
    //   `Paused` for one that pauses the invocation, `Failed` for one that fails it.
    // * `Yield` with `YieldReason::ExplicitRecoveryRestart` for an attempt that was shut down
    //   and must run again. Not a failure: it does not count for the retry policy.
    //
    // Who generates the journal events of the family:
    // * The partition processor: the start and the end of an attempt, the event of an action it
    //   applies (from the `ErAction`), and the result of a recorded call or attach, when it
    //   arrives while the attempt runs. It keeps the record level of those actions until then.
    // * The invoker: the events of what the partition processor does not apply or see (recorded
    //   reads, spans, a result the invoker answers itself), as `JournalEvent`; and, as for the
    //   durable family, the error of a failed attempt (`Yield`, `Paused`).
    //
    // The partition processor acks each `ErAction`, and nothing else, with
    // `InvokerHandle::notify_er_applied` once it is applied. They are proposed and applied in
    // order, so the n-th ack is for the n-th of them. The attempt waits for that ack before it
    // tells the SDK that the action is applied, and before it serves a read that came after it.
    /// The attempt picked its deployment and negotiated its protocol version, and is about to
    /// open the stream. Sent once per attempt, first. The partition processor pins the deployment
    /// if the invocation has none pinned, and generates the event of the start of the attempt.
    /// The version is only for that event: it is negotiated at every attempt, never pinned.
    ErAttemptStarted {
        deployment_id: DeploymentId,
        protocol_version: u16,
    },
    /// An action to apply. The journal event of the action, if it is recorded, is derived from
    /// the action itself when it is applied: nothing of it is carried twice.
    ErAction {
        action: ErAction,
    },
    /// The handler returned: complete the invocation with this output.
    ErEnd {
        output: ResponseResult,
    },
    /// The attempt was shut down while waiting: suspend. `received_notifications` is how many
    /// notifications the attempt took: if the partition processor forwarded more, one is
    /// missing and the invocation restarts instead (D34).
    ErSuspend {
        received_notifications: u32,
    },
}

impl EffectKind {
    pub fn journal_entry(
        raw_entry: impl Into<RawEntry>,
        command_index_to_ack: Option<CommandIndex>,
    ) -> Self {
        Self::JournalEntryV2RawEntry {
            command_index_to_ack,
            raw_entry: raw_entry.into(),
        }
    }

    /// Returns `true` if this effect ends the current invoker-task generation, i.e. after emitting
    /// it the task will not produce any further effects for this attempt (it suspended, paused,
    /// yielded, completed, or failed). The partition processor uses this to release the attempt's
    /// fencing token. Non-terminal effects (deployment pin, journal entries/events) keep the
    /// attempt running.
    pub fn is_terminal(&self) -> bool {
        match self {
            Self::Suspended { .. }
            | Self::SuspendedV2 { .. }
            | Self::SuspendedV3 { .. }
            | Self::Paused { .. }
            | Self::Yield { .. }
            | Self::End
            | Self::Failed(_)
            | Self::ErEnd { .. }
            | Self::ErSuspend { .. } => true,
            Self::PinnedDeployment(_)
            | Self::JournalEntry { .. }
            | Self::JournalEntryV2 { .. }
            | Self::JournalEvent { .. }
            | Self::JournalEntryV2RawEntry { .. }
            | Self::ErAttemptStarted { .. }
            | Self::ErAction { .. } => false,
        }
    }
}

// -- What the effects of the explicit recovery protocol family carry.

/// The scope of a state key: whose state it is (the object's or the invocation's), and who it is
/// for (user code, or the SDK itself). The same key in two scopes names two values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ErStateScope {
    /// The object's state for user code: the user state of the object, the one the durable
    /// execution protocol, the admin API and the `state` table see.
    UserObject,
    /// The object's state for the SDK: its embedded database, or anything else it keeps.
    SystemObject,
    /// The invocation's state for user code.
    UserInvocation,
    /// The invocation's state for the SDK.
    SystemInvocation,
}

impl ErStateScope {
    /// Whether the scope is the object's state: it exists only when the target has a key, and
    /// only exclusive handlers write it.
    pub fn is_object(self) -> bool {
        matches!(self, Self::UserObject | Self::SystemObject)
    }

    /// Where the state of this scope is kept for `invocation_id`. `object` gives the object of
    /// its target, if the target has a key: only the object scopes ask for it. `None` for the
    /// object's state of a target without a key.
    pub fn location(
        self,
        invocation_id: InvocationId,
        object: impl FnOnce() -> Option<ServiceId>,
    ) -> Option<ErStateLocation> {
        Some(match self {
            Self::UserObject => ErStateLocation::UserObject(object()?),
            Self::SystemObject => ErStateLocation::Er(ErStateOwner::SystemObject(object()?)),
            Self::UserInvocation => {
                ErStateLocation::Er(ErStateOwner::UserInvocation(invocation_id))
            }
            Self::SystemInvocation => {
                ErStateLocation::Er(ErStateOwner::SystemInvocation(invocation_id))
            }
        })
    }
}

/// Where the state of a scope is kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErStateLocation {
    /// The object's user state: the object's state, in the state table.
    UserObject(ServiceId),
    /// Every other scope, in the explicit recovery table.
    Er(ErStateOwner),
}

impl From<ErStateScope> for RecordedScope {
    fn from(scope: ErStateScope) -> Self {
        match scope {
            ErStateScope::UserObject => RecordedScope::UserObject,
            ErStateScope::SystemObject => RecordedScope::SystemObject,
            ErStateScope::UserInvocation => RecordedScope::UserInvocation,
            ErStateScope::SystemInvocation => RecordedScope::SystemInvocation,
        }
    }
}

/// An action of an attempt: what the partition processor applies, and what the journal of the
/// attempt shows of it.
///
/// Every action has the three display fields of the wire (`ActionTemplate`): `name`, the name
/// to show, may be empty; `parent_span_id`, the span the action is inside of; `record`, how much
/// of the action the journal of the attempt keeps, `None` for nothing. The journal event is
/// built from the action when it is applied, at that level: nothing is carried twice.
///
/// A result id is here only when its result can arrive after the action is applied. The ids
/// that only say "applied" stay in the invoker.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ErAction {
    SetState {
        scope: ErStateScope,
        key: ByteString,
        value: Bytes,
        name: String,
        parent_span_id: Option<NonZeroU32>,
        record: Option<RecordLevel>,
    },
    ClearState {
        scope: ErStateScope,
        key: ByteString,
        name: String,
        parent_span_id: Option<NonZeroU32>,
        record: Option<RecordLevel>,
    },
    ClearAllState {
        scope: ErStateScope,
        name: String,
        parent_span_id: Option<NonZeroU32>,
        record: Option<RecordLevel>,
    },
    /// A call, or a send when `result_id` is `None`.
    Call {
        request: Box<CallRequest>,
        execution_time: Option<MillisSinceEpoch>,
        /// The id of the callee's answer.
        result_id: Option<NonZeroU32>,
        /// The id of the result that carries the callee's invocation id, if the SDK asked.
        invocation_id_result_id: Option<NonZeroU32>,
        name: String,
        parent_span_id: Option<NonZeroU32>,
        record: Option<RecordLevel>,
    },
    /// Attaches to an invocation.
    Attach {
        target: InvocationId,
        result_id: NonZeroU32,
        name: String,
        parent_span_id: Option<NonZeroU32>,
        record: Option<RecordLevel>,
    },
    CancelInvocation {
        target: InvocationId,
        name: String,
        parent_span_id: Option<NonZeroU32>,
        record: Option<RecordLevel>,
    },
    SendSignal {
        target: InvocationId,
        signal_name: ByteString,
        result: SignalResult,
        name: String,
        parent_span_id: Option<NonZeroU32>,
        record: Option<RecordLevel>,
    },
    /// Applied all or none, in order. The display fields are the group's own; each member has
    /// its own too.
    Group {
        actions: Vec<ErAction>,
        name: String,
        parent_span_id: Option<NonZeroU32>,
        record: Option<RecordLevel>,
    },
}

impl ErAction {
    /// The highest result id the action carries, its members' included. The partition processor
    /// keeps the invocation's next free result id above it, so that a late result of this
    /// attempt is never taken for another action's.
    pub fn highest_result_id(&self) -> Option<NonZeroU32> {
        match self {
            ErAction::Call {
                result_id,
                invocation_id_result_id,
                ..
            } => (*result_id).max(*invocation_id_result_id),
            ErAction::Attach { result_id, .. } => Some(*result_id),
            ErAction::Group { actions, .. } => {
                actions.iter().filter_map(Self::highest_result_id).max()
            }
            ErAction::SetState { .. }
            | ErAction::ClearState { .. }
            | ErAction::ClearAllState { .. }
            | ErAction::CancelInvocation { .. }
            | ErAction::SendSignal { .. } => None,
        }
    }
}
