// Copyright (c) 2023 - 2025 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};

pub use restate_storage_api::vqueue_table::scheduler::SchedulerDecisionsCommand;
use restate_types::{
    bilrost_storage_encode_decode, flexbuffers_storage_encode_decode,
    identifiers::{
        EntryIndex, InvocationId, PartitionProcessorRpcRequestId, WithInvocationId,
        WithPartitionKey,
    },
    invocation::{self, JournalCompletionTarget, ResponseResult},
    logs::{HasRecordKeys, Keys},
    message::MessageIndex,
    state_mut,
    time::NanosSinceEpoch,
};

use super::sealed::Sealed;
use super::{Command, CommandKind};
pub use crate::control::UpsertRuleBookCommand;
use crate::{timer, v2::OutboxMessage};
// Re-epxort vqueues commands
pub use crate::invocation::PauseInvocationCommand;
pub use crate::vqueues::{VQueuesPauseCommand, VQueuesResumeCommand};

pub use crate::control::{
    AnnounceLeaderCommand, UpdatePartitionDurabilityCommand, UpsertSchemaCommand,
    VersionBarrierCommand,
};

// Create type wrappers to implement storage encode/decode
// and HasRecordKeys
#[derive(
    Debug,
    Clone,
    Eq,
    PartialEq,
    bilrost::Message,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct PatchStateCommand(state_mut::ExternalStateMutation);
bilrost_storage_encode_decode!(PatchStateCommand);

impl HasRecordKeys for PatchStateCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.0.service_id.partition_key())
    }
}

#[derive(
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct TerminateInvocationCommand(invocation::InvocationTermination);
flexbuffers_storage_encode_decode!(TerminateInvocationCommand);

impl HasRecordKeys for TerminateInvocationCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.invocation_id.partition_key())
    }
}

impl WithPartitionKey for TerminateInvocationCommand {
    fn partition_key(&self) -> restate_types::sharding::PartitionKey {
        self.0.invocation_id.partition_key()
    }
}

impl OutboxMessage for TerminateInvocationCommand {
    fn into_outbox_message(self) -> restate_storage_api::outbox_table::OutboxMessage {
        restate_storage_api::outbox_table::OutboxMessage::InvocationTermination(self.0)
    }
}

#[derive(
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct PurgeInvocationCommand(invocation::PurgeInvocationRequest);
flexbuffers_storage_encode_decode!(PurgeInvocationCommand);

impl HasRecordKeys for PurgeInvocationCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.invocation_id.partition_key())
    }
}

#[derive(
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct PurgeJournalCommand(invocation::PurgeInvocationRequest);
flexbuffers_storage_encode_decode!(PurgeJournalCommand);

impl HasRecordKeys for PurgeJournalCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.invocation_id.partition_key())
    }
}

#[derive(
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct InvokeCommand(invocation::ServiceInvocation);

flexbuffers_storage_encode_decode!(InvokeCommand);

impl HasRecordKeys for InvokeCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.invocation_id.partition_key())
    }
}

impl WithPartitionKey for InvokeCommand {
    fn partition_key(&self) -> restate_types::sharding::PartitionKey {
        self.0.partition_key()
    }
}
impl OutboxMessage for InvokeCommand {
    fn into_outbox_message(self) -> restate_storage_api::outbox_table::OutboxMessage {
        restate_storage_api::outbox_table::OutboxMessage::ServiceInvocation(Box::new(self.0))
    }
}

#[derive(Debug, Clone, bilrost::Message)]
#[bilrost(reserved_tags(2))]
pub struct TruncateOutboxCommand {
    #[bilrost(1)]
    pub index: MessageIndex,
}

bilrost_storage_encode_decode!(TruncateOutboxCommand);

/// A synthetic probe. Applying it changes no state beyond the applied LSN; the leader replies to
/// the probe RPC with the latencies it measured. The timestamps are taken on the leader and only
/// feed the reply.
///
/// *Since v1.8.2*
#[derive(Debug, Clone, bilrost::Message)]
pub struct ProbeCommand {
    #[bilrost(1)]
    pub request_id: PartitionProcessorRpcRequestId,
    /// When the leader received the probe RPC.
    #[bilrost(2)]
    pub rpc_received_at: NanosSinceEpoch,
    /// When the leader proposed this command, read from the system clock.
    ///
    /// The record's own `created_at` can't stand in for it: it is stamped with
    /// `NanosSinceEpoch::now()`, which reads the cached wall clock that is refreshed only every
    /// 1ms. Being up to ~1ms stale, it would skew the sub-millisecond write-to-read latency the
    /// probe measures.
    #[bilrost(3)]
    pub proposed_at: NanosSinceEpoch,
}

bilrost_storage_encode_decode!(ProbeCommand);

impl HasRecordKeys for ProbeCommand {
    fn record_keys(&self) -> Keys {
        Keys::None
    }
}

#[derive(
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct AttachInvocationCommand(invocation::AttachInvocationRequest);

flexbuffers_storage_encode_decode!(AttachInvocationCommand);

impl HasRecordKeys for AttachInvocationCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.0.partition_key())
    }
}

impl WithPartitionKey for AttachInvocationCommand {
    fn partition_key(&self) -> restate_types::sharding::PartitionKey {
        self.0.partition_key()
    }
}

impl OutboxMessage for AttachInvocationCommand {
    fn into_outbox_message(self) -> restate_storage_api::outbox_table::OutboxMessage {
        restate_storage_api::outbox_table::OutboxMessage::AttachInvocation(self.0)
    }
}

#[derive(
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct ResumeInvocationCommand(invocation::ResumeInvocationRequest);

flexbuffers_storage_encode_decode!(ResumeInvocationCommand);

impl HasRecordKeys for ResumeInvocationCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.0.invocation_id.partition_key())
    }
}

#[derive(
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct RestartAsNewInvocationCommand(invocation::RestartAsNewInvocationRequest);

flexbuffers_storage_encode_decode!(RestartAsNewInvocationCommand);

impl HasRecordKeys for RestartAsNewInvocationCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.0.invocation_id.partition_key())
    }
}

#[derive(
    Clone, Serialize, Deserialize, derive_more::Deref, derive_more::Into, derive_more::From,
)]
pub struct InvokerEffectCommand(restate_worker_api::invoker::Effect);

flexbuffers_storage_encode_decode!(InvokerEffectCommand);

impl HasRecordKeys for InvokerEffectCommand {
    fn record_keys(&self) -> restate_types::logs::Keys {
        Keys::Single(self.invocation_id.partition_key())
    }
}

#[derive(
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct TimerCommand(timer::TimerKeyValue);

flexbuffers_storage_encode_decode!(TimerCommand);

impl HasRecordKeys for TimerCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.invocation_id().partition_key())
    }
}

#[derive(
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct ScheduleTimerCommand(timer::TimerKeyValue);

flexbuffers_storage_encode_decode!(ScheduleTimerCommand);

impl HasRecordKeys for ScheduleTimerCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.invocation_id().partition_key())
    }
}

#[derive(
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct InvocationResponseCommand(invocation::InvocationResponse);

flexbuffers_storage_encode_decode!(InvocationResponseCommand);

impl HasRecordKeys for InvocationResponseCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.0.partition_key())
    }
}

impl WithPartitionKey for InvocationResponseCommand {
    fn partition_key(&self) -> restate_types::sharding::PartitionKey {
        self.0.partition_key()
    }
}

impl OutboxMessage for InvocationResponseCommand {
    fn into_outbox_message(self) -> restate_storage_api::outbox_table::OutboxMessage {
        restate_storage_api::outbox_table::OutboxMessage::ServiceResponse(self.0)
    }
}

impl InvocationResponseCommand {
    pub fn from_awakeable_completion(
        invocation_id: InvocationId,
        entry_index: EntryIndex,
        result: ResponseResult,
    ) -> InvocationResponseCommand {
        Self::from(invocation::InvocationResponse {
            target: JournalCompletionTarget {
                caller_id: invocation_id,
                caller_completion_id: entry_index,
            },
            result,
        })
    }
}

#[derive(
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct NotifyGetInvocationOutputResponseCommand(invocation::GetInvocationOutputResponse);

flexbuffers_storage_encode_decode!(NotifyGetInvocationOutputResponseCommand);

impl HasRecordKeys for NotifyGetInvocationOutputResponseCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.0.target.invocation_id().partition_key())
    }
}

#[derive(
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Deref,
    derive_more::Into,
    derive_more::From,
)]
pub struct NotifySignalCommand(invocation::NotifySignalRequest);

flexbuffers_storage_encode_decode!(NotifySignalCommand);

impl HasRecordKeys for NotifySignalCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.0.partition_key())
    }
}

impl WithPartitionKey for NotifySignalCommand {
    fn partition_key(&self) -> restate_types::sharding::PartitionKey {
        self.0.partition_key()
    }
}

impl OutboxMessage for NotifySignalCommand {
    fn into_outbox_message(self) -> restate_storage_api::outbox_table::OutboxMessage {
        restate_storage_api::outbox_table::OutboxMessage::NotifySignal(self.0)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ProxyThroughCommand {
    pub invocation: InvokeCommand,

    pub proxy_partition: Keys,
}

flexbuffers_storage_encode_decode!(ProxyThroughCommand);

impl HasRecordKeys for ProxyThroughCommand {
    fn record_keys(&self) -> Keys {
        self.proxy_partition.clone()
    }
}

// end types

// define record types

macro_rules! command {
    {@kind=$type:expr, @command=$command:path} => {
        impl Sealed for $command{}
        impl Command for $command {
            const KIND: CommandKind = $type;
        }
    };
}

command! {
    @kind=CommandKind::AnnounceLeader,
    @command=AnnounceLeaderCommand
}

command! {
    @kind=CommandKind::VersionBarrier,
    @command=VersionBarrierCommand
}

command! {
    @kind=CommandKind::UpdatePartitionDurability,
    @command=UpdatePartitionDurabilityCommand
}

command! {
    @kind=CommandKind::PatchState,
    @command=PatchStateCommand
}

command! {
    @kind=CommandKind::TerminateInvocation,
    @command=TerminateInvocationCommand
}

command! {
    @kind=CommandKind::PurgeInvocation,
    @command=PurgeInvocationCommand
}

command! {
    @kind=CommandKind::PurgeJournal,
    @command=PurgeJournalCommand
}

command! {
    @kind=CommandKind::Invoke,
    @command=InvokeCommand
}

command! {
    @kind=CommandKind::TruncateOutbox,
    @command=TruncateOutboxCommand
}

command! {
    @kind=CommandKind::ProxyThrough,
    @command=ProxyThroughCommand
}

command! {
    @kind=CommandKind::AttachInvocation,
    @command=AttachInvocationCommand
}

command! {
    @kind=CommandKind::ResumeInvocation,
    @command=ResumeInvocationCommand
}

command! {
    @kind=CommandKind::PauseInvocation,
    @command=PauseInvocationCommand
}

command! {
    @kind=CommandKind::RestartAsNewInvocation,
    @command=RestartAsNewInvocationCommand
}

command! {
    @kind=CommandKind::InvokerEffect,
    @command=InvokerEffectCommand
}

command! {
    @kind=CommandKind::Timer,
    @command=TimerCommand
}

command! {
    @kind=CommandKind::ScheduleTimer,
    @command=ScheduleTimerCommand
}

command! {
    @kind=CommandKind::InvocationResponse,
    @command=InvocationResponseCommand
}

command! {
    @kind=CommandKind::NotifyGetInvocationOutputResponse,
    @command=NotifyGetInvocationOutputResponseCommand
}

command! {
    @kind=CommandKind::NotifySignal,
    @command=NotifySignalCommand
}

command! {
    @kind=CommandKind::UpsertSchema,
    @command=UpsertSchemaCommand
}

command! {
    @kind=CommandKind::UpsertRuleBook,
    @command=UpsertRuleBookCommand
}

command! {
    @kind=CommandKind::VQSchedulerDecisions,
    @command=SchedulerDecisionsCommand
}

command! {
    @kind=CommandKind::VQueuesPause,
    @command=VQueuesPauseCommand
}

command! {
    @kind=CommandKind::VQueuesResume,
    @command=VQueuesResumeCommand
}

command! {
    @kind=CommandKind::Probe,
    @command=ProbeCommand
}
