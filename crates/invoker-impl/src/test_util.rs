// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::convert::Infallible;

use bytes::Bytes;

use restate_errors::NotRunningError;
use restate_memory::{
    ClaimedMemoryPool, IgnorePinnableMemoryStream, LocalMemoryLease, LocalMemoryPool,
};
use restate_types::LimitKey;
use restate_types::identifiers::{EntryIndex, InvocationId, ServiceId};
use restate_types::invocation::{FencingToken, InvocationTarget, ServiceInvocationSpanContext};
use restate_types::journal_v2::CommandIndex;
use restate_types::schema::invocation_target::StatePreloadPolicy;
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::VQueueId;
use restate_util_string::ReString;
use restate_worker_api::invoker::invocation_reader::{
    EagerState, ErAttemptMetadata, InvocationReader, InvocationReaderTransaction, JournalEntry,
    JournalKind,
};
use restate_worker_api::invoker::{InvokerHandle, JournalMetadata};
use restate_worker_api::resources::ReservedResources;

#[derive(Debug, Clone, Default)]
pub struct EmptyStorageReader;

impl InvocationReader for EmptyStorageReader {
    type Transaction<'a> = EmptyStorageReaderTransaction;
    type Error = Infallible;

    fn transaction(&mut self) -> Result<Self::Transaction<'_>, Self::Error> {
        Ok(EmptyStorageReaderTransaction)
    }

    async fn read_journal_entry_budgeted(
        &mut self,
        _invocation_id: &InvocationId,
        _entry_index: EntryIndex,
        _journal_kind: JournalKind,
        _budget: &mut LocalMemoryPool,
    ) -> Result<Option<(JournalEntry, LocalMemoryLease)>, Infallible> {
        Ok(None)
    }

    async fn read_state_entry_budgeted(
        &mut self,
        _service_id: &ServiceId,
        _key: &bytestring::ByteString,
        _budget: &mut LocalMemoryPool,
    ) -> Result<Option<(Bytes, LocalMemoryLease)>, Infallible> {
        Ok(None)
    }

    async fn read_er_object_state_keys_budgeted(
        &mut self,
        _service_id: &ServiceId,
        budget: &mut LocalMemoryPool,
    ) -> Result<(Vec<Bytes>, LocalMemoryLease), Infallible> {
        Ok((vec![], budget.empty_lease()))
    }

    async fn read_er_state_entry_budgeted(
        &mut self,
        _owner: &restate_worker_api::invoker::ErStateOwner,
        _key: &bytestring::ByteString,
        _budget: &mut LocalMemoryPool,
    ) -> Result<Option<(Bytes, LocalMemoryLease)>, Infallible> {
        Ok(None)
    }

    async fn read_er_state_keys_budgeted(
        &mut self,
        _owner: &restate_worker_api::invoker::ErStateOwner,
        budget: &mut LocalMemoryPool,
    ) -> Result<(Vec<Bytes>, LocalMemoryLease), Infallible> {
        Ok((vec![], budget.empty_lease()))
    }

    async fn read_er_signal_budgeted(
        &mut self,
        _invocation_id: &InvocationId,
        _name: &str,
        _index: u32,
        _budget: &mut LocalMemoryPool,
    ) -> Result<Option<(restate_types::journal_v2::SignalResult, LocalMemoryLease)>, Infallible>
    {
        Ok(None)
    }
}

pub struct EmptyStorageReaderTransaction;

impl InvocationReaderTransaction for EmptyStorageReaderTransaction {
    type LocalMemoryPooledJournalStream<'a> =
        futures::stream::Empty<Result<(JournalEntry, LocalMemoryLease), Self::Error>>;
    type LocalMemoryPooledStateStream<'a> = IgnorePinnableMemoryStream<
        futures::stream::Empty<Result<(Bytes, Bytes, LocalMemoryLease), Self::Error>>,
    >;
    type Error = Infallible;

    async fn read_journal_metadata(
        &mut self,
        _invocation_id: &InvocationId,
    ) -> Result<Option<JournalMetadata>, Self::Error> {
        Ok(Some(JournalMetadata::new(
            0,
            ServiceInvocationSpanContext::empty(),
            None,
            MillisSinceEpoch::UNIX_EPOCH,
            0,
            JournalKind::V2,
        )))
    }

    fn read_journal_budgeted<'a>(
        &'a self,
        _invocation_id: &InvocationId,
        _length: EntryIndex,
        _journal_kind: JournalKind,
        _budget: ClaimedMemoryPool<'a>,
    ) -> Result<Self::LocalMemoryPooledJournalStream<'a>, Self::Error> {
        Ok(futures::stream::empty())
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

    async fn read_er_metadata(
        &mut self,
        _invocation_id: &InvocationId,
    ) -> Result<Option<ErAttemptMetadata>, Self::Error> {
        Ok(None)
    }

    async fn read_er_input_budgeted(
        &mut self,
        _invocation_id: &InvocationId,
        _budget: &mut LocalMemoryPool,
    ) -> Result<
        Option<(
            Vec<restate_types::invocation::Header>,
            Bytes,
            LocalMemoryLease,
        )>,
        Self::Error,
    > {
        Ok(None)
    }

    fn read_er_state_budgeted<'a>(
        &'a mut self,
        _owner: &restate_worker_api::invoker::ErStateOwner,
        _eager_state_config: &StatePreloadPolicy,
        _budget: ClaimedMemoryPool<'a>,
    ) -> Result<EagerState<Self::LocalMemoryPooledStateStream<'a>>, Self::Error> {
        Ok(EagerState::new_complete(IgnorePinnableMemoryStream::new(
            futures::stream::empty(),
        )))
    }
}

#[derive(Debug, Default)]
pub struct MockInvokerHandle;

impl InvokerHandle for MockInvokerHandle {
    fn vqueue_invoke(
        &mut self,
        _qid: VQueueId,
        _permit: ReservedResources,
        _invocation_id: InvocationId,
        _fencing_token: FencingToken,
        _invocation_target: InvocationTarget,
        _limit_key: LimitKey<ReString>,
        _idempotency_key: Option<ReString>,
        _explicit_recovery_attempt: Option<std::num::NonZeroU32>,
    ) -> Result<(), NotRunningError> {
        Ok(())
    }

    fn notify_er_applied(&mut self, _invocation_id: InvocationId) -> Result<(), NotRunningError> {
        Ok(())
    }

    fn notify_er_result(
        &mut self,
        _invocation_id: InvocationId,
        _result_id: u32,
        _result: restate_types::invocation::ResponseResult,
    ) -> Result<(), NotRunningError> {
        Ok(())
    }

    fn notify_er_signal(
        &mut self,
        _invocation_id: InvocationId,
        _signal_id: restate_types::journal_v2::SignalId,
        _index: u32,
    ) -> Result<(), NotRunningError> {
        Ok(())
    }

    fn notify_notification(
        &mut self,
        _invocation_id: InvocationId,
        _entry_index: EntryIndex,
        _notification_id: restate_types::journal_v2::NotificationId,
    ) -> Result<(), NotRunningError> {
        Ok(())
    }

    fn notify_stored_command_ack(
        &mut self,
        _invocation_id: InvocationId,
        _command_index: CommandIndex,
    ) -> Result<(), NotRunningError> {
        Ok(())
    }

    fn abort_all(&mut self) -> Result<(), NotRunningError> {
        Ok(())
    }

    fn abort_invocation(&mut self, _invocation_id: InvocationId) -> Result<(), NotRunningError> {
        Ok(())
    }

    fn er_query(
        &mut self,
        _service_id: restate_types::identifiers::ServiceId,
        _input: Bytes,
        _reply: tokio::sync::oneshot::Sender<
            restate_types::net::partition_processor::QuerySessionObjectRpcResponse,
        >,
    ) -> Result<(), NotRunningError> {
        Ok(())
    }

    fn pause_invocation(&mut self, _invocation_id: InvocationId) -> Result<(), NotRunningError> {
        Ok(())
    }

    fn check_suspension_demand(
        &mut self,
        _resource: restate_worker_api::invoker::SuspensionResource,
    ) -> Result<(), NotRunningError> {
        Ok(())
    }
}
