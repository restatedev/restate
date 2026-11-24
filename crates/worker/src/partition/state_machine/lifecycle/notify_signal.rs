// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::partition::processor::ProcessorContext;
use crate::partition::state_machine::entries::OnJournalEntryCommand;
use crate::partition::state_machine::{CommandHandler, Error, StateMachineApplyContext};
use restate_storage_api::blob_table::WriteBlobTable;
use restate_storage_api::explicit_recovery_table::WriteExplicitRecoveryTable;
use restate_storage_api::fsm_table::WriteFsmTable;
use restate_storage_api::inbox_table::WriteInboxTable;
use restate_storage_api::invocation_status_table::{
    InvocationStatus, ReadInvocationStatusTable, WriteInvocationStatusTable,
};
use restate_storage_api::journal_events::WriteJournalEventsTable;
use restate_storage_api::journal_table;
use restate_storage_api::journal_table_v2::{ReadJournalTable, WriteJournalTable};
use restate_storage_api::lock_table::WriteLockTable;
use restate_storage_api::outbox_table::WriteOutboxTable;
use restate_storage_api::promise_table::{ReadPromiseTable, WritePromiseTable};
use restate_storage_api::service_status_table::WriteVirtualObjectStatusTable;
use restate_storage_api::state_table::{ReadStateTable, WriteStateTable};
use restate_storage_api::timer_table::WriteTimerTable;
use restate_storage_api::vqueue_table::{ReadVQueueTable, WriteVQueueTable};
use restate_types::identifiers::InvocationId;
use restate_types::journal_v2::{BuiltInSignal, Signal, SignalId};

pub struct OnNotifySignalCommand {
    pub invocation_id: InvocationId,
    pub invocation_status: InvocationStatus,
    pub signal: Signal,
}

impl<'ctx, 's: 'ctx, S, P> CommandHandler<&'ctx mut StateMachineApplyContext<'s, S, P>>
    for OnNotifySignalCommand
where
    S: WriteJournalTable
        + ReadJournalTable
        + ReadInvocationStatusTable
        + WriteInvocationStatusTable
        + WriteInboxTable
        + WriteFsmTable
        + ReadStateTable
        + WriteStateTable
        + WriteOutboxTable
        + journal_table::WriteJournalTable
        + journal_table::ReadJournalTable
        + WriteJournalEventsTable
        + WriteTimerTable
        + ReadPromiseTable
        + WritePromiseTable
        + ReadVQueueTable
        + WriteVQueueTable
        + WriteLockTable
        + WriteVirtualObjectStatusTable
        + WriteBlobTable
        + WriteExplicitRecoveryTable,
    P: ProcessorContext,
{
    async fn apply(self, ctx: &'ctx mut StateMachineApplyContext<'s, S, P>) -> Result<(), Error> {
        let OnNotifySignalCommand {
            invocation_id,
            invocation_status,
            signal,
        } = self;

        if signal.id == SignalId::for_builtin_signal(BuiltInSignal::Cancel) {
            // Special handling to deal with inboxed and scheduled invocations
            // TODO this is the code when we'll get rid of protocol <= 3
            // OnCancelCommand {
            //     invocation_id,
            //     invocation_status,
            // }.apply(ctx).await
            ctx.on_cancel_invocation(invocation_id, None).await
        } else {
            // Normal handling, append to the journal.
            OnJournalEntryCommand::from_entry(invocation_id, invocation_status, signal.into())
                .apply(ctx)
                .await
        }
    }
}
