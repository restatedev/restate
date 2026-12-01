// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use tracing::{debug, trace};

use restate_storage_api::blob_table::WriteBlobTable;
use restate_storage_api::explicit_recovery_table::WriteExplicitRecoveryTable;
use restate_storage_api::fsm_table::WriteFsmTable;
use restate_storage_api::inbox_table::WriteInboxTable;
use restate_storage_api::invocation_status_table::{
    ExplicitRecoveryAttemptStatus, InvocationStatus, WriteInvocationStatusTable,
};
use restate_storage_api::journal_events::WriteJournalEventsTable;
use restate_storage_api::journal_table;
use restate_storage_api::journal_table_v2;
use restate_storage_api::lock_table::WriteLockTable;
use restate_storage_api::outbox_table::WriteOutboxTable;
use restate_storage_api::timer_table::WriteTimerTable;
use restate_storage_api::vqueue_table::{ReadVQueueTable, WriteVQueueTable};
use restate_types::identifiers::InvocationId;
use restate_types::invocation::client::CancelInvocationResponse;
use restate_types::invocation::{InvocationMutationResponseSink, TerminationFlavor};
use restate_types::journal_events::{AttemptCause, WokenBy};
use restate_types::journal_v2::{BuiltInSignal, SignalId};

use crate::partition::processor::ProcessorContext;
use crate::partition::state_machine::{Action, CommandHandler, Error, StateMachineApplyContext};

/// The cancel signal. The invocation is cancelled from then on, and the handler decides what
/// that means: the running attempt gets the signal, a waiting invocation gets a new attempt once.
pub struct OnCancel {
    pub invocation_id: InvocationId,
    pub status: InvocationStatus,
    pub response_sink: Option<InvocationMutationResponseSink>,
}

impl<'ctx, 's: 'ctx, S, P> CommandHandler<&'ctx mut StateMachineApplyContext<'s, S, P>> for OnCancel
where
    S: WriteBlobTable
        + WriteExplicitRecoveryTable
        + WriteFsmTable
        + WriteInboxTable
        + WriteInvocationStatusTable
        + WriteJournalEventsTable
        + journal_table::ReadJournalTable
        + journal_table::WriteJournalTable
        + journal_table_v2::ReadJournalTable
        + journal_table_v2::WriteJournalTable
        + WriteLockTable
        + WriteOutboxTable
        + WriteTimerTable
        + ReadVQueueTable
        + WriteVQueueTable,
    P: ProcessorContext,
{
    async fn apply(self, ctx: &'ctx mut StateMachineApplyContext<'s, S, P>) -> Result<(), Error> {
        let OnCancel {
            invocation_id,
            status,
            response_sink,
        } = self;
        match status {
            // Cancelled before its first attempt: it never starts.
            InvocationStatus::Scheduled(scheduled) => {
                ctx.terminate_scheduled_invocation(
                    TerminationFlavor::Cancel,
                    invocation_id,
                    scheduled,
                )
                .await?;
                ctx.reply_to_cancel(response_sink, CancelInvocationResponse::Done);
            }
            InvocationStatus::Inboxed(inboxed) => {
                ctx.terminate_inboxed_invocation(TerminationFlavor::Cancel, invocation_id, inboxed)
                    .await?;
                ctx.reply_to_cancel(response_sink, CancelInvocationResponse::Done);
            }
            InvocationStatus::Invoked(mut metadata) => {
                let explicit_recovery_status = metadata.explicit_recovery_mut()?;
                if explicit_recovery_status.cancelled {
                    trace!(
                        restate.invocation.id = %invocation_id,
                        "The invocation is already cancelled"
                    );
                } else {
                    // Counted, and delivered to the running attempt (D34, D60).
                    explicit_recovery_status.cancelled = true;
                    explicit_recovery_status.forwarded_notifications += 1;
                    ctx.storage.put_invocation_status(
                        &invocation_id,
                        &InvocationStatus::Invoked(metadata),
                    )?;
                    if ctx.is_leader() {
                        ctx.action_collector.push(Action::ErForwardSignal {
                            invocation_id,
                            signal_id: SignalId::for_builtin_signal(BuiltInSignal::Cancel),
                            index: 0,
                        });
                    }
                }
                ctx.reply_to_cancel(response_sink, CancelInvocationResponse::Appended);
            }
            InvocationStatus::Suspended { mut metadata, .. }
            | InvocationStatus::Paused(mut metadata) => {
                let explicit_recovery_status = metadata.explicit_recovery_mut()?;
                if explicit_recovery_status.cancelled {
                    trace!(
                        restate.invocation.id = %invocation_id,
                        "The invocation is already cancelled"
                    );
                } else {
                    // A waiting invocation gets a new attempt, once, which starts cancelled.
                    explicit_recovery_status.cancelled = true;
                    explicit_recovery_status.attempt_status =
                        ExplicitRecoveryAttemptStatus::NotRunning {
                            next_cause: Some(AttemptCause::WakeUp {
                                woken_by: WokenBy::Cancel,
                            }),
                        };
                    ctx.do_resume_service(invocation_id, metadata).await?;
                }
                ctx.reply_to_cancel(response_sink, CancelInvocationResponse::Appended);
            }
            InvocationStatus::Completed(_) => {
                debug!(
                    "Received cancel command for completed invocation '{invocation_id}'. To cleanup the invocation after it's been completed, use the purge invocation command."
                );
                ctx.reply_to_cancel(response_sink, CancelInvocationResponse::AlreadyCompleted);
            }
            InvocationStatus::Free => {
                ctx.send_abort_invocation_to_invoker(invocation_id);
                ctx.reply_to_cancel(response_sink, CancelInvocationResponse::NotFound);
            }
        }
        Ok(())
    }
}
