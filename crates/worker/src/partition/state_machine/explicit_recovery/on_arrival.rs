// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! What arrives for an invocation of the family: a result, a signal. While an attempt runs it is
//! counted and forwarded to it (D34); a suspended invocation wakes on anything (D29).

use std::num::NonZeroU32;

use tracing::debug;

use restate_storage_api::blob_table::WriteBlobTable;
use restate_storage_api::explicit_recovery_table::{
    ReadExplicitRecoveryTable, WriteExplicitRecoveryTable,
};
use restate_storage_api::fsm_table::WriteFsmTable;
use restate_storage_api::inbox_table::WriteInboxTable;
use restate_storage_api::invocation_status_table::{
    ExplicitRecoveryAttemptStatus, InvocationStatus, WriteInvocationStatusTable,
};
use restate_storage_api::journal_events::{EventView, WriteJournalEventsTable};
use restate_storage_api::journal_table;
use restate_storage_api::journal_table_v2;
use restate_storage_api::lock_table::WriteLockTable;
use restate_storage_api::outbox_table::WriteOutboxTable;
use restate_storage_api::timer_table::WriteTimerTable;
use restate_storage_api::vqueue_table::{ReadVQueueTable, WriteVQueueTable};
use restate_types::identifiers::InvocationId;
use restate_types::invocation::ResponseResult;
use restate_types::journal_events::{AttemptCause, Event, ResultReceivedEvent, WokenBy};
use restate_types::journal_v2::{BuiltInSignal, Signal, SignalId};

use super::actions::recorded_result;
use super::on_cancel::OnCancel;
use crate::partition::processor::ProcessorContext;
use crate::partition::state_machine::{Action, CommandHandler, Error, StateMachineApplyContext};

/// The result of an action of some attempt: what a callee or an attached invocation returned.
pub struct OnResponse {
    pub invocation_id: InvocationId,
    pub status: InvocationStatus,
    pub result_id: u32,
    pub result: ResponseResult,
}

impl<'ctx, 's: 'ctx, S, P> CommandHandler<&'ctx mut StateMachineApplyContext<'s, S, P>>
    for OnResponse
where
    S: WriteInvocationStatusTable
        + WriteJournalEventsTable
        + WriteLockTable
        + ReadVQueueTable
        + WriteVQueueTable,
    P: ProcessorContext,
{
    async fn apply(self, ctx: &'ctx mut StateMachineApplyContext<'s, S, P>) -> Result<(), Error> {
        let OnResponse {
            invocation_id,
            status,
            result_id,
            result,
        } = self;
        match status {
            InvocationStatus::Invoked(mut metadata) => {
                let explicit_recovery_status = metadata.explicit_recovery_mut()?;
                explicit_recovery_status.forwarded_notifications += 1;
                // The result of a recorded call or attach of the running attempt is recorded
                // as it arrives, at the level of its action.
                let level = NonZeroU32::new(result_id)
                    .and_then(|id| {
                        explicit_recovery_status
                            .awaited_recorded_results
                            .remove(&id)
                    })
                    .filter(|_| explicit_recovery_status.attempt_status.is_running());
                if let Some(level) = level {
                    let event = Event::ResultReceived(ResultReceivedEvent {
                        attempt: explicit_recovery_status.attempt,
                        result_id,
                        result: recorded_result(level, &result),
                    });
                    ctx.storage.put_journal_event(
                        &invocation_id,
                        EventView::new(
                            ctx.record_created_at,
                            metadata.journal_metadata.length.saturating_sub(1),
                            ctx.record_lsn.as_u64(),
                            event,
                        ),
                    )?;
                }
                ctx.storage
                    .put_invocation_status(&invocation_id, &InvocationStatus::Invoked(metadata))?;
                if ctx.is_leader() {
                    ctx.action_collector.push(Action::ErForwardResult {
                        invocation_id,
                        result_id,
                        result,
                    });
                }
            }
            InvocationStatus::Suspended { mut metadata, .. } => {
                // What woke the invocation is not delivered: the new attempt asks again.
                metadata.explicit_recovery_mut()?.attempt_status =
                    ExplicitRecoveryAttemptStatus::NotRunning {
                        next_cause: Some(AttemptCause::WakeUp {
                            woken_by: WokenBy::Result { result_id },
                        }),
                    };
                ctx.do_resume_service(invocation_id, metadata).await?;
            }
            _ => {
                debug!(
                    restate.invocation.id = %invocation_id,
                    "Dropping result {result_id}: no attempt can receive it"
                );
            }
        }
        Ok(())
    }
}

/// A signal sent to the invocation. Signals by name stay, numbered per name from 0, for every
/// attempt to read. A signal by index other than the cancel signal is dropped (D61).
pub struct OnSignal {
    pub invocation_id: InvocationId,
    pub status: InvocationStatus,
    pub signal: Signal,
}

impl<'ctx, 's: 'ctx, S, P> CommandHandler<&'ctx mut StateMachineApplyContext<'s, S, P>> for OnSignal
where
    S: WriteBlobTable
        + ReadExplicitRecoveryTable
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
        let OnSignal {
            invocation_id,
            status,
            signal,
        } = self;
        // The cancel signal is not stored like the others: it is delivered once.
        if signal.id == SignalId::for_builtin_signal(BuiltInSignal::Cancel) {
            return OnCancel {
                invocation_id,
                status,
                response_sink: None,
            }
            .apply(ctx)
            .await;
        }
        let SignalId::Name(name) = signal.id else {
            debug!(
                restate.invocation.id = %invocation_id,
                "Dropping signal {}: only signals by name are kept", signal.id
            );
            return Ok(());
        };
        if matches!(
            status,
            InvocationStatus::Completed(_) | InvocationStatus::Free
        ) {
            debug!(
                restate.invocation.id = %invocation_id,
                "Dropping signal {name}: the invocation ended"
            );
            return Ok(());
        }

        let index = ctx.storage.next_signal_index(&invocation_id, &name).await?;
        ctx.storage
            .put_signal(&invocation_id, &name, index, &signal.result)?;

        match status {
            InvocationStatus::Invoked(mut metadata) => {
                // Counted, and announced to the running attempt (D34), which reads the value
                // if it waits for it.
                metadata.explicit_recovery_mut()?.forwarded_notifications += 1;
                ctx.storage
                    .put_invocation_status(&invocation_id, &InvocationStatus::Invoked(metadata))?;
                if ctx.is_leader() {
                    ctx.action_collector.push(Action::ErForwardSignal {
                        invocation_id,
                        signal_id: SignalId::for_name(name),
                        index,
                    });
                }
            }
            InvocationStatus::Suspended { mut metadata, .. } => {
                metadata.explicit_recovery_mut()?.attempt_status =
                    ExplicitRecoveryAttemptStatus::NotRunning {
                        next_cause: Some(AttemptCause::WakeUp {
                            woken_by: WokenBy::Signal {
                                signal_name: name.to_string(),
                            },
                        }),
                    };
                ctx.do_resume_service(invocation_id, metadata).await?;
            }
            // Kept for the first attempt, or for the attempt after a resume.
            _ => {}
        }
        Ok(())
    }
}
