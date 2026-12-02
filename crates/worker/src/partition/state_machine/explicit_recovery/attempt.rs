// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The start of an attempt, and its end as the attempt itself reports it with a terminal
//! invoker effect: the handler returned, the attempt failed, was shut down and restarts, or
//! was shut down while waiting and suspends (with the D34 count check).

use tracing::{debug, warn};

use restate_clock::{RoughTimestamp, UniqueTimestamp};
use restate_storage_api::blob_table::WriteBlobTable;
use restate_storage_api::explicit_recovery_table::WriteExplicitRecoveryTable;
use restate_storage_api::fsm_table::WriteFsmTable;
use restate_storage_api::inbox_table::WriteInboxTable;
use restate_storage_api::invocation_status_table::{
    ExplicitRecoveryAttemptStatus, InFlightInvocationMetadata, InvocationStatus,
    ReadInvocationStatusTable, WriteInvocationStatusTable,
};
use restate_storage_api::journal_events::{EventView, WriteJournalEventsTable};
use restate_storage_api::journal_table;
use restate_storage_api::journal_table_v2;
use restate_storage_api::lock_table::WriteLockTable;
use restate_storage_api::outbox_table::WriteOutboxTable;
use restate_storage_api::service_status_table::WriteVirtualObjectStatusTable;
use restate_storage_api::state_table::{ReadStateTable, WriteStateTable};
use restate_storage_api::timer_table::WriteTimerTable;
use restate_storage_api::vqueue_table::scheduler::YieldReason;
use restate_storage_api::vqueue_table::{EntryStatusHeader, ReadVQueueTable, WriteVQueueTable};
use restate_types::errors::InvocationError;
use restate_types::identifiers::{BaseEntryId, DeploymentId, InvocationId};
use restate_types::invocation::ResponseResult;
use restate_types::journal_events::raw::RawEvent;
use restate_types::journal_events::{
    AttemptCause, AttemptOutcome, AttemptStartedEvent, Event, TransientErrorEvent,
};
use restate_types::journal_v2::{NotificationId, UnresolvedFuture};
use restate_types::vqueues::EntryTargetExt;
use restate_util_string::ToReString;
use restate_vqueues::VQueue;

use super::close_attempt;
use super::end_invocation::end_invocation;
use crate::partition::processor::ProcessorContext;
use crate::partition::state_machine::lifecycle::{
    ApplyEventCommand, YieldInvocationCommand, pause_invocation,
};
use crate::partition::state_machine::{CommandHandler, Error, StateMachineApplyContext};
use crate::partition::types::InvokerEffectKind;

/// The attempt picked its deployment and negotiated its protocol version. The first attempt
/// pins the deployment (D7): only then is the status written.
pub(in crate::partition::state_machine) async fn on_attempt_started<S, P>(
    ctx: &mut StateMachineApplyContext<'_, S, P>,
    invocation_id: InvocationId,
    mut metadata: InFlightInvocationMetadata,
    deployment_id: DeploymentId,
    protocol_version: u16,
) -> Result<(), Error>
where
    S: WriteInvocationStatusTable
        + WriteJournalEventsTable
        + WriteLockTable
        + ReadVQueueTable
        + WriteVQueueTable,
    P: ProcessorContext,
{
    let scheduled_at = metadata.timestamps.modification_time();
    let explicit_recovery_status = metadata.explicit_recovery_mut()?;
    let ExplicitRecoveryAttemptStatus::Running { cause } = &explicit_recovery_status.attempt_status
    else {
        warn!(
            restate.invocation.id = %invocation_id,
            "Dropping the start of an explicit recovery attempt: no attempt runs"
        );
        return Ok(());
    };
    let event = Event::AttemptStarted(AttemptStartedEvent {
        attempt: explicit_recovery_status.attempt,
        deployment_id: deployment_id.to_string(),
        protocol_version: u32::from(protocol_version),
        cause: cause.clone(),
        // `Run` is the last to touch the status before the start of its attempt.
        scheduled_at,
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

    if metadata
        .explicit_recovery_mut()?
        .pinned_deployment_id
        .is_some()
    {
        return Ok(());
    }
    metadata.explicit_recovery_mut()?.pinned_deployment_id = Some(deployment_id);
    if let Some(header) = ctx
        .storage
        .get_vqueue_entry_status(&BaseEntryId::from(invocation_id))
        .await?
    {
        let mut entry_metadata = header.metadata().clone();
        entry_metadata.deployment = Some(deployment_id.to_restring());
        VQueue::get(
            header.vqueue_id(),
            ctx.storage,
            ctx.processor.vqueues_mut(),
            ctx.leader.is_some().then_some(ctx.action_collector),
        )
        .await?
        .expect("pinning in a non-existent vqueue")
        .update_entry_metadata(
            &header,
            &metadata.invocation_target.entry_target_ref(),
            metadata.entry_origin(),
            &entry_metadata,
        );
    }
    metadata.timestamps.update(ctx.record_created_at);
    ctx.storage
        .put_invocation_status(&invocation_id, &InvocationStatus::Invoked(metadata))?;
    Ok(())
}

/// The running attempt of an invocation of the family reported its own end, with a terminal
/// invoker effect: records the end of the attempt, then moves the invocation on.
///
/// The effects the family shares with durable execution (`Yield`, `Paused`, `Failed`) come here
/// too, and then go through the same lifecycle code as for a durable invocation.
pub(in crate::partition::state_machine) async fn on_attempt_end_effect<S, P>(
    ctx: &mut StateMachineApplyContext<'_, S, P>,
    invocation_id: InvocationId,
    mut metadata: InFlightInvocationMetadata,
    effect: InvokerEffectKind,
) -> Result<(), Error>
where
    S: WriteBlobTable
        + WriteExplicitRecoveryTable
        + WriteFsmTable
        + WriteInboxTable
        + ReadInvocationStatusTable
        + WriteInvocationStatusTable
        + WriteJournalEventsTable
        + journal_table::ReadJournalTable
        + journal_table::WriteJournalTable
        + journal_table_v2::ReadJournalTable
        + journal_table_v2::WriteJournalTable
        + WriteLockTable
        + WriteOutboxTable
        + WriteVirtualObjectStatusTable
        + ReadStateTable
        + WriteStateTable
        + WriteTimerTable
        + ReadVQueueTable
        + WriteVQueueTable,
    P: ProcessorContext,
{
    match effect {
        InvokerEffectKind::ErEnd { output } => {
            let failure = match &output {
                ResponseResult::Success(_) => None,
                ResponseResult::Failure(error) => Some(error.clone()),
            };
            close_attempt(
                ctx,
                &invocation_id,
                &mut metadata,
                AttemptOutcome::Returned { failure },
                None,
            )?;
            end_invocation(ctx, invocation_id, metadata, None, output).await
        }
        InvokerEffectKind::Failed(error) => {
            let outcome = AttemptOutcome::Failed {
                failure: Some(error.clone()),
                retry_at: None,
            };
            close_attempt(ctx, &invocation_id, &mut metadata, outcome, None)?;
            end_invocation(
                ctx,
                invocation_id,
                metadata,
                None,
                ResponseResult::Failure(error),
            )
            .await
        }
        InvokerEffectKind::Paused { paused_event } => {
            let failure = match paused_event.clone().into_event_or_unknown() {
                Event::Paused(paused) => paused.last_failure.map(invocation_error),
                _ => None,
            };
            close_attempt(
                ctx,
                &invocation_id,
                &mut metadata,
                AttemptOutcome::Paused { failure },
                None,
            )?;
            pause_invocation(ctx, &invocation_id, metadata, paused_event).await
        }
        InvokerEffectKind::Yield {
            reason,
            error_event,
            resume_at,
        } => {
            let (outcome, next) = match &reason {
                YieldReason::TransientError { .. } => (
                    AttemptOutcome::Failed {
                        failure: error_event.as_ref().and_then(transient_error),
                        retry_at: resume_at.map(Into::into),
                    },
                    AttemptCause::Retry,
                ),
                // Whatever else takes the attempt off its slot: it runs again, and it did not
                // fail.
                _ => (AttemptOutcome::Restarted, AttemptCause::Restart),
            };
            yield_attempt(
                ctx,
                invocation_id,
                metadata,
                outcome,
                next,
                reason,
                error_event,
                resume_at,
            )
            .await
        }
        InvokerEffectKind::ErSuspend {
            received_notifications,
        } => on_suspend(ctx, invocation_id, metadata, received_notifications).await,
        other => {
            warn!(
                restate.invocation.id = %invocation_id,
                "Dropping an invoker effect that no attempt of the explicit recovery protocol ends with: {other:?}"
            );
            Ok(())
        }
    }
}

/// Closes the attempt and gives the invocation back to the scheduler. The status stays invoked:
/// nothing else writes it, so it is stored here.
#[allow(clippy::too_many_arguments)]
async fn yield_attempt<S, P>(
    ctx: &mut StateMachineApplyContext<'_, S, P>,
    invocation_id: InvocationId,
    mut metadata: InFlightInvocationMetadata,
    outcome: AttemptOutcome,
    next: AttemptCause,
    reason: YieldReason,
    error_event: Option<RawEvent>,
    resume_at: Option<RoughTimestamp>,
) -> Result<(), Error>
where
    S: ReadInvocationStatusTable
        + WriteInvocationStatusTable
        + WriteJournalEventsTable
        + WriteLockTable
        + ReadVQueueTable
        + WriteVQueueTable,
    P: ProcessorContext,
{
    close_attempt(ctx, &invocation_id, &mut metadata, outcome, Some(next))?;
    let status = InvocationStatus::Invoked(metadata);
    ctx.storage.put_invocation_status(&invocation_id, &status)?;
    if let Some(event) = error_event {
        ApplyEventCommand {
            invocation_id: &invocation_id,
            invocation_status: &status,
            event,
        }
        .apply(ctx)
        .await?;
    }
    YieldInvocationCommand {
        invocation_id: &invocation_id,
        invocation_status: Some(&status),
        yield_reason: reason,
        resume_at,
    }
    .apply(ctx)
    .await
}

/// The attempt was shut down while waiting. Suspends, unless a notification forwarded to the
/// attempt did not reach it (D34): then the invocation restarts.
async fn on_suspend<S, P>(
    ctx: &mut StateMachineApplyContext<'_, S, P>,
    invocation_id: InvocationId,
    mut metadata: InFlightInvocationMetadata,
    received_notifications: u32,
) -> Result<(), Error>
where
    S: ReadInvocationStatusTable
        + WriteInvocationStatusTable
        + WriteJournalEventsTable
        + WriteLockTable
        + ReadVQueueTable
        + WriteVQueueTable,
    P: ProcessorContext,
{
    let explicit_recovery_status = metadata.explicit_recovery_mut()?;
    let forwarded = explicit_recovery_status.forwarded_notifications;
    if received_notifications != forwarded {
        debug!(
            restate.invocation.id = %invocation_id,
            "Restarting instead of suspending: the attempt received {received_notifications} notifications, {forwarded} were forwarded"
        );
        // A restart is not a failure: the retry counters stay as they are.
        return yield_attempt(
            ctx,
            invocation_id,
            metadata,
            AttemptOutcome::Restarted,
            AttemptCause::Restart,
            YieldReason::ExplicitRecoveryRestart,
            None,
            None,
        )
        .await;
    }

    // Why the next attempt starts is known once something wakes the invocation.
    close_attempt(
        ctx,
        &invocation_id,
        &mut metadata,
        AttemptOutcome::Suspended,
        None,
    )?;

    let entry_id = BaseEntryId::from(invocation_id);
    if let Some(header) = ctx.storage.get_vqueue_entry_status(&entry_id).await? {
        let now = UniqueTimestamp::from_unix_millis_unchecked(ctx.record_created_at);
        let target = metadata.invocation_target.entry_target_ref();
        VQueue::get(
            header.vqueue_id(),
            ctx.storage,
            ctx.processor.vqueues_mut(),
            ctx.leader.is_some().then_some(ctx.action_collector),
        )
        .await?
        .expect("suspending in a non-existent vqueue")
        .suspend_entry(now, &header, &target, metadata.entry_origin());

        // A suspend is not a failure, and it does not reset the retry counters either.
        metadata.creation_seq.get_or_insert_with(|| header.seq());
    }

    metadata.timestamps.update(ctx.record_created_at);
    ctx.storage.put_invocation_status(
        &invocation_id,
        &InvocationStatus::Suspended {
            metadata,
            // Anything that arrives wakes the invocation: it waits on nothing in particular.
            awaiting_on: UnresolvedFuture::unknown_from_iter(std::iter::empty::<NotificationId>()),
        },
    )?;
    Ok(())
}

/// The failure a transient error event of the invoker describes.
fn transient_error(event: &RawEvent) -> Option<InvocationError> {
    match event.clone().into_event_or_unknown() {
        Event::TransientError(error) => Some(invocation_error(error)),
        _ => None,
    }
}

fn invocation_error(event: TransientErrorEvent) -> InvocationError {
    let error = InvocationError::new(event.error_code, event.error_message);
    match event.error_stacktrace {
        Some(stacktrace) => error.with_stacktrace(stacktrace),
        None => error,
    }
}
