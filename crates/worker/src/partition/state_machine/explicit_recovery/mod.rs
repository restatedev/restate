// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The partition processor side of the explicit recovery protocol family.
//!
//! An invocation of this family has no journal beyond its input, a status with an
//! [`ExplicitRecoveryStatus`], and state and signals in the explicit recovery table. Shared with
//! the durable family: the invoker effects that say the same thing (journal events, yield,
//! pause, failure), the outbox enqueue, and the vqueue plumbing (yield, suspend, pause, wake).
//!
//! The end of an attempt is recorded in two places only: [`on_attempt_end_effect`], for an
//! attempt that reported its own end with a terminal invoker effect, and [`close_attempt`],
//! which it uses too, for where the partition processor itself takes a running attempt away
//! (kill, manual pause, a lost attempt found at the next run).

mod actions;
mod attempt;
mod end_invocation;
mod on_arrival;
mod on_cancel;
mod on_kill;
mod on_manual;
mod run;

pub(super) use actions::on_action;
pub(super) use attempt::{on_attempt_end_effect, on_attempt_started};
pub(super) use on_arrival::{OnResponse, OnSignal};
pub(super) use on_cancel::OnCancel;
pub(super) use on_kill::OnKill;
pub(super) use on_manual::{OnManualPause, OnManualResume};
pub(super) use run::OnRun;

use restate_storage_api::blob_table::WriteBlobTable;
use restate_storage_api::explicit_recovery_table::{
    ReadExplicitRecoveryTable, WriteExplicitRecoveryTable,
};
use restate_storage_api::fsm_table::WriteFsmTable;
use restate_storage_api::inbox_table::{ReadInboxTable, WriteInboxTable};
use restate_storage_api::invocation_status_table::{
    ExplicitRecoveryStatus, InFlightInvocationMetadata, ReadInvocationStatusTable,
    WriteInvocationStatusTable,
};
use restate_storage_api::journal_events::{EventView, WriteJournalEventsTable};
use restate_storage_api::journal_table;
use restate_storage_api::journal_table_v2;
use restate_storage_api::lock_table::WriteLockTable;
use restate_storage_api::outbox_table::WriteOutboxTable;
use restate_storage_api::promise_table::{ReadPromiseTable, WritePromiseTable};
use restate_storage_api::service_status_table::{
    ReadVirtualObjectStatusTable, WriteVirtualObjectStatusTable,
};
use restate_storage_api::state_table::{ReadStateTable, WriteStateTable};
use restate_storage_api::timer_table::WriteTimerTable;
use restate_storage_api::vqueue_table::{ReadVQueueTable, WriteVQueueTable};
use restate_types::identifiers::InvocationId;
use restate_types::journal_events::{AttemptCause, AttemptEndedEvent, AttemptOutcome, Event};

use crate::partition::state_machine::{Error, StateMachineApplyContext};

/// `next_result_id` moves in blocks, so that most actions don't rewrite the status.
pub(super) const RESULT_ID_BLOCK: u32 = 256;

/// What ending an invocation of this family touches.
pub(crate) trait ErEndStorage:
    WriteInboxTable
    + ReadInvocationStatusTable
    + WriteInvocationStatusTable
    + WriteVirtualObjectStatusTable
    + journal_table::WriteJournalTable
    + journal_table::ReadJournalTable
    + WriteOutboxTable
    + WriteFsmTable
    + ReadStateTable
    + WriteStateTable
    + journal_table_v2::WriteJournalTable
    + journal_table_v2::ReadJournalTable
    + ReadVQueueTable
    + WriteVQueueTable
    + WriteLockTable
    + WriteJournalEventsTable
    + WriteTimerTable
    + WriteExplicitRecoveryTable
    + WriteBlobTable
{
}

impl<T> ErEndStorage for T where
    T: WriteInboxTable
        + ReadInvocationStatusTable
        + WriteInvocationStatusTable
        + WriteVirtualObjectStatusTable
        + journal_table::WriteJournalTable
        + journal_table::ReadJournalTable
        + WriteOutboxTable
        + WriteFsmTable
        + ReadStateTable
        + WriteStateTable
        + journal_table_v2::WriteJournalTable
        + journal_table_v2::ReadJournalTable
        + ReadVQueueTable
        + WriteVQueueTable
        + WriteLockTable
        + WriteJournalEventsTable
        + WriteTimerTable
        + WriteExplicitRecoveryTable
        + WriteBlobTable
{
}

/// Everything the handlers of this module read and write.
pub(crate) trait ErStorage:
    ErEndStorage
    + ReadExplicitRecoveryTable
    + ReadInboxTable
    + ReadVirtualObjectStatusTable
    + ReadPromiseTable
    + WritePromiseTable
{
}

impl<T> ErStorage for T where
    T: ErEndStorage
        + ReadExplicitRecoveryTable
        + ReadInboxTable
        + ReadVirtualObjectStatusTable
        + ReadPromiseTable
        + WritePromiseTable
{
}

/// Writes an event of the journal of an attempt (docs/14). One per type per log record: the
/// journal events table keys them by type, time and log position.
pub(super) fn put_event<S, P>(
    ctx: &mut StateMachineApplyContext<'_, S, P>,
    invocation_id: &InvocationId,
    metadata: &InFlightInvocationMetadata,
    event: Event,
) -> Result<(), Error>
where
    S: WriteJournalEventsTable,
{
    ctx.storage.put_journal_event(
        invocation_id,
        EventView::new(
            ctx.record_created_at,
            metadata.journal_metadata.length.saturating_sub(1),
            ctx.record_lsn.as_u64(),
            event,
        ),
    )?;
    Ok(())
}

/// Closes the current attempt: writes its [`AttemptEndedEvent`], and notes in the status that
/// its end is recorded and why the next attempt will start (`next`; `None` when that is known
/// only later, at the wake-up or the resume, or when no attempt follows).
///
/// The status is changed in `metadata` only: every caller stores it, as the status it moves
/// the invocation to.
pub(super) fn close_attempt<S, P>(
    ctx: &mut StateMachineApplyContext<'_, S, P>,
    invocation_id: &InvocationId,
    metadata: &mut InFlightInvocationMetadata,
    outcome: AttemptOutcome,
    next: Option<AttemptCause>,
) -> Result<(), Error>
where
    S: WriteJournalEventsTable,
{
    let er = er_of(metadata);
    er.attempt_ended = true;
    er.cause = next;
    let event = Event::AttemptEnded(AttemptEndedEvent {
        attempt: er.attempt,
        outcome,
    });
    put_event(ctx, invocation_id, metadata, event)
}

/// The explicit recovery part of an in-flight status. Panics if the status is not on the family.
pub(super) fn er_of(metadata: &mut InFlightInvocationMetadata) -> &mut ExplicitRecoveryStatus {
    metadata
        .explicit_recovery
        .as_mut()
        .expect("explicit recovery invocation")
}
