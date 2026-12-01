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
mod on_manual_pause;
mod run;

pub(super) use actions::on_action;
pub(super) use attempt::{on_attempt_end_effect, on_attempt_started};
pub(super) use on_arrival::{OnResponse, OnSignal};
pub(super) use on_cancel::OnCancel;
pub(super) use on_kill::OnKill;
pub(super) use on_manual_pause::{OnManualPause, OnManualResume};
pub(super) use run::OnRun;

use restate_storage_api::invocation_status_table::{
    ExplicitRecoveryAttemptStatus, InFlightInvocationMetadata,
};
use restate_storage_api::journal_events::{EventView, WriteJournalEventsTable};
use restate_types::identifiers::InvocationId;
use restate_types::journal_events::{AttemptCause, AttemptEndedEvent, AttemptOutcome, Event};

use crate::partition::state_machine::{Error, StateMachineApplyContext};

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
    let explicit_recovery_status = metadata.explicit_recovery_mut()?;
    explicit_recovery_status.attempt_status =
        ExplicitRecoveryAttemptStatus::NotRunning { next_cause: next };
    let event = Event::AttemptEnded(AttemptEndedEvent {
        attempt: explicit_recovery_status.attempt,
        outcome,
    });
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
