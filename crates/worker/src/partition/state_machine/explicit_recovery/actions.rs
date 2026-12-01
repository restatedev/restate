// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Applies the actions of an attempt, and derives from each what the journal of the attempt
//! keeps of it.

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use tracing::warn;

use restate_storage_api::explicit_recovery_table::WriteExplicitRecoveryTable;
use restate_storage_api::fsm_table::WriteFsmTable;
use restate_storage_api::invocation_status_table::{
    InFlightInvocationMetadata, InvocationStatus, WriteInvocationStatusTable,
};
use restate_storage_api::journal_events::{EventView, WriteJournalEventsTable};
use restate_storage_api::outbox_table::WriteOutboxTable;
use restate_storage_api::state_table::WriteStateTable;
use restate_types::identifiers::InvocationId;
use restate_types::invocation::{
    AttachInvocationRequest, InvocationQuery, NotifySignalRequest, ResponseResult,
    ServiceInvocation, ServiceInvocationResponseSink, Source,
};
use restate_types::journal_events::{
    ActionRecordedEvent, Event, Payload, RecordLevel, RecordedAction, RecordedResult,
    RecordedScope, RecordedTarget,
};
use restate_types::journal_v2::{BuiltInSignal, CallRequest, Signal, SignalId, SignalResult};
use restate_wal_protocol::v2::commands;
use restate_worker_api::invoker::{ErAction, ErStateScope};

use crate::partition::processor::ProcessorContext;
use crate::partition::state_machine::{Action, Error, StateMachineApplyContext};

/// Applies an action of the running attempt: a single one, or a group in order. The whole action
/// is applied in this record, so it is applied all or none (G3). Then acks it to the attempt.
pub(in crate::partition::state_machine) async fn on_action<S, P>(
    ctx: &mut StateMachineApplyContext<'_, S, P>,
    invocation_id: InvocationId,
    mut metadata: InFlightInvocationMetadata,
    action: ErAction,
) -> Result<(), Error>
where
    S: WriteExplicitRecoveryTable
        + WriteFsmTable
        + WriteInvocationStatusTable
        + WriteJournalEventsTable
        + WriteOutboxTable
        + WriteStateTable,
    P: ProcessorContext,
{
    // What the journal keeps of the action is taken from it before it is applied, and the
    // recorded calls and attaches are noted: their results are recorded when they arrive.
    let mut awaited = Awaited::new();
    let recorded = recorded_action(&action, &mut awaited);
    let highest_result_id = action.highest_result_id();

    apply_action(ctx, &invocation_id, &metadata, action).await?;

    let journal_length = metadata.journal_metadata.length;
    let explicit_recovery_status = metadata.explicit_recovery_mut()?;
    let mut changed = !awaited.is_empty();
    explicit_recovery_status
        .awaited_recorded_results
        .append(&mut awaited);
    if let Some(highest) = highest_result_id
        && highest >= explicit_recovery_status.next_result_id
    {
        // No result id at or above the mark was ever applied. The invoker refuses the last id,
        // so this never saturates.
        explicit_recovery_status.next_result_id = highest.saturating_add(1);
        changed = true;
    }
    if let Some(action) = recorded {
        ctx.storage.put_journal_event(
            &invocation_id,
            EventView::new(
                ctx.record_created_at,
                journal_length.saturating_sub(1),
                ctx.record_lsn.as_u64(),
                Event::ActionRecorded(ActionRecordedEvent {
                    attempt: explicit_recovery_status.attempt,
                    action,
                }),
            ),
        )?;
    }
    if changed {
        ctx.storage
            .put_invocation_status(&invocation_id, &InvocationStatus::Invoked(metadata))?;
    }
    if ctx.is_leader() {
        ctx.action_collector
            .push(Action::ErAckApplied { invocation_id });
    }
    Ok(())
}

/// The record level of the recorded calls and attaches of an action, by result id.
type Awaited = BTreeMap<NonZeroU32, RecordLevel>;

/// What the journal of the attempt keeps of the action: `None` when it is not recorded. A
/// group is one event that holds its recorded members; a group that is not recorded shows
/// nothing, its members included.
fn recorded_action(action: &ErAction, awaited: &mut Awaited) -> Option<RecordedAction> {
    Some(match action {
        ErAction::SetState {
            scope,
            key,
            value,
            name,
            parent_span_id,
            record,
        } => RecordedAction::SetState {
            scope: recorded_scope(*scope),
            key: key.to_string(),
            value: Payload::new((*record)?, value.clone()),
            name: name.clone(),
            parent_span_id: parent_span_id.map(NonZeroU32::get),
        },
        ErAction::ClearState {
            scope,
            key,
            name,
            parent_span_id,
            record,
        } => {
            (*record)?;
            RecordedAction::ClearState {
                scope: recorded_scope(*scope),
                key: key.to_string(),
                name: name.clone(),
                parent_span_id: parent_span_id.map(NonZeroU32::get),
            }
        }
        ErAction::ClearAllState {
            scope,
            name,
            parent_span_id,
            record,
        } => {
            (*record)?;
            RecordedAction::ClearAllState {
                scope: recorded_scope(*scope),
                name: name.clone(),
                parent_span_id: parent_span_id.map(NonZeroU32::get),
            }
        }
        ErAction::Call {
            request,
            result_id,
            invocation_id_result_id,
            name,
            parent_span_id,
            record,
            ..
        } => {
            let level = (*record)?;
            if let Some(result_id) = result_id {
                awaited.insert(*result_id, level);
            }
            let target = &request.invocation_target;
            RecordedAction::Call {
                target: RecordedTarget {
                    service: target.service_name().to_string(),
                    handler: target.handler_name().to_string(),
                    key: target.key().map(ToString::to_string),
                },
                invocation_id: request.invocation_id,
                result_id: result_id.map(NonZeroU32::get),
                invocation_id_result_id: invocation_id_result_id.map(NonZeroU32::get),
                parameter: Payload::new(level, request.parameter.clone()),
                name: name.clone(),
                parent_span_id: parent_span_id.map(NonZeroU32::get),
            }
        }
        ErAction::Attach {
            target,
            result_id,
            name,
            parent_span_id,
            record,
        } => {
            awaited.insert(*result_id, (*record)?);
            RecordedAction::AttachInvocation {
                invocation_id: *target,
                result_id: result_id.get(),
                name: name.clone(),
                parent_span_id: parent_span_id.map(NonZeroU32::get),
            }
        }
        ErAction::CancelInvocation {
            target,
            name,
            parent_span_id,
            record,
        } => {
            (*record)?;
            RecordedAction::CancelInvocation {
                invocation_id: *target,
                name: name.clone(),
                parent_span_id: parent_span_id.map(NonZeroU32::get),
            }
        }
        ErAction::SendSignal {
            target,
            signal_name,
            result,
            name,
            parent_span_id,
            record,
        } => RecordedAction::SendSignal {
            invocation_id: *target,
            signal_name: signal_name.to_string(),
            result: match (result, (*record)?) {
                (SignalResult::Void, _) => RecordedResult::Void,
                (SignalResult::Success(value), level) => {
                    RecordedResult::Value(Payload::new(level, value.clone()))
                }
                (SignalResult::Failure(failure), _) => {
                    RecordedResult::Failure(failure.clone().into())
                }
            },
            name: name.clone(),
            parent_span_id: parent_span_id.map(NonZeroU32::get),
        },
        ErAction::Group {
            actions,
            name,
            parent_span_id,
            record,
        } => {
            (*record)?;
            RecordedAction::AtomicGroup {
                members: actions
                    .iter()
                    .filter_map(|member| recorded_action(member, awaited))
                    .collect(),
                name: name.clone(),
                parent_span_id: parent_span_id.map(NonZeroU32::get),
            }
        }
    })
}

fn recorded_scope(scope: ErStateScope) -> RecordedScope {
    match scope {
        ErStateScope::Object => RecordedScope::Object,
        ErStateScope::Invocation => RecordedScope::Invocation,
    }
}

/// What the journal of the attempt keeps, at `level`, of the result of a call or an attach.
pub(super) fn recorded_result(level: RecordLevel, result: &ResponseResult) -> RecordedResult {
    match result {
        ResponseResult::Success(value) => RecordedResult::Value(Payload::new(level, value.clone())),
        ResponseResult::Failure(error) => RecordedResult::Failure(error.clone()),
    }
}

async fn apply_action<S, P>(
    ctx: &mut StateMachineApplyContext<'_, S, P>,
    invocation_id: &InvocationId,
    metadata: &InFlightInvocationMetadata,
    action: ErAction,
) -> Result<(), Error>
where
    S: WriteExplicitRecoveryTable + WriteFsmTable + WriteOutboxTable + WriteStateTable,
    P: ProcessorContext,
{
    match action {
        ErAction::SetState {
            scope, key, value, ..
        } => match scope {
            ErStateScope::Object => {
                let Some(service_id) = metadata.invocation_target.as_keyed_service_id() else {
                    warn!("Ignoring an object state write of a target without a key");
                    return Ok(());
                };
                ctx.storage
                    .put_user_state(&service_id, key.as_bytes(), &value)?;
            }
            ErStateScope::Invocation => {
                ctx.storage
                    .put_invocation_state(invocation_id, key.as_bytes(), &value)?;
            }
        },
        ErAction::ClearState { scope, key, .. } => match scope {
            ErStateScope::Object => {
                let Some(service_id) = metadata.invocation_target.as_keyed_service_id() else {
                    warn!("Ignoring an object state write of a target without a key");
                    return Ok(());
                };
                ctx.storage.delete_user_state(&service_id, key.as_bytes())?;
            }
            ErStateScope::Invocation => {
                ctx.storage
                    .delete_invocation_state(invocation_id, key.as_bytes())?;
            }
        },
        ErAction::ClearAllState { scope, .. } => match scope {
            ErStateScope::Object => {
                let Some(service_id) = metadata.invocation_target.as_keyed_service_id() else {
                    warn!("Ignoring an object state write of a target without a key");
                    return Ok(());
                };
                ctx.storage.delete_all_user_state(&service_id)?;
            }
            ErStateScope::Invocation => {
                ctx.storage.delete_all_invocation_state(invocation_id)?;
            }
        },
        ErAction::Call {
            request,
            execution_time,
            result_id,
            ..
        } => {
            let CallRequest {
                invocation_id: callee_id,
                invocation_target,
                span_context,
                parameter,
                headers,
                idempotency_key,
                completion_retention_duration,
                journal_retention_duration,
                limit_key,
                protocol_family,
            } = *request;
            let service_invocation = ServiceInvocation {
                argument: parameter,
                headers,
                response_sink: result_id.map(|result_id| {
                    ServiceInvocationResponseSink::partition_processor(
                        *invocation_id,
                        result_id.get(),
                    )
                }),
                span_context,
                execution_time,
                completion_retention_duration,
                journal_retention_duration,
                idempotency_key,
                limit_key,
                protocol_family,
                ..ServiceInvocation::initialize(
                    callee_id,
                    invocation_target,
                    Source::Service(*invocation_id, metadata.invocation_target.clone()),
                )
            };
            ctx.do_enqueue_into_outbox(commands::InvokeCommand::from(service_invocation))?;
        }
        ErAction::Attach {
            target, result_id, ..
        } => {
            ctx.do_enqueue_into_outbox(commands::AttachInvocationCommand::from(
                AttachInvocationRequest {
                    invocation_query: InvocationQuery::Invocation(target),
                    block_on_inflight: true,
                    response_sink: ServiceInvocationResponseSink::partition_processor(
                        *invocation_id,
                        result_id.get(),
                    ),
                },
            ))?;
        }
        ErAction::CancelInvocation { target, .. } => {
            ctx.do_enqueue_into_outbox(commands::NotifySignalCommand::from(NotifySignalRequest {
                invocation_id: target,
                signal: Signal::new(
                    SignalId::for_builtin_signal(BuiltInSignal::Cancel),
                    SignalResult::Void,
                ),
            }))?;
        }
        ErAction::SendSignal {
            target,
            signal_name,
            result,
            ..
        } => {
            ctx.do_enqueue_into_outbox(commands::NotifySignalCommand::from(NotifySignalRequest {
                invocation_id: target,
                signal: Signal::new(SignalId::for_name(signal_name), result),
            }))?;
        }
        ErAction::Group { actions, .. } => {
            for member in actions {
                Box::pin(apply_action(ctx, invocation_id, metadata, member)).await?;
            }
        }
    }
    Ok(())
}
