// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The invoker side of the explicit recovery protocol family: a task and a state machine per
//! attempt, kept apart from the durable execution ones.

mod actions;
mod book;
mod decision;
mod runner;
mod task;

pub(crate) use task::ErTask;

use std::rc::Rc;
use std::time::Duration;

use bytestring::ByteString;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use restate_memory::NonZeroByteCount;
use restate_service_protocol_explicit_recovery::codec::Message;
use restate_types::clock::RoughTimestamp;
use restate_types::errors::InvocationError;
use restate_types::identifiers::{DeploymentId, InvocationId};
use restate_types::invocation::{FencingToken, InvocationTarget, ResponseResult};
use restate_types::journal_events::raw::RawEvent;
use restate_types::journal_events::{Event, Payload, RecordedAction, RecordedResult};
use restate_types::journal_v2::SignalResult;
use restate_types::retries::RetryIter;
use restate_types::schema::invocation_target::OnMaxAttempts;
use restate_types::time::MillisSinceEpoch;
use restate_worker_api::invoker::{Effect, EffectKind, ErAction};
use restate_worker_api::resources::ReservedResources;

use crate::error::{InvokerError, RequestedErrorBehavior};
use crate::fair_channel;

/// Restarts in a row of attempts that applied no action, after which the next one is reported
/// as a failure (D63).
pub(crate) const MAX_IDLE_RESTARTS: u32 = 3;

/// What the SDK's side of the stream yields.
#[derive(Debug)]
pub(crate) enum InputItem {
    Headers(http::response::Parts),
    Message(Message),
    /// Bytes of a message that is not complete yet.
    Partial,
}

/// What the partition processor tells a running attempt. Main loop -> task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ErNotification {
    /// One more action of the attempt is applied: the next in the order proposed.
    Applied,
    /// The result of an action of the attempt: a callee's answer, or an attach's.
    Result {
        result_id: u32,
        result: ResponseResult,
    },
    /// The invocation received a signal by name. Its value is read from storage.
    Signal { name: ByteString, index: u32 },
    /// The invocation received the cancel signal.
    Cancel,
}

/// How an attempt ended, as the task sees it.
#[derive(Debug)]
pub(crate) enum ErTaskOutput {
    End(ResponseResult),
    /// `idle`: the attempt proposed no action, and was shut down under a rule that may be idle.
    Restart {
        idle: bool,
    },
    Suspend {
        received_notifications: u32,
    },
    Failed(InvokerError),
}

#[derive(Debug)]
pub(crate) enum ErTaskEvent {
    /// A non-terminal effect: the attempt start, an action, a journal event. `payload_weight`
    /// is the size of what the deployment controls in it.
    Effect {
        effect: Box<Effect>,
        payload_weight: usize,
    },
    Terminal(ErTaskOutput),
}

/// Task -> main loop.
#[derive(Debug)]
pub(crate) struct ErTaskMessage {
    pub invocation_id: InvocationId,
    pub fencing_token: FencingToken,
    pub event: ErTaskEvent,
}

/// Rough weight of the heap allocations of events whose payload isn't measured.
const UNMEASURED_PAYLOAD_WEIGHT: usize = 64;

impl fair_channel::Weight for ErTaskMessage {
    fn weight(&self) -> usize {
        // Like the durable task's outputs: every event counts its inline size, and the payloads
        // the deployment controls are measured.
        size_of::<Self>()
            + match &self.event {
                ErTaskEvent::Effect { payload_weight, .. } => *payload_weight,
                ErTaskEvent::Terminal(ErTaskOutput::End(ResponseResult::Success(output))) => {
                    output.len()
                }
                ErTaskEvent::Terminal(_) => UNMEASURED_PAYLOAD_WEIGHT,
            }
    }
}

fn action_weight(action: &ErAction) -> usize {
    match action {
        ErAction::SetState {
            key, value, name, ..
        } => key.len() + value.len() + name.len(),
        ErAction::ClearState { key, name, .. } => key.len() + name.len(),
        ErAction::Call { request, name, .. } => request.parameter.len() + name.len(),
        ErAction::SendSignal {
            result: SignalResult::Success(value),
            name,
            ..
        } => value.len() + name.len(),
        ErAction::Group { actions, name, .. } => {
            actions.iter().map(action_weight).sum::<usize>() + name.len()
        }
        ErAction::ClearAllState { name, .. }
        | ErAction::Attach { name, .. }
        | ErAction::CancelInvocation { name, .. }
        | ErAction::SendSignal { name, .. } => UNMEASURED_PAYLOAD_WEIGHT + name.len(),
    }
}

fn payload_weight(payload: &Payload) -> usize {
    match payload {
        Payload::Summary { .. } => 0,
        Payload::Full { payload } => payload.len(),
    }
}

fn result_weight(result: &RecordedResult) -> usize {
    match result {
        RecordedResult::Void => 0,
        RecordedResult::Value(payload) => payload_weight(payload),
        RecordedResult::Failure(failure) => failure.message().len(),
    }
}

/// The size of what the deployment controls in a journal event the invoker generates.
fn event_weight(event: &Event) -> usize {
    UNMEASURED_PAYLOAD_WEIGHT
        + match event {
            Event::ActionRecorded(e) => match &e.action {
                RecordedAction::Call { parameter, .. } => payload_weight(parameter),
                _ => 0,
            },
            Event::SpanEnded(e) => result_weight(&e.result),
            Event::ResultReceived(e) => result_weight(&e.result),
            _ => 0,
        }
}

/// Sends the task's events to the invoker's main loop, through the attempt's bounded queue.
#[derive(Clone)]
pub(crate) struct EffectSink {
    pub tx: Rc<fair_channel::Sender<ErTaskMessage>>,
    pub invocation_id: InvocationId,
    pub fencing_token: FencingToken,
}

impl EffectSink {
    pub(crate) fn attempt_started(&self, deployment_id: DeploymentId, protocol_version: u16) {
        self.effect(
            EffectKind::ErAttemptStarted {
                deployment_id,
                protocol_version,
            },
            UNMEASURED_PAYLOAD_WEIGHT,
        );
    }

    /// An action for the partition processor to apply: the only effect it acks.
    pub(crate) fn action(&self, action: ErAction) {
        let payload_weight = action_weight(&action);
        self.effect(EffectKind::ErAction { action }, payload_weight);
    }

    /// An event of the journal of the attempt that the invoker generates. Not acked.
    pub(crate) fn journal_event(&self, event: Event) {
        let payload_weight = event_weight(&event);
        self.effect(
            EffectKind::JournalEvent {
                event: RawEvent::from(event),
            },
            payload_weight,
        );
    }

    fn effect(&self, kind: EffectKind, payload_weight: usize) {
        self.send(ErTaskEvent::Effect {
            effect: Box::new(Effect {
                invocation_id: self.invocation_id,
                kind,
            }),
            payload_weight,
        });
    }

    pub(crate) fn terminal(&self, output: ErTaskOutput) {
        self.send(ErTaskEvent::Terminal(output));
    }

    /// Whether the main loop has caught up with the queued events. The runner stops reading
    /// from the SDK while it hasn't.
    pub(crate) fn has_capacity(&self) -> bool {
        self.tx.has_capacity()
    }

    /// Waits until [`Self::has_capacity`]. Cancel safe.
    pub(crate) async fn capacity(&self) {
        self.tx.capacity().await
    }

    fn send(&self, event: ErTaskEvent) {
        // The queue never closes: the main loop aborts the task when it goes away.
        self.tx.send(ErTaskMessage {
            invocation_id: self.invocation_id,
            fencing_token: self.fencing_token,
            event,
        })
    }
}

/// What to do with an invocation whose attempt failed.
#[derive(Debug, Clone)]
pub(crate) enum FailureOutcome {
    /// Start a new attempt, not before `resume_at`, with this many consecutive failures.
    Retry {
        resume_at: Option<RoughTimestamp>,
        retry_attempts: u32,
    },
    Pause,
    Fail(InvocationError),
    /// The global memory pool is exhausted: yield, so that the scheduler runs the invocation
    /// again once `needed` is available.
    YieldForMemory {
        needed: NonZeroByteCount,
    },
}

/// The invoker's state of a running attempt.
pub(crate) struct ErInvocationStateMachine {
    pub _permit: ReservedResources,
    pub fencing_token: FencingToken,
    pub invocation_target: InvocationTarget,
    pub attempt: u32,
    pub retry_iter: RetryIter<'static>,
    pub on_max_attempts: OnMaxAttempts,
    pub notifications_tx: mpsc::UnboundedSender<ErNotification>,
    pub abort_handle: AbortHandle,
}

impl ErInvocationStateMachine {
    /// What to do with the invocation after the attempt failed with `error`. Every retry goes
    /// through the scheduler, with any delay.
    pub(crate) fn on_task_error(&mut self, error: &InvokerError) -> FailureOutcome {
        if let InvokerError::OutOfMemory(oom) = error
            && oom.kind == restate_memory::OutOfMemoryKind::PoolExhausted
        {
            // Not a failure of the attempt: freeing the slot lets others return their memory.
            return FailureOutcome::YieldForMemory { needed: oom.needed };
        }
        let override_delay = match error.requested_error_behavior() {
            RequestedErrorBehavior::Pause => return FailureOutcome::Pause,
            RequestedErrorBehavior::Fail => return FailureOutcome::Fail(from_invoker(error)),
            RequestedErrorBehavior::Retry => None,
            RequestedErrorBehavior::RetryWithIntervalOverride(delay) => Some(delay),
        };
        if error.is_transient()
            && let Some(delay) = override_delay.or_else(|| self.retry_iter.next())
        {
            return FailureOutcome::Retry {
                resume_at: resume_at(delay),
                retry_attempts: u32::try_from(self.retry_iter.attempts()).unwrap_or(u32::MAX),
            };
        }
        match self.on_max_attempts {
            OnMaxAttempts::Pause => FailureOutcome::Pause,
            OnMaxAttempts::Kill => FailureOutcome::Fail(from_invoker(error)),
        }
    }
}

fn resume_at(delay: Duration) -> Option<RoughTimestamp> {
    (!delay.is_zero())
        .then(|| RoughTimestamp::from_unix_millis_ceil(MillisSinceEpoch::now() + delay))
}

fn from_invoker(error: &InvokerError) -> InvocationError {
    match error {
        InvokerError::SdkV2(sdk) => (*sdk.error).clone(),
        other => InvocationError::internal(other.to_string()),
    }
}
