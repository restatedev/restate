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
mod attempt_state;
mod decision;
mod task;

pub(crate) use task::ErTask;

use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytestring::ByteString;
use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;

use restate_futures_util::concurrency::{Concurrency, Permit};
use restate_memory::{MemoryLease, MemoryPool, NonZeroByteCount};
use restate_service_protocol_explicit_recovery::codec::Message;
use restate_types::clock::RoughTimestamp;
use restate_types::errors::InvocationError;
use restate_types::identifiers::{DeploymentId, InvocationId};
use restate_types::invocation::{FencingToken, InvocationTarget, ResponseResult};
use restate_types::journal_events::{Event, Payload, RecordedAction, RecordedResult};
use restate_types::journal_v2::SignalResult;
use restate_types::net::partition_processor::QuerySessionObjectRpcResponse;
use restate_types::retries::RetryIter;
use restate_types::schema::invocation_target::OnMaxAttempts;
use restate_types::time::MillisSinceEpoch;
use restate_worker_api::invoker::ErAction;
use restate_worker_api::invoker::capacity::InvokerCapacity;
use restate_worker_api::resources::ReservedResources;

use crate::error::{InvokerError, RequestedErrorBehavior};
use crate::fair_channel::{self, UNMEASURED_PAYLOAD_WEIGHT, Weight};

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
    /// The attempt was shut down and nothing can wake it up: it runs again. Not a failure.
    Restart,
    Suspend {
        received_notifications: u32,
    },
    Failed(InvokerError),
}

#[derive(Debug)]
pub(crate) enum ErTaskEffect {
    /// The attempt picked its deployment and protocol version.
    AttemptStarted {
        deployment_id: DeploymentId,
        protocol_version: u16,
    },
    /// An action for the partition processor to apply: the only one it acks.
    Action(ErAction),
    /// An event of the journal of the attempt that the invoker generates.
    JournalEvent(Box<Event>),
    /// The attempt ended. Nothing follows.
    Ended(ErTaskOutput),
}

/// Task -> main loop.
#[derive(Debug)]
pub(crate) struct ErTaskMessage {
    pub invocation_id: InvocationId,
    pub fencing_token: FencingToken,
    pub effect: ErTaskEffect,
}

impl Weight for ErTaskMessage {
    fn weight(&self) -> usize {
        // Like the durable task's outputs: every event counts its inline size, and the payloads
        // the deployment controls are measured.
        size_of::<Self>() + self.effect.weight()
    }
}

impl Weight for ErTaskEffect {
    fn weight(&self) -> usize {
        match self {
            Self::Action(action) => action.weight(),
            Self::JournalEvent(event) => event.weight(),
            Self::Ended(ErTaskOutput::End(ResponseResult::Success(output))) => output.len(),
            Self::AttemptStarted { .. } | Self::Ended(_) => UNMEASURED_PAYLOAD_WEIGHT,
        }
    }
}

impl Weight for ErAction {
    fn weight(&self) -> usize {
        match self {
            Self::SetState {
                key, value, name, ..
            } => key.len() + value.len() + name.len(),
            Self::ClearState { key, name, .. } => key.len() + name.len(),
            Self::Call { request, name, .. } => request.parameter.len() + name.len(),
            Self::SendSignal {
                result: SignalResult::Success(value),
                name,
                ..
            } => value.len() + name.len(),
            Self::Group { actions, name, .. } => {
                actions.iter().map(Weight::weight).sum::<usize>() + name.len()
            }
            Self::ClearAllState { name, .. }
            | Self::Attach { name, .. }
            | Self::CancelInvocation { name, .. }
            | Self::SendSignal { name, .. } => UNMEASURED_PAYLOAD_WEIGHT + name.len(),
        }
    }
}

/// The size of what the deployment controls in a journal event the invoker generates.
impl Weight for Event {
    fn weight(&self) -> usize {
        UNMEASURED_PAYLOAD_WEIGHT
            + match self {
                Self::ActionRecorded(e) => match &e.action {
                    RecordedAction::Call { parameter, .. } => parameter.weight(),
                    _ => 0,
                },
                Self::SpanEnded(e) => e.result.weight(),
                Self::ResultReceived(e) => e.result.weight(),
                _ => 0,
            }
    }
}

impl Weight for RecordedResult {
    fn weight(&self) -> usize {
        match self {
            Self::Void => 0,
            Self::Value(payload) => payload.weight(),
            Self::Failure(failure) => failure.message().len(),
        }
    }
}

impl Weight for Payload {
    fn weight(&self) -> usize {
        match self {
            Self::Summary { .. } => 0,
            Self::Full { payload } => payload.len(),
        }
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
        self.send(ErTaskEffect::AttemptStarted {
            deployment_id,
            protocol_version,
        });
    }

    pub(crate) fn action(&self, action: ErAction) {
        self.send(ErTaskEffect::Action(action));
    }

    pub(crate) fn journal_event(&self, event: Event) {
        self.send(ErTaskEffect::JournalEvent(Box::new(event)));
    }

    pub(crate) fn ended(&self, output: ErTaskOutput) {
        self.send(ErTaskEffect::Ended(output));
    }

    /// Whether the main loop has caught up with the queued events. The task stops reading
    /// from the SDK while it hasn't.
    pub(crate) fn has_capacity(&self) -> bool {
        self.tx.has_capacity()
    }

    /// Waits until [`Self::has_capacity`]. Cancel safe.
    pub(crate) async fn capacity(&self) {
        self.tx.capacity().await
    }

    fn send(&self, effect: ErTaskEffect) {
        // The queue never closes: the main loop aborts the task when it goes away.
        self.tx.send(ErTaskMessage {
            invocation_id: self.invocation_id,
            fencing_token: self.fencing_token,
            effect,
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

/// The handler a query of a session object runs. It is in no discovery manifest, so only the
/// runtime calls it, through [`restate_worker_api::invoker::InvokerHandle::er_query`].
pub(crate) const ER_QUERY_HANDLER: &str = "__query";

/// The invoker's state of a running query of a session object.
pub(crate) struct ErQuery {
    pub reply: oneshot::Sender<QuerySessionObjectRpcResponse>,
    pub abort_handle: AbortHandle,
    pub _notifications: mpsc::UnboundedSender<ErNotification>,
    /// Released when the query ends. Its initial memory is in the task's budget.
    pub _concurrency: Permit,
}

/// What a query takes before it starts, from what the scheduler gives invocations: a slot of
/// the node's invoker concurrency, and the initial memory of an invocation.
pub(crate) struct ErQueryCapacity {
    concurrency: Concurrency,
    memory_pool: MemoryPool,
    initial_memory: NonZeroByteCount,
}

impl ErQueryCapacity {
    pub(crate) fn new(capacity: &InvokerCapacity) -> Self {
        Self {
            concurrency: capacity.concurrency.clone(),
            memory_pool: capacity.memory_pool.clone(),
            initial_memory: capacity.initial_invocation_memory,
        }
    }

    /// Both, or `None` and nothing taken: a query never waits for capacity.
    pub(crate) fn try_reserve(&mut self) -> Option<(Permit, MemoryLease)> {
        let permit = match self
            .concurrency
            .poll_acquire(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(permit) => permit,
            Poll::Pending => {
                // A pending acquisition would keep its place in the queue, and withhold the
                // permits released to it.
                self.concurrency.cancel_pending_acquire();
                return None;
            }
        };
        let memory = self
            .memory_pool
            .try_reserve(self.initial_memory.as_usize())?;
        Some((permit, memory))
    }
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
