// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cell::RefCell;
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::rc::Rc;

use bytes::Bytes;
use restate_errors::NotRunningError;
use tokio::sync::oneshot;

use restate_limiter::Level;
use restate_types::identifiers::{EntryIndex, InvocationId, ServiceId};
use restate_types::invocation::{FencingToken, InvocationTarget, ResponseResult};
use restate_types::journal_v2::{CommandIndex, NotificationId, SignalId};
use restate_types::net::partition_processor::QuerySessionObjectRpcResponse;
use restate_types::vqueues::VQueueId;
use restate_types::{LimitKey, Scope};
use restate_util_string::ReString;

use crate::ResourceKind;
use crate::resources::ReservedResources;

/// A resource blocked vqueues wait for, that the invoker frees by eagerly suspending a waiting
/// invocation that holds it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SuspensionResource {
    /// The node-wide invoker concurrency limit. Any invocation of this partition frees it.
    InvokerConcurrency,
    /// A scope/limit-key concurrency rule. Only invocations whose limit-key permit lies
    /// under `limit_key` (in `scope`) free it. `limit_key` is already truncated to the
    /// level at which the waiter is blocked.
    LimitKeyConcurrency {
        scope: Scope,
        limit_key: LimitKey<ReString>,
    },
}

impl SuspensionResource {
    /// Maps the resource a queue is blocked on to a suspension resource. Returns `None` for
    /// resources that suspending an invocation does not release (locks are held across
    /// suspensions) or that are not tied to an invocation (throttling, memory).
    pub fn from_blocked(resource: &ResourceKind) -> Option<Self> {
        match resource {
            ResourceKind::InvokerConcurrency => Some(Self::InvokerConcurrency),
            ResourceKind::LimitKeyConcurrency {
                scope,
                limit_key,
                blocked_level,
                ..
            } => {
                let limit_key = match blocked_level {
                    Level::Scope => LimitKey::None,
                    Level::Level1 => LimitKey::L1(limit_key.level1()?.clone()),
                    Level::Level2 => limit_key.clone(),
                };
                Some(Self::LimitKeyConcurrency {
                    scope: scope.clone(),
                    limit_key,
                })
            }
            ResourceKind::Lock { .. }
            | ResourceKind::InvokerThrottling { .. }
            | ResourceKind::InvokerMemory
            | ResourceKind::DeploymentConcurrency => None,
        }
    }
}

/// The eager suspensions that blocked vqueues need, per [`SuspensionResource`].
///
/// A vqueue needs one suspension each time it joins the wait-list of a resource, until an
/// invocation that holds the resource is told to suspend or the vqueue leaves the wait-list.
/// A partition's scheduler records the joins and leaves, and the partition's invoker records
/// the suspensions it starts and when they end. Both run on the partition processor's runtime,
/// so they share it without synchronization.
///
/// Nothing pairs a vqueue with a suspension, there are only counts. When a vqueue leaves, the
/// ones that still wait are assumed to get the permits of the suspensions in progress first.
/// Three things stay imprecise, and all err on the side of suspending:
/// - A suspension only counts as in progress under a resource if vqueues waited for that
///   resource when it started. One invocation more than needed may then be suspended.
/// - A suspension stops counting when its attempt ends, which is before the scheduler handles
///   the permit it released. If another vqueue leaves the wait-list in between, one invocation
///   more than needed may be suspended.
/// - The permit a suspension releases may go to a vqueue that is not in the wait-list. The
///   vqueue the suspension was started for then needs another one, which it gets when it joins
///   the wait-list again.
#[derive(Debug, Clone, Default)]
pub struct SuspensionDemand(Rc<RefCell<HashMap<SuspensionResource, ResourceDemand>>>);

#[derive(Debug)]
struct ResourceDemand {
    /// The vqueues in the wait-list of the resource.
    waiters: usize,
    /// How many suspensions the invoker still has to start for them. Never more than
    /// `waiters`.
    suspensions_needed: usize,
    /// The suspensions the invoker started whose attempt has not ended yet. Each of them
    /// serves one waiter once its permit is released. Only used to cap `suspensions_needed`,
    /// which never goes up because a suspension ended.
    suspensions_in_progress: usize,
}

impl SuspensionDemand {
    /// Sets the number of vqueues in the wait-list of `resource`. Each vqueue that joined it
    /// needs a suspension. After a vqueue left it, no more suspensions are needed than vqueues
    /// still wait without a suspension in progress to serve them.
    pub fn set_waiters(&self, resource: &SuspensionResource, waiters: usize) {
        let mut demands = self.0.borrow_mut();
        if waiters == 0 {
            demands.remove(resource);
        } else if let Some(demand) = demands.get_mut(resource) {
            if waiters > demand.waiters {
                demand.suspensions_needed += waiters - demand.waiters;
            } else {
                demand.suspensions_needed = demand
                    .suspensions_needed
                    .min(waiters.saturating_sub(demand.suspensions_in_progress));
            }
            demand.waiters = waiters;
        } else {
            demands.insert(
                resource.clone(),
                ResourceDemand {
                    waiters,
                    suspensions_needed: waiters,
                    suspensions_in_progress: 0,
                },
            );
        }
    }

    /// The number of suspensions the vqueues blocked on `resource` still need.
    pub fn suspensions_needed(&self, resource: &SuspensionResource) -> usize {
        self.0
            .borrow()
            .get(resource)
            .map_or(0, |demand| demand.suspensions_needed)
    }

    /// Whether a vqueue is blocked on any resource.
    pub fn has_waiters(&self) -> bool {
        !self.0.borrow().is_empty()
    }

    /// An invocation that holds `resource` was told to suspend: one suspension less is needed,
    /// and one more is in progress until [`Self::suspension_ended`] is called for its attempt.
    pub fn suspension_started(&self, resource: &SuspensionResource) {
        if let Some(demand) = self.0.borrow_mut().get_mut(resource) {
            demand.suspensions_needed = demand.suspensions_needed.saturating_sub(1);
            demand.suspensions_in_progress += 1;
        }
    }

    /// The attempt of a suspension in progress ended, whether or not it released `resource`.
    pub fn suspension_ended(&self, resource: &SuspensionResource) {
        if let Some(demand) = self.0.borrow_mut().get_mut(resource) {
            demand.suspensions_in_progress = demand.suspensions_in_progress.saturating_sub(1);
        }
    }

    /// A suspension ended without releasing `resource`: it is needed again, unless every vqueue
    /// that still waits has a suspension in progress to serve it.
    pub fn suspension_failed(&self, resource: &SuspensionResource) {
        if let Some(demand) = self.0.borrow_mut().get_mut(resource)
            && demand.suspensions_needed + demand.suspensions_in_progress < demand.waiters
        {
            demand.suspensions_needed += 1;
        }
    }
}

pub trait InvokerHandle {
    #[allow(clippy::too_many_arguments)]
    fn vqueue_invoke(
        &mut self,
        qid: VQueueId,
        permit: ReservedResources,
        invocation_id: InvocationId,
        fencing_token: FencingToken,
        invocation_target: InvocationTarget,
        limit_key: LimitKey<ReString>,
        idempotency_key: Option<ReString>,
        // `Some` for an invocation on the explicit recovery family: the number of the attempt.
        explicit_recovery_attempt: Option<NonZeroU32>,
    ) -> Result<(), NotRunningError>;

    fn notify_notification(
        &mut self,
        invocation_id: InvocationId,
        entry_index: EntryIndex,
        notification_id: NotificationId,
    ) -> Result<(), NotRunningError>;

    fn pause_invocation(&mut self, invocation_id: InvocationId) -> Result<(), NotRunningError>;

    fn notify_stored_command_ack(
        &mut self,
        invocation_id: InvocationId,
        command_index: CommandIndex,
    ) -> Result<(), NotRunningError>;

    fn abort_all(&mut self) -> Result<(), NotRunningError>;

    // -- Explicit recovery protocol family. These reach the running attempt of `invocation_id`,
    // and are dropped when none runs.

    /// The ack of an `ErAction`: one more is applied, the next one in the order the attempt
    /// proposed them. The attempt waits for it before it tells the SDK that the action is
    /// applied, and before it serves a read that came after it.
    fn notify_er_applied(&mut self, invocation_id: InvocationId) -> Result<(), NotRunningError>;

    /// The result of an action of the attempt
    fn notify_er_result(
        &mut self,
        invocation_id: InvocationId,
        result_id: u32,
        result: ResponseResult,
    ) -> Result<(), NotRunningError>;

    /// The invocation received a signal: the cancel signal, or a signal by name, the `index`-th
    /// with that name (`index` is not used for the cancel signal). The value of a signal by name
    /// is not sent: it is stored, and the invoker reads it with
    /// `InvocationReader::read_er_signal_budgeted` if the attempt waits for it.
    fn notify_er_signal(
        &mut self,
        invocation_id: InvocationId,
        signal_id: SignalId,
        index: u32,
    ) -> Result<(), NotRunningError>;

    /// Runs a query on the state of the session object `service_id`: an attempt of its hidden
    /// `__query` handler with `input`, which is not an invocation. Nothing of it reaches the
    /// partition processor: the answer goes to `reply`, which is dropped if the invoker stops
    /// before it. The attempt takes an invoker concurrency slot and its initial memory, or is
    /// answered `Busy` at once; it is never retried, and it fails if the SDK changes anything.
    fn er_query(
        &mut self,
        service_id: ServiceId,
        input: Bytes,
        reply: oneshot::Sender<QuerySessionObjectRpcResponse>,
    ) -> Result<(), NotRunningError>;

    /// Aborts the running task for `invocation_id`.
    ///
    /// Stale effects from a previous attempt are fenced at write time by the leader's in-memory
    /// fencing-token map: it is used to terminate an invocation, pause it, or clean up an orphaned
    /// task.
    fn abort_invocation(&mut self, invocation_id: InvocationId) -> Result<(), NotRunningError>;

    /// Tells the invoker that a vqueue got blocked on `resource`. For each suspension the
    /// vqueues blocked on it need (see [`SuspensionDemand`]), the invoker suspends one
    /// in-flight invocation that is waiting on an await point and holds `resource`, as if its
    /// inactivity timeout had fired.
    ///
    /// What it cannot serve now is served when an invocation reaches an await point, as long
    /// as the vqueues are still blocked.
    fn check_suspension_demand(
        &mut self,
        resource: SuspensionResource,
    ) -> Result<(), NotRunningError>;
}
