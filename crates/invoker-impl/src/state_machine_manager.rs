// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeSet;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::{Instant, Sleep};
use tracing::trace;

use restate_platform::hash::HashMap;
use restate_types::LimitKey;
use restate_types::identifiers::InvocationId;
use restate_types::journal_v2::{CommandIndex, UnresolvedFuture};
use restate_types::sharding::KeyRange;
use restate_worker_api::invoker::{
    FencedEffect, SuspensionDemand, SuspensionResource, invocation_reader::InvocationReader,
};
use restate_worker_api::resources::UserPermitParker;

use crate::InvocationStateMachine;

/// How long an invocation must have been waiting on an await point before it is suspended
/// eagerly. Suspending costs a replay when the invocation resumes, which isn't worth it for
/// awaits that complete sooner.
const EAGER_SUSPENSION_MIN_IDLE: Duration = Duration::from_millis(200);

/// Tree of [InvocationStateMachine] held by the [Service].
///
/// Also maintains the index of invocations that can be suspended eagerly (see
/// [`SuspendableMark`](crate::invocation_state_machine::SuspendableMark)). The index is derived from the
/// state machines' suspendable marks: entries are dropped in [`Self::remove_invocation`] and
/// restored from the mark in [`Self::register_invocation`]. In-place changes of the mark go
/// through [`Self::mark_suspendable`], [`Self::clear_suspendable`] and [`Self::eager_suspend`].
///
/// An invocation is only suspended eagerly once it has been marked for at least
/// `eager_suspension_min_idle` ([`EAGER_SUSPENSION_MIN_IDLE`]): awaits that complete sooner
/// would cost a replay for little gain.
#[derive(derive_more::Debug)]
pub(super) struct InvocationStateMachineManager<SR> {
    output_tx: mpsc::Sender<FencedEffect>,
    invocation_state_machines: HashMap<InvocationId, InvocationStateMachine>,
    suspendable: SuspendableIndex,
    eager_suspension_min_idle: Duration,
    eager_suspension_timer: EagerSuspensionTimer,
    #[debug(skip)]
    permit_parker: Option<Rc<dyn UserPermitParker>>,
    _partition_key_range: KeyRange,
    storage_reader: SR,
}

impl<SR> InvocationStateMachineManager<SR> {
    /// Connects this invoker to the partition scheduler's `UserLimiter` so waiting invocations
    /// can park their per-scope/limit-key concurrency permits while keeping their stream warm.
    pub(super) fn set_permit_parker(&mut self, permit_parker: Rc<dyn UserPermitParker>) {
        self.permit_parker = Some(permit_parker);
    }
}

impl<SR> InvocationStateMachineManager<SR>
where
    SR: InvocationReader + Clone + Send + Sync + 'static,
{
    #[inline]
    pub(super) fn new(
        partition_key_range: KeyRange,
        storage_reader: SR,
        sender: mpsc::Sender<FencedEffect>,
    ) -> Self {
        Self {
            output_tx: sender,
            invocation_state_machines: Default::default(),
            suspendable: Default::default(),
            eager_suspension_min_idle: EAGER_SUSPENSION_MIN_IDLE,
            eager_suspension_timer: Default::default(),
            permit_parker: None,
            _partition_key_range: partition_key_range,
            storage_reader,
        }
    }

    /// Lets tests suspend invocations as soon as they are marked.
    #[cfg(test)]
    pub(super) fn set_eager_suspension_min_idle(&mut self, eager_suspension_min_idle: Duration) {
        self.eager_suspension_min_idle = eager_suspension_min_idle;
    }

    /// The suspensions needed by the queues blocked on each resource, that the scheduler must
    /// keep up to date for invocations to be suspended eagerly.
    pub(super) fn suspension_demand(&self) -> SuspensionDemand {
        self.suspendable.demand.clone()
    }

    #[inline]
    pub(super) fn storage_reader(&self) -> &SR {
        &self.storage_reader
    }

    #[inline]
    pub(super) fn partition_sender(&self) -> &mpsc::Sender<FencedEffect> {
        &self.output_tx
    }

    /// Mutable access to a registered state machine.
    ///
    /// Callers must not change the suspendable mark through this reference, use [`Self::mark_suspendable`]
    /// and [`Self::clear_suspendable`] instead.
    #[inline]
    pub(super) fn resolve_invocation(
        &mut self,
        invocation_id: &InvocationId,
    ) -> Option<(&mpsc::Sender<FencedEffect>, &mut InvocationStateMachine)> {
        self.invocation_state_machines
            .get_mut(invocation_id)
            .map(|ism| (&self.output_tx, ism))
    }

    /// Returns `true` if the in-flight state machine for `invocation_id` exists
    /// but represents a *different* (newer) attempt than `fencing_token`.
    ///
    /// This fences output from an aborted task that is still draining out of the
    /// task→invoker channel after the invocation has already been restarted: such
    /// output must neither mutate the new attempt's state machine nor be emitted
    /// as an effect stamped with the new attempt's epoch.
    #[inline]
    pub(super) fn is_stale_fencing_token(
        &self,
        invocation_id: &InvocationId,
        fencing_token: restate_types::invocation::FencingToken,
    ) -> bool {
        self.invocation_state_machines
            .get(invocation_id)
            .is_some_and(|ism| ism.fencing_token != fencing_token)
    }

    #[inline]
    pub(super) fn handle_for_invocation<R>(
        &mut self,
        invocation_id: &InvocationId,
        f: impl FnOnce(&mpsc::Sender<FencedEffect>, &mut InvocationStateMachine) -> R,
    ) -> Option<R> {
        if let Some((tx, ism)) = self.resolve_invocation(invocation_id) {
            Some(f(tx, ism))
        } else {
            trace!("No state machine found for invocation {invocation_id}");
            None
        }
    }

    /// Removes the state machine and its suspendable-index entries. If the state machine is
    /// registered again, its entries are restored from its suspendable mark.
    #[inline]
    pub(super) fn remove_invocation(
        &mut self,
        invocation_id: &InvocationId,
    ) -> Option<(&mpsc::Sender<FencedEffect>, &SR, InvocationStateMachine)> {
        let ism = self.invocation_state_machines.remove(invocation_id)?;
        if let Some(seq) = ism.suspendable_seq() {
            self.suspendable
                .remove(&suspension_resources(&ism), seq, *invocation_id);
        }
        Some((&self.output_tx, &self.storage_reader, ism))
    }

    #[inline]
    pub(super) fn remove_all(&mut self) -> HashMap<InvocationId, InvocationStateMachine> {
        self.suspendable.clear();
        std::mem::take(&mut self.invocation_state_machines)
    }

    #[inline]
    pub(super) fn register_invocation(&mut self, id: InvocationId, ism: InvocationStateMachine) {
        if let Some(old) = self.invocation_state_machines.remove(&id)
            && let Some(seq) = old.suspendable_seq()
        {
            self.suspendable
                .remove(&suspension_resources(&old), seq, id);
        }
        if let Some(seq) = ism.suspendable_seq() {
            self.suspendable
                .insert(&suspension_resources(&ism), seq, id);
        }
        self.invocation_state_machines.insert(id, ism);
    }

    /// Marks the invocation as suspendable, after the SDK reported that user code is blocked on
    /// an await point. If a queue blocked on a resource the invocation holds needs a
    /// suspension and the invocation has been idle for `eager_suspension_min_idle`, it is told to
    /// suspend right away instead. If it hasn't been idle for that long yet, the eager
    /// suspension timer is armed for when it will have been.
    pub(super) fn mark_suspendable(
        &mut self,
        invocation_id: &InvocationId,
        awaiting_on: &UnresolvedFuture,
    ) -> MarkSuspendableOutcome {
        let Some(ism) = self.invocation_state_machines.get_mut(invocation_id) else {
            return MarkSuspendableOutcome::NotEligible;
        };
        let previous_seq = ism.suspendable_seq();
        let now = Instant::now();
        let Some(mark) = ism.try_mark_suspendable(self.suspendable.next_seq, now, awaiting_on)
        else {
            // The latest report supersedes any earlier mark, even if it is already outdated.
            if let Some(seq) = ism.clear_suspendable_mark() {
                self.suspendable
                    .remove(&suspension_resources(ism), seq, *invocation_id);
            }
            return MarkSuspendableOutcome::NotEligible;
        };
        let seq = mark.seq;
        if previous_seq.is_some() && !self.suspendable.demand.has_waiters() {
            // Still marked and no queue is blocked: nothing changes.
            return MarkSuspendableOutcome::Marked;
        }
        let resources = suspension_resources(ism);
        if self.suspendable.needs_suspension(&resources) {
            let eligible_at = mark.since + self.eager_suspension_min_idle;
            if eligible_at <= now {
                if previous_seq.is_some() {
                    self.suspendable.remove(&resources, seq, *invocation_id);
                }
                return if self.suspendable.suspend(ism, resources) {
                    MarkSuspendableOutcome::SuspensionRequested
                } else {
                    MarkSuspendableOutcome::NotEligible
                };
            }
            self.eager_suspension_timer.arm(eligible_at);
        }
        if previous_seq.is_none() {
            self.suspendable.next_seq += 1;
            self.suspendable.insert(&resources, seq, *invocation_id);
        }
        MarkSuspendableOutcome::Marked
    }

    /// Clears the suspendable mark of the invocation, e.g. because the SDK made progress.
    pub(super) fn clear_suspendable(&mut self, invocation_id: &InvocationId) {
        if let Some(ism) = self.invocation_state_machines.get_mut(invocation_id)
            && let Some(seq) = ism.clear_suspendable_mark()
        {
            self.suspendable
                .remove(&suspension_resources(ism), seq, *invocation_id);
        }
    }

    /// Parks the invocation's per-scope/limit-key concurrency permit back into the scheduler's
    /// `UserLimiter` while the SDK is blocked on an await point with its stream kept warm.
    ///
    /// Keeps the suspendable index consistent: once parked, the invocation is no longer indexed
    /// under `LimitKeyConcurrency` (it already released that slot) and remains indexed only
    /// under `InvokerConcurrency` so node-wide stream limits can still eagerly suspend it.
    pub(super) fn park_limit_key_permit(
        &mut self,
        invocation_id: &InvocationId,
        awaiting_on: &UnresolvedFuture,
    ) -> bool {
        let Some(parker) = &self.permit_parker else {
            return false;
        };
        let Some(ism) = self.invocation_state_machines.get_mut(invocation_id) else {
            return false;
        };
        if !ism.can_park_limit_key_permit(awaiting_on) {
            return false;
        }
        let existing_seq = ism.suspendable_seq();
        if let Some(seq) = existing_seq {
            self.suspendable
                .remove(&suspension_resources(ism), seq, *invocation_id);
        }
        let Some((scope, limit_key)) = ism.park_limit_key_permit_unchecked() else {
            if let Some(seq) = existing_seq {
                self.suspendable
                    .insert(&suspension_resources(ism), seq, *invocation_id);
            }
            return false;
        };
        parker.park_limit_key_permit(&scope, &limit_key);
        if let Some(seq) = existing_seq {
            self.suspendable
                .insert(&suspension_resources(ism), seq, *invocation_id);
        }
        true
    }

    /// Ensures the invocation holds its `LimitKeyConcurrency` permit before resuming execution.
    ///
    /// - If the permit is not parked, returns `true`.
    /// - If parked and the scheduler's `UserLimiter` currently has headroom, synchronously
    ///   re-acquires the permit on the warm stream and returns `true`.
    /// - If parked and the concurrency limit is currently full, closes `notifications_tx` so
    ///   the SDK suspends cleanly and re-enters the vqueue, returning `false`.
    pub(super) fn ensure_limit_key_permit_or_suspend(
        &mut self,
        invocation_id: &InvocationId,
    ) -> bool {
        let Some(ism) = self.invocation_state_machines.get_mut(invocation_id) else {
            return true;
        };
        let Some((scope, limit_key)) = ism
            .parked_limit_key_permit()
            .map(|(scope, limit_key)| (scope.clone(), limit_key.clone()))
        else {
            return true;
        };
        let reacquired = self
            .permit_parker
            .as_ref()
            .is_some_and(|parker| parker.try_reacquire_limit_key_permit(&scope, &limit_key));
        let existing_seq = ism.suspendable_seq();
        if let Some(seq) = existing_seq {
            self.suspendable
                .remove(&suspension_resources(ism), seq, *invocation_id);
        }
        if reacquired {
            ism.restore_parked_limit_key_permit();
            if let Some(seq) = existing_seq {
                self.suspendable
                    .insert(&suspension_resources(ism), seq, *invocation_id);
            }
            true
        } else {
            ism.close_for_suspension();
            false
        }
    }

    /// Whether `notify_stored_ack(command_index)` will forward a `CommandAck` to the SDK.
    pub(super) fn needs_command_ack(
        &self,
        invocation_id: &InvocationId,
        command_index: CommandIndex,
    ) -> bool {
        self.invocation_state_machines
            .get(invocation_id)
            .is_some_and(|ism| ism.needs_command_ack(command_index))
    }

    /// Whether the current attempt of the invocation was told to suspend eagerly.
    pub(super) fn requested_eager_suspension(&self, invocation_id: &InvocationId) -> bool {
        self.invocation_state_machines
            .get(invocation_id)
            .is_some_and(|ism| ism.requested_eager_suspension())
    }

    /// The invocation was told to suspend eagerly but its attempt failed, so its suspension is
    /// not in progress anymore. If it is still registered, it keeps its permit: the suspension
    /// is needed again under each resource it holds. Returns those resources.
    pub(super) fn restore_suspension_demand(
        &self,
        invocation_id: &InvocationId,
    ) -> SuspensionResources {
        let resources = self
            .invocation_state_machines
            .get(invocation_id)
            .map_or_else(Default::default, suspension_resources);
        for resource in resources.iter().flatten() {
            self.suspendable.demand.suspension_failed(resource);
        }
        resources
    }

    /// If a queue blocked on `resource` needs a suspension, picks the invocation that has been
    /// marked suspendable for the longest time among those whose suspension releases
    /// `resource`, and closes its notification channel so that it suspends. If that invocation
    /// hasn't been idle for `eager_suspension_min_idle` yet, none has: the eager suspension
    /// timer is armed for when it will have been.
    pub(super) fn eager_suspend(&mut self, resource: &SuspensionResource) -> Option<InvocationId> {
        loop {
            if self.suspendable.demand.suspensions_needed(resource) == 0 {
                return None;
            }
            let (seq, invocation_id) = self.suspendable.first(resource)?;
            let ism = self
                .invocation_state_machines
                .get_mut(&invocation_id)
                .filter(|ism| ism.suspendable_seq() == Some(seq));
            debug_assert!(ism.is_some(), "stale entry in the suspendable index");
            let Some(ism) = ism else {
                self.suspendable.remove_from(resource, seq, invocation_id);
                continue;
            };
            if let Some(mark) = ism.suspendable_mark() {
                let eligible_at = mark.since + self.eager_suspension_min_idle;
                if eligible_at > Instant::now() {
                    self.eager_suspension_timer.arm(eligible_at);
                    return None;
                }
            }
            let resources = suspension_resources(ism);
            self.suspendable.remove(&resources, seq, invocation_id);
            if self.suspendable.suspend(ism, resources) {
                return Some(invocation_id);
            }
        }
    }

    /// The resources on which blocked queues still need suspensions and that some marked
    /// invocation holds.
    pub(super) fn resources_needing_suspension(&self) -> Vec<SuspensionResource> {
        self.suspendable
            .sets
            .keys()
            .filter(|resource| self.suspendable.demand.suspensions_needed(resource) > 0)
            .cloned()
            .collect()
    }

    /// Completes when the eager suspension timer fires: marked invocations may have been idle for
    /// `eager_suspension_min_idle` by then. Cancel safe; pending forever while it is not armed.
    pub(super) async fn eager_suspension_timer_fired(&mut self) {
        self.eager_suspension_timer.fired().await
    }
}

/// Fires at the earliest time a marked invocation becomes eligible for an eager suspension
/// that blocked queues need. The sleep is created on first use, as it needs a runtime.
#[derive(Debug, Default)]
struct EagerSuspensionTimer {
    sleep: Option<Pin<Box<Sleep>>>,
    armed: bool,
}

impl EagerSuspensionTimer {
    fn arm(&mut self, at: Instant) {
        match &mut self.sleep {
            Some(sleep) if self.armed && sleep.deadline() <= at => {}
            Some(sleep) => sleep.as_mut().reset(at),
            None => self.sleep = Some(Box::pin(tokio::time::sleep_until(at))),
        }
        self.armed = true;
    }

    async fn fired(&mut self) {
        match &mut self.sleep {
            Some(sleep) if self.armed => {
                sleep.as_mut().await;
                self.armed = false;
            }
            _ => std::future::pending().await,
        }
    }
}

/// What [`InvocationStateMachineManager::mark_suspendable`] did with an invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MarkSuspendableOutcome {
    /// The invocation is marked suspendable.
    Marked,
    /// A blocked queue needed a suspension: the invocation was told to suspend.
    SuspensionRequested,
    /// The invocation cannot be suspended eagerly now.
    NotEligible,
}

pub(super) type SuspensionResources = [Option<SuspensionResource>; 4];

/// An eager suspension the invoker started. It counts as in progress under each of its
/// resources until the attempt that holds this is dropped.
pub(super) struct SuspensionInProgress {
    demand: SuspensionDemand,
    resources: SuspensionResources,
}

impl SuspensionInProgress {
    fn start(demand: SuspensionDemand, resources: SuspensionResources) -> Self {
        for resource in resources.iter().flatten() {
            demand.suspension_started(resource);
        }
        Self { demand, resources }
    }
}

impl Drop for SuspensionInProgress {
    fn drop(&mut self) {
        for resource in self.resources.iter().flatten() {
            self.demand.suspension_ended(resource);
        }
    }
}

/// The resources that suspending an invocation frees capacity for: the node slot, plus one
/// resource per prefix of its limit-key permit, because releasing a permit frees capacity on
/// every level of its path.
fn suspension_resources(ism: &InvocationStateMachine) -> SuspensionResources {
    let mut resources = [
        Some(SuspensionResource::InvokerConcurrency),
        None,
        None,
        None,
    ];
    if let Some((scope, limit_key)) = ism.limit_key_permit() {
        let resource = |limit_key| {
            Some(SuspensionResource::LimitKeyConcurrency {
                scope: scope.clone(),
                limit_key,
            })
        };
        resources[1] = resource(LimitKey::None);
        if let Some(l1) = limit_key.level1() {
            resources[2] = resource(LimitKey::L1(l1.clone()));
        }
        if limit_key.level2().is_some() {
            resources[3] = resource(limit_key.clone());
        }
    }
    resources
}

/// Index of the invocations marked suspendable, ordered by the time they were marked (oldest
/// first) under each of their [`suspension_resources`].
#[derive(Debug, Default)]
struct SuspendableIndex {
    next_seq: u64,
    sets: HashMap<SuspensionResource, BTreeSet<(u64, InvocationId)>>,
    /// Per resource, the suspensions needed by the queues blocked on it.
    demand: SuspensionDemand,
}

impl SuspendableIndex {
    /// Tells an invocation that is not in the marked sets (anymore) to suspend. Its suspension
    /// counts under each of its `resources`, as releasing its permits frees capacity on all of
    /// them. Returns `false` if its task no longer reads notifications.
    fn suspend(
        &mut self,
        ism: &mut InvocationStateMachine,
        resources: SuspensionResources,
    ) -> bool {
        ism.clear_suspendable_mark();
        ism.notify_eager_suspend(|| SuspensionInProgress::start(self.demand.clone(), resources))
    }

    /// Whether a queue blocked on one of `resources` needs a suspension.
    fn needs_suspension(&self, resources: &SuspensionResources) -> bool {
        self.demand.has_waiters()
            && resources
                .iter()
                .flatten()
                .any(|resource| self.demand.suspensions_needed(resource) > 0)
    }

    fn insert(&mut self, resources: &SuspensionResources, seq: u64, invocation_id: InvocationId) {
        for resource in resources.iter().flatten() {
            if let Some(set) = self.sets.get_mut(resource) {
                set.insert((seq, invocation_id));
            } else {
                self.sets
                    .insert(resource.clone(), BTreeSet::from([(seq, invocation_id)]));
            }
        }
    }

    fn remove(&mut self, resources: &SuspensionResources, seq: u64, invocation_id: InvocationId) {
        for resource in resources.iter().flatten() {
            self.remove_from(resource, seq, invocation_id);
        }
    }

    fn remove_from(
        &mut self,
        resource: &SuspensionResource,
        seq: u64,
        invocation_id: InvocationId,
    ) {
        if let Some(set) = self.sets.get_mut(resource) {
            set.remove(&(seq, invocation_id));
            if set.is_empty() {
                self.sets.remove(resource);
            }
        }
    }

    fn first(&self, resource: &SuspensionResource) -> Option<(u64, InvocationId)> {
        self.sets.get(resource)?.first().copied()
    }

    /// Forgets every invocation.
    fn clear(&mut self) {
        self.sets.clear();
    }
}
