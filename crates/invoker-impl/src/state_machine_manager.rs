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

use tokio::sync::mpsc;
use tracing::trace;

use restate_platform::hash::HashMap;
use restate_types::LimitKey;
use restate_types::identifiers::InvocationId;
use restate_types::sharding::KeyRange;
use restate_worker_api::invoker::{
    FencedEffect, SuspensionDemand, SuspensionResource, invocation_reader::InvocationReader,
};

use crate::InvocationStateMachine;

/// Tree of [InvocationStateMachine] held by the [Service].
///
/// Also maintains the index of invocations that can be suspended eagerly (see
/// [`SuspendableMark`](crate::invocation_state_machine::SuspendableMark)). The index is derived from the
/// state machines' suspendable marks: entries are dropped in [`Self::remove_invocation`] and
/// restored from the mark in [`Self::register_invocation`]. In-place changes of the mark go
/// through [`Self::mark_suspendable`], [`Self::clear_suspendable`] and [`Self::eager_suspend`].
#[derive(Debug)]
pub(super) struct InvocationStateMachineManager<SR> {
    output_tx: mpsc::Sender<FencedEffect>,
    invocation_state_machines: HashMap<InvocationId, InvocationStateMachine>,
    suspendable: SuspendableIndex,
    _partition_key_range: KeyRange,
    storage_reader: SR,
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
            _partition_key_range: partition_key_range,
            storage_reader,
        }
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
    /// suspension, the invocation is told to suspend right away instead.
    pub(super) fn mark_suspendable(
        &mut self,
        invocation_id: &InvocationId,
    ) -> MarkSuspendableOutcome {
        let Some(ism) = self.invocation_state_machines.get_mut(invocation_id) else {
            return MarkSuspendableOutcome::NotEligible;
        };
        let previous_seq = ism.suspendable_seq();
        let Some(seq) = ism.try_mark_suspendable(self.suspendable.next_seq) else {
            // Not eligible (anymore), e.g. its task stopped reading notifications.
            if let Some(seq) = ism.clear_suspendable_mark() {
                self.suspendable
                    .remove(&suspension_resources(ism), seq, *invocation_id);
            }
            return MarkSuspendableOutcome::NotEligible;
        };
        if previous_seq.is_some() && !self.suspendable.demand.has_waiters() {
            // Still marked and no queue is blocked: nothing changes.
            return MarkSuspendableOutcome::Marked;
        }
        let resources = suspension_resources(ism);
        if self.suspendable.needs_suspension(&resources) {
            if previous_seq.is_some() {
                self.suspendable.remove(&resources, seq, *invocation_id);
            }
            return if self.suspendable.suspend(ism, resources) {
                MarkSuspendableOutcome::SuspensionRequested
            } else {
                MarkSuspendableOutcome::NotEligible
            };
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
    /// `resource`, and closes its notification channel so that it suspends.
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
            let resources = suspension_resources(ism);
            self.suspendable.remove(&resources, seq, invocation_id);
            if self.suspendable.suspend(ism, resources) {
                return Some(invocation_id);
            }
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
