// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod invoker;
mod invoker_memory;
mod invoker_throttle;
mod locks;
mod permit;
mod user_limiter;

pub use self::permit::PermitBuilder;

use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::task::Poll;

use hashbrown::HashMap;
use tokio::sync::mpsc;
use tracing::trace;

use restate_futures_util::concurrency::Concurrency;
use restate_limiter::LimitKey;
use restate_limiter::RuleHandle;
use restate_limiter::RuleUpdate;
use restate_memory::{MemoryPool, NonZeroByteCount};
use restate_storage_api::StorageError;
use restate_storage_api::lock_table::LoadLocks;
use restate_storage_api::vqueue_table::metadata::VQueueMeta;
use restate_storage_api::vqueue_table::{EntryKey, SchedulerEntryMetadata};
use restate_types::vqueues::EntryKind;
use restate_types::{LockName, Scope};
use restate_util_string::ReString;
use restate_worker_api::invoker::{SuspensionDemand, SuspensionResource};
use restate_worker_api::resources::{ResourceManagerUpdate, UserPermitKind, UserPermitParker};
use restate_worker_api::{ResourceKind, UserLimitCounterEntry};

use self::invoker::InvokerConcurrencyLimiter;
use self::invoker_memory::InvokerMemoryLimiter;
use self::invoker_throttle::{InvokerThrottlingLimiter, ThrottlingAcquire};
use self::locks::Locks;
use self::permit::ProvisionalPermit;
use self::user_limiter::{LimitKind, UserLimiter};
use super::VQueueHandle;
use super::eligible::EligibilityTracker;
use crate::GlobalTokenBucket;

// A set of queues waiting on a resource
type Waiters = VecDeque<VQueueHandle>;
type PendingWokenByScope = HashMap<Scope, Vec<VQueueHandle>>;

struct EagerSuspension {
    /// The suspensions needed by the queues in the wait-list of each resource, shared with the
    /// invoker.
    demand: SuspensionDemand,
    /// Called with the resource whose wait-list a queue joined. Typically tells the partition's
    /// invoker to check the demand.
    on_waiter_joined: Box<dyn FnMut(SuspensionResource)>,
}

struct ResourceManagerPermitParker {
    user_limiter: Rc<RefCell<UserLimiter>>,
    pending_woken: Rc<RefCell<PendingWokenByScope>>,
    wake_tx: mpsc::UnboundedSender<ResourceManagerUpdate>,
}

impl UserPermitParker for ResourceManagerPermitParker {
    fn park_limit_key_permit(&self, scope: &Scope, limit_key: &LimitKey<ReString>) {
        let woken = self
            .user_limiter
            .borrow_mut()
            .release_concurrency(scope, limit_key);
        if !woken.is_empty() {
            let mut pending = self.pending_woken.borrow_mut();
            let send_wake = pending.is_empty();
            pending.entry(scope.clone()).or_default().extend(woken);
            if send_wake {
                let _ = self.wake_tx.send(ResourceManagerUpdate::WakeParkedWaiters);
            }
        }
    }

    fn try_reacquire_limit_key_permit(
        &self,
        scope: &Scope,
        limit_key: &LimitKey<ReString>,
    ) -> bool {
        // Never steal a slot ahead of vqueues in the same scope already woken by a prior park
        // or currently waiting on any ancestor level of `(scope, limit_key)`.
        if self.pending_woken.borrow().contains_key(scope) {
            return false;
        }
        let mut user_limiter = self.user_limiter.borrow_mut();
        if user_limiter.num_waiters(scope, &LimitKey::None) > 0
            || limit_key
                .level1()
                .is_some_and(|l1| user_limiter.num_waiters(scope, &LimitKey::L1(l1.clone())) > 0)
            || (limit_key.level2().is_some() && user_limiter.num_waiters(scope, limit_key) > 0)
        {
            return false;
        }
        if user_limiter
            .check_concurrency_capacity(scope, limit_key)
            .has_capacity()
        {
            user_limiter.increment_all(scope, limit_key, LimitKind::Concurrency);
            true
        } else {
            false
        }
    }
}

pub struct ResourceManager {
    // Resources
    locks: Locks,
    /// Limiter for invoker global capacity
    invoker_concurrency: InvokerConcurrencyLimiter,
    invoker_throttling: InvokerThrottlingLimiter,
    invoker_memory: InvokerMemoryLimiter,
    user_limiter: Rc<RefCell<UserLimiter>>,
    pending_parked_woken: Rc<RefCell<PendingWokenByScope>>,
    rx: mpsc::UnboundedReceiver<ResourceManagerUpdate>,
    // We need to keep this alive to:
    // - Keep the receiver alive even if we don't have any resource permits handed out
    tx: mpsc::UnboundedSender<ResourceManagerUpdate>,
    /// If set, waiting invocations that hold a resource queues are blocked on are suspended
    /// eagerly.
    eager_suspension: Option<EagerSuspension>,
}

pub(super) enum AcquireOutcome {
    Acquired(PermitBuilder),
    BlockedOn(ResourceKind),
}

impl ResourceManager {
    pub async fn create<S: LoadLocks + Send + Sync + 'static>(
        storage: S,
        concurrency_limiter: Concurrency,
        global_throttling: Option<GlobalTokenBucket>,
        memory_pool: MemoryPool,
        initial_invocation_memory: NonZeroByteCount,
    ) -> Result<Self, StorageError> {
        let locks = Locks::create(storage).await?;

        let (_tx, rx) = mpsc::unbounded_channel();

        Ok(Self {
            invoker_concurrency: InvokerConcurrencyLimiter::new(concurrency_limiter),
            invoker_throttling: InvokerThrottlingLimiter::new(global_throttling),
            invoker_memory: InvokerMemoryLimiter::new(memory_pool, initial_invocation_memory),
            user_limiter: Rc::new(RefCell::new(UserLimiter::create())),
            pending_parked_woken: Rc::new(RefCell::new(HashMap::new())),
            locks,
            rx,
            tx: _tx,
            eager_suspension: None,
        })
    }

    /// Returns a synchronous permit-parking handle shared with this partition's invoker
    /// (both run on the same single-threaded local partition runtime).
    pub fn permit_parker(&self) -> Rc<dyn UserPermitParker> {
        Rc::new(ResourceManagerPermitParker {
            user_limiter: Rc::clone(&self.user_limiter),
            pending_woken: Rc::clone(&self.pending_parked_woken),
            wake_tx: self.tx.clone(),
        })
    }

    /// Enables eager suspension: `demand` is kept up to date with the queues blocked on each
    /// resource, and `on_waiter_joined` is called when a queue gets blocked on one.
    pub fn with_eager_suspension(
        mut self,
        demand: SuspensionDemand,
        on_waiter_joined: Box<dyn FnMut(SuspensionResource)>,
    ) -> Self {
        self.eager_suspension = Some(EagerSuspension {
            demand,
            on_waiter_joined,
        });
        self
    }

    /// Must be called after a queue joined the wait-list of `resource`.
    pub(super) fn waiter_joined(&mut self, resource: &ResourceKind) {
        if let Some(resource) = self.update_suspension_demand(resource)
            && let Some(eager_suspension) = &mut self.eager_suspension
        {
            trace!(?resource, "A queue needs an eager suspension");
            (eager_suspension.on_waiter_joined)(resource);
        }
    }

    /// Must be called after a queue left the wait-list of `resource`, so that no invocation
    /// is suspended for a queue that no longer waits.
    fn waiter_left(&mut self, resource: &ResourceKind) {
        self.update_suspension_demand(resource);
    }

    /// Updates the number of queues waiting for `resource`, if suspending an invocation
    /// releases it. Returns the suspension resource in that case.
    fn update_suspension_demand(&mut self, resource: &ResourceKind) -> Option<SuspensionResource> {
        let eager_suspension = self.eager_suspension.as_ref()?;
        let resource = SuspensionResource::from_blocked(resource)?;
        let waiters = match &resource {
            SuspensionResource::InvokerConcurrency => self.invoker_concurrency.num_waiters(),
            SuspensionResource::LimitKeyConcurrency { scope, limit_key } => {
                self.user_limiter.borrow().num_waiters(scope, limit_key)
            }
        };
        eager_suspension.demand.set_waiters(&resource, waiters);
        Some(resource)
    }

    /// Wakes up queues whose resource may have become available.
    /// returns true if queues were woken up
    fn wake_up_queues(
        &mut self,
        eligible: &mut EligibilityTracker,
        queues: impl IntoIterator<Item = VQueueHandle>,
    ) -> bool {
        queues.into_iter().fold(false, |woken, queue| {
            if let Some(resource) = eligible.find_blocking_resource(queue) {
                self.waiter_left(resource);
            }
            woken | eligible.wake_up_queue(queue)
        })
    }

    /// Forward a batch of rule-book updates to the resource manager's
    /// internal channel. Picked up on the next `poll_resources` tick and
    /// applied to the `UserLimiter`.
    pub fn on_rules_updated(&self, updates: Box<[RuleUpdate]>) {
        // Sending via `tx` (which is held alongside `rx` for keep-alive)
        // never fails: the receiver is owned by `self`.
        let _ = self.tx.send(ResourceManagerUpdate::RulesUpdated(updates));
    }

    /// Removes a wait or a capacity notification for an invalidated queue head.
    pub(super) fn remove_vqueue(
        &mut self,
        handle: VQueueHandle,
        blocked_resource: Option<&ResourceKind>,
    ) {
        self.invoker_concurrency.cancel_notification(handle);
        let Some(blocked_resource) = blocked_resource else {
            return;
        };
        match blocked_resource {
            ResourceKind::Lock { scope, lock_name } => {
                self.locks.remove_from_waiters(handle, scope, lock_name);
            }
            ResourceKind::InvokerConcurrency => {
                self.invoker_concurrency.remove_from_waiters(handle);
            }
            ResourceKind::InvokerThrottling { .. } => {
                self.invoker_throttling.remove_from_waiters(handle);
            }
            ResourceKind::InvokerMemory => {
                self.invoker_memory.remove_from_waiters(handle);
            }
            ResourceKind::DeploymentConcurrency => todo!(),
            ResourceKind::LimitKeyConcurrency {
                scope,
                limit_key,
                blocked_level,
                ..
            } => {
                self.user_limiter.borrow_mut().remove_from_waiters(
                    handle,
                    scope,
                    limit_key,
                    *blocked_level,
                );
            }
        }
        self.waiter_left(blocked_resource);
    }

    /// returns true if queues were woken up
    pub(super) fn release_lock(
        &mut self,
        eligible: &mut EligibilityTracker,
        scope: &Option<Scope>,
        lock_name: &LockName,
    ) -> bool {
        trace!("[release_lock] scope: {scope:?}, lock_name: {lock_name}");

        let Some(queues) = self.locks.release_lock(scope, lock_name) else {
            return false;
        };

        eligible.wake_up_queues(queues)
    }

    /// Reverts will release the lock if the user permit has one
    /// returns true if queues were woken up
    pub(super) fn revert_permit_builder(
        &mut self,
        eligible: &mut EligibilityTracker,
        builder: PermitBuilder,
    ) -> bool {
        let Some(permit) = builder.into_user_permit() else {
            return false;
        };

        let mut wake_up = false;
        // Release the lock if we have one held
        if let Some(lock) = permit.lock
            && let Some(queues) = self.locks.release_lock(&lock.scope, &lock.lock_name)
        {
            wake_up |= eligible.wake_up_queues(queues);
        }

        for resource in permit.resources {
            match resource {
                UserPermitKind::LimitKeyConcurrency(scope, limit_key) => {
                    let woken = self
                        .user_limiter
                        .borrow_mut()
                        .release_concurrency(&scope, &limit_key);
                    wake_up |= self.wake_up_queues(eligible, woken);
                }
            }
        }

        wake_up
    }

    pub(super) fn poll_acquire_permit(
        &mut self,
        cx: &mut std::task::Context<'_>,
        vqueue: VQueueHandle,
        meta: &VQueueMeta,
        key: &EntryKey,
        _metadata: &SchedulerEntryMetadata,
        current_permit: &mut PermitBuilder,
    ) -> AcquireOutcome {
        if !current_permit.has_user_permit() {
            // we need to acquire user permit first

            // When failing short on resources, we register the queue into the first resource
            // we failed to acquire.
            //
            // Note that it's safe to *check* for resources first and then acquire all of them
            // in one go because we are the sole consumer of resources. We achieve this through
            // via the `ProvisionalPermit` type.
            let mut provisional = ProvisionalPermit::default();

            // if the entry holds a lock already, we don't need to acquire a new one.
            if let Some(lock_name) = meta.lock_name()
                && !key.has_lock()
            {
                // needs to acquire a lock
                if !self.locks.is_locked(meta.scope(), lock_name) {
                    provisional.set_lock(meta.scope().clone(), lock_name.clone());
                } else {
                    self.locks.add_to_waiters(vqueue, meta.scope(), lock_name);
                    return AcquireOutcome::BlockedOn(ResourceKind::Lock {
                        scope: meta.scope().clone(),
                        lock_name: lock_name.clone(),
                    });
                }
            }

            // unscoped entries cannot acquire user limits
            if let Some(scope) = meta.scope() {
                let blocked = {
                    let user_limiter = self.user_limiter.borrow();
                    let capacity = user_limiter.check_concurrency_capacity(scope, meta.limit_key());
                    let blocked = capacity.narrowest_blocked();
                    if let Some((blocked_level, _)) = blocked {
                        trace!(
                            %scope,
                            limit_key = %meta.limit_key(),
                            blocked_at = %blocked_level,
                            details = %capacity.display(&user_limiter),
                            "User concurrency limit reached",
                        );
                    }
                    blocked
                };
                if let Some((blocked_level, blocked_rule)) = blocked {
                    self.user_limiter.borrow_mut().add_to_waiters(
                        vqueue,
                        scope,
                        meta.limit_key(),
                        blocked_level,
                    );
                    return AcquireOutcome::BlockedOn(ResourceKind::LimitKeyConcurrency {
                        scope: scope.clone(),
                        limit_key: meta.limit_key().clone(),
                        blocked_level,
                        blocked_rule,
                    });
                }

                // Stage the permit — counters are incremented in secure()
                provisional.add_permit(UserPermitKind::LimitKeyConcurrency(
                    scope.clone(),
                    meta.limit_key().clone(),
                ));
            }

            // All user requirements are satisfied.
            current_permit.set_user_permit(provisional.secure(self));
        }

        // System permit
        match key.kind() {
            EntryKind::Unknown => unreachable!("Cannot acquire system permit for unknown entry"),
            EntryKind::Invocation => {
                // this is invocation. It needs an invoker permit + invoker throttling token
                // Do we have one?
                if !current_permit.has_invoker_permit() {
                    // poll for one or die trying
                    let Some(invoker_permit) = self.invoker_concurrency.poll_acquire(cx, vqueue)
                    else {
                        return AcquireOutcome::BlockedOn(ResourceKind::InvokerConcurrency);
                    };
                    current_permit.set_invoker_permit(invoker_permit);
                }

                // If we have the concurrency permit, let's see if we need to wait for throttling
                if !current_permit.has_invoker_throttling_token() {
                    match self.invoker_throttling.poll_acquire(cx, vqueue) {
                        ThrottlingAcquire::Acquired(throttling_token) => {
                            current_permit.set_throttling_permit(throttling_token);
                        }
                        ThrottlingAcquire::Blocked { estimated_retry_at } => {
                            return AcquireOutcome::BlockedOn(ResourceKind::InvokerThrottling {
                                estimated_retry_at,
                            });
                        }
                    }
                }
            }
            EntryKind::StateMutation => {
                // I don't need a system permit here.
            }
        }

        AcquireOutcome::Acquired(current_permit.take())
    }

    pub(super) fn poll_resources(
        &mut self,
        cx: &mut std::task::Context<'_>,
        eligible: &mut EligibilityTracker,
    ) {
        // check if we have global resource that can move forward
        // drain as many updates as possible
        while let Poll::Ready(Some(update)) = self.rx.poll_recv(cx) {
            match update {
                ResourceManagerUpdate::PermitReleased(resources) => {
                    for resource in resources {
                        match resource {
                            UserPermitKind::LimitKeyConcurrency(scope, limit_key) => {
                                let woken = self
                                    .user_limiter
                                    .borrow_mut()
                                    .release_concurrency(&scope, &limit_key);
                                self.wake_up_queues(eligible, woken);
                            }
                        }
                    }
                }
                ResourceManagerUpdate::WakeParkedWaiters => {
                    let woken: Vec<_> = self
                        .pending_parked_woken
                        .borrow_mut()
                        .drain()
                        .flat_map(|(_, queues)| queues)
                        .collect();
                    self.wake_up_queues(eligible, woken);
                }
                ResourceManagerUpdate::RulesUpdated(updates) => {
                    let woken = self.user_limiter.borrow_mut().apply_rule_updates(updates);
                    self.wake_up_queues(eligible, woken);
                }
            }
        }

        if let Poll::Ready(Some(queue)) = self.invoker_concurrency.poll_head(cx) {
            // Only this queue owns the acquired permit. The next waiter can be notified
            // after this queue consumes it or its head is invalidated.
            tracing::trace!(
                "waking up vqueue {queue:?} because invoker concurrency permit was acquired"
            );
            self.wake_up_queues(eligible, [queue]);
        }

        if let Poll::Ready(Some(queue)) = self.invoker_throttling.poll_head(cx) {
            tracing::trace!(
                "waking up vqueue {queue:?} because invoker throttling token became available"
            );
            eligible.wake_up_queue(queue);
        }
    }

    /// Snapshot of every user-limit counter currently tracked by this partition's
    /// `UserLimiter`, each stamped with its scope's partition key.
    pub(super) fn scan_user_limit_counters(&self) -> Vec<UserLimitCounterEntry> {
        self.user_limiter.borrow().scan_counters()
    }

    /// Resolve a user-limit rule handle into its pattern string, or `None` if
    /// the rule has been removed since the handle was captured. Used when
    /// lifting internal `ResourceKind` into the public `BlockedResource`.
    pub(super) fn resolve_user_rule(&self, handle: RuleHandle) -> Option<ReString> {
        self.user_limiter
            .borrow()
            .resolve_rule(handle)
            .map(|pattern| ReString::new(pattern.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use restate_limiter::{Level, RulePattern};
    use restate_worker_api::resources::UserLimits;

    use super::*;

    fn make_parker(
        rules: &[(&str, u32)],
    ) -> (
        ResourceManagerPermitParker,
        mpsc::UnboundedReceiver<ResourceManagerUpdate>,
    ) {
        let mut limiter = UserLimiter::create();
        limiter.apply_rule_updates(rules.iter().map(|(pat, limit)| RuleUpdate::Upsert {
            pattern: pat.parse::<RulePattern<ReString>>().unwrap(),
            limit: UserLimits::new(NonZeroU32::new(*limit)),
        }));
        let (wake_tx, wake_rx) = mpsc::unbounded_channel();
        let parker = ResourceManagerPermitParker {
            user_limiter: Rc::new(RefCell::new(limiter)),
            pending_woken: Rc::new(RefCell::new(HashMap::new())),
            wake_tx,
        };
        (parker, wake_rx)
    }

    #[test]
    fn permit_parker_waiter_fairness_per_scope_isolation_and_hierarchy() {
        let (parker, mut wake_rx) = make_parker(&[("*", 2), ("s1/a", 2), ("s1/a/b", 2)]);
        let mut handles = slotmap::SlotMap::<VQueueHandle, ()>::with_key();
        let h_scope_a = handles.insert(());
        let h_l1 = handles.insert(());
        let h_l2 = handles.insert(());

        let s1 = Scope::try_non_interned("s1").unwrap();
        let s2 = Scope::try_non_interned("s2").unwrap();
        let k_none: LimitKey<ReString> = LimitKey::None;
        let k_a: LimitKey<ReString> = "a".parse().unwrap();
        let k_ab: LimitKey<ReString> = "a/b".parse().unwrap();
        let k_ac: LimitKey<ReString> = "a/c".parse().unwrap();
        let k_other: LimitKey<ReString> = "other".parse().unwrap();

        // Acquire 1 permit in s1 (limit=2 -> headroom=1), add a scope-level waiter in s1:
        // warm re-acquire must be refused despite free capacity so we never cut ahead of waiters.
        parker
            .user_limiter
            .borrow_mut()
            .increment_all(&s1, &k_none, LimitKind::Concurrency);
        parker
            .user_limiter
            .borrow_mut()
            .add_to_waiters(h_scope_a, &s1, &k_none, Level::Scope);
        assert!(
            !parker.try_reacquire_limit_key_permit(&s1, &k_none),
            "scope waiter must block warm re-acquire even with free capacity"
        );
        assert!(
            !parker.try_reacquire_limit_key_permit(&s1, &k_ab),
            "ancestor scope waiter must also block deeper L1/L2 warm re-acquire"
        );

        // Unrelated scope s2 is unaffected by s1's waiter and succeeds warm re-acquire.
        assert!(
            parker.try_reacquire_limit_key_permit(&s2, &k_none),
            "waiter in s1 must not block warm re-acquire in unrelated scope s2"
        );
        parker.park_limit_key_permit(&s2, &k_none);

        // Park s1's permit: pops h_scope_a from user_limiter.waiters into pending_woken[s1] and
        // sends WakeParkedWaiters. While pending_woken[s1] is non-empty, s1 must still be refused
        // even though num_waiters == 0, whereas s2 must still succeed (per-scope isolation).
        parker.park_limit_key_permit(&s1, &k_none);
        assert_eq!(parker.user_limiter.borrow().num_waiters(&s1, &k_none), 0);
        assert!(matches!(
            wake_rx.try_recv(),
            Ok(ResourceManagerUpdate::WakeParkedWaiters)
        ));
        assert!(
            !parker.try_reacquire_limit_key_permit(&s1, &k_none),
            "pending_woken for s1 must block warm re-acquire in s1 until scheduler drains it"
        );
        assert!(
            parker.try_reacquire_limit_key_permit(&s2, &k_none),
            "pending_woken for s1 must not block warm re-acquire in unrelated scope s2"
        );
        parker.park_limit_key_permit(&s2, &k_none);

        // Simulate poll_resources draining pending_woken: s1 can now warm re-acquire again.
        parker.pending_woken.borrow_mut().clear();
        assert!(parker.try_reacquire_limit_key_permit(&s1, &k_ab));

        // L1 waiter on s1/a blocks s1/a and s1/a/b, but NOT sibling s1/other.
        parker
            .user_limiter
            .borrow_mut()
            .add_to_waiters(h_l1, &s1, &k_a, Level::Level1);
        assert!(!parker.try_reacquire_limit_key_permit(&s1, &k_a));
        assert!(!parker.try_reacquire_limit_key_permit(&s1, &k_ab));
        assert!(parker.try_reacquire_limit_key_permit(&s1, &k_other));
        parker.park_limit_key_permit(&s1, &k_other);

        // Drain the L1 waiter by parking s1/a/b, then test an L2 waiter on s1/a/b:
        // blocks s1/a/b, allows sibling s1/a/c.
        parker.park_limit_key_permit(&s1, &k_ab);
        parker.pending_woken.borrow_mut().clear();
        assert!(matches!(
            wake_rx.try_recv(),
            Ok(ResourceManagerUpdate::WakeParkedWaiters)
        ));
        parker
            .user_limiter
            .borrow_mut()
            .add_to_waiters(h_l2, &s1, &k_ab, Level::Level2);
        assert!(!parker.try_reacquire_limit_key_permit(&s1, &k_ab));
        assert!(parker.try_reacquire_limit_key_permit(&s1, &k_ac));
        parker.park_limit_key_permit(&s1, &k_ac);
    }
}
