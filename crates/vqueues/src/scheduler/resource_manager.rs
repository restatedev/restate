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

use std::collections::VecDeque;
use std::task::Poll;

use tokio::sync::mpsc;
use tracing::trace;

use restate_futures_util::concurrency::Concurrency;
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
use restate_worker_api::resources::{ResourceManagerUpdate, UserPermitKind};
use restate_worker_api::{ResourceKind, UserLimitCounterEntry};

use self::invoker::InvokerConcurrencyLimiter;
use self::invoker_memory::InvokerMemoryLimiter;
use self::invoker_throttle::{InvokerThrottlingLimiter, ThrottlingAcquire};
use self::locks::Locks;
use self::permit::ProvisionalPermit;
use self::user_limiter::UserLimiter;
use super::VQueueHandle;
use super::eligible::EligibilityTracker;
use crate::GlobalTokenBucket;

// A set of queues waiting on a resource
type Waiters = VecDeque<VQueueHandle>;

struct EagerSuspension {
    /// The suspensions needed by the queues in the wait-list of each resource, shared with the
    /// invoker.
    demand: SuspensionDemand,
    /// Called with the resource whose wait-list a queue joined. Typically tells the partition's
    /// invoker to check the demand.
    on_waiter_joined: Box<dyn FnMut(SuspensionResource)>,
}

pub struct ResourceManager {
    // Resources
    locks: Locks,
    /// Limiter for invoker global capacity
    invoker_concurrency: InvokerConcurrencyLimiter,
    invoker_throttling: InvokerThrottlingLimiter,
    invoker_memory: InvokerMemoryLimiter,
    user_limiter: UserLimiter,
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
            user_limiter: UserLimiter::create(),
            locks,
            rx,
            tx: _tx,
            eager_suspension: None,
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
                self.user_limiter.num_waiters(scope, limit_key)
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
                self.user_limiter
                    .remove_from_waiters(handle, scope, limit_key, *blocked_level);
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
                    let woken = self.user_limiter.release_concurrency(&scope, &limit_key);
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
                let capacity = self
                    .user_limiter
                    .check_concurrency_capacity(scope, meta.limit_key());
                if let Some((blocked_level, blocked_rule)) = capacity.narrowest_blocked() {
                    trace!(
                        %scope,
                        limit_key = %meta.limit_key(),
                        blocked_at = %blocked_level,
                        details = %capacity.display(&self.user_limiter),
                        "User concurrency limit reached",
                    );
                    self.user_limiter.add_to_waiters(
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
                                let woken =
                                    self.user_limiter.release_concurrency(&scope, &limit_key);
                                self.wake_up_queues(eligible, woken);
                            }
                        }
                    }
                }
                ResourceManagerUpdate::RulesUpdated(updates) => {
                    let woken = self.user_limiter.apply_rule_updates(updates);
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
        self.user_limiter.scan_counters()
    }

    /// Resolve a user-limit rule handle into its pattern string, or `None` if
    /// the rule has been removed since the handle was captured. Used when
    /// lifting internal `ResourceKind` into the public `BlockedResource`.
    pub(super) fn resolve_user_rule(&self, handle: RuleHandle) -> Option<ReString> {
        self.user_limiter
            .resolve_rule(handle)
            .map(|pattern| ReString::new(pattern.to_string()))
    }
}
