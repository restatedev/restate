// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use smallvec::SmallVec;
use tokio::sync::mpsc;

use restate_futures_util::concurrency::Permit;
use restate_limiter::LimitKey;
use restate_memory::MemoryLease;
use restate_storage_api::vqueue_table::SchedulerEntryMetadata;
use restate_types::Scope;
use restate_util_string::ReString;

// Re-export so consumers can keep importing from `restate_worker_api::resources`.
pub use restate_limiter::{RuleUpdate, UserLimits};

/// Synchronous handle shared between a partition's scheduler (`ResourceManager`)
/// and its invoker (both run on the partition's single-threaded local runtime).
///
/// Allows an awaiting V7+ preemptable invocation to park (release) its
/// `LimitKeyConcurrency` permit while keeping its HTTP/2 stream warm, and
/// re-acquire a permit synchronously when notified—preventing parent-child
/// hold-and-wait starvation without paying a replay when capacity is available.
pub trait UserPermitParker {
    /// Synchronously releases the `LimitKeyConcurrency` permit and schedules
    /// any woken vqueues for re-polling.
    fn park_limit_key_permit(&self, scope: &Scope, limit_key: &LimitKey<ReString>);

    /// Synchronously checks capacity and re-acquires the `LimitKeyConcurrency`
    /// permit if available. Returns `true` if re-acquired, `false` if at capacity.
    fn try_reacquire_limit_key_permit(&self, scope: &Scope, limit_key: &LimitKey<ReString>)
    -> bool;
}

pub enum ResourceManagerUpdate {
    PermitReleased(SmallVec<[UserPermitKind; 1]>),
    /// Wakes the scheduler after a synchronous permit park popped waiters from
    /// `UserLimiter` into `ResourceManager`'s pending wake list.
    WakeParkedWaiters,
    /// A batch of rule mutations to apply in order. Carries `Vec` rather
    /// than a single `RuleUpdate` so initial seeding and bulk rule-book
    /// diffs can ship as one channel message.
    RulesUpdated(Box<[RuleUpdate]>),
}

pub enum UserPermitKind {
    // todo: DeploymentConcurrency,
    LimitKeyConcurrency(Scope, LimitKey<ReString>),
}

#[derive(Default, Clone, Copy)]
pub struct ThrottlingToken;

/// Resources reserved from global limiters for a single invocation.
///
/// Bundles a concurrency [`Permit`] and a [`MemoryLease`] so they travel
/// together through the scheduler → leader handoff.
#[non_exhaustive]
pub struct SystemPermit {
    pub invoker_permit: Permit,
    pub throttling_permit: Option<ThrottlingToken>,
    pub memory_lease: MemoryLease,
}

impl Default for SystemPermit {
    fn default() -> Self {
        Self {
            invoker_permit: Permit::new_empty(),
            throttling_permit: None,
            memory_lease: MemoryLease::unlinked(),
        }
    }
}

impl SystemPermit {
    pub fn take(&mut self) -> SystemPermit {
        SystemPermit {
            invoker_permit: self.invoker_permit.split(1).unwrap_or(Permit::new_empty()),
            throttling_permit: self.throttling_permit.take(),
            memory_lease: self.memory_lease.take(),
        }
    }
}

// A compound permit holds a set of resources and provides remote termination access
// and signaling.
#[must_use]
#[clippy::has_significant_drop]
pub struct ReservedResources {
    pub metadata: SchedulerEntryMetadata,
    resources: SmallVec<[UserPermitKind; 1]>,
    system_permit: SystemPermit,
    manager_tx: Option<mpsc::UnboundedSender<ResourceManagerUpdate>>,
}

impl ReservedResources {
    pub fn new_empty() -> Self {
        Self {
            metadata: SchedulerEntryMetadata::default(),
            resources: SmallVec::new(),
            system_permit: SystemPermit::default(),
            manager_tx: None,
        }
    }

    pub const fn new(
        metadata: SchedulerEntryMetadata,
        resources: SmallVec<[UserPermitKind; 1]>,
        system_permit: SystemPermit,
        manager_tx: mpsc::UnboundedSender<ResourceManagerUpdate>,
    ) -> Self {
        Self {
            metadata,
            resources,
            system_permit,
            manager_tx: Some(manager_tx),
        }
    }

    // Moves the initial memory budget and hands it over to the caller.
    pub fn take_memory_budget(&mut self) -> MemoryLease {
        self.system_permit.memory_lease.take()
    }

    pub fn is_empty(&self) -> bool {
        self.resources.is_empty()
    }

    /// The scope/limit-key concurrency permit held by this reservation, if any.
    pub fn limit_key_permit(&self) -> Option<(&Scope, &LimitKey<ReString>)> {
        self.resources
            .iter()
            .map(|resource| match resource {
                UserPermitKind::LimitKeyConcurrency(scope, limit_key) => (scope, limit_key),
            })
            .next()
    }

    /// Removes and returns the `LimitKeyConcurrency` permit from this reservation
    /// when parking it while awaiting. Because it is removed from `self.resources`,
    /// dropping this [`ReservedResources`] will not double-release it.
    pub fn take_limit_key_permit(&mut self) -> Option<(Scope, LimitKey<ReString>)> {
        let pos = self
            .resources
            .iter()
            .position(|r| matches!(r, UserPermitKind::LimitKeyConcurrency(..)))?;
        match self.resources.remove(pos) {
            UserPermitKind::LimitKeyConcurrency(scope, limit_key) => Some((scope, limit_key)),
        }
    }

    /// Restores a previously parked `LimitKeyConcurrency` permit back into this
    /// reservation after synchronous re-acquisition succeeds, so dropping this
    /// [`ReservedResources`] will release it normally.
    pub fn restore_limit_key_permit(&mut self, scope: Scope, limit_key: LimitKey<ReString>) {
        debug_assert!(
            self.limit_key_permit().is_none(),
            "restoring LimitKeyConcurrency permit while one is already held"
        );
        self.resources
            .push(UserPermitKind::LimitKeyConcurrency(scope, limit_key));
    }
}

// Release the resources via a channel with the resource manager
impl Drop for ReservedResources {
    fn drop(&mut self) {
        if let Some(manager_tx) = self.manager_tx.take()
            && !self.is_empty()
        {
            let _ = manager_tx.send(ResourceManagerUpdate::PermitReleased(
                self.resources.drain(..).collect(),
            ));
        }
    }
}
