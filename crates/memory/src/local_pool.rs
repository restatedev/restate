// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Per-invocation memory budget for the outbound path (RocksDB → invoker → hyper → deployment).
//!
//! # Memory model
//!
//! Each [`LocalMemoryPool`] maintains a *local capacity* backed by a [`MemoryLease`]
//! from the global invoker pool. Memory is reserved from local capacity first; when
//! local capacity is insufficient, additional memory is reserved from the global pool
//! and merged into the local lease. When outstanding [`LocalMemoryLease`]s are dropped,
//! in-flight decreases and available capacity is restored. Excess local capacity above
//! `min_reserved` can be released back to the global pool via
//! [`release_excess`](LocalMemoryPool::release_excess).
//!
//! # Concurrency
//!
//! A `LocalMemoryPool` is designed for **single-task access**. Both inbound and
//! outbound budgets are owned and operated by the protocol runner task alone (via a
//! `tokio::select!` loop). The [`LocalMemoryLease`] type is `Send` so it can be stored in
//! types that cross `.await` points, but all reserve/release operations happen within
//! the same task.

use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use restate_util_bytecount::{ByteCount, NonZeroByteCount};
use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;

use crate::{MemoryLease, MemoryPool};

/// Why memory could not be allocated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutOfMemoryKind {
    /// The request exceeds the per-direction upper bound. Retrying or yielding
    /// will not help — the user must increase `per_invocation_memory_limit`.
    UpperBoundExceeded,
    /// Global pool + reclaimable local memory cannot satisfy the request right
    /// now. Yielding may help if other invocations free their memory.
    PoolExhausted,
}

impl fmt::Display for OutOfMemoryKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UpperBoundExceeded => f.write_str("upper bound exceeded"),
            Self::PoolExhausted => f.write_str("pool exhausted"),
        }
    }
}

/// Returned by [`LocalMemoryPool::reserve`] and
/// [`LocalMemoryPool::check_out_of_memory`] when the requested memory cannot
/// be satisfied.
#[derive(Debug, thiserror::Error)]
#[error("out of memory ({kind}): requested {needed} but the budget cannot satisfy the request")]
pub struct OutOfMemory {
    /// The number of bytes that were requested but could not be allocated.
    pub needed: NonZeroByteCount,
    /// Why the allocation failed.
    pub kind: OutOfMemoryKind,
}

/// A directional memory budget backed by a local [`MemoryLease`] from the global pool.
///
/// **Local capacity** = the size of the internal `MemoryLease`.
/// **Available** = local capacity − in-flight.
///
/// When [`try_reserve`](Self::try_reserve) is called:
/// 1. If the request fits within available local capacity, it succeeds immediately.
/// 2. If not, the budget grows its local capacity from the global pool (up to
///    `upper_bound`) by the deficit, then re-checks.
/// 3. If the global pool cannot provide enough, the reservation fails.
///
/// When a [`LocalMemoryLease`] is dropped, in-flight decreases and available increases.
///
/// # Drop behavior
///
/// When a `LocalMemoryPool` is dropped, it atomically snapshots the in-flight
/// count (and sets the dead bit) via a single [`swap`](AtomicUsize::swap). The
/// internal `MemoryLease` is then shrunk by the in-flight amount so that only
/// `(capacity - in_flight)` bytes are returned to the global pool. The withheld
/// bytes are returned individually by orphaned [`LocalMemoryLease`] drops, which detect
/// the dead bit and call [`MemoryPool::return_memory`] directly.
pub struct LocalMemoryPool {
    shared: Arc<SharedState>,
    /// Local capacity held from the global pool.
    local_capacity: MemoryLease,
    /// Floor: [`release_excess`](Self::release_excess) never shrinks below this.
    min_reserved: ByteCount,
    /// Ceiling: max local capacity size.
    upper_bound: NonZeroByteCount,
}

/// Shared state between the budget and its outstanding leases.
///
/// `Arc`-wrapped so that [`LocalMemoryLease`] drops can decrement `in_flight` and notify
/// waiters.
///
/// # Dead-bit protocol
///
/// The high bit of `in_flight` serves as a "budget dead" flag. When
/// [`LocalMemoryPool::drop`] runs, it atomically sets the dead bit via
/// [`swap`](AtomicUsize::swap), obtaining the exact in-flight count at that instant.
/// Subsequent [`LocalMemoryLease`] drops detect the dead bit and return their bytes
/// directly to the global pool instead of just decrementing in-flight.
///
/// This single-atomic approach avoids the TOCTOU race that would exist with
/// separate `alive` and `in_flight` atomics.
struct SharedState {
    pool: MemoryPool,
    /// Bytes currently held by outstanding leases, with [`DEAD_BIT`] set once the
    /// owning [`LocalMemoryPool`] has been dropped.
    in_flight: AtomicUsize,
    /// Wakes waiters when in-flight decreases.
    notify: Arc<Notify>,
}

/// Sentinel bit in `in_flight` indicating the budget is dead.
const DEAD_BIT: usize = 1 << (usize::BITS - 1);

impl SharedState {
    /// Returns `amount` bytes of in-flight memory.
    ///
    /// Uses a CAS loop on `in_flight` to atomically determine whether the budget
    /// is alive or dead:
    /// - **Alive** (no dead bit): decrements in-flight and wakes waiters.
    /// - **Dead** (dead bit set): returns bytes directly to the global pool without
    ///   touching in-flight (the budget already snapshot it via `swap`).
    fn return_memory(&self, amount: usize) {
        let result = self
            .in_flight
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                // Only subtract if the budget is alive (dead bit not set).
                // If dead, return None to signal the CAS should fail.
                (current & DEAD_BIT == 0).then_some(current - amount)
            });

        match result {
            Ok(_) => {
                // Pool is alive — we decremented in-flight. Wake reserve waiters.
                self.notify.notify_waiters();
            }
            Err(_) => {
                // Pool is dead — return directly to the global pool.
                self.pool.return_memory(amount);
            }
        }
    }
}
impl LocalMemoryPool {
    /// Creates an unlimited local memory pool.
    pub fn unlimited() -> Self {
        let pool = MemoryPool::unlimited();
        let local_capacity = pool.empty_lease();
        Self::new(
            pool,
            local_capacity,
            ByteCount::ZERO,
            NonZeroByteCount::new(NonZeroUsize::MAX),
        )
    }

    /// Creates a new directional budget.
    ///
    /// - `pool`: the global memory pool.
    /// - `local_capacity`: initial memory lease from the global pool.
    /// - `min_reserved`: floor that [`release_excess`](Self::release_excess) will not
    ///   shrink below.
    /// - `upper_bound`: ceiling on local capacity.
    pub fn new(
        pool: MemoryPool,
        local_capacity: MemoryLease,
        min_reserved: ByteCount,
        upper_bound: NonZeroByteCount,
    ) -> Self {
        Self {
            shared: Arc::new(SharedState {
                pool,
                in_flight: AtomicUsize::new(0),
                notify: Arc::new(Notify::new()),
            }),
            local_capacity,
            min_reserved,
            upper_bound,
        }
    }

    /// Tries to reserve `size` bytes without blocking.
    ///
    /// Checks available local capacity first. If insufficient, grows the local
    /// capacity from the global pool by the exact deficit (capped at `upper_bound`).
    /// Returns `None` if the memory cannot be reserved.
    pub fn try_reserve(&mut self, size: usize) -> Option<LocalMemoryLease> {
        if size == 0 {
            return Some(LocalMemoryLease {
                shared: Arc::clone(&self.shared),
                size: 0,
            });
        }

        let available = self.available();

        if available < size {
            // Need additional memory from the global pool.
            let deficit = size - available;
            let capacity = self.local_capacity.size().as_usize();
            // Only the deficit is grown, so only the deficit counts against the bound. Adding
            // `size` refused requests that `check_out_of_memory` deems feasible, and `reserve`
            // then waited for a release that never comes when nothing is in flight.
            if deficit > self.upper_bound.as_usize().saturating_sub(capacity) {
                return None;
            }
            if !self.local_capacity.try_grow(deficit) {
                return None;
            }
        }

        // Safety invariant: `in_flight` must stay below `DEAD_BIT` (2^63) for the
        // dead-bit protocol to work correctly. This requires < 8 EiB of in-flight
        // memory, which is infeasible in practice.
        self.shared.in_flight.fetch_add(size, Ordering::Relaxed);
        Some(LocalMemoryLease {
            shared: Arc::clone(&self.shared),
            size,
        })
    }

    /// Reserves `size` bytes, waiting if necessary for in-flight memory to be
    /// reclaimed and/or global pool capacity to become available.
    ///
    /// `pinned` is the amount of in-flight memory the caller knows is
    /// **not reclaimable** (e.g. accumulated into a merged lease that won't be
    /// released until the caller's operation completes). Pass `0` when the
    /// caller does not accumulate leases.
    ///
    /// Returns [`Err(OutOfMemory)`] if the request is infeasible — meaning
    /// even after reclaiming all reclaimable in-flight memory and tapping the
    /// global pool, the request cannot be satisfied. This is checked on every
    /// iteration after a notification wakes us, so transient exhaustion is
    /// retried while permanent exhaustion is detected promptly.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel-safe: dropping the future before completion has no
    /// effect on the budget (no memory is reserved until the method returns).
    pub async fn reserve(
        &mut self,
        size: usize,
        pinned: usize,
    ) -> Result<LocalMemoryLease, OutOfMemory> {
        loop {
            // Create the notification future *before* checking availability so
            // that a concurrent release (local in-flight drop or global pool
            // return) between our check and the `.await` is guaranteed to
            // wake us.
            let notified = self.availability_notified();
            tokio::pin!(notified);

            if let Some(lease) = self.try_reserve(size) {
                return Ok(lease);
            }
            self.check_out_of_memory(size, pinned)?;

            // try_reserve failed but the request is feasible. Wait for either
            // a local in-flight lease to be dropped or global pool availability
            // to change, then retry.
            notified.await;
        }
    }

    /// Non-blocking reserve for use in [`poll_next`](futures::Stream::poll_next)
    /// implementations.
    ///
    /// Returns:
    /// - `Poll::Ready(Ok(lease))` if the reservation succeeded immediately.
    /// - `Poll::Ready(Err(OutOfMemory))` if the request is permanently infeasible.
    /// - `Poll::Pending` if the reservation failed but may succeed later (e.g.
    ///   after in-flight leases are dropped or global capacity is returned).
    ///
    /// **Waker registration:** This method does *not* register a waker. The
    /// caller is responsible for arranging a retry, for example via a
    /// `tokio::time::Sleep` that re-polls after a short delay.
    pub fn poll_reserve(&mut self, size: usize) -> Poll<Result<LocalMemoryLease, OutOfMemory>> {
        if let Some(lease) = self.try_reserve(size) {
            return Poll::Ready(Ok(lease));
        }
        if let Err(oom) = self.check_out_of_memory(size, 0) {
            return Poll::Ready(Err(oom));
        }
        Poll::Pending
    }

    /// Returns surplus local capacity (above `min_reserved`) to the global pool.
    ///
    /// Will not shrink below `min_reserved` or below current `in_flight`.
    pub fn release_excess(&mut self) {
        let capacity = self.local_capacity.size().as_usize();
        let floor = self.min_reserved.as_usize().max(self.in_flight());
        if capacity > floor {
            self.local_capacity.shrink(capacity - floor);
        }
    }

    /// Returns `Ok(())` if the request is still feasible, or
    /// `Err(OutOfMemory)` if the request is fundamentally infeasible.
    ///
    /// The [`OutOfMemoryKind`] distinguishes **why** the allocation failed:
    ///
    /// - [`UpperBoundExceeded`](OutOfMemoryKind::UpperBoundExceeded): the
    ///   request exceeds the upper bound. Retrying or yielding
    ///   will not help — the limit must be increased.
    /// - [`PoolExhausted`](OutOfMemoryKind::PoolExhausted): even after
    ///   reclaiming all reclaimable in-flight memory and tapping the global
    ///   pool, the request cannot be satisfied right now. Yielding may help.
    ///
    /// `pinned` is the amount of in-flight memory that is **not reclaimable**
    /// (e.g. accumulated into a merged lease held by the caller). Pass `0` when
    /// the caller does not accumulate leases.
    ///
    /// The reclaimable capacity is:
    /// - `capacity - pinned`: local capacity minus memory that won't be freed.
    /// - Plus `min(global_available, upper_bound - capacity)`: how much we can
    ///   still grow from the global pool without exceeding the per-direction cap.
    pub fn check_out_of_memory(&self, needed: usize, pinned: usize) -> Result<(), OutOfMemory> {
        if needed > self.upper_bound.as_usize().saturating_sub(pinned) {
            return Err(OutOfMemory {
                needed: NonZeroByteCount::new(
                    NonZeroUsize::new(needed.saturating_add(pinned))
                        .expect("needed > 0 in OOM path"),
                ),
                kind: OutOfMemoryKind::UpperBoundExceeded,
            });
        }

        let capacity = self.local_capacity.size().as_usize();
        let global_available = self.shared.pool.available();
        let growth_possible = self
            .upper_bound
            .as_usize()
            .saturating_sub(capacity)
            .min(global_available);
        let reclaimable = capacity
            .saturating_sub(pinned)
            .saturating_add(growth_possible);

        if needed > reclaimable {
            Err(OutOfMemory {
                needed: NonZeroByteCount::new(
                    NonZeroUsize::new(needed.saturating_add(pinned))
                        .expect("needed > 0 in OOM path"),
                ),
                kind: OutOfMemoryKind::PoolExhausted,
            })
        } else {
            Ok(())
        }
    }

    /// Returns available memory (local capacity − in-flight).
    pub fn available(&self) -> usize {
        let capacity = self.local_capacity.size().as_usize();
        capacity.saturating_sub(self.in_flight())
    }

    /// Returns total local capacity held from the global pool.
    pub fn local_capacity(&self) -> usize {
        self.local_capacity.size().as_usize()
    }

    /// Returns memory currently held by outstanding leases.
    pub fn in_flight(&self) -> usize {
        self.shared.in_flight.load(Ordering::Relaxed) & !DEAD_BIT
    }

    /// Returns the minimum reserved capacity for this budget.
    ///
    /// [`release_excess`](Self::release_excess) never shrinks below this value.
    pub fn min_reserved(&self) -> ByteCount {
        self.min_reserved
    }

    /// Creates a zero-sized lease from this budget.
    ///
    /// The returned lease shares the same [`Arc<SharedState>`] as leases produced
    /// by [`try_reserve`](Self::try_reserve) / [`reserve`](Self::reserve), so it
    /// can be [`merged`](LocalMemoryLease::merge) with them. Dropping an empty lease
    /// is a no-op.
    pub fn empty_lease(&self) -> LocalMemoryLease {
        LocalMemoryLease {
            shared: Arc::clone(&self.shared),
            size: 0,
        }
    }

    /// Returns a future that resolves when budget availability may have changed.
    ///
    /// The returned [`AvailabilityNotified`] combines local in-flight reclaim
    /// notifications with global pool availability changes. It resolves when
    /// either source fires.
    ///
    /// This future should be created *before* checking availability (e.g.
    /// before calling [`try_reserve`](Self::try_reserve)) to avoid missing
    /// concurrent notifications.
    pub fn availability_notified(&self) -> AvailabilityNotified {
        AvailabilityNotified {
            local: Arc::clone(&self.shared.notify).notified_owned(),
            global: self.shared.pool.availability_notified_owned(),
        }
    }
}

/// A budget that a read reserves from: a [`LocalMemoryPool`], or one that is
/// [lent](crate::LentMemoryPool).
pub trait ReserveMemory {
    /// See [`LocalMemoryPool::try_reserve`].
    fn try_reserve(&mut self, size: usize) -> Option<LocalMemoryLease>;

    /// Reserves `size` bytes, waiting for memory to be released if needed.
    /// Fails if waiting can't help.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe: no memory is reserved until this returns.
    fn reserve(
        &mut self,
        size: usize,
    ) -> impl Future<Output = Result<LocalMemoryLease, OutOfMemory>> + Send;
}

impl ReserveMemory for LocalMemoryPool {
    fn try_reserve(&mut self, size: usize) -> Option<LocalMemoryLease> {
        LocalMemoryPool::try_reserve(self, size)
    }

    fn reserve(
        &mut self,
        size: usize,
    ) -> impl Future<Output = Result<LocalMemoryLease, OutOfMemory>> + Send {
        LocalMemoryPool::reserve(self, size, 0)
    }
}

impl Drop for LocalMemoryPool {
    fn drop(&mut self) {
        // Atomically read the exact in-flight count AND set the dead bit in one
        // operation. After this, any LocalMemoryLease::drop will see the dead bit and
        // return its bytes directly to the global pool.
        let in_flight = self.shared.in_flight.swap(DEAD_BIT, Ordering::Relaxed);
        debug_assert!(in_flight & DEAD_BIT == 0, "LocalMemoryPool dropped twice");

        if in_flight > 0 {
            // Split off the in-flight portion and forget it so those bytes are NOT
            // returned to the global pool now. The withheld bytes will be returned
            // individually by orphaned LocalMemoryLease drops (which detect the dead bit).
            // Note: we cannot use `shrink()` here because that returns bytes to the
            // pool immediately — we need to withhold them.
            let mut withheld = self.local_capacity.split(in_flight);
            withheld.forget();
        }

        // self.local_capacity drops here, returning (capacity - in_flight) to the pool.
    }
}

/// RAII memory lease from a [`LocalMemoryPool`].
///
/// When dropped, decrements in-flight and wakes anyone waiting in
/// [`LocalMemoryPool::reserve`].
#[must_use]
pub struct LocalMemoryLease {
    shared: Arc<SharedState>,
    size: usize,
}

impl LocalMemoryLease {
    /// Returns the size of this lease in bytes.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Merges `other` into `self`, combining their sizes.
    ///
    /// Both leases must originate from the same [`LocalMemoryPool`] (debug-asserted).
    /// After the merge, `other` is consumed without decrementing in-flight — the
    /// combined in-flight is now tracked by `self` alone.
    pub fn merge(&mut self, mut other: LocalMemoryLease) {
        debug_assert!(
            Arc::ptr_eq(&self.shared, &other.shared),
            "cannot merge leases from different budgets"
        );
        self.size += other.size;
        // forget the `other` memory
        other.size = 0;
    }

    /// Splits off `amount` bytes into a new lease.
    ///
    /// The new lease shares the same [`SharedState`] as `self`. No memory is
    /// returned to the budget — the total in-flight stays the same, just split
    /// across two leases. Panics if `amount > self.size`.
    pub fn split(&mut self, amount: usize) -> LocalMemoryLease {
        assert!(amount <= self.size, "cannot split more than lease size");
        self.size -= amount;
        LocalMemoryLease {
            shared: Arc::clone(&self.shared),
            size: amount,
        }
    }

    /// Shrinks by `amount` bytes (clamped to current size), returning them to
    /// the budget immediately.
    pub fn shrink(&mut self, amount: usize) {
        let shrink_by = amount.min(self.size);
        if shrink_by > 0 {
            self.size -= shrink_by;
            self.shared.return_memory(shrink_by);
        }
    }
}

impl Drop for LocalMemoryLease {
    fn drop(&mut self) {
        if self.size > 0 {
            self.shared.return_memory(self.size);
        }
    }
}

impl std::fmt::Debug for LocalMemoryLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalMemoryLease")
            .field("size", &self.size)
            .finish()
    }
}

pin_project_lite::pin_project! {
    /// Future that resolves when budget availability may have changed.
    ///
    /// Combines local in-flight reclaim notifications with global pool
    /// availability changes. Resolves when either source fires.
    ///
    /// Created by [`LocalMemoryPool::availability_notified`].
    pub struct AvailabilityNotified {
        #[pin]
        local: OwnedNotified,
        #[pin]
        global: Option<OwnedNotified>,
    }
}

impl Future for AvailabilityNotified {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        if this.local.poll(cx).is_ready() {
            return Poll::Ready(());
        }
        if let Some(global) = this.global.as_pin_mut()
            && Future::poll(global, cx).is_ready()
        {
            return Poll::Ready(());
        }
        Poll::Pending
    }
}

// Ensure Send + Sync
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<LocalMemoryPool>();
    assert_send_sync::<LocalMemoryLease>();
    assert_send_sync::<AvailabilityNotified>();
};

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use crate::{MemoryPool, NonZeroByteCount};

    use super::*;

    fn pool(capacity: usize) -> MemoryPool {
        MemoryPool::with_capacity(NonZeroByteCount::new(NonZeroUsize::new(capacity).unwrap()))
    }

    fn nzb(v: usize) -> NonZeroByteCount {
        NonZeroByteCount::new(NonZeroUsize::new(v).unwrap())
    }

    fn bc(v: usize) -> ByteCount {
        ByteCount::from(v)
    }

    #[test]
    fn basic_reserve_and_release() {
        let global = pool(1000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let lease1 = budget.try_reserve(100).unwrap();
        assert_eq!(lease1.size(), 100);
        assert_eq!(budget.in_flight(), 100);
        assert_eq!(budget.local_capacity(), 100);
        assert_eq!(budget.available(), 0);

        drop(lease1);
        assert_eq!(budget.in_flight(), 0);
        assert_eq!(budget.local_capacity(), 100);
        assert_eq!(budget.available(), 100);

        let lease2 = budget.try_reserve(50).unwrap();
        assert_eq!(lease2.size(), 50);
        assert_eq!(budget.in_flight(), 50);
        assert_eq!(budget.available(), 50);
        assert_eq!(budget.local_capacity(), 100);

        drop(lease2);
        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[test]
    fn partial_local_partial_global() {
        let global = pool(1000);
        let initial_lease = global.try_reserve(60).unwrap();
        let mut budget = LocalMemoryPool::new(global.clone(), initial_lease, bc(0), nzb(500));
        assert_eq!(budget.local_capacity(), 60);

        let lease = budget.try_reserve(100).unwrap();
        assert_eq!(lease.size(), 100);
        assert_eq!(budget.local_capacity(), 100);
        assert_eq!(budget.in_flight(), 100);
        assert_eq!(budget.available(), 0);
        assert_eq!(global.used().as_usize(), 100);

        drop(lease);
        assert_eq!(budget.available(), 100);

        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[test]
    fn upper_bound_enforced() {
        let global = pool(10000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(200));

        let lease1 = budget.try_reserve(150).unwrap();
        assert!(budget.try_reserve(100).is_none());
        let lease2 = budget.try_reserve(50).unwrap();
        assert_eq!(lease2.size(), 50);

        drop(lease1);
        drop(lease2);
    }

    /// Capacity kept from an earlier, already released lease counts toward a larger request:
    /// only the deficit is grown, so only the deficit counts against the upper bound.
    #[tokio::test]
    async fn reserve_grows_from_retained_capacity_up_to_upper_bound() {
        let global = pool(10000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(200));

        drop(budget.try_reserve(150).unwrap());
        assert_eq!(budget.local_capacity(), 150);
        assert_eq!(budget.in_flight(), 0);

        let lease = budget
            .try_reserve(180)
            .expect("150 retained + 30 grown fits under 200");
        assert_eq!(budget.local_capacity(), 180);
        drop(lease);

        assert!(budget.try_reserve(201).is_none());

        // Nothing is in flight, so a refused but feasible reserve would wait forever.
        let lease = tokio::time::timeout(std::time::Duration::from_secs(1), budget.reserve(200, 0))
            .await
            .expect("reserve must not wait when no lease is in flight")
            .unwrap();
        assert_eq!(budget.local_capacity(), 200);
        drop(lease);
        drop(budget);

        // Part of the retained capacity in flight, part free.
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(200));
        drop(budget.try_reserve(150).unwrap());
        let held = budget.try_reserve(50).unwrap();
        assert_eq!(budget.available(), 100);

        assert!(budget.try_reserve(151).is_none());
        let lease = budget
            .try_reserve(150)
            .expect("50 in flight + 100 free + 50 grown fits under 200");
        assert_eq!(budget.local_capacity(), 200);
        assert_eq!(budget.in_flight(), 200);

        drop(lease);
        drop(held);
        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[test]
    fn initial_local_capacity() {
        let global = pool(1000);
        let initial_lease = global.try_reserve(64).unwrap();
        let mut budget = LocalMemoryPool::new(global.clone(), initial_lease, bc(64), nzb(500));

        assert_eq!(budget.local_capacity(), 64);
        assert_eq!(budget.available(), 64);
        assert_eq!(global.used().as_usize(), 64);

        let lease = budget.try_reserve(32).unwrap();
        assert_eq!(budget.available(), 32);
        assert_eq!(budget.in_flight(), 32);
        assert_eq!(budget.local_capacity(), 64);

        drop(lease);
        assert_eq!(budget.available(), 64);

        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[test]
    fn release_excess_returns_to_global() {
        let global = pool(1000);
        let initial_lease = global.try_reserve(64).unwrap();
        let mut budget = LocalMemoryPool::new(global.clone(), initial_lease, bc(64), nzb(500));

        let lease = budget.try_reserve(200).unwrap();
        drop(lease);
        assert_eq!(budget.local_capacity(), 200);
        assert_eq!(budget.available(), 200);

        budget.release_excess();
        assert_eq!(budget.local_capacity(), 64);
        assert_eq!(global.used().as_usize(), 64);

        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[test]
    fn release_excess_respects_in_flight() {
        let global = pool(1000);
        let initial_lease = global.try_reserve(64).unwrap();
        let mut budget = LocalMemoryPool::new(global.clone(), initial_lease, bc(0), nzb(500));

        let lease = budget.try_reserve(200).unwrap();
        assert_eq!(budget.local_capacity(), 200);

        budget.release_excess();
        assert_eq!(budget.local_capacity(), 200);

        drop(lease);
        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[test]
    fn global_pool_exhaustion() {
        let global = pool(100);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let lease1 = budget.try_reserve(80).unwrap();
        assert!(budget.try_reserve(30).is_none());
        let lease2 = budget.try_reserve(20).unwrap();

        drop(lease1);
        drop(lease2);
        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[test]
    fn check_out_of_memory_checks_theoretical_max() {
        let global = pool(100);
        let budget = LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        assert!(budget.check_out_of_memory(100, 0).is_ok());
        let err = budget.check_out_of_memory(101, 0).unwrap_err();
        assert_eq!(err.kind, OutOfMemoryKind::PoolExhausted);
    }

    #[test]
    fn check_out_of_memory_respects_upper_bound() {
        let global = pool(10000);
        let budget = LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(200));

        assert!(budget.check_out_of_memory(200, 0).is_ok());
        let err = budget.check_out_of_memory(201, 0).unwrap_err();
        assert_eq!(err.kind, OutOfMemoryKind::UpperBoundExceeded);
    }

    #[tokio::test]
    async fn reserve_waits_for_reclaim() {
        let global = pool(100);
        let initial_lease = global.try_reserve(100).unwrap();
        let mut budget = LocalMemoryPool::new(global.clone(), initial_lease, bc(0), nzb(500));

        let lease1 = budget.try_reserve(100).unwrap();
        assert!(budget.try_reserve(50).is_none());

        tokio::spawn(async move {
            tokio::task::yield_now().await;
            drop(lease1);
        });

        let lease2 = budget.reserve(50, 0).await.unwrap();
        assert_eq!(lease2.size(), 50);
        assert_eq!(budget.in_flight(), 50);
        assert_eq!(budget.available(), 50);

        drop(lease2);
        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[tokio::test]
    async fn reserve_waits_for_global_pool() {
        let global = pool(100);
        let external = global.try_reserve(40).unwrap();

        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let lease1 = budget.try_reserve(60).unwrap();
        assert_eq!(global.available(), 0);
        assert!(budget.try_reserve(50).is_none());

        tokio::spawn(async move {
            tokio::task::yield_now().await;
            drop(lease1);
        });

        let lease2 = budget.reserve(50, 0).await.unwrap();
        assert_eq!(lease2.size(), 50);

        drop(lease2);
        drop(external);
        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[tokio::test]
    async fn reserve_waits_for_global_pool_release() {
        let global = pool(100);
        let initial_lease = global.try_reserve(50).unwrap();
        let mut budget = LocalMemoryPool::new(global.clone(), initial_lease, bc(0), nzb(500));

        let external = global.try_reserve(50).unwrap();
        assert_eq!(global.available(), 0);

        let lease = budget.reserve(50, 0).await.unwrap();
        assert_eq!(lease.size(), 50);

        assert!(budget.try_reserve(30).is_none());

        tokio::spawn(async move {
            tokio::task::yield_now().await;
            drop(lease);
        });

        let lease2 = budget.reserve(30, 0).await.unwrap();
        assert_eq!(lease2.size(), 30);

        drop(lease2);
        drop(external);
        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[tokio::test]
    async fn reserve_yields_when_exceeds_upper_bound() {
        let global = pool(10000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(200));

        assert!(budget.reserve(201, 0).await.is_err());

        let lease = budget.reserve(200, 0).await.unwrap();
        assert_eq!(lease.size(), 200);
        drop(lease);
    }

    #[tokio::test]
    async fn reserve_yields_when_global_pool_insufficient() {
        let global = pool(100);
        let external = global.try_reserve(90).unwrap();

        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        assert!(budget.reserve(200, 0).await.is_err());

        let lease = budget.reserve(10, 0).await.unwrap();
        assert_eq!(lease.size(), 10);

        drop(lease);
        drop(external);
        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    /// Verifies that `reserve()` wakes promptly when an *external* consumer
    /// returns memory to the global pool (not via local in-flight reclaim).
    /// Before the global notification mechanism, this path relied on a 500ms
    /// periodic timeout — this test would fail or be very slow without it.
    #[tokio::test]
    async fn reserve_wakes_on_global_pool_return() {
        let global = pool(200);
        let initial_lease = global.try_reserve(100).unwrap();
        let mut budget = LocalMemoryPool::new(global.clone(), initial_lease, bc(0), nzb(500));

        // Exhaust local capacity with an in-flight lease.
        let local_lease = budget.try_reserve(100).unwrap();
        // Exhaust the remaining global pool with an external reservation.
        let external = global.try_reserve(100).unwrap();
        assert_eq!(global.available(), 0);

        // Budget has local_capacity=100 (all in-flight) + global_available=0.
        // check_out_of_memory(50, 0): 50 <= 100 + 0 → feasible (in-flight will reclaim).
        // try_reserve(50): available=0 → fails. Growth needs 50 from global → fails.
        assert!(budget.try_reserve(50).is_none());
        assert!(budget.check_out_of_memory(50, 0).is_ok());

        // Drop the external lease on another task — this returns memory to
        // the global pool (not to our local SharedState::notify). This lets
        // the budget grow from the global pool.
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            drop(external);
        });

        // reserve() should wake up promptly via the global pool notification
        // and grow local capacity from the freed global pool memory.
        let lease =
            tokio::time::timeout(std::time::Duration::from_millis(100), budget.reserve(50, 0))
                .await
                .expect("should resolve promptly via global notification, not timeout")
                .unwrap();
        assert_eq!(lease.size(), 50);

        drop(local_lease);
        drop(lease);
        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[test]
    fn zero_size_reserve() {
        let global = pool(100);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let lease = budget.try_reserve(0).unwrap();
        assert_eq!(lease.size(), 0);
        assert_eq!(budget.in_flight(), 0);
        drop(lease);
    }

    #[test]
    fn unlimited_global_pool() {
        let global = MemoryPool::unlimited();
        let initial_lease = global.try_reserve(64).unwrap();
        let mut budget = LocalMemoryPool::new(global, initial_lease, bc(64), nzb(1024));

        assert_eq!(budget.local_capacity(), 64);

        let lease = budget.try_reserve(500).unwrap();
        assert_eq!(lease.size(), 500);
        assert_eq!(budget.in_flight(), 500);
        assert_eq!(budget.local_capacity(), 500);

        drop(lease);
        drop(budget);
    }

    #[test]
    fn orphaned_lease_returns_to_global_pool() {
        let global = pool(1000);
        let initial_lease = global.try_reserve(100).unwrap();
        let mut budget = LocalMemoryPool::new(global.clone(), initial_lease, bc(0), nzb(500));

        let lease = budget.try_reserve(60).unwrap();
        assert_eq!(global.used().as_usize(), 100);

        drop(budget);
        assert_eq!(global.used().as_usize(), 60);

        drop(lease);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[test]
    fn multiple_orphaned_leases() {
        let global = pool(1000);
        let initial_lease = global.try_reserve(200).unwrap();
        let mut budget = LocalMemoryPool::new(global.clone(), initial_lease, bc(0), nzb(500));

        let l1 = budget.try_reserve(80).unwrap();
        let l2 = budget.try_reserve(50).unwrap();
        assert_eq!(budget.in_flight(), 130);
        assert_eq!(global.used().as_usize(), 200);

        drop(budget);
        assert_eq!(global.used().as_usize(), 130);

        drop(l1);
        assert_eq!(global.used().as_usize(), 50);

        drop(l2);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[test]
    fn multiple_reserves_grow_incrementally() {
        let global = pool(1000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let l1 = budget.try_reserve(100).unwrap();
        assert_eq!(budget.local_capacity(), 100);

        let l2 = budget.try_reserve(50).unwrap();
        assert_eq!(budget.local_capacity(), 150);

        drop(l1);
        assert_eq!(budget.available(), 100);

        let l3 = budget.try_reserve(80).unwrap();
        assert_eq!(budget.local_capacity(), 150);

        drop(l2);
        drop(l3);
        drop(budget);
        assert_eq!(global.used().as_usize(), 0);
    }

    #[test]
    fn empty_lease_and_merge() {
        let global = pool(1000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let empty = budget.empty_lease();
        assert_eq!(empty.size(), 0);
        assert_eq!(budget.in_flight(), 0);

        // Dropping an empty lease is a no-op.
        drop(empty);
        assert_eq!(budget.in_flight(), 0);

        // Merge empty into a real lease.
        let mut real = budget.try_reserve(100).unwrap();
        let empty = budget.empty_lease();
        real.merge(empty);
        assert_eq!(real.size(), 100);
        assert_eq!(budget.in_flight(), 100);

        // Merge a real lease into an empty lease.
        let mut empty = budget.empty_lease();
        let real2 = budget.try_reserve(50).unwrap();
        empty.merge(real2);
        assert_eq!(empty.size(), 50);
        assert_eq!(budget.in_flight(), 150);

        drop(real);
        drop(empty);
        assert_eq!(budget.in_flight(), 0);
    }

    #[test]
    fn merge_leases_combines_sizes() {
        let global = pool(1000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let mut l1 = budget.try_reserve(100).unwrap();
        let l2 = budget.try_reserve(50).unwrap();
        assert_eq!(budget.in_flight(), 150);

        l1.merge(l2);
        assert_eq!(l1.size(), 150);
        // in_flight unchanged — no double-counting
        assert_eq!(budget.in_flight(), 150);

        // Dropping the merged lease returns all memory
        drop(l1);
        assert_eq!(budget.in_flight(), 0);
        assert_eq!(budget.available(), 150);
    }

    #[test]
    fn split_and_drop_independently() {
        let global = pool(1000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let mut lease = budget.try_reserve(100).unwrap();
        assert_eq!(budget.in_flight(), 100);

        // Split off 40 bytes — total in-flight stays 100.
        let split = lease.split(40);
        assert_eq!(lease.size(), 60);
        assert_eq!(split.size(), 40);
        assert_eq!(budget.in_flight(), 100);

        // Dropping the split portion returns its share.
        drop(split);
        assert_eq!(budget.in_flight(), 60);

        // Dropping the remainder returns the rest.
        drop(lease);
        assert_eq!(budget.in_flight(), 0);
        assert_eq!(budget.available(), 100);
    }

    #[test]
    fn split_to_zero() {
        let global = pool(1000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let mut lease = budget.try_reserve(100).unwrap();
        let zero = lease.split(0);
        assert_eq!(lease.size(), 100);
        assert_eq!(zero.size(), 0);
        // Dropping a zero-size split is a no-op.
        drop(zero);
        assert_eq!(budget.in_flight(), 100);
        drop(lease);
    }

    #[test]
    fn split_entire_lease() {
        let global = pool(1000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let mut lease = budget.try_reserve(100).unwrap();
        let all = lease.split(100);
        assert_eq!(lease.size(), 0);
        assert_eq!(all.size(), 100);
        assert_eq!(budget.in_flight(), 100);

        // Original is now zero-sized — dropping it is a no-op.
        drop(lease);
        assert_eq!(budget.in_flight(), 100);

        drop(all);
        assert_eq!(budget.in_flight(), 0);
    }

    #[test]
    #[should_panic(expected = "cannot split more than lease size")]
    fn split_panics_on_overflow() {
        let global = pool(1000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let mut lease = budget.try_reserve(50).unwrap();
        let _ = lease.split(51);
    }

    #[test]
    fn shrink_returns_to_budget() {
        let global = pool(1000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let mut lease = budget.try_reserve(100).unwrap();
        assert_eq!(budget.in_flight(), 100);

        // Shrink by 30 — returns 30 to the budget immediately.
        lease.shrink(30);
        assert_eq!(lease.size(), 70);
        assert_eq!(budget.in_flight(), 70);
        assert_eq!(budget.available(), 30);

        drop(lease);
        assert_eq!(budget.in_flight(), 0);
        assert_eq!(budget.available(), 100);
    }

    #[test]
    fn shrink_clamped_to_size() {
        let global = pool(1000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let mut lease = budget.try_reserve(50).unwrap();
        // Shrink by more than the lease size — clamped to 50.
        lease.shrink(200);
        assert_eq!(lease.size(), 0);
        assert_eq!(budget.in_flight(), 0);

        // Dropping a zero-size lease is a no-op.
        drop(lease);
        assert_eq!(budget.in_flight(), 0);
    }

    #[test]
    fn shrink_zero_is_noop() {
        let global = pool(1000);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(500));

        let mut lease = budget.try_reserve(100).unwrap();
        lease.shrink(0);
        assert_eq!(lease.size(), 100);
        assert_eq!(budget.in_flight(), 100);
        drop(lease);
    }

    #[test]
    fn check_out_of_memory_with_pinned_detects_livelock() {
        // Simulate the accumulation livelock scenario:
        // - Budget has capacity=200, upper_bound=200
        // - All 200 bytes are in-flight (accumulated by the caller)
        // - Without pinned tracking, check_out_of_memory(50, 0) returns Ok
        //   because capacity(200) + global(0) >= 50
        // - With pinned=200, check_out_of_memory(50, 200) returns Err
        //   because pinned exhausts the upper_bound (200 - 200 = 0 < 50)
        let global = pool(200);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(200));

        let lease = budget.try_reserve(200).unwrap();
        assert_eq!(budget.in_flight(), 200);
        assert_eq!(budget.available(), 0);

        // Without pinned: thinks memory is reclaimable — would livelock
        assert!(budget.check_out_of_memory(50, 0).is_ok());
        // With pinned: the upper bound is fully consumed by pinned memory,
        // so any new allocation exceeds it.
        let err = budget.check_out_of_memory(50, 200).unwrap_err();
        assert_eq!(err.kind, OutOfMemoryKind::UpperBoundExceeded);

        drop(lease);
    }

    #[test]
    fn check_out_of_memory_pinned_partial_accumulation() {
        // Partial accumulation: some in-flight is pinned, some is reclaimable
        let global = pool(200);
        let initial_lease = global.try_reserve(100).unwrap();
        let mut budget = LocalMemoryPool::new(global, initial_lease, bc(0), nzb(300));

        // Reserve 100 bytes (in-flight)
        let _lease1 = budget.try_reserve(50).unwrap();
        let _lease2 = budget.try_reserve(50).unwrap();

        // 50 bytes of pinned (accumulated), 50 bytes reclaimable
        // capacity=100, global_available=100, upper_bound=300
        // reclaimable = (100 - 50) + min(100, 300-100) = 50 + 100 = 150
        assert!(budget.check_out_of_memory(150, 50).is_ok());
        let err = budget.check_out_of_memory(151, 50).unwrap_err();
        assert_eq!(err.kind, OutOfMemoryKind::PoolExhausted);
    }

    #[tokio::test]
    async fn reserve_with_pinned_detects_livelock() {
        // When all in-flight is pinned, reserve should immediately return OOM
        // instead of waiting forever.
        let global = pool(100);
        let mut budget =
            LocalMemoryPool::new(global.clone(), global.empty_lease(), bc(0), nzb(100));

        let _accumulated = budget.try_reserve(100).unwrap();

        // With pinned=100, reserve should return OOM immediately.
        // The upper bound (100) is fully consumed by pinned memory,
        // so any new allocation exceeds it.
        let result = budget.reserve(50, 100).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        // needed should include pinned (50 + 100 = 150)
        assert_eq!(err.needed, nzb(150));
        assert_eq!(err.kind, OutOfMemoryKind::UpperBoundExceeded);
    }
}
