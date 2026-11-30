// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::task::{Poll, ready};
use std::time::Duration;

use enum_map::{Enum, EnumMap};
use metrics::counter;
use tokio::time::Instant;

use restate_clock::RoughTimestamp;
use restate_limiter::Level;
use restate_storage_api::StorageError;
use restate_storage_api::vqueue_table::EntryMetadata;
use restate_storage_api::vqueue_table::metadata::VQueueMeta;
use restate_storage_api::vqueue_table::scheduler::YieldReason;
use restate_storage_api::vqueue_table::{EntryKey, EntryValue, VQueueStore, stats::WaitStats};
use restate_types::vqueues::{EntryId, VQueueId};
use restate_worker_api::ResourceKind;

use crate::cache::{self, VQueueHandle};
use crate::metric_definitions::{
    VQUEUE_CONCURRENCY_RULES_WAIT_MS, VQUEUE_DEPLOYMENT_CONCURRENCY_WAIT_MS,
    VQUEUE_INVOKER_CONCURRENCY_WAIT_MS, VQUEUE_INVOKER_MEMORY_WAIT_MS,
    VQUEUE_INVOKER_THROTTLING_WAIT_MS, VQUEUE_LOCK_WAIT_MS, VQUEUE_THROTTLING_RULES_WAIT_MS,
};
use crate::scheduler::queue::QueueItem;

use super::clock::SchedulerClock;
use super::queue::Queue;
use super::resource_manager::{AcquireOutcome, PermitBuilder};
use super::{RefillMode, ResourceManager, RunAction, UnconfirmedAssignments, YieldAction};

const QUANTUM: i32 = 1;

pub(super) enum Pop {
    /// The queue needs to receive more credits to be driven.
    NeedsCredit,
    /// An action is ready to be executed.
    Run(RunAction),
    /// Yielding can place back an item from the run queue to inbox, or from inbox to inbox
    /// but with a different run_at time.
    Yield(YieldAction),
    /// Queue needs to be moved out of the ready ring. The queue will be woken up
    /// by the resource manager.
    Blocked(ResourceKind),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, derive_more::IsVariant)]
pub(super) enum Eligibility {
    Eligible,
    EligibleAt(RoughTimestamp),
    NotEligible,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DetailedEligibility {
    EligibleRunning,
    EligibleInbox,
    Scheduled(RoughTimestamp),
    Empty,
}

impl DetailedEligibility {
    #[inline(always)]
    pub fn as_compact(&self) -> Eligibility {
        match self {
            DetailedEligibility::EligibleRunning | DetailedEligibility::EligibleInbox => {
                Eligibility::Eligible
            }
            DetailedEligibility::Scheduled(ts) => Eligibility::EligibleAt(*ts),
            DetailedEligibility::Empty => Eligibility::NotEligible,
        }
    }
}

/// Every distinct state the head item can be waiting in. A `Stats` instance is
/// in at most one bucket at any moment; transitions are recorded on entry/exit
/// via `Stats::set_wait`, and the elapsed time is the wait time attributed to
/// that bucket.
///
/// `WaitBucket::for_resource` maps every `BlockedOn(ResourceKind)` outcome to a
/// bucket. The match is exhaustive, so adding a new `ResourceKind` is a compile
/// error until a bucket is assigned.
///
/// The throttling buckets (`ThrottlingRules`, `InvokerThrottling`) are entered
/// through normal `BlockedOn(ResourceKind)` outcomes.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Enum)]
#[repr(u8)]
enum WaitBucket {
    Lock,
    ConcurrencyRules,
    InvokerConcurrency,
    InvokerMemory,
    DeploymentConcurrency,
    ThrottlingRules,
    /// Node-level invoker throttling.
    InvokerThrottling,
}

impl WaitBucket {
    fn metric(self) -> &'static str {
        match self {
            WaitBucket::Lock => VQUEUE_LOCK_WAIT_MS,
            WaitBucket::ConcurrencyRules => VQUEUE_CONCURRENCY_RULES_WAIT_MS,
            WaitBucket::InvokerConcurrency => VQUEUE_INVOKER_CONCURRENCY_WAIT_MS,
            WaitBucket::InvokerMemory => VQUEUE_INVOKER_MEMORY_WAIT_MS,
            WaitBucket::DeploymentConcurrency => VQUEUE_DEPLOYMENT_CONCURRENCY_WAIT_MS,
            WaitBucket::ThrottlingRules => VQUEUE_THROTTLING_RULES_WAIT_MS,
            WaitBucket::InvokerThrottling => VQUEUE_INVOKER_THROTTLING_WAIT_MS,
        }
    }

    /// Categorize a `BlockedOn(ResourceKind)` outcome into the wait bucket that
    /// will accumulate the time spent blocked on it.
    ///
    /// The match is exhaustive on purpose: any new `ResourceKind` variant must
    /// choose a bucket here, so accounting can never silently drop on the floor.
    fn for_resource(r: &ResourceKind) -> Self {
        match r {
            ResourceKind::Lock { .. } => WaitBucket::Lock,
            ResourceKind::LimitKeyConcurrency { .. } => WaitBucket::ConcurrencyRules,
            ResourceKind::InvokerConcurrency => WaitBucket::InvokerConcurrency,
            ResourceKind::InvokerMemory => WaitBucket::InvokerMemory,
            ResourceKind::InvokerThrottling { .. } => WaitBucket::InvokerThrottling,
            ResourceKind::DeploymentConcurrency => WaitBucket::DeploymentConcurrency,
        }
    }
}

#[derive(Debug, Default)]
struct Stats {
    /// At most one wait segment is open at any moment — the current blocking reason
    /// (or `None` if not blocked). Making "at most one" a structural invariant is
    /// what prevents the over-attribution bug where two timers run concurrently.
    current: Option<(WaitBucket, Instant)>,
    /// Micros accumulated per bucket. `usize` (≥ 64 bits on supported targets)
    /// is large enough to hold arbitrarily long waits without overflow concerns.
    accumulated_micros: EnumMap<WaitBucket, usize>,
    /// What the head is blocked on, so that it asks for an eager suspension only once per
    /// blocking resource. Concurrency rules are told apart by level, as suspending different
    /// invocations releases them.
    blocked_on: Option<(WaitBucket, Option<Level>)>,
}

impl Stats {
    fn reset(&mut self) {
        // Flush any open segment to the cumulative metric counter before zeroing
        // the accumulators. `reset` is called when the head changes (item removed,
        // preempted, or a higher-priority item replaces it) — the in-memory
        // `WaitStats` for the previous head is by design dropped on the floor,
        // but the node-wide metric counters should still reflect the time we
        // observed the item actually waiting, otherwise the counters systematically
        // under-report whenever items don't make it all the way to `finalize()`.
        self.set_wait(None);
        *self = Self::default();
    }

    /// Records that the head is blocked on `resource`, returning true if it wasn't blocked on
    /// it already.
    fn update_blocked_on(&mut self, resource: &ResourceKind) -> bool {
        let level = match resource {
            ResourceKind::LimitKeyConcurrency { blocked_level, .. } => Some(*blocked_level),
            _ => None,
        };
        let blocked_on = Some((WaitBucket::for_resource(resource), level));
        std::mem::replace(&mut self.blocked_on, blocked_on) != blocked_on
    }

    /// Transition the wait segment. Passing `None` means "no longer blocked".
    /// Passing the *same* bucket as the currently-open segment is a no-op —
    /// the segment keeps running.
    fn set_wait(&mut self, next: Option<WaitBucket>) {
        if self.current.map(|(b, _)| b) == next {
            return;
        }
        let now = Instant::now();
        if let Some((bucket, since)) = self.current {
            self.accumulate(bucket, now.saturating_duration_since(since));
        }
        self.current = next.map(|b| (b, now));
    }

    fn accumulate(&mut self, bucket: WaitBucket, delay: Duration) {
        counter!(bucket.metric()).increment(delay.as_millis() as u64);
        let micros = usize::try_from(delay.as_micros()).unwrap_or(usize::MAX);
        self.accumulated_micros[bucket] = self.accumulated_micros[bucket].saturating_add(micros);
    }

    fn build_wait_stats(&self, open_segment: Option<(WaitBucket, Duration)>) -> WaitStats {
        let mut micros = self.accumulated_micros;
        if let Some((bucket, delay)) = open_segment {
            let extra = usize::try_from(delay.as_micros()).unwrap_or(usize::MAX);
            micros[bucket] = micros[bucket].saturating_add(extra);
        }
        // Cast usize-micros to u32-ms, saturating so that very long waits clamp to
        // ~49 days per bucket instead of silently wrapping.
        let ms = |bucket| u32::try_from(micros[bucket] / 1000).unwrap_or(u32::MAX);
        WaitStats {
            blocked_on_lock_ms: ms(WaitBucket::Lock),
            blocked_on_concurrency_rules_ms: ms(WaitBucket::ConcurrencyRules),
            blocked_on_invoker_concurrency_ms: ms(WaitBucket::InvokerConcurrency),
            blocked_on_invoker_memory_ms: ms(WaitBucket::InvokerMemory),
            blocked_on_deployment_concurrency_ms: ms(WaitBucket::DeploymentConcurrency),
            blocked_on_throttling_rules_ms: ms(WaitBucket::ThrottlingRules),
            blocked_on_invoker_throttling_ms: ms(WaitBucket::InvokerThrottling),
        }
    }

    fn finalize(&mut self) -> WaitStats {
        self.set_wait(None);
        let stats = self.build_wait_stats(None);
        self.reset();
        stats
    }

    pub fn snapshot(&self) -> WaitStats {
        let open = self.current.map(|(b, since)| (b, since.elapsed()));
        self.build_wait_stats(open)
    }
}

#[derive(derive_more::Debug)]
pub struct VQueueState<S: VQueueStore> {
    deficit: i32,
    #[debug(skip)]
    unconfirmed_assignments: UnconfirmedAssignments,
    #[debug(skip)]
    queue: Queue<S>,
    head_stats: Stats,
    #[debug(skip)]
    current_permit: PermitBuilder,
}

impl<S: VQueueStore> VQueueState<S> {
    pub fn new(qid: &VQueueId, storage: &S, num_running: u32, initial_capacity: usize) -> Self {
        let queue = Queue::new(num_running, storage, qid, initial_capacity);
        Self {
            deficit: QUANTUM,
            unconfirmed_assignments: UnconfirmedAssignments::new(),
            queue,
            head_stats: Stats::default(),
            current_permit: Default::default(),
        }
    }

    pub fn new_empty(initial_capacity: usize) -> Self {
        Self {
            unconfirmed_assignments: UnconfirmedAssignments::new(),
            queue: Queue::new_closed(initial_capacity),
            deficit: 0,
            head_stats: Stats::default(),
            current_permit: Default::default(),
        }
    }

    pub fn try_pop(
        &mut self,
        cx: &mut std::task::Context<'_>,
        handle: VQueueHandle,
        slot: &cache::Slot,
        resources: &mut ResourceManager,
    ) -> Result<Pop, StorageError> {
        let (inbox_head_key, inbox_head_value, is_running) = match self.queue.head() {
            Some(QueueItem::Inbox { key, value }) => (key, value, false),
            Some(QueueItem::Running { key, value }) => (key, value, true),
            e @ Some(QueueItem::None) | e @ None => {
                unreachable!(
                    "cannot pop from empty queue or attempted to pop before polling {}/{e:?}",
                    slot.vqueue_id()
                )
            }
        };

        let item_weight = inbox_head_value.weight().get() as i32;
        if self.deficit < item_weight {
            // give credit.
            self.deficit += QUANTUM;
            return Ok(Pop::NeedsCredit);
        } else {
            self.deficit -= item_weight;
        }

        if is_running {
            let action = YieldAction {
                key: *inbox_head_key,
                next_run_at: None,
                reason: YieldReason::PartitionLeaderChange,
            };
            self.queue.try_advance()?;
            return Ok(Pop::Yield(action));
        }

        match resources.poll_acquire_permit(
            cx,
            handle,
            slot.meta(),
            inbox_head_key,
            &inbox_head_value.metadata,
            &mut self.current_permit,
        ) {
            AcquireOutcome::Acquired(resources) => {
                self.unconfirmed_assignments.insert(
                    *inbox_head_key,
                    (resources, inbox_head_value.metadata.clone()),
                );

                let action = RunAction {
                    key: *inbox_head_key,
                    wait_stats: self.head_stats.finalize(),
                };

                self.queue.try_advance()?;
                Ok(Pop::Run(action))
            }
            AcquireOutcome::BlockedOn(resource) => {
                // Ask for an eager suspension only when the head starts blocking on a resource.
                // Woken queues that lose the race for a released permit block again and must
                // not ask for another suspension.
                if self.head_stats.update_blocked_on(&resource) {
                    resources.request_eager_suspension(&resource);
                }
                // One call handles the full state transition: closes any previously
                // open segment (for a different resource) and opens the new one.
                self.head_stats
                    .set_wait(Some(WaitBucket::for_resource(&resource)));
                Ok(Pop::Blocked(resource))
            }
        }
    }

    pub fn is_dormant(&self, meta: &VQueueMeta) -> bool {
        // We hold on to the vqueue until we confirm/reject all pending assignments. If we didn't
        // do so, we risk revisiting/redequeuing the unconfirmed items if the vqueue popped back to life
        // (i.e., on enqueue). This is the reason why we check for `unconfirmed_assignments`
        (self.queue.is_empty() || meta.is_inbox_empty() || meta.queue_is_paused())
            && self.unconfirmed_assignments.is_empty()
    }

    pub fn poll_eligibility(
        &mut self,
        cx: &mut std::task::Context<'_>,
        slot: &cache::Slot,
        storage: &S,
        refill_mode: RefillMode,
    ) -> Poll<Result<Eligibility, StorageError>> {
        ready!(self.queue.poll_advance_if_needed(
            cx,
            storage,
            &self.unconfirmed_assignments,
            slot.vqueue_id(),
            self.num_waiting_inbox(slot.meta()) == 0,
            refill_mode,
        ))?;

        Poll::Ready(Ok(self.check_eligibility(slot.meta()).as_compact()))
    }

    pub fn check_eligibility(&self, meta: &VQueueMeta) -> DetailedEligibility {
        let inbox_head_key = match self.queue.head() {
            Some(QueueItem::Running { .. }) => return DetailedEligibility::EligibleRunning,
            Some(QueueItem::Inbox { key, .. }) => key,
            Some(QueueItem::None) => return DetailedEligibility::Empty,
            None if self.queue.remaining_in_running_stage() > 0 => {
                return DetailedEligibility::EligibleRunning;
            }
            None if meta.total_waiting() > 0 => return DetailedEligibility::EligibleInbox,
            None => return DetailedEligibility::Empty,
        };

        // Only applies to inboxed items.
        if inbox_head_key.run_at() > SchedulerClock.now_millis() {
            return DetailedEligibility::Scheduled(inbox_head_key.run_at());
        }

        DetailedEligibility::EligibleInbox
    }

    pub fn notify_removed(&mut self, key: &EntryKey) -> Option<PermitBuilder> {
        if self.queue.remove(key) {
            self.head_stats.reset();
            Some(self.current_permit.take())
        } else {
            None
        }
    }

    pub fn remove_from_unconfirmed_assignments(
        &mut self,
        key: &EntryKey,
    ) -> Option<(PermitBuilder, EntryMetadata)> {
        self.unconfirmed_assignments.remove(key)
    }

    /// Returns true if the head was changed
    pub fn notify_enqueued(&mut self, key: &EntryKey, value: &EntryValue) -> Option<PermitBuilder> {
        if self.queue.enqueue(key, value) {
            self.head_stats.reset();
            Some(self.current_permit.take())
        } else {
            None
        }
    }

    pub fn get_head_wait_stats(&self) -> WaitStats {
        self.head_stats.snapshot()
    }

    /// Returns the `EntryId` of the queue's current head if it has already been
    /// advanced, without performing any storage IO.
    ///
    /// Returns `None` when the head has not yet been read (brand-new queue) or
    /// the queue is known to be empty.
    pub fn head_entry_id(&self) -> Option<EntryId> {
        match self.queue.head()? {
            QueueItem::Inbox { key, .. } | QueueItem::Running { key, .. } => Some(*key.entry_id()),
            QueueItem::None => None,
        }
    }

    /// How many items left in the running stage
    pub fn num_remaining_in_running_stage(&self) -> u32 {
        self.queue.remaining_in_running_stage()
    }

    /// Takes into account the number of unconfirmed assignments when calculating
    /// the inbox length
    pub fn num_waiting_inbox(&self, meta: &VQueueMeta) -> u64 {
        meta.total_waiting()
            .saturating_sub(self.unconfirmed_assignments.len() as u64)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use restate_limiter::Level;
    use restate_types::Scope;
    use restate_worker_api::ResourceKind;

    use super::{Stats, WaitBucket};

    /// Regression test for the "two open wait segments overlap" bug.
    ///
    /// Before the single-current-segment redesign, transitioning from
    /// `BlockedOn(Lock)` to `BlockedOn(LimitKeyConcurrency)` opened the
    /// concurrency-rules timer without closing the lock one, so both timers ran
    /// concurrently and the final `WaitStats` over-attributed time to both
    /// buckets. Here the head waits 5 s on a lock, then 3 s on a concurrency
    /// rule — the sum across buckets must be exactly 8 s, not more.
    #[tokio::test(start_paused = true)]
    async fn transition_between_wait_buckets_does_not_double_count() {
        let mut s = Stats::default();

        s.set_wait(Some(WaitBucket::Lock));
        tokio::time::advance(Duration::from_secs(5)).await;

        s.set_wait(Some(WaitBucket::ConcurrencyRules));
        tokio::time::advance(Duration::from_secs(3)).await;

        let stats = s.finalize();

        assert_eq!(stats.blocked_on_lock_ms, 5_000);
        assert_eq!(stats.blocked_on_concurrency_rules_ms, 3_000);
        // Other buckets never opened — all zero.
        assert_eq!(stats.blocked_on_invoker_concurrency_ms, 0);
        assert_eq!(stats.blocked_on_invoker_memory_ms, 0);
        assert_eq!(stats.blocked_on_deployment_concurrency_ms, 0);
        assert_eq!(stats.blocked_on_throttling_rules_ms, 0);
        assert_eq!(stats.blocked_on_invoker_throttling_ms, 0);

        // finalize() must fully reset: a subsequent finalize is all-zero.
        assert!(s.current.is_none());
        let empty = s.finalize();
        assert_eq!(empty.blocked_on_lock_ms, 0);
        assert_eq!(empty.blocked_on_concurrency_rules_ms, 0);
    }

    /// `set_wait(Some(X))` called twice in a row with the same bucket must keep
    /// the original segment running — not reset the start time — so the full
    /// elapsed wait is attributed on close.
    #[tokio::test(start_paused = true)]
    async fn same_bucket_set_wait_is_idempotent() {
        let mut s = Stats::default();
        s.set_wait(Some(WaitBucket::Lock));
        tokio::time::advance(Duration::from_secs(2)).await;
        s.set_wait(Some(WaitBucket::Lock)); // no-op; segment must continue
        tokio::time::advance(Duration::from_secs(2)).await;

        let stats = s.finalize();
        assert_eq!(stats.blocked_on_lock_ms, 4_000);
    }

    /// `reset()` (called when the head is preempted or the item is removed)
    /// must flush any open segment so the cumulative metric counter still
    /// reflects the wait time, even though the per-item `WaitStats` is
    /// discarded. We verify the flush by observing that a subsequent call to
    /// `set_wait(None)` on the fresh `Stats` doesn't double-count the flushed
    /// time, and that `current` is cleared.
    /// A head asks for an eager suspension once per blocking resource: again when it blocks on
    /// a concurrency rule of another level or on another kind of resource, and again after
    /// the head changed.
    #[test]
    fn blocked_on_changes_per_resource_and_rule_level() {
        let rule = |blocked_level| ResourceKind::LimitKeyConcurrency {
            scope: Scope::try_non_interned("tenants").unwrap(),
            limit_key: "t1/x".parse().unwrap(),
            blocked_level,
            blocked_rule: None,
        };
        let mut s = Stats::default();
        assert!(s.update_blocked_on(&rule(Level::Scope)));
        assert!(!s.update_blocked_on(&rule(Level::Scope)));
        assert!(s.update_blocked_on(&rule(Level::Level1)));
        assert!(!s.update_blocked_on(&rule(Level::Level1)));
        assert!(s.update_blocked_on(&ResourceKind::InvokerConcurrency));
        assert!(!s.update_blocked_on(&ResourceKind::InvokerConcurrency));
        assert!(s.update_blocked_on(&rule(Level::Level1)));
        s.reset();
        assert!(s.update_blocked_on(&rule(Level::Level1)));
    }

    #[tokio::test(start_paused = true)]
    async fn reset_clears_open_segment() {
        let mut s = Stats::default();
        s.set_wait(Some(WaitBucket::Lock));
        tokio::time::advance(Duration::from_secs(7)).await;
        s.reset();

        // After reset, there's no open segment and no accumulated per-bucket time.
        assert!(s.current.is_none());
        let stats = s.finalize();
        assert_eq!(stats.blocked_on_lock_ms, 0);
    }
}
