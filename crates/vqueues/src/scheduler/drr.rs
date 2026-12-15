// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::NonZeroU16;
use std::pin::Pin;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use metrics::counter;
use pin_project::pin_project;
use slotmap::SecondaryMap;
use tokio::time::Instant;
use tracing::{debug, trace, warn};

use restate_limiter::RuleUpdate;
use restate_storage_api::StorageError;
use restate_storage_api::vqueue_table::EntryKey;
use restate_storage_api::vqueue_table::VQueueStore;
use restate_types::vqueues::VQueueId;
use restate_types::{LockName, Scope};
use restate_worker_api::UserLimitCounterEntry;

use crate::EventDetails;
use crate::VQueueEvent;
use crate::VQueuesMeta;
use crate::cache;
use crate::cache::VQueueHandle;
use crate::metric_definitions::VQUEUE_ENQUEUE;
use crate::metric_definitions::VQUEUE_RUN_CONFIRMED;
use crate::scheduler::eligible::EligibilityTracker;
use crate::scheduler::vqueue_state::Pop;

use super::Decisions;
use super::RefillMode;
use super::ReservedResources;
use super::ResourceManager;
use super::VQueueSchedulerStatus;
use super::vqueue_state::VQueueState;

#[pin_project]
pub struct DRRScheduler<S: VQueueStore> {
    resource_manager: ResourceManager,
    // sorted by queue_id
    eligible: EligibilityTracker,
    q: SecondaryMap<VQueueHandle, VQueueState<S>>,
    /// Waker to be notified when scheduler is potentially able to scheduler more work
    waker: Waker,
    /// Time of the last memory reporting and memory compaction
    last_report: Instant,

    /// Limits the number of queues picked per scheduler's poll
    limit_qid_per_poll: NonZeroU16,
    /// Limits the number of items included in a single decision across all queues
    max_items_per_decision: NonZeroU16,

    refill_mode: RefillMode,

    // SAFETY NOTE: **must** Keep this at the end since it needs to outlive all readers.
    storage: S,
}

impl<S: VQueueStore> DRRScheduler<S> {
    pub fn new(
        limit_qid_per_poll: NonZeroU16,
        max_items_per_decision: NonZeroU16,
        resource_manager: ResourceManager,
        storage: S,
        vqueues: VQueuesMeta<'_>,
        refill_mode: RefillMode,
    ) -> Self {
        let mut total_running = 0;
        let mut total_waiting = 0;

        let mut q = SecondaryMap::with_capacity(vqueues.capacity());
        let mut eligible: EligibilityTracker =
            EligibilityTracker::with_capacity(vqueues.capacity());

        for (handle, qid, meta) in vqueues.iter_active_vqueues() {
            total_running += meta.num_running();
            total_waiting += meta.total_waiting();
            q.insert(handle, VQueueState::new(qid, &storage, meta.num_running()));
            // We init all active vqueues as eligible first
            eligible.insert_eligible(handle);
        }

        debug!(
            "Scheduler started. num_vqueues={}, total_running_items={total_running}, total_waiting_items={total_waiting}",
            q.len(),
        );

        Self {
            resource_manager,
            q,
            eligible,
            waker: Waker::noop().clone(),
            last_report: Instant::now(),
            storage,
            limit_qid_per_poll,
            max_items_per_decision,
            refill_mode,
        }
    }

    pub fn contains_vqueue(&self, handle: VQueueHandle) -> bool {
        self.q.contains_key(handle)
    }

    fn report(&mut self) {
        trace!(
            "DRR scheduler report: eligible={}, queue_states_len={}",
            self.eligible.len(),
            self.q.len(),
        );
    }

    pub fn poll_schedule_next(
        mut self: Pin<&mut Self>,
        metas: VQueuesMeta<'_>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Result<Decisions, StorageError>> {
        let mut decisions = Decisions::default();

        let this = self.as_mut().project();
        this.eligible.poll_delayed(cx);

        loop {
            let this = self.as_mut().project();
            // Account for attempts, not just decisions: a scan of blocked queues or credit
            // replenishment must also yield to log application and the other proposal flows.
            match tokio::task::coop::poll_proceed(cx) {
                Poll::Ready(coop) => coop.made_progress(),
                Poll::Pending => break,
            }
            // stop when we have enough queues picked
            if decisions.num_queues() >= this.limit_qid_per_poll.get() as usize
                || decisions.total_items() >= this.max_items_per_decision.get() as usize
            {
                trace!(
                    "Reached limits of a single DRR decision. num_items={} qids_in_decision={}",
                    decisions.total_items(),
                    decisions.num_queues()
                );
                break;
            }

            // Consuming a notification can make the next waiter eligible. Poll between
            // attempts so available capacity can still fill a batch without waking a herd.
            this.resource_manager.poll_resources(cx, this.eligible);

            let Some(handle) =
                this.eligible
                    .next_eligible(cx, metas, this.storage, this.q, *this.refill_mode)?
            else {
                break;
            };

            let qstate = this.q.get_mut(handle).unwrap();
            let slot = metas.get(handle).unwrap();

            match qstate.try_pop(cx, handle, slot, this.resource_manager)? {
                Pop::NeedsCredit => {
                    this.eligible.rotate_one();
                }
                Pop::Run(action) => {
                    decisions.push(slot.vqueue_id(), action);
                    // We need to set the state so we check eligibility and setup
                    // necessary schedules when we poll the queue again.
                    this.eligible.front_needs_poll();
                }
                Pop::Yield(action) => {
                    decisions.push(slot.vqueue_id(), action);
                    // We need to set the state so we check eligibility and setup
                    // necessary schedules when we poll the queue again.
                    this.eligible.front_needs_poll();
                }
                Pop::Blocked(resource) => {
                    trace!("VQueue {} is blocked on {resource:?}", slot.vqueue_id());
                    this.eligible.front_blocked(resource);
                }
            }
        }

        if decisions.is_empty() {
            if self.last_report.elapsed() >= Duration::from_secs(10) {
                self.report();
                // also report vqueues states
                self.last_report = Instant::now();
                self.eligible.compact_memory();
            }

            self.waker.clone_from(cx.waker());
            Poll::Pending
        } else {
            decisions.report_metrics();
            Poll::Ready(Ok(decisions))
        }
    }

    fn mark_vqueue_as_dormant(&mut self, qid: &VQueueId, handle: VQueueHandle) {
        trace!("VQueue {qid} is no longer observed by the scheduler");

        // A dormant queue can still sit in a resource wait-list (for example invoker
        // throttling). Remove it first to avoid leaving a stale head that can block
        // progress for waiters behind it.
        self.resource_manager
            .remove_vqueue(handle, self.eligible.find_blocking_resource(handle));

        self.q.remove(handle);
        self.eligible.remove(handle);
    }

    // To be replaced by an invoke event that runs the invocation within the scheduler itself.
    pub fn confirm_run_attempt(
        mut self: Pin<&mut Self>,
        handle: VQueueHandle,
        slot: &cache::Slot,
        key: &EntryKey,
    ) -> Option<ReservedResources> {
        let qstate = self.q.get_mut(handle)?;

        // I've the resources. Let's run it.
        let (permit, metadata) = qstate.remove_from_unconfirmed_assignments(key)?;
        counter!(VQUEUE_RUN_CONFIRMED).increment(1);

        if qstate.is_dormant(slot.meta()) {
            self.mark_vqueue_as_dormant(slot.vqueue_id(), handle);
        }
        Some(permit.build(metadata, &self.resource_manager))
    }

    /// Forward a batch of rule-book updates to the embedded resource manager.
    pub fn on_rules_updated(&self, updates: Box<[RuleUpdate]>) {
        self.resource_manager.on_rules_updated(updates);
    }

    #[tracing::instrument(skip_all)]
    #[track_caller]
    pub fn on_inbox_event(&mut self, metas: VQueuesMeta<'_>, event: VQueueEvent) {
        for update in &event.updates {
            match update {
                EventDetails::VQueuePurged => {
                    if !self.q.contains_key(event.queue) {
                        continue;
                    };

                    let Some(slot) = metas.get(event.queue) else {
                        panic!("vqueue meta must be in cache: {event:?}");
                    };

                    self.mark_vqueue_as_dormant(slot.vqueue_id(), event.queue);
                }
                EventDetails::LockReleased { scope, lock_name } => {
                    self.release_lock(scope, lock_name);
                }
                EventDetails::QueuePaused => {
                    let Some(qstate) = self.q.get_mut(event.queue) else {
                        continue;
                    };

                    let Some(slot) = metas.get(event.queue) else {
                        panic!("vqueue meta must be in cache: {event:?}");
                    };

                    if qstate.is_dormant(slot.meta()) {
                        self.mark_vqueue_as_dormant(slot.vqueue_id(), event.queue);
                    }
                }
                EventDetails::QueueResumed => {
                    // We might have received a resume for an inactive vqueue
                    let Some(slot) = metas.get(event.queue) else {
                        continue;
                    };

                    let qstate = self.q.entry(event.queue).unwrap().or_insert_with(|| {
                        trace!("VQueue {} is added to the scheduler", slot.vqueue_id());
                        VQueueState::new(slot.vqueue_id(), &self.storage, slot.meta().num_running())
                    });

                    if self
                        .eligible
                        .refresh_membership(event.queue, slot.meta(), qstate)
                    {
                        self.wake_up();
                    }
                }
                EventDetails::EnqueuedToInbox { key, value } => {
                    let Some(slot) = metas.get(event.queue) else {
                        continue;
                    };

                    let qstate = self.q.entry(event.queue).unwrap().or_insert_with(|| {
                        trace!("VQueue {} is added to the scheduler", slot.vqueue_id());
                        VQueueState::new_empty()
                    });

                    counter!(VQUEUE_ENQUEUE).increment(1);

                    if let Some(permit_builder) = qstate.notify_enqueued(key, value) {
                        // The newly enqueued item became the head of the queue.
                        // If the vqueue was blocked we need to place it back
                        // on the ready ring if it wasn't already there.
                        let resource = self.eligible.mark_queue_unblocked(event.queue);
                        self.resource_manager
                            .remove_vqueue(event.queue, resource.as_ref());
                        let mut wake_up = resource.is_some()
                            || self
                                .eligible
                                .refresh_membership(event.queue, slot.meta(), qstate);

                        // Let the other queues that were blocked on my partial permit
                        // get unblocked. But only after I added myself back (potentially)
                        // to the ready ring.
                        wake_up |= self
                            .resource_manager
                            .revert_permit_builder(&mut self.eligible, permit_builder);

                        if wake_up {
                            self.wake_up();
                        }
                    }
                }
                EventDetails::RemovedFromInbox(key) => {
                    let Some(qstate) = self.q.get_mut(event.queue) else {
                        continue;
                    };

                    let Some(slot) = metas.get(event.queue) else {
                        panic!("vqueue meta must be in cache: {event:?}");
                    };

                    // Three cases:
                    // 1. The item was pending confirmation (we hold resources that should be
                    // released).
                    // 2. The item was the head of the queue (not scheduled yet). We _may_ have a
                    // permit builder in-flight that we can release.
                    // 3. None of the above, removing only changes the vqueue metadata.
                    //
                    // If we have been holding a concurrency permit for this item, we release it.
                    let mut wake_up = false;
                    if let Some((permit, _)) = qstate.remove_from_unconfirmed_assignments(key) {
                        // Case 1:
                        // This item is _not_ going to run, so we revert its built up permit
                        wake_up |= self
                            .resource_manager
                            .revert_permit_builder(&mut self.eligible, permit);
                    } else if let Some(permit_builder) = qstate.notify_removed(key) {
                        // Case 2:
                        // This means it might be the current head. Let's invalidate it if
                        // that's the case.
                        self.resource_manager.remove_vqueue(
                            event.queue,
                            self.eligible.find_blocking_resource(event.queue),
                        );

                        if !qstate.is_dormant(slot.meta()) {
                            // force the queue to be polled again since the head
                            // will definitely be unknown at this point.
                            self.eligible.ensure_queue_needs_polling(event.queue);
                            wake_up = true;
                        }
                        // let the other queues that were blocked on my partial permit
                        // get unblocked. But only after I added myself back (potentially)
                        // to the ready ring.
                        wake_up |= self
                            .resource_manager
                            .revert_permit_builder(&mut self.eligible, permit_builder);
                    }

                    if qstate.is_dormant(slot.meta()) {
                        // the removal makes the queue dormant. Remove it from everything
                        self.mark_vqueue_as_dormant(slot.vqueue_id(), event.queue);
                    }

                    if wake_up {
                        self.wake_up();
                    }
                }
            }
        }
    }

    fn release_lock(&mut self, scope: &Option<Scope>, lock_name: &LockName) {
        if self
            .resource_manager
            .release_lock(&mut self.eligible, scope, lock_name)
        {
            self.wake_up();
        }
    }

    pub fn iter_status(
        &self,
        metas: VQueuesMeta<'_>,
    ) -> impl Iterator<Item = (VQueueId, VQueueSchedulerStatus)> {
        // Resolver shared across every queue's status snapshot in this sweep —
        // the rule store doesn't change while we hold `&self`.
        let resolve_rule = |handle| self.resource_manager.resolve_user_rule(handle);
        self.q.iter().map(move |(handle, qstate)| {
            let slot = metas.get(handle).unwrap();
            let status = VQueueSchedulerStatus {
                wait_stats: qstate.get_head_wait_stats(),
                remaining_running: qstate.num_remaining_in_running_stage(),
                waiting_inbox: qstate.num_waiting_inbox(slot.meta()),
                status: self
                    .eligible
                    .get_status(handle, slot.meta(), qstate, &resolve_rule),
                head_entry_id: qstate.head_entry_id(),
            };

            (slot.vqueue_id().clone(), status)
        })
    }

    #[cfg(test)]
    pub fn get_status(
        &self,
        metas: VQueuesMeta<'_>,
        handle: VQueueHandle,
    ) -> VQueueSchedulerStatus {
        let Some(qstate) = self.q.get(handle) else {
            return VQueueSchedulerStatus::default();
        };
        let Some(slot) = metas.get(handle) else {
            return VQueueSchedulerStatus::default();
        };

        let resolve_rule = |handle| self.resource_manager.resolve_user_rule(handle);
        VQueueSchedulerStatus {
            wait_stats: qstate.get_head_wait_stats(),
            remaining_running: qstate.num_remaining_in_running_stage(),
            waiting_inbox: qstate.num_waiting_inbox(slot.meta()),
            status: self
                .eligible
                .get_status(handle, slot.meta(), qstate, &resolve_rule),
            head_entry_id: qstate.head_entry_id(),
        }
    }

    /// Snapshot of every user-limit counter currently tracked by this scheduler's
    /// resource manager, each stamped with its scope's partition key.
    pub fn scan_user_limit_counters(&self) -> Vec<UserLimitCounterEntry> {
        self.resource_manager.scan_user_limit_counters()
    }

    fn wake_up(&self) {
        self.waker.wake_by_ref();
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use restate_clock::RoughTimestamp;
    use restate_clock::time::MillisSinceEpoch;
    use restate_futures_util::concurrency::Concurrency;
    use restate_limiter::LimitKey;
    use restate_memory::{MemoryPool, NonZeroByteCount};
    use restate_partition_store::{
        PartitionDb, PartitionStore, PartitionStoreManager, PartitionStoreTransaction,
    };
    use restate_rocksdb::RocksDbManager;
    use restate_storage_api::Transaction;
    use restate_storage_api::vqueue_table::scheduler::SchedulerAction;
    use restate_storage_api::vqueue_table::stats::WaitStats;
    use restate_storage_api::vqueue_table::{
        EntryKey, EntryMetadata, EntryOrigin, EntryStatusHeader, ReadVQueueTable, Stage, Status,
    };
    use restate_types::ServiceName;
    use restate_types::clock::UniqueTimestamp;
    use restate_types::identifiers::{BaseEntryId, PartitionId, PartitionKey};
    use restate_types::partitions::Partition;
    use restate_types::sharding::KeyRange;
    use restate_types::vqueues::{EntryId, EntryKind, EntryTargetRef, VQueueId};
    use restate_worker_api::BlockedResource;

    use crate::cache::VQueuesMetaCache;
    use crate::{GlobalTokenBucket, SchedulingStatus, VQueue, VQueueEvent};

    const TEST_VQUEUES_CAPACITY: usize = 1024;

    use super::*;

    const BASE_RUN_AT_MS: u64 = 1_744_000_000_000;

    struct TestWaker(Arc<AtomicBool>);

    impl Wake for TestWaker {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    fn test_qid(partition_key: u64) -> VQueueId {
        VQueueId::custom(partition_key, "1")
    }

    fn entry_target() -> EntryTargetRef<'static> {
        EntryTargetRef::Service {
            scope: None,
            service: "test",
            handler: "handler",
        }
    }

    async fn storage_test_environment() -> PartitionStore {
        RocksDbManager::init();

        let manager = PartitionStoreManager::create(true)
            .await
            .expect("DB storage creation succeeds");
        manager
            .open(
                &Partition::new(PartitionId::MIN, KeyRange::new(0, PartitionKey::MAX - 1)),
                None,
            )
            .await
            .expect("DB storage creation succeeds")
    }

    async fn enqueue_entry(
        txn: &mut PartitionStoreTransaction<'_>,
        cache: &mut VQueuesMetaCache,
        qid: &VQueueId,
        id: u8,
        run_at_ms: u64,
        action_collector: Option<&mut Vec<VQueueEvent>>,
    ) -> EntryKey {
        let run_at = MillisSinceEpoch::new(BASE_RUN_AT_MS + run_at_ms);
        enqueue_entry_with_run_at(txn, cache, qid, id, run_at, action_collector).await
    }

    async fn enqueue_entry_with_run_at(
        txn: &mut PartitionStoreTransaction<'_>,
        cache: &mut VQueuesMetaCache,
        qid: &VQueueId,
        id: u8,
        run_at: MillisSinceEpoch,
        action_collector: Option<&mut Vec<VQueueEvent>>,
    ) -> EntryKey {
        let created_at = UniqueTimestamp::try_from(1000u64 + id as u64).unwrap();
        let seq = id as u64;
        let entry_id = EntryId::new(EntryKind::Invocation, [id; EntryId::REMAINDER_LEN]);
        let run_at_rough = if run_at > created_at.to_unix_millis() {
            RoughTimestamp::from_unix_millis_ceil(run_at)
        } else {
            RoughTimestamp::from_unix_millis_clamped(run_at)
        };

        let mut vqueue = VQueue::get_or_create_vqueue(
            created_at,
            qid,
            txn,
            cache,
            action_collector,
            &ServiceName::new("test"),
            &None,
            &LimitKey::None,
            &None,
        )
        .await
        .expect("vqueue should be created");

        vqueue.enqueue_new(
            created_at,
            &entry_target(),
            EntryOrigin::default(),
            seq,
            Some(run_at),
            entry_id,
            EntryMetadata::default(),
        );

        EntryKey::new(false, run_at_rough, seq, entry_id)
    }

    async fn move_to_running(
        txn: &mut PartitionStoreTransaction<'_>,
        cache: &mut VQueuesMetaCache,
        qid: &VQueueId,
        key: &EntryKey,
        action_collector: Option<&mut Vec<VQueueEvent>>,
    ) -> EntryKey {
        let at = UniqueTimestamp::try_from(1100u64).unwrap();
        let header = txn
            .get_vqueue_entry_status(&BaseEntryId::new(qid.partition_key(), *key.entry_id()))
            .await
            .expect("entry state header lookup should succeed")
            .expect("entry state header should exist");

        let mut vqueue = VQueue::get_or_create_vqueue(
            at,
            qid,
            txn,
            cache,
            action_collector,
            &ServiceName::new("test"),
            &None,
            &LimitKey::None,
            &None,
        )
        .await
        .expect("vqueue should be created");

        vqueue.run_entry(
            at,
            &header,
            &entry_target(),
            EntryOrigin::default(),
            WaitStats::default(),
            Status::Started,
        )
    }

    async fn reschedule(
        txn: &mut PartitionStoreTransaction<'_>,
        cache: &mut VQueuesMetaCache,
        qid: &VQueueId,
        entry_id: &EntryId,
        run_at: RoughTimestamp,
        action_collector: Option<&mut Vec<VQueueEvent>>,
    ) {
        let at = UniqueTimestamp::try_from(1_300u64).unwrap();
        let header = txn
            .get_vqueue_entry_status(&BaseEntryId::new(qid.partition_key(), *entry_id))
            .await
            .expect("entry state header lookup should succeed")
            .expect("entry state header should exist");

        let mut vqueue = VQueue::get_or_create_vqueue(
            at,
            qid,
            txn,
            cache,
            action_collector,
            &ServiceName::new("test"),
            &None,
            &LimitKey::None,
            &None,
        )
        .await
        .expect("vqueue should be created");

        vqueue.reschedule(
            &header,
            &entry_target(),
            EntryOrigin::default(),
            run_at,
            None,
        );
    }

    /// Parks a running entry into the Suspended stage.
    async fn suspend(
        txn: &mut PartitionStoreTransaction<'_>,
        cache: &mut VQueuesMetaCache,
        qid: &VQueueId,
        entry_id: &EntryId,
    ) {
        let at = UniqueTimestamp::try_from(1_250u64).unwrap();
        let header = txn
            .get_vqueue_entry_status(&BaseEntryId::new(qid.partition_key(), *entry_id))
            .await
            .expect("entry state header lookup should succeed")
            .expect("entry state header should exist");

        let mut vqueue = VQueue::get_or_create_vqueue(
            at,
            qid,
            txn,
            cache,
            None::<&mut Vec<VQueueEvent>>,
            &ServiceName::new("test"),
            &None,
            &LimitKey::None,
            &None,
        )
        .await
        .expect("vqueue should be created");

        vqueue.suspend_entry(at, &header, &entry_target(), EntryOrigin::default());
    }

    async fn read_header(
        txn: &PartitionStoreTransaction<'_>,
        qid: &VQueueId,
        entry_id: &EntryId,
    ) -> impl EntryStatusHeader + 'static {
        txn.get_vqueue_entry_status(&BaseEntryId::new(qid.partition_key(), *entry_id))
            .await
            .expect("entry state header lookup should succeed")
            .expect("entry state header should exist")
    }

    async fn create_resource_manager_with_throttling(
        db: &PartitionDb,
        concurrency: Concurrency,
        global_throttling: Option<GlobalTokenBucket>,
    ) -> ResourceManager {
        ResourceManager::create(
            db.clone(),
            concurrency,
            global_throttling,
            MemoryPool::unlimited(),
            NonZeroByteCount::new(NonZeroUsize::MIN),
        )
        .await
        .expect("resource manager creation should succeed")
    }

    async fn create_resource_manager(
        db: &PartitionDb,
        concurrency: Concurrency,
    ) -> ResourceManager {
        create_resource_manager_with_throttling(db, concurrency, None).await
    }

    async fn create_scheduler(
        db: &PartitionDb,
        cache: &VQueuesMetaCache,
    ) -> DRRScheduler<PartitionDb> {
        DRRScheduler::new(
            NonZeroU16::new(100).unwrap(),
            NonZeroU16::new(100).unwrap(),
            create_resource_manager(db, Concurrency::new_unlimited()).await,
            db.clone(),
            cache.view(),
            RefillMode::Blocking,
        )
    }

    async fn create_scheduler_with_concurrency(
        db: &PartitionDb,
        cache: &VQueuesMetaCache,
        concurrency_limit: usize,
    ) -> DRRScheduler<PartitionDb> {
        DRRScheduler::new(
            NonZeroU16::new(100).unwrap(),
            NonZeroU16::new(100).unwrap(),
            create_resource_manager(
                db,
                Concurrency::new(Some(NonZeroUsize::new(concurrency_limit).unwrap())),
            )
            .await,
            db.clone(),
            cache.view(),
            RefillMode::Blocking,
        )
    }

    fn poll_scheduler(
        mut scheduler: Pin<&mut DRRScheduler<PartitionDb>>,
        metas: VQueuesMeta<'_>,
    ) -> Poll<Result<Decisions, restate_storage_api::StorageError>> {
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        scheduler.as_mut().poll_schedule_next(metas, &mut cx)
    }

    fn run_keys(decision: &Decisions) -> Vec<EntryKey> {
        decision
            .qids
            .values()
            .flat_map(|actions| actions.iter())
            .filter_map(|action| match action {
                SchedulerAction::Run(run) => Some(run.key),
                _ => None,
            })
            .collect()
    }

    #[restate_core::test]
    async fn only_actionable_inbox_event_wakes_pending_scheduler() {
        let mut rocksdb = storage_test_environment().await;
        let db = rocksdb.partition_db();
        let mut cache = VQueuesMetaCache::create(db.clone(), TEST_VQUEUES_CAPACITY)
            .await
            .unwrap();

        let mut scheduler = create_scheduler(db, &cache).await;
        let was_woken = Arc::new(AtomicBool::new(false));
        let waker = Waker::from(Arc::new(TestWaker(Arc::clone(&was_woken))));
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(
            Pin::new(&mut scheduler).poll_schedule_next(cache.view(), &mut cx),
            Poll::Pending
        ));

        let qid = test_qid(1);
        let mut events = Vec::new();
        let mut txn = rocksdb.transaction();
        enqueue_entry(&mut txn, &mut cache, &qid, 1, 0, Some(&mut events)).await;
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        for event in events {
            scheduler.on_inbox_event(cache.view(), event);
        }

        assert!(was_woken.load(Ordering::Relaxed));

        was_woken.store(false, Ordering::Relaxed);
        let mut events = Vec::new();
        let mut txn = rocksdb.transaction();
        enqueue_entry(&mut txn, &mut cache, &qid, 2, 1, Some(&mut events)).await;
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        for event in events {
            scheduler.on_inbox_event(cache.view(), event);
        }

        assert!(!was_woken.load(Ordering::Relaxed));
        assert!(matches!(
            poll_scheduler(Pin::new(&mut scheduler), cache.view()),
            Poll::Ready(Ok(_))
        ));
    }

    #[restate_core::test]
    async fn poll_yields_enqueued_item() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);
        let qid = test_qid(2000);

        let mut txn = rocksdb.transaction();
        enqueue_entry(&mut txn, &mut cache, &qid, 1, 0, None).await;
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        let db = rocksdb.partition_db();
        let mut scheduler = create_scheduler(db, &cache).await;

        let result = poll_scheduler(Pin::new(&mut scheduler), cache.view());
        assert!(matches!(result, Poll::Ready(Ok(ref decision)) if !decision.is_empty()));

        let Poll::Ready(Ok(decision)) = result else {
            panic!("expected decision");
        };
        assert_eq!(decision.num_run(), 1);
        assert_eq!(decision.num_queues(), 1);
        assert_eq!(decision.total_items(), 1);
    }

    #[restate_core::test]
    async fn compaction_preserves_unconfirmed_assignments_in_paused_queues() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(0);
        let qid = test_qid(2_026);
        let other_qid = test_qid(2_027);
        let mut txn = rocksdb.transaction();
        let key = enqueue_entry(&mut txn, &mut cache, &qid, 1, 0, None).await;
        enqueue_entry(&mut txn, &mut cache, &other_qid, 2, 0, None).await;
        txn.commit().await.unwrap();
        drop(txn);
        assert_eq!(cache.try_compact(|_| true), 0);

        // Only the first queue gets an assignment; leave it unconfirmed.
        let mut scheduler =
            create_scheduler_with_concurrency(rocksdb.partition_db(), &cache, 1).await;
        let Poll::Ready(Ok(decision)) = poll_scheduler(Pin::new(&mut scheduler), cache.view())
        else {
            panic!("expected a run decision");
        };
        assert_eq!(run_keys(&decision), vec![key]);
        let handle = cache.view().handle_for(&qid).unwrap();
        let other_handle = cache.view().handle_for(&other_qid).unwrap();

        // Put the protected queue at the head of the inactive list, followed by
        // an evictable queue. Processing every event does not release the first.
        let at = UniqueTimestamp::try_from(1_200u64).unwrap();
        let mut events = Vec::new();
        let mut txn = rocksdb.transaction();
        for qid in [&qid, &other_qid] {
            VQueue::get(qid, &mut txn, &mut cache, Some(&mut events))
                .await
                .unwrap()
                .unwrap()
                .pause_queue(at);
        }
        txn.commit().await.unwrap();
        drop(txn);
        for event in events.drain(..) {
            scheduler.on_inbox_event(cache.view(), event);
        }
        assert!(!cache.get(handle).unwrap().meta().is_active());
        assert!(scheduler.contains_vqueue(handle));
        assert!(!scheduler.contains_vqueue(other_handle));
        assert_eq!(
            cache.try_compact(|handle| !scheduler.contains_vqueue(handle)),
            1
        );
        assert_eq!(cache.view().handle_for(&qid), Some(handle));
        assert!(cache.get(other_handle).is_none());
        assert_eq!(scheduler.iter_status(cache.view()).count(), 1);
        assert_eq!(
            cache.try_compact(|handle| !scheduler.contains_vqueue(handle)),
            0
        );

        // Removing the assigned inbox entry rejects the outstanding assignment.
        // The paused queue remains in storage but can now leave the cache.
        let mut txn = rocksdb.transaction();
        let header = read_header(&txn, &qid, key.entry_id()).await;
        VQueue::get(&qid, &mut txn, &mut cache, Some(&mut events))
            .await
            .unwrap()
            .unwrap()
            .pause_entry(at, &header, &entry_target(), EntryOrigin::default());
        txn.commit().await.unwrap();
        drop(txn);
        for event in events {
            scheduler.on_inbox_event(cache.view(), event);
        }
        assert!(!scheduler.contains_vqueue(handle));
        assert_eq!(
            cache.try_compact(|handle| !scheduler.contains_vqueue(handle)),
            1
        );
        assert!(cache.get(handle).is_none());
        assert!(cache.view().handle_for(&qid).is_none());
        assert_eq!(scheduler.iter_status(cache.view()).count(), 0);
    }

    #[restate_core::test]
    async fn same_batch_pause_and_resume_reuses_cached_handle() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(0);
        let qid = test_qid(2_025);

        let mut txn = rocksdb.transaction();
        enqueue_entry(&mut txn, &mut cache, &qid, 1, 0, None).await;
        txn.commit().await.unwrap();
        drop(txn);

        let mut scheduler = create_scheduler(rocksdb.partition_db(), &cache).await;
        let handle = cache.view().handle_for(&qid).unwrap();
        let at = UniqueTimestamp::try_from(1_200u64).unwrap();
        let mut events = Vec::new();
        let mut txn = rocksdb.transaction();
        {
            let mut vqueue = VQueue::get(&qid, &mut txn, &mut cache, Some(&mut events))
                .await
                .unwrap()
                .unwrap();
            vqueue.pause_queue(at);
        }
        assert!(!cache.get(handle).unwrap().meta().is_active());
        assert_eq!(cache.view().handle_for(&qid), Some(handle));
        {
            let vqueue = VQueue::get(&qid, &mut txn, &mut cache, Some(&mut events))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(vqueue.handle(), handle);
            vqueue.resume_queue(at);
        }
        txn.commit().await.unwrap();
        drop(txn);

        for event in events {
            scheduler.on_inbox_event(cache.view(), event);
        }
        assert_eq!(
            cache.try_compact(|handle| !scheduler.contains_vqueue(handle)),
            0
        );
        assert_eq!(cache.view().handle_for(&qid), Some(handle));
        assert!(cache.get(handle).unwrap().meta().is_active());
        assert!(matches!(
            poll_scheduler(Pin::new(&mut scheduler), cache.view()),
            Poll::Ready(Ok(decision)) if decision.num_run() == 1
        ));
    }

    #[restate_core::test]
    async fn purged_meta_is_retained_while_same_batch_recreation_uses_a_new_handle() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);
        let qid = test_qid(2_050);

        let mut txn = rocksdb.transaction();
        let key = enqueue_entry(&mut txn, &mut cache, &qid, 1, 0, None).await;
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        let db = rocksdb.partition_db();
        let mut scheduler = create_scheduler(db, &cache).await;
        let handle = cache.view().handle_for(&qid).unwrap();
        assert!(scheduler.q.get(handle).is_some());

        let mut events = Vec::new();
        let mut txn = rocksdb.transaction();
        let header = read_header(&txn, &qid, key.entry_id()).await;
        {
            let vqueue = VQueue::get(&qid, &mut txn, &mut cache, Some(&mut events))
                .await
                .unwrap()
                .unwrap();
            vqueue.run_then_finish(
                UniqueTimestamp::try_from(1_200u64).unwrap(),
                &header,
                &entry_target(),
                EntryOrigin::default(),
                WaitStats::default(),
                Status::Succeeded,
            );
        }

        // The final entry removal purges the metadata and detaches the ID immediately.
        let old_handle = handle;
        assert!(txn.get_vqueue(&qid).await.unwrap().is_none());
        assert!(cache.view().handle_for(&qid).is_none());
        enqueue_entry(&mut txn, &mut cache, &qid, 2, 0, Some(&mut events)).await;
        let new_handle = cache.view().handle_for(&qid).unwrap();
        assert_ne!(old_handle, new_handle);
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        assert!(cache.get(old_handle).is_some());
        for event in events {
            scheduler.on_inbox_event(cache.view(), event);
        }
        assert!(scheduler.q.get(old_handle).is_none());
        assert!(scheduler.q.get(new_handle).is_some());

        assert_eq!(
            cache.try_compact(|handle| !scheduler.contains_vqueue(handle)),
            1
        );
        assert!(cache.get(old_handle).is_none());
        assert_eq!(cache.view().handle_for(&qid), Some(new_handle));
        let txn = rocksdb.transaction();
        assert_eq!(
            txn.get_vqueue(&qid).await.unwrap().unwrap().total_waiting(),
            1
        );
        drop(txn);

        let fresh_cache =
            VQueuesMetaCache::create(rocksdb.partition_db().clone(), TEST_VQUEUES_CAPACITY)
                .await
                .unwrap();
        assert!(fresh_cache.view().handle_for(&qid).is_some());
        assert_eq!(fresh_cache.view().num_active(), 1);
    }

    #[restate_core::test]
    async fn run_at_below_now_preempts_within_inbox() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);
        let qid = test_qid(2_100);
        let now = MillisSinceEpoch::now().as_u64();

        let mut txn = rocksdb.transaction();
        let future_key = enqueue_entry_with_run_at(
            &mut txn,
            &mut cache,
            &qid,
            1,
            MillisSinceEpoch::new(now.saturating_add(60_000)),
            None,
        )
        .await;
        let overdue_key = enqueue_entry_with_run_at(
            &mut txn,
            &mut cache,
            &qid,
            2,
            MillisSinceEpoch::new(now.saturating_sub(1_000)),
            None,
        )
        .await;
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        let db = rocksdb.partition_db();
        let mut scheduler = create_scheduler(db, &cache).await;

        let Poll::Ready(Ok(decision)) = poll_scheduler(Pin::new(&mut scheduler), cache.view())
        else {
            panic!("expected decision");
        };

        assert_eq!(decision.num_run(), 1);
        let keys = run_keys(&decision);
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0], overdue_key);
        assert_ne!(keys[0], future_key);
    }

    /// `reschedule` re-keys an entry's `run_at` for the waiting stages and is a no-op otherwise:
    /// - Inbox: pulls the entry forward (and emits the reconciliation pair); no-op if unchanged.
    /// - Suspended: re-keys in place without notifying the scheduler (parked entries aren't tracked).
    /// - Running: nothing to reschedule.
    /// In every case the entry's `Status` and stats are preserved.
    #[restate_core::test]
    async fn reschedule_moves_run_at_only_for_waiting_stages() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);
        let qid = test_qid(2_200);
        let now = MillisSinceEpoch::now().as_u64();
        let now_rough = RoughTimestamp::from_unix_millis_clamped(MillisSinceEpoch::new(now));
        // A distinct, far-future run_at so every reschedule is an actual move.
        let future = MillisSinceEpoch::new(now.saturating_add(600_000));

        let mut txn = rocksdb.transaction();
        let mut events: Vec<VQueueEvent> = Vec::new();

        // -- Inbox: a waiting entry is pulled forward to `now`, emitting the reconciliation pair
        //    (`RemovedFromInbox` of the old key + `EnqueuedToInbox` at the new key).
        let inbox = *enqueue_entry_with_run_at(&mut txn, &mut cache, &qid, 1, future, None)
            .await
            .entry_id();
        let inbox_status = read_header(&txn, &qid, &inbox).await.status();

        reschedule(
            &mut txn,
            &mut cache,
            &qid,
            &inbox,
            now_rough,
            Some(&mut events),
        )
        .await;
        let header = read_header(&txn, &qid, &inbox).await;
        assert_eq!(header.entry_key().run_at(), now_rough);
        assert_eq!(header.stage(), Stage::Inbox);
        assert_eq!(header.status(), inbox_status); // status untouched
        assert_eq!(header.stats().num_yields, 0); // not counted as a yield
        assert_eq!(events.len(), 1);
        match &events[0].updates[..] {
            [
                EventDetails::RemovedFromInbox(old_key),
                EventDetails::EnqueuedToInbox { key: new_key, .. },
            ] => {
                assert_ne!(old_key.run_at(), now_rough);
                assert_eq!(new_key.run_at(), now_rough);
            }
            other => panic!("expected a RemovedFromInbox + EnqueuedToInbox pair, got {other:?}"),
        }

        // Re-keying to the same run_at is a no-op: nothing emitted, nothing changed.
        events.clear();
        reschedule(
            &mut txn,
            &mut cache,
            &qid,
            &inbox,
            now_rough,
            Some(&mut events),
        )
        .await;
        assert!(events.is_empty());
        assert_eq!(
            read_header(&txn, &qid, &inbox).await.entry_key().run_at(),
            now_rough
        );

        // -- Suspended: re-keyed in place, no scheduler event.
        let suspended = *enqueue_entry_with_run_at(&mut txn, &mut cache, &qid, 2, future, None)
            .await
            .entry_id();
        suspend(&mut txn, &mut cache, &qid, &suspended).await;
        let suspended_status = read_header(&txn, &qid, &suspended).await.status();

        events.clear();
        reschedule(
            &mut txn,
            &mut cache,
            &qid,
            &suspended,
            now_rough,
            Some(&mut events),
        )
        .await;
        let header = read_header(&txn, &qid, &suspended).await;
        assert_eq!(header.entry_key().run_at(), now_rough);
        assert_eq!(header.stage(), Stage::Suspended);
        assert_eq!(header.status(), suspended_status);
        assert!(events.is_empty());

        // -- Running: nothing to reschedule, the entry is left untouched.
        let running_key = {
            let key = enqueue_entry_with_run_at(&mut txn, &mut cache, &qid, 3, future, None).await;
            move_to_running(&mut txn, &mut cache, &qid, &key, None).await
        };
        let running = *running_key.entry_id();

        events.clear();
        reschedule(
            &mut txn,
            &mut cache,
            &qid,
            &running,
            now_rough,
            Some(&mut events),
        )
        .await;
        let header = read_header(&txn, &qid, &running).await;
        assert_eq!(header.stage(), Stage::Running);
        assert_eq!(header.entry_key().run_at(), running_key.run_at());
        assert!(events.is_empty());

        txn.commit().await.expect("commit should succeed");
    }

    #[restate_core::test]
    async fn round_robin_fairness() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);

        let mut txn = rocksdb.transaction();
        for i in 1..=3u64 {
            let qid = test_qid(10 + i);
            for j in 0..=2 {
                enqueue_entry(
                    &mut txn,
                    &mut cache,
                    &qid,
                    (qid.partition_key() + j) as u8,
                    0,
                    None,
                )
                .await;
            }
        }
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        let db = rocksdb.partition_db();
        let mut scheduler = DRRScheduler::new(
            NonZeroU16::new(100).unwrap(),
            NonZeroU16::new(3).unwrap(),
            create_resource_manager(db, Concurrency::new_unlimited()).await,
            db.clone(),
            cache.view(),
            RefillMode::Blocking,
        );

        let Poll::Ready(Ok(decision)) = poll_scheduler(Pin::new(&mut scheduler), cache.view())
        else {
            panic!("expected decision");
        };

        assert_eq!(decision.num_queues(), 3);
        assert_eq!(decision.num_run(), 3);

        for (qid, actions) in &decision.qids {
            let runs: Vec<_> = actions
                .iter()
                .filter_map(|action| match action {
                    SchedulerAction::Run(run) => Some(run),
                    _ => None,
                })
                .collect();
            assert_eq!(runs.len(), 1);
            assert_eq!(runs[0].key.seq().as_u64(), qid.partition_key());
        }
    }

    #[restate_core::test]
    async fn concurrency_limiting() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);
        let qid1 = test_qid(7000);
        let qid2 = test_qid(7001);

        let mut qids = vec![qid1.clone(), qid2.clone()];

        let mut txn = rocksdb.transaction();
        enqueue_entry(&mut txn, &mut cache, &qid1, 1, 0, None).await;
        enqueue_entry(&mut txn, &mut cache, &qid2, 2, 0, None).await;
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        let db = rocksdb.partition_db();
        let mut scheduler = create_scheduler_with_concurrency(db, &cache, 1).await;

        let h_qid1 = cache.view().handle_for(&qid1).unwrap();
        let h_qid2 = cache.view().handle_for(&qid2).unwrap();

        assert_eq!(
            scheduler.get_status(cache.view(), h_qid1).status,
            SchedulingStatus::Ready,
        );
        assert_eq!(
            scheduler.get_status(cache.view(), h_qid2).status,
            SchedulingStatus::Ready,
        );

        let result = poll_scheduler(Pin::new(&mut scheduler), cache.view());
        assert!(matches!(result, Poll::Ready(Ok(ref d)) if d.total_items() == 1));
        let Poll::Ready(Ok(result)) = result else {
            panic!("expected decision");
        };
        assert_eq!(result.num_run(), 1);

        let first_pop_qid = result.qids.keys().next().unwrap().clone();
        let first_pop_key = run_keys(&result)[0];
        let h_first_pop = cache.view().handle_for(&first_pop_qid).unwrap();
        qids.retain(|qid| qid != &first_pop_qid);
        let h_remaining = cache.view().handle_for(&qids[0]).unwrap();

        assert!(matches!(
            poll_scheduler(Pin::new(&mut scheduler), cache.view()),
            Poll::Pending
        ));
        assert_eq!(
            scheduler.get_status(cache.view(), h_first_pop).status,
            SchedulingStatus::Empty,
        );
        assert_eq!(
            scheduler.get_status(cache.view(), h_remaining).status,
            SchedulingStatus::BlockedOn(BlockedResource::InvokerConcurrency),
        );

        let metas = cache.view();
        let first_pop_slot = metas.get(h_first_pop).unwrap();
        let mut scheduler = Pin::new(&mut scheduler);
        let resources =
            scheduler
                .as_mut()
                .confirm_run_attempt(h_first_pop, first_pop_slot, &first_pop_key);
        assert!(resources.is_some());
        drop(resources);

        let Poll::Ready(Ok(result2)) = poll_scheduler(scheduler.as_mut(), cache.view()) else {
            panic!("expected decision");
        };
        assert_eq!(result2.num_run(), 1);

        let second_pop_qid = result2.qids.keys().next().unwrap().clone();
        qids.retain(|qid| qid != &second_pop_qid);
        assert!(qids.is_empty());
        assert_eq!(
            scheduler.get_status(cache.view(), h_qid1).status,
            SchedulingStatus::Dormant,
        );
        assert_eq!(
            scheduler.get_status(cache.view(), h_qid2).status,
            SchedulingStatus::Empty,
        );
    }

    #[restate_core::test]
    async fn blocked_queue_scans_yield_and_resume_on_capacity_release() {
        const NUM_QUEUES: usize = 1024;
        const CAPACITY: usize = 8;
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(NUM_QUEUES);
        let mut txn = rocksdb.transaction();
        for index in 0..NUM_QUEUES {
            enqueue_entry(&mut txn, &mut cache, &test_qid(index as u64), 1, 0, None).await;
        }
        txn.commit().await.unwrap();
        drop(txn);

        let mut capacity = Concurrency::new(NonZeroUsize::new(CAPACITY));
        let mut held = capacity.acquire().await;
        for _ in 1..CAPACITY {
            capacity.acquire_and_merge(&mut held).await;
        }
        let db = rocksdb.partition_db();
        let mut scheduler = DRRScheduler::new(
            NonZeroU16::new(100).unwrap(),
            NonZeroU16::new(100).unwrap(),
            create_resource_manager(db, capacity).await,
            db.clone(),
            cache.view(),
            RefillMode::Blocking,
        );

        // Use a spawned task to exercise a fresh, bounded Tokio cooperative budget.
        let local = tokio::task::LocalSet::new();
        local.spawn_local(async move {
            tokio::task::yield_now().await;
            let was_woken = Arc::new(AtomicBool::new(false));
            let waker = Waker::from(Arc::new(TestWaker(Arc::clone(&was_woken))));
            assert!(
                Pin::new(&mut scheduler)
                    .poll_schedule_next(cache.view(), &mut Context::from_waker(&waker))
                    .is_pending()
            );
            let blocked = scheduler
                .q
                .keys()
                .filter(|&h| scheduler.eligible.find_blocking_resource(h).is_some())
                .count();
            // New invocations need a credit-replenishment round before acquiring capacity.
            assert!(blocked < NUM_QUEUES, "one poll parked the entire backlog");
            tokio::task::yield_now().await;
            assert!(was_woken.swap(false, Ordering::Relaxed));

            // Subsequent polls finish parking the backlog without admitting any work.
            for _ in 0..NUM_QUEUES {
                if scheduler.eligible.len() == 0 {
                    break;
                }
                assert!(
                    Pin::new(&mut scheduler)
                        .poll_schedule_next(cache.view(), &mut Context::from_waker(&waker))
                        .is_pending()
                );
                tokio::task::yield_now().await;
            }
            assert_eq!(scheduler.eligible.len(), 0);
            was_woken.store(false, Ordering::Relaxed);
            assert!(
                Pin::new(&mut scheduler)
                    .poll_schedule_next(cache.view(), &mut Context::from_waker(&waker))
                    .is_pending()
            );
            tokio::task::yield_now().await;
            assert!(
                !was_woken.load(Ordering::Relaxed),
                "blocked backlog must sleep"
            );

            drop(held);
            assert!(was_woken.load(Ordering::Relaxed));
            let Poll::Ready(Ok(decision)) = Pin::new(&mut scheduler)
                .poll_schedule_next(cache.view(), &mut Context::from_waker(&waker))
            else {
                panic!("released capacity should admit a batch of invocations");
            };
            assert_eq!(decision.num_run(), CAPACITY);
            assert_eq!(
                scheduler
                    .q
                    .keys()
                    .filter(|&h| scheduler.eligible.find_blocking_resource(h).is_some())
                    .count(),
                NUM_QUEUES - CAPACITY
            );
        });
        local.await;
    }

    #[restate_core::test]
    async fn blocked_heads_ask_for_eager_suspension() {
        use restate_worker_api::invoker::{SuspensionDemand, SuspensionResource};

        const NUM_QUEUES: usize = 4;
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(NUM_QUEUES);
        let mut txn = rocksdb.transaction();
        for index in 0..NUM_QUEUES {
            enqueue_entry(&mut txn, &mut cache, &test_qid(index as u64), 1, 0, None).await;
        }
        txn.commit().await.unwrap();
        drop(txn);

        // The node's only invoker slot is held, e.g. by an invocation waiting on an await point.
        let mut capacity = Concurrency::new(NonZeroUsize::new(1));
        let _held = capacity.acquire().await;

        let demand = SuspensionDemand::default();
        let checks = Arc::new(std::sync::Mutex::new(Vec::new()));
        let joined = Arc::clone(&checks);
        let db = rocksdb.partition_db();
        let mut scheduler = DRRScheduler::new(
            NonZeroU16::new(100).unwrap(),
            NonZeroU16::new(100).unwrap(),
            create_resource_manager(db, capacity)
                .await
                .with_eager_suspension(
                    demand.clone(),
                    Box::new(move |resource| joined.lock().unwrap().push(resource)),
                ),
            db.clone(),
            cache.view(),
            RefillMode::Blocking,
        );

        // Poll until every queue is parked. The invoker is told once when a queue joins the
        // wait-list, not on later polls.
        for _ in 0..10 {
            assert!(
                poll_scheduler(Pin::new(&mut scheduler), cache.view()).is_pending(),
                "no capacity, nothing can run"
            );
            tokio::task::yield_now().await;
        }
        assert_eq!(
            scheduler
                .q
                .keys()
                .filter(|&h| scheduler.eligible.find_blocking_resource(h).is_some())
                .count(),
            NUM_QUEUES
        );
        assert_eq!(
            *checks.lock().unwrap(),
            vec![SuspensionResource::InvokerConcurrency; NUM_QUEUES]
        );
        assert_eq!(
            demand.suspensions_needed(&SuspensionResource::InvokerConcurrency),
            NUM_QUEUES
        );
    }

    #[restate_core::test]
    async fn invalidating_a_notified_head_unblocks_the_next_queue() {
        let mut rocksdb = storage_test_environment().await;

        for pause_queue in [false, true] {
            let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);
            let qids = if pause_queue {
                [test_qid(7100), test_qid(7101)]
            } else {
                [test_qid(7200), test_qid(7201)]
            };
            let mut txn = rocksdb.transaction();
            let mut keys = Vec::new();
            for qid in &qids {
                keys.push(enqueue_entry(&mut txn, &mut cache, qid, 1, 0, None).await);
            }
            txn.commit().await.unwrap();
            drop(txn);

            let mut capacity = Concurrency::new(Some(NonZeroUsize::MIN));
            let held = capacity.acquire().await;
            let db = rocksdb.partition_db();
            let mut scheduler = DRRScheduler::new(
                NonZeroU16::new(100).unwrap(),
                NonZeroU16::new(100).unwrap(),
                create_resource_manager(db, capacity).await,
                db.clone(),
                cache.view(),
                RefillMode::Blocking,
            );
            let was_woken = Arc::new(AtomicBool::new(false));
            let waker = Waker::from(Arc::new(TestWaker(Arc::clone(&was_woken))));
            tokio::task::yield_now().await;
            assert!(
                Pin::new(&mut scheduler)
                    .poll_schedule_next(cache.view(), &mut Context::from_waker(&waker))
                    .is_pending()
            );

            // Interrupt after notification, before the queue can consume its permit.
            drop(held);
            scheduler
                .resource_manager
                .poll_resources(&mut Context::from_waker(&waker), &mut scheduler.eligible);
            let notified = qids
                .iter()
                .position(|qid| {
                    let handle = cache.view().handle_for(qid).unwrap();
                    scheduler.eligible.find_blocking_resource(handle).is_none()
                })
                .expect("one queue must have been notified");

            let mut events = Vec::new();
            let mut txn = rocksdb.transaction();
            let header = read_header(&txn, &qids[notified], keys[notified].entry_id()).await;
            let mut queue = VQueue::get(&qids[notified], &mut txn, &mut cache, Some(&mut events))
                .await
                .unwrap()
                .unwrap();
            let at = UniqueTimestamp::try_from(1_200u64).unwrap();
            if pause_queue {
                queue.pause_queue(at);
            } else {
                queue.pause_entry(at, &header, &entry_target(), EntryOrigin::default());
            }
            txn.commit().await.unwrap();
            drop(txn);
            was_woken.store(false, Ordering::Relaxed);
            for event in events {
                scheduler.on_inbox_event(cache.view(), event);
            }
            assert!(was_woken.load(Ordering::Relaxed));

            tokio::task::yield_now().await;
            let Poll::Ready(Ok(decision)) = poll_scheduler(Pin::new(&mut scheduler), cache.view())
            else {
                panic!("removing the notified head must unblock the next queue");
            };
            assert_eq!(run_keys(&decision), vec![keys[1 - notified]]);
        }
    }

    #[restate_core::test]
    async fn get_status_reports_invoker_throttling_retry_estimate() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);
        let qid1 = test_qid(21_101);
        let qid2 = test_qid(21_102);

        let mut txn = rocksdb.transaction();
        enqueue_entry(&mut txn, &mut cache, &qid1, 1, 0, None).await;
        enqueue_entry(&mut txn, &mut cache, &qid2, 2, 0, None).await;
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        let throttling_bucket = GlobalTokenBucket::new(
            gardal::Limit::per_second_and_burst(
                NonZeroU32::new(1).unwrap(),
                NonZeroU32::new(1).unwrap(),
            ),
            gardal::TokioClock,
        );

        let db = rocksdb.partition_db();
        let mut scheduler = DRRScheduler::new(
            NonZeroU16::new(100).unwrap(),
            NonZeroU16::new(100).unwrap(),
            create_resource_manager_with_throttling(
                db,
                Concurrency::new_unlimited(),
                Some(throttling_bucket),
            )
            .await,
            db.clone(),
            cache.view(),
            RefillMode::Blocking,
        );

        let Poll::Ready(Ok(decision)) = poll_scheduler(Pin::new(&mut scheduler), cache.view())
        else {
            panic!("expected decision");
        };
        assert_eq!(decision.num_run(), 1);

        let running_qid = decision
            .qids
            .keys()
            .next()
            .cloned()
            .expect("a single queue should be scheduled");
        let blocked_qid = if running_qid == qid1 { qid2 } else { qid1 };

        let h_blocked = cache.view().handle_for(&blocked_qid).unwrap();
        let h_running = cache.view().handle_for(&running_qid).unwrap();

        let blocked_status = scheduler.get_status(cache.view(), h_blocked).status;
        let SchedulingStatus::BlockedOn(BlockedResource::InvokerThrottling { estimated_retry_at }) =
            blocked_status
        else {
            panic!("expected invoker throttling blocked status");
        };
        assert!(estimated_retry_at.is_some());

        assert_eq!(
            scheduler.get_status(cache.view(), h_running).status,
            SchedulingStatus::Empty
        );
    }

    #[restate_core::test]
    async fn waiters_outside_throttling_window_report_no_estimate() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);

        let qids = [
            test_qid(22_001),
            test_qid(22_002),
            test_qid(22_003),
            test_qid(22_004),
            test_qid(22_005),
        ];

        let mut txn = rocksdb.transaction();
        for (idx, qid) in qids.iter().enumerate() {
            enqueue_entry(
                &mut txn,
                &mut cache,
                qid,
                u8::try_from(idx + 1).unwrap(),
                0,
                None,
            )
            .await;
        }
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        let throttling_bucket = GlobalTokenBucket::new(
            gardal::Limit::per_second_and_burst(
                NonZeroU32::new(1).unwrap(),
                NonZeroU32::new(2).unwrap(),
            ),
            gardal::TokioClock,
        );

        let db = rocksdb.partition_db();
        let mut scheduler = DRRScheduler::new(
            NonZeroU16::new(100).unwrap(),
            NonZeroU16::new(100).unwrap(),
            create_resource_manager_with_throttling(
                db,
                Concurrency::new_unlimited(),
                Some(throttling_bucket),
            )
            .await,
            db.clone(),
            cache.view(),
            RefillMode::Blocking,
        );

        let Poll::Ready(Ok(_decision)) = poll_scheduler(Pin::new(&mut scheduler), cache.view())
        else {
            panic!("expected decision");
        };

        let mut some_estimate = 0;
        let mut none_estimate = 0;

        for qid in &qids {
            let handle = cache.view().handle_for(qid).unwrap();
            if let SchedulingStatus::BlockedOn(BlockedResource::InvokerThrottling {
                estimated_retry_at,
            }) = scheduler.get_status(cache.view(), handle).status
            {
                if estimated_retry_at.is_some() {
                    some_estimate += 1;
                } else {
                    none_estimate += 1;
                }
            }
        }

        assert!(some_estimate >= 1);
        assert!(none_estimate >= 1);
    }

    #[restate_core::test]
    async fn max_items_per_decision_limit() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);

        let mut txn = rocksdb.transaction();
        for i in 1..=5u64 {
            let qid = test_qid(9000 + i);
            enqueue_entry(&mut txn, &mut cache, &qid, i as u8, 0, None).await;
        }
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        let db = rocksdb.partition_db();
        let mut scheduler = DRRScheduler::new(
            NonZeroU16::new(100).unwrap(),
            NonZeroU16::new(2).unwrap(),
            create_resource_manager(db, Concurrency::new_unlimited()).await,
            db.clone(),
            cache.view(),
            RefillMode::Blocking,
        );

        if let Poll::Ready(Ok(decision)) = poll_scheduler(Pin::new(&mut scheduler), cache.view()) {
            assert!(!decision.is_empty());
            assert!(decision.total_items() <= 2);
        }
    }

    #[restate_core::test]
    async fn higher_priority_preempts_between_polls() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);
        let qid = test_qid(14_000);
        let mut events = Vec::new();

        let mut txn = rocksdb.transaction();
        for i in 1..=7 {
            enqueue_entry(&mut txn, &mut cache, &qid, i, 10_000, None).await;
        }
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        let db = rocksdb.partition_db();
        let mut scheduler = DRRScheduler::new(
            NonZeroU16::new(100).unwrap(),
            NonZeroU16::new(2).unwrap(),
            create_resource_manager(db, Concurrency::new_unlimited()).await,
            db.clone(),
            cache.view(),
            RefillMode::Blocking,
        );

        let Poll::Ready(Ok(decision)) = poll_scheduler(Pin::new(&mut scheduler), cache.view())
        else {
            panic!("expected decision");
        };
        let mut in_flight = run_keys(&decision);
        assert_eq!(in_flight.len(), 2);
        assert_eq!(in_flight[0].seq().as_u64(), 1);
        assert_eq!(in_flight[1].seq().as_u64(), 2);

        let mut txn = rocksdb.transaction();
        events.clear();
        enqueue_entry(&mut txn, &mut cache, &qid, 125, 0, Some(&mut events)).await;
        txn.commit().await.expect("commit should succeed");
        drop(txn);
        for event in events.drain(..) {
            scheduler.on_inbox_event(cache.view(), event);
        }

        let Poll::Ready(Ok(decision)) = poll_scheduler(Pin::new(&mut scheduler), cache.view())
        else {
            panic!("expected decision");
        };
        let next_keys = run_keys(&decision);
        assert_eq!(next_keys.len(), 2);
        assert_eq!(next_keys[0].seq().as_u64(), 125);
        assert_eq!(next_keys[1].seq().as_u64(), 3);
        in_flight.extend(next_keys);

        let mut txn = rocksdb.transaction();
        events.clear();
        for key in in_flight.drain(..) {
            move_to_running(&mut txn, &mut cache, &qid, &key, Some(&mut events)).await;
        }
        txn.commit().await.expect("commit should succeed");
        drop(txn);
        for event in events.drain(..) {
            scheduler.on_inbox_event(cache.view(), event);
        }

        let Poll::Ready(Ok(decision)) = poll_scheduler(Pin::new(&mut scheduler), cache.view())
        else {
            panic!("expected decision");
        };
        let keys = run_keys(&decision);
        assert_eq!(keys.len(), 2);
        assert_eq!(keys[0].seq().as_u64(), 4);
        assert_eq!(keys[1].seq().as_u64(), 5);
    }

    #[restate_core::test]
    async fn get_status_reflects_scheduling_states() {
        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);
        let qid1 = test_qid(21_001);
        let qid2 = test_qid(21_002);

        let mut txn = rocksdb.transaction();
        for i in 1..=2u8 {
            let key = enqueue_entry(&mut txn, &mut cache, &qid1, i, 0, None).await;
            move_to_running(&mut txn, &mut cache, &qid1, &key, None).await;
        }
        enqueue_entry(&mut txn, &mut cache, &qid1, 3, 0, None).await;
        enqueue_entry(&mut txn, &mut cache, &qid2, 10, 0, None).await;
        txn.commit().await.expect("commit should succeed");
        drop(txn);

        let db = rocksdb.partition_db();
        let mut scheduler = DRRScheduler::new(
            NonZeroU16::new(100).unwrap(),
            NonZeroU16::new(10).unwrap(),
            create_resource_manager(db, Concurrency::new(Some(NonZeroUsize::new(1).unwrap())))
                .await,
            db.clone(),
            cache.view(),
            RefillMode::Blocking,
        );

        let h_qid1 = cache.view().handle_for(&qid1).unwrap();
        let h_qid2 = cache.view().handle_for(&qid2).unwrap();

        assert_eq!(
            scheduler.get_status(cache.view(), h_qid1).status,
            SchedulingStatus::Ready
        );
        assert_eq!(
            scheduler.get_status(cache.view(), h_qid2).status,
            SchedulingStatus::Ready
        );

        let Poll::Ready(Ok(decision)) = poll_scheduler(Pin::new(&mut scheduler), cache.view())
        else {
            panic!("expected decision");
        };
        assert_eq!(decision.total_items(), 3);
        assert_eq!(decision.num_queues(), 2);

        let status = scheduler.get_status(cache.view(), h_qid1);
        assert_eq!(
            status.status,
            SchedulingStatus::BlockedOn(BlockedResource::InvokerConcurrency)
        );
        assert_eq!(status.waiting_inbox, 1);
        assert_eq!(status.remaining_running, 0);

        let status = scheduler.get_status(cache.view(), h_qid2);
        assert_eq!(status.status, SchedulingStatus::Empty);
        assert_eq!(status.waiting_inbox, 0);
        assert_eq!(status.remaining_running, 0);

        let qid2_key = decision
            .qids
            .get(&qid2)
            .and_then(|actions| {
                actions.iter().find_map(|action| match action {
                    SchedulerAction::Run(run) => Some(run.key),
                    _ => None,
                })
            })
            .expect("qid2 run action should exist");

        let metas = cache.view();
        let qid2_slot = metas.get(h_qid2).unwrap();
        let mut scheduler = Pin::new(&mut scheduler);
        let resources = scheduler
            .as_mut()
            .confirm_run_attempt(h_qid2, qid2_slot, &qid2_key);
        assert!(resources.is_some());
        drop(resources);

        let Poll::Ready(Ok(decision)) = poll_scheduler(scheduler.as_mut(), cache.view()) else {
            panic!("expected decision");
        };
        assert_eq!(decision.total_items(), 1);
        assert_eq!(decision.num_queues(), 1);

        assert_eq!(
            scheduler.get_status(cache.view(), h_qid1).status,
            SchedulingStatus::Empty
        );
        assert_eq!(
            scheduler.get_status(cache.view(), h_qid2).status,
            SchedulingStatus::Dormant
        );
        assert!(matches!(
            poll_scheduler(scheduler.as_mut(), cache.view()),
            Poll::Pending
        ));
    }

    /// Regression test for #5951: after a backward wall-clock step followed by a server restart
    /// (partition leader change), an invocation that had no delay/timer and was running at the
    /// restart is yielded back to the inbox with `next_run_at: None` while holding its virtual
    /// object lock. Even when its original HLC `created_at` (and even the post-restart HLC `at`)
    /// lies ahead of the stepped-back `SchedulerClock`, the yielded entry must be immediately
    /// eligible (`Ready` / `SchedulerAction::Run`) rather than parked in `Scheduled(created_at)`,
    /// whereas genuinely delayed (`Status::Scheduled`) and retry-backoff (`Status::BackingOff`)
    /// entries remain gated until `SchedulerClock` reaches their `run_at`.
    #[restate_core::test]
    async fn backward_clock_step_does_not_hold_yielded_or_asap_entries() {
        use restate_storage_api::vqueue_table::scheduler::YieldReason;
        use restate_types::LockName;
        use restate_types::vqueues::HandlerRef;
        use restate_util_string::ReString;

        let mut rocksdb = storage_test_environment().await;
        let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);
        let qid_yielded = test_qid(31_001);
        let qid_scheduled = test_qid(31_002);
        let qid_backoff = test_qid(31_003);

        // Simulate a wall clock that was 300s ahead when the invocation was created and started
        // (so `created_at` is `now + 300s` relative to the current `SchedulerClock` after restart).
        let now_ms = MillisSinceEpoch::now().as_u64();
        let ahead_created_ms = MillisSinceEpoch::new(now_ms + 300_000);
        let ahead_created_at = UniqueTimestamp::try_from_unix_millis(ahead_created_ms).unwrap();
        let ahead_started_at =
            UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(now_ms + 300_100)).unwrap();

        let vo_target = EntryTargetRef::VirtualObject {
            scope: None,
            service: "Counter",
            key: "k1",
            handler: HandlerRef::UserHandler("add"),
        };
        let lock_name = LockName::new(ServiceName::new("Counter"), ReString::from("k1"));

        // 1. Create an ASAP invocation (`run_at: None`) on a VirtualObject at `now + 300s` and
        //    move it to `Running` so it holds the virtual object lock (`has_lock: true`).
        let mut txn = rocksdb.transaction();
        let running_entry_id = EntryId::new(EntryKind::Invocation, [1u8; EntryId::REMAINDER_LEN]);
        {
            let mut vqueue = VQueue::<VQueueEvent, _>::get_or_create_vqueue(
                ahead_created_at,
                &qid_yielded,
                &mut txn,
                &mut cache,
                None,
                &ServiceName::new("Counter"),
                &None,
                &LimitKey::None,
                &Some(lock_name.clone()),
            )
            .await
            .unwrap();
            vqueue.enqueue_new(
                ahead_created_at,
                &vo_target,
                EntryOrigin::default(),
                1u64,
                None,
                running_entry_id,
                EntryMetadata::default(),
            );
        }
        let header = read_header(&txn, &qid_yielded, &running_entry_id).await;
        assert_eq!(header.status(), Status::New);
        let running_key = {
            let mut vqueue =
                VQueue::<VQueueEvent, _>::get(&qid_yielded, &mut txn, &mut cache, None)
                    .await
                    .unwrap()
                    .unwrap();
            vqueue.run_entry(
                ahead_started_at,
                &header,
                &vo_target,
                EntryOrigin::default(),
                WaitStats::default(),
                Status::Started,
            )
        };
        assert!(running_key.has_lock());

        // 2. Also enqueue an explicitly future-scheduled invocation (`Status::Scheduled`) and a
        //    transient-error backing-off invocation (`Status::BackingOff`) at `now + 300s` to
        //    verify they STILL wait for `SchedulerClock`.
        let scheduled_key = enqueue_entry_with_run_at(
            &mut txn,
            &mut cache,
            &qid_scheduled,
            2,
            ahead_created_ms,
            None,
        )
        .await;
        let backoff_init_key = enqueue_entry(&mut txn, &mut cache, &qid_backoff, 3, 0, None).await;
        let backoff_running_key =
            move_to_running(&mut txn, &mut cache, &qid_backoff, &backoff_init_key, None).await;
        let backoff_resume_at = RoughTimestamp::from_unix_millis_ceil(ahead_created_ms);
        {
            let backoff_header =
                read_header(&txn, &qid_backoff, backoff_running_key.entry_id()).await;
            let mut vqueue =
                VQueue::<VQueueEvent, _>::get(&qid_backoff, &mut txn, &mut cache, None)
                    .await
                    .unwrap()
                    .unwrap();
            vqueue.yield_entry(
                ahead_started_at,
                &backoff_header,
                &entry_target(),
                EntryOrigin::default(),
                Some(backoff_resume_at),
                YieldReason::TransientError {
                    retry_attempts: 1,
                    retry_count_since_last_stored_command: 1,
                },
            );
        }
        txn.commit().await.unwrap();
        drop(txn);

        // 3. Simulate server restart after the wall clock stepped back by 300s (so current
        //    `SchedulerClock.now_millis()` is `now_ms`, 300s behind `ahead_created_ms`).
        let db = rocksdb.partition_db();
        let mut scheduler = create_scheduler(db, &cache).await;

        // First poll after restart yields the running entry with `PartitionLeaderChange` and
        // parks the `Scheduled` and `BackingOff` queues.
        let Poll::Ready(Ok(decision1)) = poll_scheduler(Pin::new(&mut scheduler), cache.view())
        else {
            panic!("expected yield decision for running entry on restart");
        };
        assert_eq!(decision1.num_yield(), 1);
        assert_eq!(decision1.num_run(), 0);
        let yield_action = match &decision1.qids[&qid_yielded][0] {
            SchedulerAction::Yield(y) => y.clone(),
            other => panic!("expected YieldAction, got {other:?}"),
        };
        assert_eq!(yield_action.key, running_key);
        assert_eq!(yield_action.next_run_at, None);
        assert!(matches!(
            yield_action.reason,
            YieldReason::PartitionLeaderChange
        ));

        // Verify `Scheduled` and `BackingOff` queues are still parked in `SchedulingStatus::Scheduled`.
        let h_scheduled = cache.view().handle_for(&qid_scheduled).unwrap();
        let h_backoff = cache.view().handle_for(&qid_backoff).unwrap();
        assert!(matches!(
            scheduler.get_status(cache.view(), h_scheduled).status,
            SchedulingStatus::Scheduled { .. }
        ));
        assert!(matches!(
            scheduler.get_status(cache.view(), h_backoff).status,
            SchedulingStatus::Scheduled { .. }
        ));
        let _ = scheduled_key;

        // 4. Apply `yield_entry` BOTH when the WAL record timestamp `at` is stepped-back (`now_ms`,
        //    single-node restart) AND when `at` is still ahead (`now_ms + 299_000`, e.g. HLC
        //    ratcheted by a peer or persisted state). Testing the harder ratcheted-HLC case proves
        //    `check_eligibility` does not park `Status::Yielded` even if `at` itself is ahead of
        //    `SchedulerClock`, while testing stepped-back `at` also verifies `run_at` clamping!
        let ratcheted_hlc_at =
            UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(now_ms + 299_000)).unwrap();
        let mut events = Vec::new();
        let mut txn = rocksdb.transaction();
        let header_before_yield = read_header(&txn, &qid_yielded, &running_entry_id).await;
        {
            let mut vqueue = VQueue::get(&qid_yielded, &mut txn, &mut cache, Some(&mut events))
                .await
                .unwrap()
                .unwrap();
            vqueue.yield_entry(
                ratcheted_hlc_at,
                &header_before_yield,
                &vo_target,
                EntryOrigin::default(),
                yield_action.next_run_at,
                yield_action.reason,
            );
        }
        let header_after_yield = read_header(&txn, &qid_yielded, &running_entry_id).await;
        assert_eq!(header_after_yield.stage(), Stage::Inbox);
        assert_eq!(header_after_yield.status(), Status::Yielded);
        assert!(header_after_yield.has_lock());
        // `run_at` was clamped down from `now + 300s` to `ratcheted_hlc_at` (`now + 299s`), which
        // is STILL 299s ahead of `SchedulerClock`!
        assert_eq!(
            header_after_yield.entry_key().run_at(),
            RoughTimestamp::from(ratcheted_hlc_at)
        );
        txn.commit().await.unwrap();
        drop(txn);

        for event in events {
            scheduler.on_inbox_event(cache.view(), event);
        }

        // 5. Next scheduler poll MUST immediately emit `SchedulerAction::Run` for the yielded
        //    invocation instead of holding it (and its virtual object lock) for 299-300s!
        let Poll::Ready(Ok(decision2)) = poll_scheduler(Pin::new(&mut scheduler), cache.view())
        else {
            let h_yielded = cache.view().handle_for(&qid_yielded).unwrap();
            panic!(
                "yielded entry was parked instead of running immediately; status = {:?}",
                scheduler.get_status(cache.view(), h_yielded).status
            );
        };
        assert_eq!(decision2.num_run(), 1);
        assert_eq!(run_keys(&decision2), vec![*header_after_yield.entry_key()]);
    }
}
