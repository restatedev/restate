// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::fs;
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use restate_clock::time::MillisSinceEpoch;
use restate_futures_util::concurrency::Concurrency;
use restate_limiter::{LimitKey, RulePattern, RuleUpdate};
use restate_memory::{MemoryPool, NonZeroByteCount};
use restate_partition_store::{
    PartitionDb, PartitionStore, PartitionStoreManager, PartitionStoreTransaction,
};
use restate_rocksdb::RocksDbManager;
use restate_storage_api::Transaction;
use restate_storage_api::vqueue_table::scheduler::SchedulerAction;
use restate_storage_api::vqueue_table::stats::WaitStats;
use restate_storage_api::vqueue_table::{
    EntryKey, EntryMetadata, EntryOrigin, ReadVQueueTable, Status,
};
use restate_types::clock::UniqueTimestamp;
use restate_types::identifiers::{BaseEntryId, PartitionId, PartitionKey, WithPartitionKey};
use restate_types::partitions::Partition;
use restate_types::sharding::KeyRange;
use restate_types::vqueues::{EntryId, EntryKind, EntryTargetRef, VQueueId};
use restate_types::{Scope, ServiceName};
use restate_util_string::ReString;
use restate_worker_api::resources::{ReservedResources, UserLimits, UserPermitParker};

use crate::cache::VQueuesMetaCache;
use crate::scheduler::drr::DRRScheduler;
use crate::scheduler::{RefillMode, ResourceManager};
use crate::{VQueue, VQueueEvent};

const TEST_VQUEUES_CAPACITY: usize = 1024;
/// Base timestamp safely in the past so enqueued entries are immediately runnable in `DRRScheduler`,
/// while preserving strictly increasing `(run_at, seq)` `EntryKey` order.
const BASE_RUN_AT_MS: u64 = 1_700_000_000_000;

async fn storage_test_environment(partition_id: u16) -> PartitionStore {
    RocksDbManager::init();

    let manager = PartitionStoreManager::create(true)
        .await
        .expect("DB storage creation succeeds");
    manager
        .open(
            &Partition::new(
                PartitionId::from(partition_id),
                KeyRange::new(0, PartitionKey::MAX - 1),
            ),
            None,
        )
        .await
        .expect("DB storage open succeeds")
}

fn entry_id_from_u64(id: u64) -> EntryId {
    let mut remainder = [0u8; EntryId::REMAINDER_LEN];
    remainder[..8].copy_from_slice(&id.to_be_bytes());
    EntryId::new(EntryKind::Invocation, remainder)
}

fn target_for<'a>(scope: &'a Scope, service: &'a str) -> EntryTargetRef<'a> {
    EntryTargetRef::Service {
        scope: Some(scope.as_str()),
        service,
        handler: "call",
    }
}

#[allow(clippy::too_many_arguments)]
async fn enqueue_scoped_entry(
    txn: &mut PartitionStoreTransaction<'_>,
    cache: &mut VQueuesMetaCache,
    qid: &VQueueId,
    scope: &Scope,
    service: &str,
    id: u64,
    run_at_ms: u64,
    events: &mut Vec<VQueueEvent>,
) -> EntryId {
    let created_at = UniqueTimestamp::try_from(BASE_RUN_AT_MS + id).unwrap();
    let run_at = MillisSinceEpoch::new(BASE_RUN_AT_MS + run_at_ms);
    let entry_id = entry_id_from_u64(id);

    let mut vqueue = VQueue::get_or_create_vqueue(
        created_at,
        qid,
        txn,
        cache,
        Some(events),
        &ServiceName::new(service),
        &Some(scope.clone()),
        &LimitKey::None,
        &None,
    )
    .await
    .expect("vqueue should be created");

    vqueue.enqueue_new(
        created_at,
        &target_for(scope, service),
        EntryOrigin::default(),
        id,
        Some(run_at),
        entry_id,
        EntryMetadata::default(),
    );
    entry_id
}

#[allow(clippy::too_many_arguments)]
async fn move_scoped_to_running(
    txn: &mut PartitionStoreTransaction<'_>,
    cache: &mut VQueuesMetaCache,
    qid: &VQueueId,
    scope: &Scope,
    service: &str,
    entry_id: &EntryId,
    ts_offset: u64,
    events: &mut Vec<VQueueEvent>,
) {
    let at = UniqueTimestamp::try_from(BASE_RUN_AT_MS + 10_000_000 + ts_offset).unwrap();
    let header = txn
        .get_vqueue_entry_status(&BaseEntryId::new(qid.partition_key(), *entry_id))
        .await
        .expect("header lookup")
        .expect("header exists");
    let mut vqueue = VQueue::get_or_create_vqueue(
        at,
        qid,
        txn,
        cache,
        Some(events),
        &ServiceName::new(service),
        &Some(scope.clone()),
        &LimitKey::None,
        &None,
    )
    .await
    .expect("vqueue exists");
    vqueue.run_entry(
        at,
        &header,
        &target_for(scope, service),
        EntryOrigin::default(),
        WaitStats::default(),
        Status::Started,
    );
}

#[allow(clippy::too_many_arguments)]
async fn suspend_scoped_entry(
    txn: &mut PartitionStoreTransaction<'_>,
    cache: &mut VQueuesMetaCache,
    qid: &VQueueId,
    scope: &Scope,
    service: &str,
    entry_id: &EntryId,
    ts_offset: u64,
    events: &mut Vec<VQueueEvent>,
) {
    let at = UniqueTimestamp::try_from(BASE_RUN_AT_MS + 20_000_000 + ts_offset).unwrap();
    let header = txn
        .get_vqueue_entry_status(&BaseEntryId::new(qid.partition_key(), *entry_id))
        .await
        .expect("header lookup")
        .expect("header exists");
    let mut vqueue = VQueue::get_or_create_vqueue(
        at,
        qid,
        txn,
        cache,
        Some(events),
        &ServiceName::new(service),
        &Some(scope.clone()),
        &LimitKey::None,
        &None,
    )
    .await
    .expect("vqueue exists");
    vqueue.suspend_entry(
        at,
        &header,
        &target_for(scope, service),
        EntryOrigin::default(),
    );
}

#[allow(clippy::too_many_arguments)]
async fn wake_up_scoped_entry(
    txn: &mut PartitionStoreTransaction<'_>,
    cache: &mut VQueuesMetaCache,
    qid: &VQueueId,
    scope: &Scope,
    service: &str,
    entry_id: &EntryId,
    ts_offset: u64,
    events: &mut Vec<VQueueEvent>,
) {
    let at = UniqueTimestamp::try_from(BASE_RUN_AT_MS + 30_000_000 + ts_offset).unwrap();
    let header = txn
        .get_vqueue_entry_status(&BaseEntryId::new(qid.partition_key(), *entry_id))
        .await
        .expect("header lookup")
        .expect("header exists");
    let mut vqueue = VQueue::get_or_create_vqueue(
        at,
        qid,
        txn,
        cache,
        Some(events),
        &ServiceName::new(service),
        &Some(scope.clone()),
        &LimitKey::None,
        &None,
    )
    .await
    .expect("vqueue exists");
    // Mirrors production (`state_machine/mod.rs:5368`): `run_at = None` preserves original EntryKey!
    vqueue.wake_up(
        at,
        &header,
        &target_for(scope, service),
        EntryOrigin::default(),
        None,
        None,
    );
}

#[allow(clippy::too_many_arguments)]
async fn end_scoped_entry(
    txn: &mut PartitionStoreTransaction<'_>,
    cache: &mut VQueuesMetaCache,
    qid: &VQueueId,
    scope: &Scope,
    service: &str,
    entry_id: &EntryId,
    ts_offset: u64,
    events: &mut Vec<VQueueEvent>,
) {
    let at = UniqueTimestamp::try_from(BASE_RUN_AT_MS + 40_000_000 + ts_offset).unwrap();
    let header = txn
        .get_vqueue_entry_status(&BaseEntryId::new(qid.partition_key(), *entry_id))
        .await
        .expect("header lookup")
        .expect("header exists");
    let vqueue = VQueue::get_or_create_vqueue(
        at,
        qid,
        txn,
        cache,
        Some(events),
        &ServiceName::new(service),
        &Some(scope.clone()),
        &LimitKey::None,
        &None,
    )
    .await
    .expect("vqueue exists");
    vqueue.end(
        at,
        &header,
        &target_for(scope, service),
        EntryOrigin::default(),
        Status::Succeeded,
        Duration::from_secs(60),
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SimPhase {
    Queued,
    AwaitingHeld,
    AwaitingParked,
    Suspended,
    Completed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum SimEvent {
    ParentArrive { count: usize },
    ChildDone { child_id: u64 },
    ParentTimeout { parent_id: u64 },
}

struct ReproMetrics {
    pre_spike_completed: usize,
    post_spike_completed: usize,
    end_parent_queued: usize,
    end_child_queued: usize,
    warm_reacquires: usize,
    contended_suspends: usize,
}

async fn run_real_scheduler_spike_scenario(park_on_await: bool) -> ReproMetrics {
    let mut store = storage_test_environment(if park_on_await { 2 } else { 1 }).await;
    let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);
    let scope = Scope::try_non_interned("tenants").unwrap();
    let qid_p = VQueueId::custom(scope.partition_key(), "parent_svc");
    let qid_c = VQueueId::custom(scope.partition_key(), "child_svc");

    let db: &PartitionDb = store.partition_db();
    let rm = ResourceManager::create(
        db.clone(),
        Concurrency::new_unlimited(),
        None,
        MemoryPool::unlimited(),
        NonZeroByteCount::new(NonZeroUsize::new(1024).unwrap()),
    )
    .await
    .expect("resource manager creation succeeds");
    let permit_parker: Rc<dyn UserPermitParker> = rm.permit_parker();

    // Shared scope rule: concurrency = 2 for both parent and child vqueues.
    rm.on_rules_updated(Box::new([RuleUpdate::Upsert {
        pattern: "tenants".parse::<RulePattern<ReString>>().unwrap(),
        limit: UserLimits::new(NonZeroU32::new(2)),
    }]));

    let mut scheduler = DRRScheduler::new(
        NonZeroU16::new(100).unwrap(),
        NonZeroU16::new(100).unwrap(),
        rm,
        db.clone(),
        cache.view(),
        RefillMode::Blocking,
    );

    const K_CHILDREN: usize = 2;
    const INACTIVITY_TIMEOUT_MS: u64 = 5_000;
    const CHILD_WORK_MS: u64 = 10;
    const INTER_ARRIVAL_MS: u64 = 500; // 2.0 parents/s (well below healthy ~66/s, well above C/T = 0.4/s)
    const SPIKE_AT_MS: u64 = 4_000;
    const END_MS: u64 = 29_000;

    let mut timeline: BinaryHeap<Reverse<(u64, u64, SimEvent)>> = BinaryHeap::new();
    let mut tie = 0u64;
    let push_ev = |timeline: &mut BinaryHeap<Reverse<(u64, u64, SimEvent)>>,
                   tie: &mut u64,
                   at_ms: u64,
                   ev: SimEvent| {
        *tie += 1;
        timeline.push(Reverse((at_ms, *tie, ev)));
    };

    let mut t = 0u64;
    while t <= END_MS {
        push_ev(
            &mut timeline,
            &mut tie,
            t,
            SimEvent::ParentArrive { count: 1 },
        );
        t += INTER_ARRIVAL_MS;
    }
    push_ev(
        &mut timeline,
        &mut tie,
        SPIKE_AT_MS,
        SimEvent::ParentArrive { count: 6 },
    );

    let mut next_id = 1u64;
    let mut ts_seq = 1u64;
    let mut parent_phase: HashMap<u64, SimPhase> = HashMap::new();
    let mut parent_children_done: HashMap<u64, usize> = HashMap::new();
    let mut child_to_parent: HashMap<u64, u64> = HashMap::new();
    let mut held_permits: HashMap<u64, ReservedResources> = HashMap::new();
    let mut entry_id_to_u64: HashMap<EntryId, u64> = HashMap::new();
    let mut id_to_entry_id: HashMap<u64, EntryId> = HashMap::new();

    let mut pre_spike_completed = 0usize;
    let mut post_spike_completed = 0usize;
    let mut warm_reacquires = 0usize;
    let mut contended_suspends = 0usize;

    let mut scheduler = Pin::new(&mut scheduler);

    while let Some(Reverse((now_ms, _, ev))) = timeline.pop() {
        if now_ms > END_MS {
            break;
        }
        let mut vq_events = Vec::new();
        match ev {
            SimEvent::ParentArrive { count } => {
                let mut txn = store.transaction();
                for _ in 0..count {
                    let pid = next_id;
                    next_id += 1;
                    let eid = enqueue_scoped_entry(
                        &mut txn,
                        &mut cache,
                        &qid_p,
                        &scope,
                        "parent_svc",
                        pid,
                        now_ms,
                        &mut vq_events,
                    )
                    .await;
                    entry_id_to_u64.insert(eid, pid);
                    id_to_entry_id.insert(pid, eid);
                    parent_phase.insert(pid, SimPhase::Queued);
                    parent_children_done.insert(pid, 0);
                }
                txn.commit().await.unwrap();
            }
            SimEvent::ParentTimeout { parent_id } => {
                if matches!(
                    parent_phase.get(&parent_id),
                    Some(SimPhase::AwaitingHeld | SimPhase::AwaitingParked)
                ) {
                    let eid = id_to_entry_id[&parent_id];
                    let mut txn = store.transaction();
                    ts_seq += 1;
                    suspend_scoped_entry(
                        &mut txn,
                        &mut cache,
                        &qid_p,
                        &scope,
                        "parent_svc",
                        &eid,
                        ts_seq,
                        &mut vq_events,
                    )
                    .await;
                    txn.commit().await.unwrap();
                    parent_phase.insert(parent_id, SimPhase::Suspended);
                    // Drop ReservedResources (if parked, LimitKeyConcurrency was already removed so no double-release!)
                    held_permits.remove(&parent_id);
                }
            }
            SimEvent::ChildDone { child_id } => {
                let pid = child_to_parent[&child_id];
                let ceid = id_to_entry_id[&child_id];
                let mut txn = store.transaction();
                ts_seq += 1;
                end_scoped_entry(
                    &mut txn,
                    &mut cache,
                    &qid_c,
                    &scope,
                    "child_svc",
                    &ceid,
                    ts_seq,
                    &mut vq_events,
                )
                .await;
                txn.commit().await.unwrap();
                // Child finishes -> releases its LimitKeyConcurrency permit via ReservedResources::drop
                held_permits.remove(&child_id);

                let done = parent_children_done.get_mut(&pid).unwrap();
                *done += 1;
                if *done == K_CHILDREN {
                    let peid = id_to_entry_id[&pid];
                    match parent_phase[&pid] {
                        SimPhase::AwaitingHeld => {
                            // Parent still holds slot -> finishes immediately!
                            let mut txn = store.transaction();
                            ts_seq += 1;
                            end_scoped_entry(
                                &mut txn,
                                &mut cache,
                                &qid_p,
                                &scope,
                                "parent_svc",
                                &peid,
                                ts_seq,
                                &mut vq_events,
                            )
                            .await;
                            txn.commit().await.unwrap();
                            held_permits.remove(&pid);
                            parent_phase.insert(pid, SimPhase::Completed);
                            if now_ms < SPIKE_AT_MS {
                                pre_spike_completed += 1;
                            } else {
                                post_spike_completed += 1;
                            }
                        }
                        SimPhase::AwaitingParked => {
                            if permit_parker.try_reacquire_limit_key_permit(&scope, &LimitKey::None)
                            {
                                warm_reacquires += 1;
                                // Re-acquired warm -> restore permit and finish immediately!
                                if let Some(permit) = held_permits.get_mut(&pid) {
                                    permit.restore_limit_key_permit(scope.clone(), LimitKey::None);
                                }
                                let mut txn = store.transaction();
                                ts_seq += 1;
                                end_scoped_entry(
                                    &mut txn,
                                    &mut cache,
                                    &qid_p,
                                    &scope,
                                    "parent_svc",
                                    &peid,
                                    ts_seq,
                                    &mut vq_events,
                                )
                                .await;
                                txn.commit().await.unwrap();
                                held_permits.remove(&pid);
                                parent_phase.insert(pid, SimPhase::Completed);
                                if now_ms < SPIKE_AT_MS {
                                    pre_spike_completed += 1;
                                } else {
                                    post_spike_completed += 1;
                                }
                            } else {
                                // Contended -> close warm stream cleanly -> Suspended -> immediate wake_up!
                                contended_suspends += 1;
                                let mut txn = store.transaction();
                                ts_seq += 1;
                                suspend_scoped_entry(
                                    &mut txn,
                                    &mut cache,
                                    &qid_p,
                                    &scope,
                                    "parent_svc",
                                    &peid,
                                    ts_seq,
                                    &mut vq_events,
                                )
                                .await;
                                ts_seq += 1;
                                wake_up_scoped_entry(
                                    &mut txn,
                                    &mut cache,
                                    &qid_p,
                                    &scope,
                                    "parent_svc",
                                    &peid,
                                    ts_seq,
                                    &mut vq_events,
                                )
                                .await;
                                txn.commit().await.unwrap();
                                // Permit was already parked, so drop does not double-release!
                                held_permits.remove(&pid);
                                parent_phase.insert(pid, SimPhase::Queued);
                            }
                        }
                        SimPhase::Suspended => {
                            // Wake suspended parent back into Q_p (preserving original EntryKey!).
                            let mut txn = store.transaction();
                            ts_seq += 1;
                            wake_up_scoped_entry(
                                &mut txn,
                                &mut cache,
                                &qid_p,
                                &scope,
                                "parent_svc",
                                &peid,
                                ts_seq,
                                &mut vq_events,
                            )
                            .await;
                            txn.commit().await.unwrap();
                            parent_phase.insert(pid, SimPhase::Queued);
                        }
                        SimPhase::Queued | SimPhase::Completed => {}
                    }
                }
            }
        }

        for event in vq_events.drain(..) {
            scheduler.on_inbox_event(cache.view(), event);
        }

        // Pump real DRRScheduler until quiescent at `now_ms`.
        loop {
            // Reset Tokio's per-poll coop budget so `EligibilityTracker::next_eligible`
            // doesn't return early `Poll::Pending` in this tight synchronous test loop.
            tokio::task::yield_now().await;
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            let decision = match scheduler.as_mut().poll_schedule_next(cache.view(), &mut cx) {
                Poll::Ready(Ok(d)) if !d.is_empty() => d,
                Poll::Ready(Ok(_)) | Poll::Pending => break,
                Poll::Ready(Err(e)) => panic!("scheduler error: {e}"),
            };

            let mut run_batch: Vec<(VQueueId, EntryKey)> = Vec::new();
            for (qid, actions) in decision.qids {
                for action in actions {
                    if let SchedulerAction::Run(run) = action {
                        run_batch.push((qid.clone(), run.key));
                    }
                }
            }

            let mut step_events = Vec::new();
            for (qid, key) in run_batch {
                let handle = cache.view().handle_for(&qid).unwrap();
                let mut permit = {
                    let metas = cache.view();
                    let slot = metas.get(handle).unwrap();
                    scheduler
                        .as_mut()
                        .confirm_run_attempt(handle, slot, &key)
                        .expect("confirmed run attempt yields ReservedResources")
                };

                let id = entry_id_to_u64[key.entry_id()];
                let service = if qid == qid_p {
                    "parent_svc"
                } else {
                    "child_svc"
                };

                let mut txn = store.transaction();
                ts_seq += 1;
                move_scoped_to_running(
                    &mut txn,
                    &mut cache,
                    &qid,
                    &scope,
                    service,
                    key.entry_id(),
                    ts_seq,
                    &mut step_events,
                )
                .await;

                if qid == qid_p {
                    if parent_children_done[&id] == K_CHILDREN {
                        // Resumed parent whose children already finished -> completes immediately!
                        ts_seq += 1;
                        end_scoped_entry(
                            &mut txn,
                            &mut cache,
                            &qid_p,
                            &scope,
                            "parent_svc",
                            key.entry_id(),
                            ts_seq,
                            &mut step_events,
                        )
                        .await;
                        txn.commit().await.unwrap();
                        drop(permit);
                        parent_phase.insert(id, SimPhase::Completed);
                        if now_ms < SPIKE_AT_MS {
                            pre_spike_completed += 1;
                        } else {
                            post_spike_completed += 1;
                        }
                    } else {
                        // Fresh parent: spawns k children and enters AwaitingOn.
                        for _ in 0..K_CHILDREN {
                            let cid = next_id;
                            next_id += 1;
                            let ceid = enqueue_scoped_entry(
                                &mut txn,
                                &mut cache,
                                &qid_c,
                                &scope,
                                "child_svc",
                                cid,
                                now_ms,
                                &mut step_events,
                            )
                            .await;
                            entry_id_to_u64.insert(ceid, cid);
                            id_to_entry_id.insert(cid, ceid);
                            child_to_parent.insert(cid, id);
                        }
                        txn.commit().await.unwrap();

                        if park_on_await {
                            let (p_scope, p_lk) = permit
                                .take_limit_key_permit()
                                .expect("parent holds LimitKeyConcurrency");
                            permit_parker.park_limit_key_permit(&p_scope, &p_lk);
                            parent_phase.insert(id, SimPhase::AwaitingParked);
                        } else {
                            parent_phase.insert(id, SimPhase::AwaitingHeld);
                        }
                        held_permits.insert(id, permit);
                        push_ev(
                            &mut timeline,
                            &mut tie,
                            now_ms + INACTIVITY_TIMEOUT_MS,
                            SimEvent::ParentTimeout { parent_id: id },
                        );
                    }
                } else {
                    txn.commit().await.unwrap();
                    held_permits.insert(id, permit);
                    push_ev(
                        &mut timeline,
                        &mut tie,
                        now_ms + CHILD_WORK_MS,
                        SimEvent::ChildDone { child_id: id },
                    );
                }
            }

            for event in step_events {
                scheduler.on_inbox_event(cache.view(), event);
            }
        }
    }

    let end_parent_queued = cache.view().handle_for(&qid_p).map_or(0, |h| {
        scheduler.get_status(cache.view(), h).waiting_inbox as usize
    });
    let end_child_queued = cache.view().handle_for(&qid_c).map_or(0, |h| {
        scheduler.get_status(cache.view(), h).waiting_inbox as usize
    });

    ReproMetrics {
        pre_spike_completed,
        post_spike_completed,
        end_parent_queued,
        end_child_queued,
        warm_reacquires,
        contended_suspends,
    }
}

/// Deterministic reproducer on the REAL `DRRScheduler` + `ResourceManager` + `UserLimiter` +
/// RocksDB `VQueue` proving:
///   1. Without permit parking (v1.8.2 unparked behavior), a brief spike traps the shared
///      `C = 2, k = 2` parent–child scope in the metastable bad state at ~`C / T_inact = 0.4/s`
///      even though the exact same offered load (2.0/s) ran cleanly before the spike.
///   2. With Option A permit parking (`ResourceManager::permit_parker()`), the exact same spike
///      and offered load recover to 100% throughput with 0 queued backlog!
#[restate_core::test(flavor = "local", start_paused = true)]
async fn parent_child_shared_limit_bistability_repro_and_option_a_fix() {
    let buggy = run_real_scheduler_spike_scenario(false).await;
    let fixed = run_real_scheduler_spike_scenario(true).await;

    // 1. Pre-spike (0..4s @ 2.0/s = 8 parents): BOTH run cleanly in the healthy state!
    assert_eq!(
        buggy.pre_spike_completed, 8,
        "v1.8.2 baseline must handle steady pre-spike load cleanly"
    );
    assert_eq!(
        fixed.pre_spike_completed, 8,
        "Option A must handle steady pre-spike load cleanly"
    );

    // 2. Post-spike (4..29s = 25s @ 2.0/s + 6 burst = 56 parents):
    //    - v1.8.2 baseline traps at ~C/T_inact = 0.40/s (~10 completions in 25s) with huge backlog!
    let buggy_post_tput = buggy.post_spike_completed as f64 / 25.0;
    assert!(
        buggy_post_tput < 0.55,
        "expected v1.8.2 baseline to trap near C/T_inact=0.40/s, got {buggy_post_tput:.2}/s \
         (completed={}, end_p_q={}, end_c_q={})",
        buggy.post_spike_completed,
        buggy.end_parent_queued,
        buggy.end_child_queued,
    );
    assert!(
        buggy.end_parent_queued >= 35,
        "expected persistent parent queue pile-up in trapped state, got {}",
        buggy.end_parent_queued
    );

    //    - Option A fix recovers immediately to 100% throughput with 0 queued backlog!
    assert_eq!(
        fixed.post_spike_completed, 56,
        "Option A must complete every spike + post-spike parent cleanly (got {}, end_p_q={}, end_c_q={})",
        fixed.post_spike_completed, fixed.end_parent_queued, fixed.end_child_queued,
    );
    assert_eq!(fixed.end_parent_queued, 0);
    assert_eq!(fixed.end_child_queued, 0);
    assert!(
        fixed.warm_reacquires > 0,
        "Option A must exercise the zero-replay warm re-acquire fast path"
    );
    let _ = fixed.contended_suspends;
}

/// Direction 2 (Rust -> Quint Live Trace Validation):
/// Drives a contended `C = 2, k = 2, 3 parents` scenario on the REAL `DRRScheduler` +
/// `ResourceManager` + `UserLimiter` + `ResourceManager::permit_parker()` + RocksDB `VQueue`,
/// exercising both warm re-acquire and contended fallback to `Q_p`, and records the exact
/// `permit_lifecycle.qnt` `Event` trace.
///
/// When `QUINT_TRACE_OUT=<path>` is set, writes a runnable Quint module that `quint test`
/// validates directly against `specs/scheduler/permit_lifecycle.qnt`.
#[restate_core::test(flavor = "local", start_paused = true)]
async fn rust_scheduler_trace_matches_quint_spec() {
    let mut store = storage_test_environment(3).await;
    let mut cache = VQueuesMetaCache::new_empty(TEST_VQUEUES_CAPACITY);
    let scope = Scope::try_non_interned("tenants").unwrap();
    let qid_p = VQueueId::custom(scope.partition_key(), "parent_svc");
    let qid_c = VQueueId::custom(scope.partition_key(), "child_svc");

    let db: &PartitionDb = store.partition_db();
    let rm = ResourceManager::create(
        db.clone(),
        Concurrency::new_unlimited(),
        None,
        MemoryPool::unlimited(),
        NonZeroByteCount::new(NonZeroUsize::new(1024).unwrap()),
    )
    .await
    .unwrap();
    let permit_parker: Rc<dyn UserPermitParker> = rm.permit_parker();
    rm.on_rules_updated(Box::new([RuleUpdate::Upsert {
        pattern: "tenants".parse::<RulePattern<ReString>>().unwrap(),
        limit: UserLimits::new(NonZeroU32::new(2)),
    }]));

    let mut scheduler = DRRScheduler::new(
        NonZeroU16::new(100).unwrap(),
        NonZeroU16::new(100).unwrap(),
        rm,
        db.clone(),
        cache.view(),
        RefillMode::Blocking,
    );
    let mut scheduler = Pin::new(&mut scheduler);

    let mut trace: Vec<String> = Vec::new();
    let mut ts_seq = 1u64;
    let mut next_id = 1u64;
    let mut entry_id_to_u64: HashMap<EntryId, u64> = HashMap::new();
    let mut id_to_entry_id: HashMap<u64, EntryId> = HashMap::new();
    let mut permits: HashMap<u64, ReservedResources> = HashMap::new();

    // 1. Enqueue 3 parents (IDs 1, 2, 3) into Q_p.
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        for _ in 0..3 {
            let pid = next_id;
            next_id += 1;
            let eid = enqueue_scoped_entry(
                &mut txn,
                &mut cache,
                &qid_p,
                &scope,
                "parent_svc",
                pid,
                pid * 10,
                &mut events,
            )
            .await;
            entry_id_to_u64.insert(eid, pid);
            id_to_entry_id.insert(pid, eid);
            trace.push(format!("EvEnqueueParent({pid})"));
        }
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
    }

    let poll_one_batch = |scheduler: &mut Pin<&mut DRRScheduler<PartitionDb>>,
                          cache: &VQueuesMetaCache|
     -> Vec<(VQueueId, EntryKey)> {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match scheduler.as_mut().poll_schedule_next(cache.view(), &mut cx) {
            Poll::Ready(Ok(d)) => d
                .qids
                .into_iter()
                .flat_map(|(qid, acts)| {
                    acts.into_iter().filter_map(move |a| match a {
                        SchedulerAction::Run(r) => Some((qid.clone(), r.key)),
                        _ => None,
                    })
                })
                .collect(),
            Poll::Pending => Vec::new(),
            Poll::Ready(Err(e)) => panic!("scheduler error: {e}"),
        }
    };

    // 2. Schedule parents 1 & 2 (fills C = 2; Q_p becomes blocked on LimitKeyConcurrency!).
    let batch = poll_one_batch(&mut scheduler, &cache);
    assert_eq!(batch.len(), 2);
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        for (qid, key) in batch {
            let h = cache.view().handle_for(&qid).unwrap();
            let permit = {
                let metas = cache.view();
                scheduler
                    .as_mut()
                    .confirm_run_attempt(h, metas.get(h).unwrap(), &key)
                    .unwrap()
            };
            let pid = entry_id_to_u64[key.entry_id()];
            ts_seq += 1;
            move_scoped_to_running(
                &mut txn,
                &mut cache,
                &qid_p,
                &scope,
                "parent_svc",
                key.entry_id(),
                ts_seq,
                &mut events,
            )
            .await;
            permits.insert(pid, permit);
            trace.push(format!(
                "EvScheduleFromQueue({{ vq: \"P\", invId: {pid} }})"
            ));
        }
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
    }
    // Next poll hits capacity C=2 and records Q_p in UserLimiter::waiters.
    assert!(poll_one_batch(&mut scheduler, &cache).is_empty());
    trace.push("EvQueueBlocked(\"P\")".to_string());

    // 3. Parents 1 & 2 spawn 2 children each (4,5 and 6,7) and park their permits!
    for pid in [1u64, 2u64] {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        for _ in 0..2 {
            let cid = next_id;
            next_id += 1;
            let ceid = enqueue_scoped_entry(
                &mut txn,
                &mut cache,
                &qid_c,
                &scope,
                "child_svc",
                cid,
                100 + cid,
                &mut events,
            )
            .await;
            entry_id_to_u64.insert(ceid, cid);
            id_to_entry_id.insert(cid, ceid);
        }
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
        trace.push(format!("EvParentSpawnChildren({pid})"));

        let (p_scope, p_lk) = permits
            .get_mut(&pid)
            .unwrap()
            .take_limit_key_permit()
            .unwrap();
        permit_parker.park_limit_key_permit(&p_scope, &p_lk);
        trace.push(format!(
            "EvParentEnterAwait({{ invId: {pid}, parked: true }})"
        ));
    }

    // 4. Scheduler immediately runs 2 items (one from woken Q_p: parent 3, one from Q_c: child 4)!
    let mut batch = poll_one_batch(&mut scheduler, &cache);
    assert_eq!(batch.len(), 2);
    // Deterministic ordering for trace clarity: handle each scheduled item cleanly.
    let mut scheduled_ids = Vec::new();
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        for (qid, key) in batch.drain(..) {
            let h = cache.view().handle_for(&qid).unwrap();
            let permit = {
                let metas = cache.view();
                scheduler
                    .as_mut()
                    .confirm_run_attempt(h, metas.get(h).unwrap(), &key)
                    .unwrap()
            };
            let id = entry_id_to_u64[key.entry_id()];
            let (vq_label, svc) = if qid == qid_p {
                ("P", "parent_svc")
            } else {
                ("C", "child_svc")
            };
            ts_seq += 1;
            move_scoped_to_running(
                &mut txn,
                &mut cache,
                &qid,
                &scope,
                svc,
                key.entry_id(),
                ts_seq,
                &mut events,
            )
            .await;
            permits.insert(id, permit);
            scheduled_ids.push((vq_label, id));
            trace.push(format!(
                "EvScheduleFromQueue({{ vq: \"{vq_label}\", invId: {id} }})"
            ));
        }
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
    }
    assert!(scheduled_ids.contains(&("P", 3)));
    assert!(scheduled_ids.contains(&("C", 4)));

    // 5. Parent 3 spawns children 8, 9 and parks; child 4 completes!
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        for _ in 0..2 {
            let cid = next_id;
            next_id += 1;
            let ceid = enqueue_scoped_entry(
                &mut txn,
                &mut cache,
                &qid_c,
                &scope,
                "child_svc",
                cid,
                200 + cid,
                &mut events,
            )
            .await;
            entry_id_to_u64.insert(ceid, cid);
            id_to_entry_id.insert(cid, ceid);
        }
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
        trace.push("EvParentSpawnChildren(3)".to_string());
        let (p_scope, p_lk) = permits
            .get_mut(&3)
            .unwrap()
            .take_limit_key_permit()
            .unwrap();
        permit_parker.park_limit_key_permit(&p_scope, &p_lk);
        trace.push("EvParentEnterAwait({ invId: 3, parked: true })".to_string());
    }
    // Complete child 4 (of parent 1).
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        ts_seq += 1;
        end_scoped_entry(
            &mut txn,
            &mut cache,
            &qid_c,
            &scope,
            "child_svc",
            &id_to_entry_id[&4],
            ts_seq,
            &mut events,
        )
        .await;
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
        permits.remove(&4);
        trace.push("EvChildComplete({ childId: 4, parentId: 1 })".to_string());
    }

    // 6. Schedule children 5 (parent 1) and 6 (parent 2).
    let batch = poll_one_batch(&mut scheduler, &cache);
    assert_eq!(batch.len(), 2);
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        for (qid, key) in batch {
            let h = cache.view().handle_for(&qid).unwrap();
            let permit = {
                let metas = cache.view();
                scheduler
                    .as_mut()
                    .confirm_run_attempt(h, metas.get(h).unwrap(), &key)
                    .unwrap()
            };
            let cid = entry_id_to_u64[key.entry_id()];
            ts_seq += 1;
            move_scoped_to_running(
                &mut txn,
                &mut cache,
                &qid_c,
                &scope,
                "child_svc",
                key.entry_id(),
                ts_seq,
                &mut events,
            )
            .await;
            permits.insert(cid, permit);
            trace.push(format!(
                "EvScheduleFromQueue({{ vq: \"C\", invId: {cid} }})"
            ));
        }
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
    }

    // 7. Complete child 5 -> scopeUsage drops to 1 (child 6 still holds 1 slot).
    //    Schedule child 7 -> scopeUsage back to 2 (saturated!).
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        ts_seq += 1;
        end_scoped_entry(
            &mut txn,
            &mut cache,
            &qid_c,
            &scope,
            "child_svc",
            &id_to_entry_id[&5],
            ts_seq,
            &mut events,
        )
        .await;
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
        permits.remove(&5);
        trace.push("EvChildComplete({ childId: 5, parentId: 1 })".to_string());
    }
    let batch = poll_one_batch(&mut scheduler, &cache);
    assert_eq!(batch.len(), 1);
    {
        let (qid, key) = &batch[0];
        let h = cache.view().handle_for(qid).unwrap();
        let permit = {
            let metas = cache.view();
            scheduler
                .as_mut()
                .confirm_run_attempt(h, metas.get(h).unwrap(), key)
                .unwrap()
        };
        let cid = entry_id_to_u64[key.entry_id()];
        assert_eq!(cid, 7);
        let mut events = Vec::new();
        let mut txn = store.transaction();
        ts_seq += 1;
        move_scoped_to_running(
            &mut txn,
            &mut cache,
            &qid_c,
            &scope,
            "child_svc",
            key.entry_id(),
            ts_seq,
            &mut events,
        )
        .await;
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
        permits.insert(cid, permit);
        trace.push("EvScheduleFromQueue({ vq: \"C\", invId: 7 })".to_string());
    }

    // 8. Notify parent 1 while scopeUsage == 2 -> try_reacquire MUST fail (contended fallback)!
    assert!(
        !permit_parker.try_reacquire_limit_key_permit(&scope, &LimitKey::None),
        "re-acquire must fail when children 6 & 7 fill C=2"
    );
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        ts_seq += 1;
        suspend_scoped_entry(
            &mut txn,
            &mut cache,
            &qid_p,
            &scope,
            "parent_svc",
            &id_to_entry_id[&1],
            ts_seq,
            &mut events,
        )
        .await;
        ts_seq += 1;
        wake_up_scoped_entry(
            &mut txn,
            &mut cache,
            &qid_p,
            &scope,
            "parent_svc",
            &id_to_entry_id[&1],
            ts_seq,
            &mut events,
        )
        .await;
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
        permits.remove(&1);
        trace.push("EvNotifyParent({ parentId: 1, outcome: \"parked_to_queue\" })".to_string());
    }

    // 9. Complete children 6 & 7 (of parent 2) -> scopeUsage drops to 0!
    //    Notify parent 2 -> warm re-acquire SUCCEEDS (zero replay!) and parent 2 completes!
    for cid in [6u64, 7u64] {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        ts_seq += 1;
        end_scoped_entry(
            &mut txn,
            &mut cache,
            &qid_c,
            &scope,
            "child_svc",
            &id_to_entry_id[&cid],
            ts_seq,
            &mut events,
        )
        .await;
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
        permits.remove(&cid);
        trace.push(format!(
            "EvChildComplete({{ childId: {cid}, parentId: 2 }})"
        ));
    }
    // Schedule the resumed parent 1 and the next child from Q_c.
    let batch = poll_one_batch(&mut scheduler, &cache);
    assert_eq!(batch.len(), 2);
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        for (qid, key) in batch {
            let h = cache.view().handle_for(&qid).unwrap();
            let permit = {
                let metas = cache.view();
                scheduler
                    .as_mut()
                    .confirm_run_attempt(h, metas.get(h).unwrap(), &key)
                    .unwrap()
            };
            let id = entry_id_to_u64[key.entry_id()];
            let (vq_label, svc) = if qid == qid_p {
                ("P", "parent_svc")
            } else {
                ("C", "child_svc")
            };
            ts_seq += 1;
            move_scoped_to_running(
                &mut txn,
                &mut cache,
                &qid,
                &scope,
                svc,
                key.entry_id(),
                ts_seq,
                &mut events,
            )
            .await;
            permits.insert(id, permit);
            trace.push(format!(
                "EvScheduleFromQueue({{ vq: \"{vq_label}\", invId: {id} }})"
            ));
        }
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
    }
    // Complete resumed parent 1!
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        ts_seq += 1;
        end_scoped_entry(
            &mut txn,
            &mut cache,
            &qid_p,
            &scope,
            "parent_svc",
            &id_to_entry_id[&1],
            ts_seq,
            &mut events,
        )
        .await;
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
        permits.remove(&1);
        trace.push("EvParentComplete(1)".to_string());
    }
    // Complete child 8 (of parent 3) and schedule child 9; scopeUsage is 1 so parent 2 warms up!
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        ts_seq += 1;
        end_scoped_entry(
            &mut txn,
            &mut cache,
            &qid_c,
            &scope,
            "child_svc",
            &id_to_entry_id[&8],
            ts_seq,
            &mut events,
        )
        .await;
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
        permits.remove(&8);
        trace.push("EvChildComplete({ childId: 8, parentId: 3 })".to_string());
    }
    // Schedule child 9 -> usage becomes 1 (leaves 1 slot free for warm re-acquire!).
    let batch = poll_one_batch(&mut scheduler, &cache);
    assert_eq!(batch.len(), 1);
    {
        let (qid, key) = &batch[0];
        let h = cache.view().handle_for(qid).unwrap();
        let permit = {
            let metas = cache.view();
            scheduler
                .as_mut()
                .confirm_run_attempt(h, metas.get(h).unwrap(), key)
                .unwrap()
        };
        let cid = entry_id_to_u64[key.entry_id()];
        assert_eq!(cid, 9);
        let mut events = Vec::new();
        let mut txn = store.transaction();
        ts_seq += 1;
        move_scoped_to_running(
            &mut txn,
            &mut cache,
            &qid_c,
            &scope,
            "child_svc",
            key.entry_id(),
            ts_seq,
            &mut events,
        )
        .await;
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
        permits.insert(cid, permit);
        trace.push("EvScheduleFromQueue({ vq: \"C\", invId: 9 })".to_string());
    }
    // Warm re-acquire parent 2 while child 9 holds 1/2 slots!
    assert!(
        permit_parker.try_reacquire_limit_key_permit(&scope, &LimitKey::None),
        "warm re-acquire must succeed when scopeUsage=1 < C=2"
    );
    permits
        .get_mut(&2)
        .unwrap()
        .restore_limit_key_permit(scope.clone(), LimitKey::None);
    trace.push("EvNotifyParent({ parentId: 2, outcome: \"warm_reacquired\" })".to_string());

    // Complete parent 2 and child 9 -> warm re-acquire parent 3 -> complete parent 3!
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        ts_seq += 1;
        end_scoped_entry(
            &mut txn,
            &mut cache,
            &qid_p,
            &scope,
            "parent_svc",
            &id_to_entry_id[&2],
            ts_seq,
            &mut events,
        )
        .await;
        ts_seq += 1;
        end_scoped_entry(
            &mut txn,
            &mut cache,
            &qid_c,
            &scope,
            "child_svc",
            &id_to_entry_id[&9],
            ts_seq,
            &mut events,
        )
        .await;
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
        permits.remove(&2);
        permits.remove(&9);
        trace.push("EvParentComplete(2)".to_string());
        trace.push("EvChildComplete({ childId: 9, parentId: 3 })".to_string());
    }
    // Drain PermitReleased before warm re-acquire of parent 3.
    assert!(poll_one_batch(&mut scheduler, &cache).is_empty());
    assert!(permit_parker.try_reacquire_limit_key_permit(&scope, &LimitKey::None));
    permits
        .get_mut(&3)
        .unwrap()
        .restore_limit_key_permit(scope.clone(), LimitKey::None);
    trace.push("EvNotifyParent({ parentId: 3, outcome: \"warm_reacquired\" })".to_string());
    {
        let mut events = Vec::new();
        let mut txn = store.transaction();
        ts_seq += 1;
        end_scoped_entry(
            &mut txn,
            &mut cache,
            &qid_p,
            &scope,
            "parent_svc",
            &id_to_entry_id[&3],
            ts_seq,
            &mut events,
        )
        .await;
        txn.commit().await.unwrap();
        for ev in events {
            scheduler.on_inbox_event(cache.view(), ev);
        }
        permits.remove(&3);
        trace.push("EvParentComplete(3)".to_string());
    }
    assert!(poll_one_batch(&mut scheduler, &cache).is_empty());

    // Verify all user-limit counters returned to 0 cleanly!
    let counters = scheduler.scan_user_limit_counters();
    assert!(
        counters.iter().all(|c| c.usage == 0),
        "all scope concurrency counters must return to 0, got {counters:?}"
    );

    // Optional live trace export for `quint test` validation against `permit_lifecycle.qnt`.
    if let Ok(out_path) = std::env::var("QUINT_TRACE_OUT") {
        let mut qnt = String::from(
            "// Auto-generated from live Rust DRRScheduler + ResourceManager + UserPermitParker execution.\n\
             module rust_live_trace {\n  \
               import permit_lifecycle(\n    \
                 CONCURRENCY_LIMIT = 2,\n    \
                 CHILDREN_PER_PARENT = 2,\n    \
                 MAX_PARENTS = 3,\n    \
                 PARK_PERMIT_ON_AWAIT = true,\n    \
                 SLOT_LENDING = false,\n    \
                 GUARD_ALL_PROPOSALS = true,\n    \
                 ENABLE_INACTIVITY_TIMEOUT = true\n  \
               ).* from \"./permit_lifecycle\"\n\n  \
               run rustSchedulerLiveTraceTest =\n    \
                 init\n",
        );
        for step in &trace {
            qnt.push_str(&format!("      .then(checkedStep({step}))\n"));
        }
        qnt.push_str(
            "      .expect(scopeUsage == 0 and invs.keys().forall(id => invs.get(id).phase == Completed))\n\
             }\n",
        );
        fs::write(&out_path, qnt).expect("write QUINT_TRACE_OUT");
    }
}
