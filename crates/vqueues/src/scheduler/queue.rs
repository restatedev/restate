// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::VecDeque;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Poll, ready};

use itertools::{EitherOrBoth, Itertools as _};
use tokio::time::Instant;
use tracing::trace;

use restate_rocksdb::RocksDbReadPerfGuard;
use restate_storage_api::vqueue_table::CursorError;
use restate_storage_api::vqueue_table::{
    EntryKey, SchedulerEntryValue, VQueueCursor, VQueueRunningCursor, VQueueStore,
};
use restate_storage_api::{StorageError, vqueue_table};
use restate_types::vqueues::VQueueId;
use restate_util_time::DurationExt;

use super::{RefillMode, UnconfirmedAssignments};

/// The number of entries we are willing to keep in cache
const INBOX_CACHE_CAPACITY: usize = 24;

/// Makes room for one more item, growing the capacity geometrically but never past
/// [`INBOX_CACHE_CAPACITY`].
///
/// The scheduler keeps a cache for every active vqueue of the partitions it leads, and
/// most hold a few entries, so caches are sized to what they hold rather than allocated
/// at full capacity. Callers push only while the deque holds fewer than
/// [`INBOX_CACHE_CAPACITY`] items.
fn reserve_one<T>(items: &mut VecDeque<T>) {
    debug_assert!(items.len() < INBOX_CACHE_CAPACITY);
    if items.len() == items.capacity() {
        let target = (items.capacity() * 2).clamp(1, INBOX_CACHE_CAPACITY);
        items.reserve_exact(target - items.len());
    }
}

/// How many entries a refill expects to read: the inbox's waiting entries, up to
/// [`INBOX_CACHE_CAPACITY`].
fn expected_refill_len(num_waiting: u64) -> usize {
    usize::try_from(num_waiting).map_or(INBOX_CACHE_CAPACITY, |n| n.min(INBOX_CACHE_CAPACITY))
}

enum Overlay {
    Add(SchedulerEntryValue),
    Tombstone,
}

/// In-flight async refill, plus an overlay of `notify_enqueued` /
/// `notify_removed` events that arrived while the task was running.
///
/// # Storage-write-before-notify invariant
///
/// The partition processor commits inbox writes/deletes to RocksDB *before*
/// dispatching `EnqueuedToInbox` / `RemovedFromInbox` events to the
/// scheduler. This ordering rule underpins the following overlay reasoning:
///
/// 1. **Why tombstones are needed at all.** The refill task's RocksDB
///    snapshot is fixed at task-start time. A `notify_removed` that arrives
///    while the task is in flight may correspond to a delete that committed
///    *before* the task started its scan (snapshot still sees the row) or
///    *after* (snapshot doesn't). We can't tell from the notification
///    alone, so we record a tombstone and let `merge_join_by` suppress the
///    row if it shows up in the result.
///
/// 2. **Why `push_added_item` upgrades a tombstone in place.** An
///    Inbox→Inbox yield emits `RemovedFromInbox` immediately followed by
///    `EnqueuedToInbox` for the same key (when `set_run_at(None)` leaves
///    the key unchanged). The storage commits land in the same order
///    *before* the notifications dispatch, so the row is present in the
///    final state. The overlay therefore replaces the tombstone with an
///    `Add(value)`. A second add without an intervening tombstone is
///    still treated as an invariant violation and panics.
///
/// 3. **Why cancelling an in-flight task discards the overlay safely** (see
///    [`RefillState::update_anchor`]). When cancellation kicks in, every
///    pending notification has already had its storage write committed.
///    The next fresh refill takes a new snapshot and sees post-commit
///    state directly, so the overlay would be redundant.
struct RefillTask {
    started_at: Instant,
    refill_anchor: Option<EntryKey>,
    /// Items that are known to be added or removed while the refill was in-flight
    /// Sorted ascending by EntryKey.
    overlay: VecDeque<(EntryKey, Overlay)>,
    /// Cooperative cancellation flag shared with the spawned blocking task.
    /// `tokio::task::spawn_blocking` tasks are not abortable, so dropping the
    /// `JoinHandle` only detaches the work. We instead set this flag in
    /// `Drop` and have the worker check it between rows so it exits promptly
    /// and frees its blocking-pool slot.
    cancel: Arc<AtomicBool>,
    handle: tokio::task::JoinHandle<Result<Vec<(EntryKey, SchedulerEntryValue)>, StorageError>>,
    /// Exclusive upper bound on the overlay's coverage. `None` until the
    /// first at-capacity event; once set, only shrinks.
    ///
    /// On overflow we set this (exclusive upper bound) instead of
    /// evicting from the overlay. Overlay events and merge-time storage rows
    /// with `key >= horizon` are then dropped; the next refill rediscovers
    /// them via `seek_after(cache.back)` (always below `horizon`). Avoids
    /// the silent-drop hazard of back-eviction — a popped tombstone could
    /// re-admit a deleted row — at the cost of re-fetching some
    /// already-read storage rows.
    horizon: Option<EntryKey>,
}

impl Drop for RefillTask {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
    }
}
impl RefillTask {
    /// Capacity/horizon handling shared by the `push_*` methods. Caller resolves
    /// duplicates first; `pos` is insertion position.
    ///
    /// Returns `Some(pos)` to insert there, with room for the insert, or `None` if
    /// the event was dropped.
    fn prepare_overlay_insert(&mut self, key: EntryKey, pos: usize) -> Option<usize> {
        if self.horizon.is_some_and(|h| key >= h) {
            return None;
        }
        if self.overlay.len() < INBOX_CACHE_CAPACITY {
            reserve_one(&mut self.overlay);
            return Some(pos);
        }
        // At capacity: shrink the horizon to seal the affected range.
        if pos == self.overlay.len() {
            // New key sorts past every overlay entry — it becomes the
            // horizon itself and is not tracked.
            self.horizon = Some(self.horizon.map_or(key, |h| h.min(key)));
            None
        } else {
            // New key displaces the back; the back's key becomes the
            // horizon (anything at-or-above it is now uncertain).
            let back_key = self
                .overlay
                .back()
                .expect("overlay at capacity must have a back")
                .0;
            self.horizon = Some(self.horizon.map_or(back_key, |h| h.min(back_key)));
            self.overlay.pop_back();
            Some(pos)
        }
    }

    fn push_tombstone(&mut self, key_to_remove: &EntryKey) {
        let pos = match self
            .overlay
            .binary_search_by_key(key_to_remove, |&(k, _)| k)
        {
            Ok(pos) => {
                // Existing overlay entry → upgrade to Tombstone.
                self.overlay.get_mut(pos).unwrap().1 = Overlay::Tombstone;
                return;
            }
            Err(pos) => pos,
        };
        if let Some(pos) = self.prepare_overlay_insert(*key_to_remove, pos) {
            self.overlay
                .insert(pos, (*key_to_remove, Overlay::Tombstone));
        }
    }

    fn push_added_item(&mut self, key_to_add: &EntryKey, value: &SchedulerEntryValue) {
        let pos = match self.overlay.binary_search_by_key(key_to_add, |&(k, _)| k) {
            Ok(pos) => {
                let entry = self.overlay.get_mut(pos).unwrap();
                match entry.1 {
                    // Tombstone → Add: an Inbox→Inbox yield emits
                    // `RemovedFromInbox(k)` immediately followed by
                    // `EnqueuedToInbox { key: k, .. }` whenever
                    // `set_run_at(None)` leaves the key unchanged
                    // (see `yield_entry` in `lib.rs`). The final storage
                    // state has the row, so the overlay must reflect that.
                    Overlay::Tombstone => {
                        entry.1 = Overlay::Add(*value);
                    }
                    // Two adds for the same key without an intervening
                    // tombstone is a real invariant violation: the partition
                    // processor never re-enqueues a still-present key.
                    Overlay::Add(_) => panic!(
                        "duplicate enqueue for the same key without an intervening removal: {key_to_add:?}"
                    ),
                }
                return;
            }
            Err(pos) => pos,
        };
        if let Some(pos) = self.prepare_overlay_insert(*key_to_add, pos) {
            self.overlay
                .insert(pos, (*key_to_add, Overlay::Add(*value)));
        }
    }
}

#[derive(derive_more::Debug)]
enum RefillState {
    #[debug("standby")]
    Standby {
        /// `seek_after` anchor for the next refill, and the upper bound used to
        /// decide whether to accept a `notify_enqueued`. Items currently in the
        /// cache, items previously consumed from the cache, and items in the
        /// caller's skip set together account for every inbox key
        /// `<= refill_anchor`. Keys `> refill_anchor` are undiscovered and will
        /// appear on the next refill via `seek_after(refill_anchor)`.
        refill_anchor: Option<EntryKey>,
    },
    #[debug("in-flight (age: {})", _0.started_at.elapsed().friendly())]
    InFlight(Box<RefillTask>),
}

impl Default for RefillState {
    fn default() -> Self {
        Self::Standby {
            refill_anchor: None,
        }
    }
}

impl RefillState {
    /// Updates the standby anchor, or cancels an in-flight task and resets
    /// to standby with the given anchor.
    ///
    /// Dropping an in-flight `RefillTask` here also drops its overlay
    /// (pending `Add` / `Tombstone` records). This is safe per the
    /// storage-write-before-notify invariant documented on [`RefillTask`]:
    /// every notification we have observed (and thus every overlay entry)
    /// has its storage write already committed, so the next fresh refill's
    /// snapshot reflects them directly without needing the overlay.
    fn update_anchor(&mut self, new_anchor: Option<EntryKey>) {
        match self {
            RefillState::Standby { refill_anchor } => {
                *refill_anchor = new_anchor;
            }
            RefillState::InFlight(_) => {
                trace!("Refill task was in-flight but no longer needed, cancelling it");
                // Dropping the `RefillTask` flips its cancel flag (see
                // `Drop for RefillTask`); the worker observes it between
                // rows and exits promptly. The `JoinHandle` itself only
                // detaches on drop — `spawn_blocking` tasks are not
                // abortable. See `RefillTask` doc for why discarding the
                // overlay is safe here.
                *self = RefillState::Standby {
                    refill_anchor: new_anchor,
                }
            }
        }
    }

    fn is_in_flight(&self) -> bool {
        matches!(self, Self::InFlight(_))
    }
}

#[derive(Debug)]
pub enum QueueItem<'a> {
    Inbox {
        key: &'a EntryKey,
        value: &'a SchedulerEntryValue,
    },
    Running {
        key: &'a EntryKey,
        value: &'a SchedulerEntryValue,
    },
    None,
}

// The running-stage reader is boxed: every vqueue the scheduler tracks holds a `Stage`,
// but only those still draining running entries need a reader.
#[derive(derive_more::Debug)]
enum Stage<S: VQueueStore> {
    /// Brand-new queue; running items still need to be drained first.
    New {
        already_running: NonZeroU32,
        reader: Option<Box<S::RunningReader>>,
    },
    /// In running stage. Single-item head, single-shot reader.
    #[debug("Running")]
    Running {
        head: (EntryKey, SchedulerEntryValue),
        reader: Box<S::RunningReader>,
        remaining: u32,
    },
    /// In inbox stage. The queue's `inbox_cache` is the source of truth
    /// between refills.
    Inbox,
    /// Inbox is fully drained.
    Empty,
}

pub(crate) struct Queue<S: VQueueStore> {
    stage: Stage<S>,
    /// Backing cache for the inbox stage.
    /// Meaningful only when `stage` is `Inbox` or `Empty`; for
    /// other stages it must be empty (invariant maintained by `advance` /
    /// `remove` / `enqueue`).
    ///
    /// Sorted ascending by EntryKey. Front = current head.
    items: VecDeque<(EntryKey, SchedulerEntryValue)>,
    refill_state: RefillState,
}

impl<S: VQueueStore> Queue<S> {
    /// Creates a new queue that must first go through the given number of running items
    /// before it switches to reading the inbox stage.
    pub fn new(num_running: u32, storage: &S, qid: &VQueueId) -> Self {
        let stage = if num_running > 0 {
            Stage::New {
                already_running: NonZeroU32::new(num_running).unwrap(),
                reader: Some(Box::new(storage.new_run_reader(qid))),
            }
        } else {
            Stage::Inbox
        };

        Self {
            stage,
            // Allocated when the queue reads its inbox, sized to what it holds.
            items: VecDeque::new(),
            refill_state: Default::default(),
        }
    }

    /// Creates an empty queue
    pub fn new_closed() -> Self {
        Self {
            stage: Stage::Empty,
            items: VecDeque::new(),
            refill_state: Default::default(),
        }
    }

    /// If the queue is known to be empty (no more items to dequeue)
    pub fn is_empty(&self) -> bool {
        matches!(self.stage, Stage::Empty)
    }

    /// Returns `true` iff the removed key was the head of the queue.
    ///
    /// While the queue is still in the running stage, this is a no-op: the
    /// scheduler may still yield a running item after the state machine has
    /// declared it removed, and the state machine must ignore that yield.
    pub fn remove(&mut self, key_to_remove: &EntryKey) -> bool {
        if matches!(
            self.stage,
            Stage::New { .. } | Stage::Running { .. } | Stage::Empty
        ) {
            return false;
        }

        // We are in Inbox/Waiting stage.
        let Ok(pos) = self.items.binary_search_by_key(key_to_remove, |&(k, _)| k) else {
            // Not in cache. The key is either:
            // - already shipped (in the unconfirmed-assignments set) or never
            //   in the inbox to start with — ignore;
            // - within the in-flight refill's coverage zone (`<= refill_anchor`)
            //   — also ignore, the refill's snapshot will reflect the deletion
            //   directly;
            // - above the in-flight refill's coverage zone — record as a
            //   tombstone in the overlay so the merge step can suppress it.
            match self.refill_state {
                RefillState::Standby { .. } => {}
                RefillState::InFlight(ref mut task)
                    if task
                        .refill_anchor
                        .is_none_or(|ref refill| key_to_remove > refill) =>
                {
                    // The refill task is in flight. We cannot determine if the key will impact
                    // its result or not, we'll keep at most INBOX_CACHE_CAPACITY tombstones to
                    // use as overlay when the refill is complete.
                    task.push_tombstone(key_to_remove);
                }
                RefillState::InFlight(_) => {
                    // Ignore it. This item has either been shipped (unconfirmed assignment)
                    // or was never in the inbox to start with.
                }
            }

            return false;
        };
        self.items.remove(pos);
        // The anchor stays put — even if we removed the back, the entry was
        // also removed from storage, so `seek_after(anchor)` will skip it
        // naturally on the next refill.
        pos == 0
    }

    /// Returns `true` iff the new item became the head of the queue.
    pub fn enqueue(&mut self, key: &EntryKey, value: &SchedulerEntryValue) -> bool {
        match self.stage {
            Stage::New { .. } | Stage::Running { .. } => return false,
            Stage::Empty => {
                // The cache is empty, but keeps any capacity it had before
                // the `Inbox -> Empty` transition. Just re-seed it and flip
                // the marker.
                assert!(self.items.is_empty());
                assert!(!self.refill_state.is_in_flight());
                reserve_one(&mut self.items);
                self.items.push_back((*key, *value));
                self.refill_state.update_anchor(Some(*key));
                self.stage = Stage::Inbox;
                return true;
            }
            Stage::Inbox => { /* fall-through */ }
        }

        // Insert `(key, value)` into the sorted cache.
        //
        // Returns `true` iff the item became the new front (head). Returns
        // `false` otherwise: the item is a duplicate, was inserted at a
        // non-front position, or was rejected because its key falls strictly
        // above the cache's coverage zone (`> refill_anchor`). A rejected item
        // will be discovered on the next refill.

        // Priority-queue rule: ignore items strictly above our coverage zone.
        // The bound is `refill_anchor`, NOT `cache.back`. After consuming the
        // back of the cache, `cache.back` can be lower than `refill_anchor`,
        // and items in `(cache.back, refill_anchor]` would be lost (the next
        // refill seek_after(refill_anchor) only returns keys strictly greater
        // than the anchor).
        match self.refill_state {
            RefillState::Standby { refill_anchor, .. }
                if refill_anchor.is_none_or(|ref refill| key > refill) =>
            {
                // We cannot accept items beyond our coverage zone.
                return false;
            }
            RefillState::Standby { .. } => { /* in coverage zone */ }
            // This enqueue may or may not appear in the in-flight operation and
            // there is no way to determine that. So, we stage it on the in-flight
            // task overlay until we receive the result.
            RefillState::InFlight(ref mut task)
                if task.refill_anchor.is_none_or(|ref refill| key > refill) =>
            {
                task.push_added_item(key, value);
                return false;
            }
            RefillState::InFlight(ref task) => {
                // the new item is < than what the refill task is interested in. Therefore,
                // we add it right now.
                assert!(task.refill_anchor.is_some_and(|ref refill| key <= refill));
            }
        }

        let pos = match self.items.binary_search_by_key(key, |&(k, _)| k) {
            Ok(_) => {
                // We already know about this key which means that the head has not changed
                // as a result of this enqueue.
                return false;
            }
            Err(pos) => pos,
        };

        // We need to be careful about moving the refill anchor if there is an
        // in-flight refill task.
        //
        // let's say we have a refill task in flight, and we are enqueueing smaller
        // than it's anchor point, we are confident that the task will never return
        // this item. If as a result of the enqueue we exceeded the cache capacity.
        //
        // If there was an in-flight refill, we must cancel it and reset our refill
        // anchor to point to the back of the cache so that the next refill can
        // re-discover it. This is an acceptable trade-off because we must be here
        // because we have sufficiently populated the cache with recently enqueued
        // items and we wouldn't need the refill immediately anyway.

        // At-cap fast path: avoid the VecDeque grow/shrink that would happen
        // if we inserted first and evicted afterwards.
        if self.items.len() >= INBOX_CACHE_CAPACITY {
            if pos == self.items.len() {
                // The new key would land at the back and be evicted on the
                // very next step. Skip the insert, but still lower the anchor
                // to the current back so the next refill can re-discover `key`
                // via `seek_after(anchor)`.
                //
                // Cancels the in-flight task if exists
                self.refill_state
                    .update_anchor(self.items.back().map(|(k, _)| *k));
                return false;
            }
            // Make room first; `pos` is unaffected because pos < old_len in
            // this branch (we shift elements right of `pos` regardless).
            debug_assert!(pos < self.items.len());
            self.items.pop_back();
            self.items.insert(pos, (*key, *value));

            // Cancels the in-flight task if exists
            self.refill_state
                .update_anchor(self.items.back().map(|(k, _)| *k));
            return pos == 0;
        }

        // Normal path: cache below capacity.
        reserve_one(&mut self.items);
        self.items.insert(pos, (*key, *value));
        // Anchor maintenance: if it was None (very first insert), set it to
        // this key. Otherwise the precondition above guarantees
        // `key <= anchor`, so the anchor stays put.
        if let RefillState::Standby { refill_anchor } = &mut self.refill_state
            && refill_anchor.is_none()
        {
            *refill_anchor = Some(*key);
        }
        pos == 0
    }

    /// Returns the head if known, or `None` if the queue needs advancing.
    pub fn head(&self) -> Option<QueueItem<'_>> {
        match &self.stage {
            Stage::New { .. } => None,
            Stage::Running { head: (k, v), .. } => Some(QueueItem::Running { key: k, value: v }),
            Stage::Inbox => self
                .items
                .front()
                .map(|(k, v)| QueueItem::Inbox { key: k, value: v }),
            Stage::Empty => Some(QueueItem::None),
        }
    }

    /// Advances the queue to its head when it needs advancing, refilling the inbox cache
    /// from storage if it's empty.
    ///
    /// `num_waiting` is the number of inbox entries the vqueue's metadata counts as
    /// waiting, without the unconfirmed assignments. Zero means the inbox has nothing
    /// left to read; otherwise it sizes the cache a refill reads into.
    pub fn poll_advance_if_needed(
        &mut self,
        cx: &mut std::task::Context<'_>,
        storage: &S,
        skip: &UnconfirmedAssignments,
        qid: &VQueueId,
        num_waiting: u64,
        refill_mode: RefillMode,
    ) -> Poll<Result<QueueItem<'_>, StorageError>> {
        loop {
            let needs_advance = match self.stage {
                Stage::New { .. } => true,
                Stage::Inbox => self.items.is_empty(),
                _ => false,
            };
            if !needs_advance {
                break;
            }
            if !self.try_advance()? {
                // We cannot advance without a refill
                if self.refill_state.is_in_flight() {
                    ready!(self.poll_refill_task(cx, skip));
                    // If we ended up also being empty and we can't determine if we are
                    // empty or not, we should start another refill task and return Pending.
                    // This happens automatically because in that case we'll "continue"
                } else {
                    // Do we need to refill?
                    // We don't need to refill if we are at Inbox stage and we know no more
                    // inbox entries are available.
                    if num_waiting == 0 && matches!(self.stage, Stage::Inbox) {
                        self.stage = Stage::Empty;
                        break;
                    }
                    // A) try refill immediate refill if allowed
                    match self.try_refill(storage, qid, skip, refill_mode, num_waiting) {
                        Ok(_) => {}
                        Err(CursorError::WouldBlock) => {
                            // B) start an async refill task
                            self.start_refill_task(storage, qid, num_waiting);
                        }
                        Err(CursorError::Other(e)) => {
                            // C) fail miserably
                            return Poll::Ready(Err(e));
                        }
                    }
                }
            }
        }

        Poll::Ready(Ok(match &self.stage {
            Stage::New { .. } => unreachable!("head must be resolved after advance_if_needed"),
            Stage::Running { head: (k, v), .. } => QueueItem::Running { key: k, value: v },
            Stage::Inbox => {
                let (k, v) = self
                    .items
                    .front()
                    .expect("inbox cache must have a head after advance_if_needed");
                QueueItem::Inbox { key: k, value: v }
            }
            Stage::Empty => QueueItem::None,
        }))
    }

    /// Advances the queue to the next item.
    ///
    /// In the inbox stage this consumes the current head (if any) and exposes
    /// the next cached item from the in-memory cache. Refilling the cache from
    /// storage is the responsibility of `poll_advance_if_needed` /
    /// `try_refill`, not this method.
    ///
    /// Returns false if advance was not possible and we need to perform a refill.
    pub fn try_advance(&mut self) -> Result<bool, StorageError> {
        // Split into disjoint borrows so the `Stage::Inbox` arm below can
        // mutate both `stage` and `inbox_cache` without fighting the
        // borrow checker.
        let Self { stage, items, .. } = self;
        loop {
            match stage {
                Stage::New {
                    already_running,
                    reader,
                } => {
                    let mut reader = reader.take().unwrap();
                    reader.seek_to_first();
                    if let Some((key, value)) = reader.peek()? {
                        *stage = Stage::Running {
                            head: (key, value),
                            reader,
                            remaining: already_running.get(),
                        };
                        return Ok(true);
                    }
                    panic!(
                        "vqueue has no running items but its metadata says it has {}",
                        already_running.get(),
                    );
                }
                Stage::Running {
                    reader,
                    remaining,
                    head,
                } => {
                    reader.advance();
                    *remaining = remaining.saturating_sub(1);
                    match reader.peek()? {
                        Some(next) => {
                            debug_assert!(*remaining > 0);
                            *head = next;
                            return Ok(true);
                        }
                        None => {
                            debug_assert_eq!(0, *remaining);
                            *stage = Stage::Inbox;
                        }
                    }
                }
                Stage::Inbox => return Ok(items.pop_front().is_some()),
                Stage::Empty => return Ok(true),
            }
        }
    }

    /// Refills `cache` with up to [`INBOX_CACHE_CAPACITY`] items from storage if
    /// it's possible to do so without blocking the thread.
    ///
    /// Starting at the standby `refill_anchor` (or the very first key if no anchor
    /// is set yet). Returns true if items were added. Items in the `skip` set are
    /// not added to the cache, but the anchor advances past them so they are not
    /// reconsidered on the next refill.
    ///
    /// The cache is sized for `num_waiting` entries, up to [`INBOX_CACHE_CAPACITY`],
    /// and grows if storage holds more.
    ///
    /// # Panics
    ///
    /// Panics if `refill_state` is not [`RefillState::Standby`]. Callers must
    /// ensure no refill task is already in flight.
    fn try_refill(
        &mut self,
        storage: &S,
        qid: &VQueueId,
        skip: &UnconfirmedAssignments,
        refill_mode: RefillMode,
        num_waiting: u64,
    ) -> Result<(), CursorError> {
        let _x = RocksDbReadPerfGuard::new("vqueue-refill-sync");
        let start = Instant::now();
        let mut reader = storage.new_inbox_reader(
            qid,
            vqueue_table::Options {
                allow_blocking_io: refill_mode.allow_blocking_io(),
            },
        );
        let RefillState::Standby { refill_anchor } = &mut self.refill_state else {
            panic!("refill state must be standby");
        };

        match refill_anchor {
            Some(anchor) => reader.seek_after(anchor),
            None => reader.seek_to_first(),
        }

        self.items
            .reserve_exact(expected_refill_len(num_waiting).saturating_sub(self.items.len()));
        while self.items.len() < INBOX_CACHE_CAPACITY {
            let Some((key, value)) = reader.peek()? else {
                if self.items.is_empty() {
                    self.stage = Stage::Empty;
                }
                break;
            };

            if !skip.contains_key(&key) {
                reserve_one(&mut self.items);
                self.items.push_back((key, value));
            }
            *refill_anchor = Some(refill_anchor.map_or(key, |a| a.max(key)));
            reader.advance();
        }
        tracing::debug!(
            "non-blocking refill finished in {}, cache has {} items",
            start.elapsed().friendly(),
            self.items.len()
        );
        Ok(())
    }

    fn start_refill_task(&mut self, storage: &S, qid: &VQueueId, num_waiting: u64) {
        assert!(!self.refill_state.is_in_flight());
        let RefillState::Standby { refill_anchor } = self.refill_state else {
            panic!("refill state must be standby");
        };

        let mut reader = storage.new_inbox_reader(
            qid,
            vqueue_table::Options {
                allow_blocking_io: true,
            },
        );

        let cancel = Arc::new(AtomicBool::new(false));
        let task_cancel = Arc::clone(&cancel);
        let expected_len = expected_refill_len(num_waiting);

        let handle = tokio::task::spawn_blocking(move || {
            let _x = RocksDbReadPerfGuard::new("vqueue-refill-async");
            // collect and send the results at the end
            let mut results = Vec::with_capacity(expected_len);

            match refill_anchor {
                Some(anchor) => reader.seek_after(&anchor),
                None => reader.seek_to_first(),
            }

            while results.len() < INBOX_CACHE_CAPACITY {
                if task_cancel.load(Ordering::Relaxed) {
                    // Caller dropped the `RefillTask`; bail early so we
                    // don't keep the blocking-pool slot scanning rows
                    // nobody will read.
                    return Ok(results);
                }
                // In this mode, we don't expect to see WouldBlock
                match reader.peek() {
                    Ok(Some((key, value))) => {
                        results.push((key, value));
                        reader.advance();
                    }
                    Ok(None) => {
                        // no more items
                        break;
                    }
                    Err(CursorError::WouldBlock) => {
                        unreachable!("background refill task should never see WouldBlock");
                    }
                    Err(CursorError::Other(e)) => {
                        tracing::error!("refill task failed: {e}");
                        return Err(e);
                    }
                }
            }
            Ok(results)
        });

        let task = Box::new(RefillTask {
            started_at: Instant::now(),
            refill_anchor,
            horizon: None,
            // Most refills see no concurrent events; allocated on the first one.
            overlay: VecDeque::new(),
            cancel,
            handle,
        });

        self.refill_state = RefillState::InFlight(task);
    }

    fn poll_refill_task(
        &mut self,
        cx: &mut std::task::Context<'_>,
        skip: &UnconfirmedAssignments,
    ) -> Poll<()> {
        let (items, overlay, mut refill_anchor, horizon) = match self.refill_state {
            RefillState::Standby { .. } => return Poll::Ready(()),
            RefillState::InFlight(ref mut task) => {
                match ready!(Pin::new(&mut task.handle).poll(cx)) {
                    Err(join_err) => {
                        tracing::error!("refill task panicked: {join_err}");
                        self.refill_state = RefillState::Standby {
                            refill_anchor: task.refill_anchor.take(),
                        };
                        return Poll::Ready(());
                    }
                    Ok(Err(err)) => {
                        tracing::error!("refill task failed: {err}");
                        self.refill_state = RefillState::Standby {
                            refill_anchor: task.refill_anchor.take(),
                        };
                        return Poll::Ready(());
                    }
                    Ok(Ok(result)) => {
                        tracing::debug!(
                            "refill task finished with {} items in  {}",
                            result.len(),
                            task.started_at.elapsed().friendly()
                        );
                        (
                            result,
                            std::mem::take(&mut task.overlay),
                            task.refill_anchor.take(),
                            task.horizon.take(),
                        )
                    }
                }
            }
        };
        // If we got less items than what we asked, then this must have been the end of the queue
        // at the time of the refill.
        let end_of_queue = items.len() < INBOX_CACHE_CAPACITY;
        // A full result stopped before reaching storage EOF. Overlay entries beyond the last
        // returned key cannot advance the anchor because storage may contain undiscovered rows
        // in between. A fresh refill will observe those committed overlay changes directly.
        let storage_horizon = if end_of_queue {
            None
        } else {
            Some(items.last().expect("a full refill cannot be empty").0)
        };
        // The queue is exhausted if we reached the end of queue and didn't add more items that
        // spilled over the overlay horizon.
        let queue_exhausted = end_of_queue && horizon.is_none();

        // We now need to merge the items we received, apply the overlays, and deduplicate
        // with existing entries in cache.
        // At the end, we figure out what's the next anchor to use for the next refill.
        //
        //
        // The strategy here is more complex than the blocking/inline version because
        // concurrency is hard, who knew!
        // We need to do all that while keeping the cache capacity in check: the cache
        // is sized for the rows read, and never grows past `INBOX_CACHE_CAPACITY`.
        //
        // We navigate both the overlays and the items in together in semi-lockstep.
        // Technically, this is a LSM-style read/compaction algorithm.
        self.items.reserve_exact(
            (self.items.len() + items.len())
                .min(INBOX_CACHE_CAPACITY)
                .saturating_sub(self.items.len()),
        );
        for either in items
            .into_iter()
            .merge_join_by(overlay, |(key, _), (overlay_key, _)| key.cmp(overlay_key))
        {
            // Stop before crossing either uncertain suffix. The storage horizon is inclusive,
            // while the overlay horizon is exclusive.
            let key = match &either {
                EitherOrBoth::Left((k, _))
                | EitherOrBoth::Right((k, _))
                | EitherOrBoth::Both((k, _), _) => *k,
            };
            if storage_horizon.is_some_and(|h| key > h) || horizon.is_some_and(|h| key >= h) {
                break;
            }
            // Left is the item from db, right is the overlay
            match either {
                // Somewhat similar to a normal enqueue
                EitherOrBoth::Left((key, value))
                | EitherOrBoth::Right((key, Overlay::Add(value)))
                    // overlay always wins.
                | EitherOrBoth::Both((key, _), (_, Overlay::Add(value))) => {
                    if skip.contains_key(&key) {
                            // The key was already dispatched, skip it.
                        refill_anchor = Some(refill_anchor.map_or(key, |a| a.max(key)));
                        continue;
                    }
                    // The merge stream is strictly above every key currently
                    // in `self.items`: storage rows come from
                    // `seek_after(refill_anchor)`, the overlay only stores
                    // keys `> refill_anchor` (see `push_added_item` /
                    // `push_tombstone`), and `self.items` only holds keys
                    // `<= refill_anchor`. Therefore every accepted key
                    // appends at the back.
                    debug_assert!(
                        self.items.back().is_none_or(|(k, _)| *k < key),
                        "merge output must sort strictly above existing cache items"
                    );
                    if self.items.len() >= INBOX_CACHE_CAPACITY {
                        // Cache is full; drop this row and let the next refill
                        // rediscover it via `seek_after(items.back())`.
                        refill_anchor = self.items.back().map(|(k, _)| *k);
                        break;
                    }
                    reserve_one(&mut self.items);
                    self.items.push_back((key, value));
                    refill_anchor = Some(key);
                }
                EitherOrBoth::Right((key, Overlay::Tombstone))
                    // overlay always wins.
                | EitherOrBoth::Both((key, _), (_, Overlay::Tombstone)) => {
                    // In theory, we should never see a tombstone that impacts the existing
                    // cache.
                    debug_assert!(self.items.binary_search_by_key(&key, |&(k, _)| k).is_err());
                    // This tombstone is within the storage coverage boundary established above.
                    refill_anchor = Some(key);
                }
            }
        }

        // It's very important that we must reset the task to standby
        self.refill_state = RefillState::Standby {
            refill_anchor: refill_anchor.or_else(|| self.items.back().map(|(k, _)| *k)),
        };

        // at the end, if the cache is empty and the queue is fully exhausted
        if self.items.is_empty() && queue_exhausted {
            self.stage = Stage::Empty;
        }

        Poll::Ready(())
    }

    pub(crate) fn remaining_in_running_stage(&self) -> u32 {
        match &self.stage {
            Stage::New {
                already_running, ..
            } => already_running.get(),
            Stage::Running { remaining, .. } => *remaining,
            Stage::Inbox | Stage::Empty => 0,
        }
    }
}

#[cfg(test)]
#[path = "queue_test.rs"]
mod queue_test;
