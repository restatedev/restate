// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use ahash::{HashMap, HashMapExt};
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot};

use restate_bifrost::loglet::OperationError;
use restate_clock::time::MillisSinceEpoch;
use restate_types::logs::{
    LogletId, LogletOffset, MonotonicOffset, OffsetRange, SequenceNumber, TailState,
};
use restate_types::storage::StorageMarker;
use restate_types::{GenerationalNodeId, Merge, PlainNodeId};

use crate::logstore::LogStore;

/// A marker stored in log-server-level loglet storage
pub type LogStoreMarker = StorageMarker<PlainNodeId>;

/// Caches loglet state in memory.
///
/// Hands out one shared [`LogletState`] per loglet, so every worker, read and
/// queued write of a loglet uses the same progress. Entries are never evicted;
/// evicting one would be safe only once no clone of its state remains.
#[derive(Default, Clone)]
pub struct LogletStateMap {
    inner: Arc<AsyncMutex<HashMap<LogletId, LogletState>>>,
}

impl LogletStateMap {
    // todo (optimization to preload from log_store)
    pub async fn load_all<S: LogStore>(_log_store: &S) -> Result<Self, OperationError> {
        Ok(Self::default())
    }

    /// Returns a snapshot of all currently cached loglet states.
    pub async fn snapshot(&self) -> HashMap<LogletId, LogletState> {
        let guard = self.inner.lock().await;
        guard.clone()
    }

    pub async fn get_or_load<S: LogStore>(
        &self,
        loglet_id: LogletId,
        log_store: &S,
    ) -> Result<LogletState, OperationError> {
        let mut guard = self.inner.lock().await;
        if let Some(state) = guard.get(&loglet_id) {
            return Ok(state.clone());
        }

        let state = log_store.load_loglet_state(loglet_id).await?;
        guard.insert(loglet_id, state);
        // just inserted it, safe to unwrap.
        Ok(guard.get(&loglet_id).cloned().unwrap())
    }
}

/// A loglet's durable tail and seal status, with logical and durable trim points.
///
/// Tail and trim only move forward, and sealing is irreversible. Logical trim
/// may be published before deletion is persisted; durable trim advances only
/// after persistence. Both stay below the durable tail. An unknown (`INVALID`)
/// tail can only carry unknown trim points.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LocalLogletProgress {
    tail: TailState<LogletOffset>,
    trim_point: MonotonicOffset<LogletOffset>,
    durable_trim_point: MonotonicOffset<LogletOffset>,
}

impl LocalLogletProgress {
    /// Creates progress with an explicit logical trim point and unknown durable trim.
    ///
    /// # Panics
    /// Panics if a known trim point is at or beyond the tail.
    pub fn new(tail: LogletOffset, sealed: bool, trim_point: LogletOffset) -> Self {
        assert!(
            trim_point == LogletOffset::INVALID || trim_point < tail,
            "trim point must be below the local tail"
        );
        Self {
            tail: TailState::new(sealed, tail),
            trim_point: MonotonicOffset::new(trim_point),
            durable_trim_point: MonotonicOffset::new(LogletOffset::INVALID),
        }
    }

    /// Returns whether the tail moved forward.
    pub fn update_tail(&mut self, tail: LogletOffset) -> bool {
        self.tail.combine(false, tail)
    }

    /// Advances logical trim without changing the durable tail.
    ///
    /// # Panics
    /// Panics if a known trim point is at or beyond the tail.
    pub fn update_trim_point(&mut self, trim_point: LogletOffset) -> bool {
        assert!(
            trim_point == LogletOffset::INVALID || trim_point < self.tail_offset(),
            "trim point must be below the local tail"
        );
        self.trim_point.combine(trim_point)
    }

    /// Publishes a persisted trim, also advancing logical trim if needed.
    pub fn update_durable_trim_point(&mut self, trim_point: LogletOffset) -> bool {
        self.update_trim_point(trim_point) | self.durable_trim_point.combine(trim_point)
    }

    /// Returns whether this changed an open tail to sealed.
    pub fn seal(&mut self) -> bool {
        self.tail.seal()
    }

    pub const fn tail_offset(&self) -> LogletOffset {
        self.tail.offset()
    }

    pub const fn tail(&self) -> &TailState<LogletOffset> {
        &self.tail
    }

    pub const fn is_sealed(&self) -> bool {
        self.tail.is_sealed()
    }

    pub const fn trim_point(&self) -> LogletOffset {
        self.trim_point.offset()
    }

    /// Inclusive trim point whose deletion is persisted, or `INVALID` if
    /// unknown. Only this point, not the logical trim, can acknowledge a trim.
    pub const fn durable_trim_point(&self) -> LogletOffset {
        self.durable_trim_point.offset()
    }

    /// The offsets a read can return: after the trim point and before the tail.
    pub fn readable(&self) -> OffsetRange<LogletOffset> {
        OffsetRange::new(self.trim_point().next(), self.tail_offset())
    }

    /// Caps `trim_point` at the last offset below the tail, the highest trim point
    /// this progress accepts. `INVALID` if no offset is below the tail.
    pub fn cap_trim_point(&self, trim_point: LogletOffset) -> LogletOffset {
        OffsetRange::new(LogletOffset::OLDEST, self.tail_offset())
            .last()
            .map_or(LogletOffset::INVALID, |last| trim_point.min(last))
    }
}

impl Merge for LocalLogletProgress {
    fn merge(&mut self, other: Self) -> bool {
        // Every field must merge even when the tail or seal changes.
        self.tail.merge(other.tail)
            | self.trim_point.merge(other.trim_point)
            | self.durable_trim_point.merge(other.durable_trim_point)
    }
}

/// Metadata stored for every loglet-id known to this node.
///
/// Clones share the state through one allocation, so a clone costs a single
/// reference-count increment. The log-store writer relies on this: every
/// write carries its loglet's state, and the writer publishes progress to it.
#[derive(Clone)]
pub struct LogletState {
    inner: Arc<LogletStateInner>,
}

struct LogletStateInner {
    loglet_id: LogletId,
    /// The sequence remains unknown until the first incoming operation that
    /// informs us what the sequencer is.
    sequencer: OnceLock<GenerationalNodeId>,
    local: watch::Sender<LocalLogletProgress>,
    known_global_tail: GlobalTailTracker,
    /// TODO(v1.10): remove. Whether the writer has trimmed the loglet since
    /// the node started. See [`LogletState::first_trim_since_start`].
    trimmed_since_start: AtomicBool,
}

impl LogletState {
    pub fn new(
        loglet_id: LogletId,
        sequencer_node: Option<GenerationalNodeId>,
        local: LocalLogletProgress,
        known_global_tail: LogletOffset,
    ) -> Self {
        let local = watch::Sender::new(local);
        let sequencer = OnceLock::new();
        let known_global_tail = GlobalTailTracker::new(known_global_tail);
        if let Some(sequencer_node) = sequencer_node {
            let _ = sequencer.set(sequencer_node);
        }
        Self {
            inner: Arc::new(LogletStateInner {
                loglet_id,
                sequencer,
                local,
                known_global_tail,
                trimmed_since_start: AtomicBool::new(false),
            }),
        }
    }

    /// The loglet this state belongs to. The writer keys the loglet's writes by it.
    pub fn loglet_id(&self) -> LogletId {
        self.inner.loglet_id
    }

    /// TODO(v1.10): remove. True for the loglet's first trim since the node
    /// started, false afterwards. Older versions could leave records behind a
    /// trim, so the writer deletes the whole trimmed prefix on this trim.
    ///
    /// Each loglet has one state per process (see [`LogletStateMap`]), so this
    /// holds once per loglet until the node restarts. Only the writer calls it.
    pub(crate) fn first_trim_since_start(&self) -> bool {
        !self.inner.trimmed_since_start.swap(true, Ordering::Relaxed)
    }

    pub fn sequencer(&self) -> Option<&GenerationalNodeId> {
        self.inner.sequencer.get()
    }

    /// Returns true if successful
    pub fn set_sequencer(&mut self, sequencer: GenerationalNodeId) -> bool {
        self.inner.sequencer.set(sequencer).is_ok()
    }

    /// Copies local progress, releasing the watch lock before returning.
    pub fn local_progress(&self) -> LocalLogletProgress {
        *self.inner.local.borrow()
    }

    /// Merges published progress. Tail/seal and durable trim updates require a
    /// successful storage commit; logical trim may be published before deletion.
    pub fn notify_local_progress(&self, progress: LocalLogletProgress) -> bool {
        self.inner
            .local
            .send_if_modified(|local| local.merge(progress))
    }

    /// Whether both handles are clones of the same state.
    pub(crate) fn same_state(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// Subscribes to tail, seal, and both trim points, with the initial value marked
    /// as changed.
    pub fn subscribe_local_progress(&self) -> watch::Receiver<LocalLogletProgress> {
        let mut rx = self.inner.local.subscribe();
        rx.mark_changed();
        rx
    }

    pub fn subscribe_global_tail(&self) -> watch::Receiver<LogletOffset> {
        let mut rx = self.inner.known_global_tail.subscribe();
        rx.mark_changed();
        rx
    }

    pub fn known_global_tail(&self) -> LogletOffset {
        self.inner.known_global_tail.get()
    }

    pub fn notify_known_global_tail(&self, known_global_tail: LogletOffset) {
        self.inner.known_global_tail.notify(known_global_tail)
    }

    /// Publishes logical trim before deletion. This does not acknowledge persistence.
    ///
    /// # Panics
    /// Panics if a known trim point is at or beyond the durable local tail.
    pub fn update_trim_point(&self, new_trim_point: LogletOffset) -> bool {
        self.inner
            .local
            .send_if_modified(|local| local.update_trim_point(new_trim_point))
    }
}

#[derive(Clone)]
pub struct GlobalTailTracker {
    watch_tx: watch::Sender<LogletOffset>,
}

impl Default for GlobalTailTracker {
    fn default() -> Self {
        Self {
            watch_tx: watch::Sender::new(LogletOffset::OLDEST),
        }
    }
}

impl GlobalTailTracker {
    pub fn new(initial_offset: LogletOffset) -> Self {
        Self {
            watch_tx: watch::Sender::new(initial_offset),
        }
    }

    pub fn get(&self) -> LogletOffset {
        *self.watch_tx.borrow()
    }

    /// Returns a watch receiver for the global tail. The receiver is
    /// pre-marked as changed so the first `changed().await` resolves
    /// immediately with the current value.
    #[allow(dead_code)]
    pub fn subscribe(&self) -> watch::Receiver<LogletOffset> {
        let mut rx = self.watch_tx.subscribe();
        rx.mark_changed();
        rx
    }

    pub fn notify(&self, potential_global_tail: LogletOffset) {
        self.watch_tx.send_if_modified(|known_global_tail| {
            if potential_global_tail > *known_global_tail {
                *known_global_tail = potential_global_tail;
                return true;
            }
            false
        });
    }
}

pub enum IntrospectLogletWorker {
    GetState(oneshot::Sender<LogletWorkerState>),
}

/// Snapshot of a loglet worker's live operational state, published for introspection.
#[derive(Debug, Clone)]
pub struct LogletWorkerState {
    pub staging_local_tail: LogletOffset,
    pub accepting_writes: bool,
    pub seal_enqueued: bool,
    pub pending_seals: u32,
    pub pending_tail_waiters: u32,
    pub last_request_at: MillisSinceEpoch,
}

/// Thread-safe registry of active loglet workers' introspection channels.
///
/// The `RequestPump` registers workers when they start and unregisters them
/// when they shut down. External observers (e.g., the `loglet_workers`
/// DataFusion table scanner) use this to send on-demand introspection
/// commands to each active worker.
#[derive(Clone, Default)]
pub struct ActiveWorkerMap {
    inner: Arc<Mutex<HashMap<LogletId, mpsc::Sender<IntrospectLogletWorker>>>>,
}

impl ActiveWorkerMap {
    /// Registers a worker's introspection channel.
    pub fn register(&self, loglet_id: LogletId, sender: mpsc::Sender<IntrospectLogletWorker>) {
        self.inner.lock().insert(loglet_id, sender);
    }

    /// Removes a worker's introspection channel (called when the worker shuts down).
    pub fn remove(&self, loglet_id: &LogletId) {
        self.inner.lock().remove(loglet_id);
    }

    /// Queries all active workers for their current state.
    ///
    /// Sends `GetState` to each registered worker and collects responses.
    /// Workers that fail to respond (channel full or closed) are skipped.
    pub async fn get_all_worker_states(&self) -> HashMap<LogletId, LogletWorkerState> {
        let senders: Vec<_> = {
            let guard = self.inner.lock();
            guard.iter().map(|(id, tx)| (*id, tx.clone())).collect()
        };

        let mut result = HashMap::with_capacity(senders.len());
        for (loglet_id, tx) in senders {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .try_send(IntrospectLogletWorker::GetState(reply_tx))
                .is_ok()
                && let Ok(state) = reply_rx.await
            {
                result.insert(loglet_id, state);
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_progress_notifications_and_identity() {
        let initial = LocalLogletProgress::new(LogletOffset::OLDEST, false, LogletOffset::INVALID);
        let state = LogletState::new(
            LogletId::new_unchecked(1),
            None,
            initial,
            LogletOffset::OLDEST,
        );
        let cloned = state.clone();
        assert!(state.same_state(&cloned));
        let independent = LogletState::new(
            LogletId::new_unchecked(1),
            None,
            initial,
            LogletOffset::OLDEST,
        );
        assert!(!state.same_state(&independent));

        // Both fields must merge, and be retained even without any subscribers.
        let mut committed = initial;
        committed.update_tail(LogletOffset::new(10));
        committed.update_trim_point(LogletOffset::new(3));
        // Reads see offsets after trim and before the tail; trims are capped below it.
        assert_eq!(
            committed.readable(),
            OffsetRange::new(LogletOffset::new(4), LogletOffset::new(10))
        );
        assert_eq!(
            committed.cap_trim_point(LogletOffset::new(20)),
            LogletOffset::new(9)
        );
        assert!(initial.readable().is_empty());
        assert_eq!(
            initial.cap_trim_point(LogletOffset::new(20)),
            LogletOffset::INVALID
        );
        assert!(cloned.notify_local_progress(committed));
        let snapshot = state.local_progress();
        let mut rx = state.subscribe_local_progress();
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), committed);

        // Stale updates neither regress progress nor wake subscribers.
        assert!(!state.notify_local_progress(initial));
        assert!(!rx.has_changed().unwrap());

        // Logical trim alone wakes the same watch without advancing the durable tail.
        assert!(cloned.update_trim_point(LogletOffset::new(4)));
        assert!(rx.has_changed().unwrap());
        assert_eq!(
            *rx.borrow_and_update(),
            LocalLogletProgress::new(LogletOffset::new(10), false, LogletOffset::new(4)),
        );
        assert!(!state.update_trim_point(LogletOffset::new(3)));
        assert!(!state.update_trim_point(LogletOffset::new(4)));
        assert!(!rx.has_changed().unwrap());

        // A seal-only update preserves both tail and logical trim.
        let mut sealed = initial;
        sealed.seal();
        assert!(state.notify_local_progress(sealed));
        let sealed = LocalLogletProgress::new(LogletOffset::new(10), true, LogletOffset::new(4));
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), sealed);
        assert!(!state.notify_local_progress(committed));
        assert!(!rx.has_changed().unwrap());

        // Repair can advance a sealed tail, but cannot reopen it or regress trim.
        committed.update_tail(LogletOffset::new(12));
        assert!(state.notify_local_progress(committed));
        assert!(rx.has_changed().unwrap());
        assert_eq!(
            *rx.borrow_and_update(),
            LocalLogletProgress::new(LogletOffset::new(12), true, LogletOffset::new(4)),
        );
        // A newer trim can also merge with an older tail and seal observation.
        assert!(state.notify_local_progress(LocalLogletProgress::new(
            LogletOffset::new(10),
            false,
            LogletOffset::new(5),
        )));
        assert!(rx.has_changed().unwrap());
        assert_eq!(
            *rx.borrow_and_update(),
            LocalLogletProgress::new(LogletOffset::new(12), true, LogletOffset::new(5)),
        );
        assert_eq!(snapshot.tail_offset(), LogletOffset::new(10));
        assert_eq!(snapshot.trim_point(), LogletOffset::new(3));
        assert!(!snapshot.is_sealed());
        assert_eq!(independent.local_progress(), initial);

        // A completed older trim advances durable coverage without losing newer
        // logical coverage. Repeated completion does not wake the watch.
        committed.update_durable_trim_point(LogletOffset::new(3));
        assert!(state.notify_local_progress(committed));
        assert!(rx.has_changed().unwrap());
        let durable = *rx.borrow_and_update();
        assert_eq!(durable.durable_trim_point(), LogletOffset::new(3));
        assert_eq!(durable.trim_point(), LogletOffset::new(5));
        assert!(durable.is_sealed());
        assert!(!state.notify_local_progress(committed));
        assert!(!rx.has_changed().unwrap());

        // Invalid trim cannot be used to manufacture durable tail progress.
        assert!(
            std::panic::catch_unwind(|| LocalLogletProgress::new(
                LogletOffset::OLDEST,
                false,
                LogletOffset::OLDEST,
            ))
            .is_err()
        );
        let mut unchanged = initial;
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                unchanged.update_trim_point(LogletOffset::OLDEST);
            }))
            .is_err()
        );
        assert_eq!(unchanged, initial);
    }
}
