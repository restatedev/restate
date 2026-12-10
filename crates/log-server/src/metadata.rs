// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::{Arc, OnceLock};

use ahash::{HashMap, HashMapExt};
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot};

use restate_bifrost::loglet::OperationError;
use restate_clock::time::MillisSinceEpoch;
use restate_types::logs::{LogletId, LogletOffset, SequenceNumber, TailState};
use restate_types::storage::StorageMarker;
use restate_types::{GenerationalNodeId, Merge, PlainNodeId};

use crate::logstore::LogStore;

/// A marker stored in log-server-level loglet storage
pub type LogStoreMarker = StorageMarker<PlainNodeId>;

/// Caches loglet state in memory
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

/// A loglet's local tail and seal status.
///
/// The tail only moves forward and sealing is irreversible.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LocalLogletProgress {
    tail: TailState<LogletOffset>,
}

impl LocalLogletProgress {
    pub const fn new(tail: LogletOffset, sealed: bool) -> Self {
        Self {
            tail: TailState::new(sealed, tail),
        }
    }

    /// Returns whether the tail moved forward.
    pub fn update_tail(&mut self, tail: LogletOffset) -> bool {
        self.tail.combine(false, tail)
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
}

impl Merge for LocalLogletProgress {
    fn merge(&mut self, other: Self) -> bool {
        self.tail.merge(other.tail)
    }
}

/// Metadata stored for every loglet-id known to this node.
/// Cheap to clone. Clones share the state.
#[derive(Clone)]
pub struct LogletState {
    /// The sequence remains unknown until the first incoming operation that
    /// informs us what the sequencer is.
    sequencer: Arc<OnceLock<GenerationalNodeId>>,
    local: watch::Sender<LocalLogletProgress>,
    trim_point: watch::Sender<LogletOffset>,
    known_global_tail: GlobalTailTracker,
}

impl LogletState {
    pub fn new(
        sequencer_node: Option<GenerationalNodeId>,
        local: LocalLogletProgress,
        trim_point: LogletOffset,
        known_global_tail: LogletOffset,
    ) -> Self {
        let local = watch::Sender::new(local);
        let trim_point = watch::Sender::new(trim_point);
        let sequencer = Arc::new(OnceLock::new());
        let known_global_tail = GlobalTailTracker::new(known_global_tail);
        if let Some(sequencer_node) = sequencer_node {
            let _ = sequencer.set(sequencer_node);
        }
        Self {
            sequencer,
            local,
            trim_point,
            known_global_tail,
        }
    }

    pub fn sequencer(&self) -> Option<&GenerationalNodeId> {
        self.sequencer.get()
    }

    /// Returns true if successful
    pub fn set_sequencer(&mut self, sequencer: GenerationalNodeId) -> bool {
        self.sequencer.set(sequencer).is_ok()
    }

    /// Copies durable local progress, releasing the watch's read lock before returning.
    pub fn local_progress(&self) -> LocalLogletProgress {
        *self.local.borrow()
    }

    /// Merges progress after a successful storage commit.
    pub fn notify_local_progress(&self, progress: LocalLogletProgress) -> bool {
        self.local.send_if_modified(|local| local.merge(progress))
    }

    /// Whether both handles share the same local-progress channel.
    pub(crate) fn same_state(&self, other: &Self) -> bool {
        self.local.same_channel(&other.local)
    }

    /// Subscribes to durable progress, with the initial value marked as changed.
    pub fn subscribe_local_progress(&self) -> watch::Receiver<LocalLogletProgress> {
        let mut rx = self.local.subscribe();
        rx.mark_changed();
        rx
    }

    pub fn subscribe_global_tail(&self) -> watch::Receiver<LogletOffset> {
        let mut rx = self.known_global_tail.subscribe();
        rx.mark_changed();
        rx
    }

    pub fn known_global_tail(&self) -> LogletOffset {
        self.known_global_tail.get()
    }

    pub fn notify_known_global_tail(&self, known_global_tail: LogletOffset) {
        self.known_global_tail.notify(known_global_tail)
    }

    pub fn trim_point(&self) -> LogletOffset {
        *self.trim_point.borrow()
    }

    pub fn update_trim_point(&mut self, new_trim_point: LogletOffset) -> bool {
        self.trim_point.send_if_modified(|t| {
            if new_trim_point > *t {
                *t = new_trim_point;
                true
            } else {
                false
            }
        })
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
        let initial = LocalLogletProgress::new(LogletOffset::OLDEST, false);
        let state = LogletState::new(None, initial, LogletOffset::INVALID, LogletOffset::OLDEST);
        let cloned = state.clone();
        assert!(state.same_state(&cloned));
        let independent =
            LogletState::new(None, initial, LogletOffset::INVALID, LogletOffset::OLDEST);
        assert!(!state.same_state(&independent));

        // Progress must be retained even without any subscribers.
        let mut committed = initial;
        committed.update_tail(LogletOffset::new(10));
        assert!(cloned.notify_local_progress(committed));
        let snapshot = state.local_progress();
        let mut rx = state.subscribe_local_progress();
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), committed);

        // Stale updates neither regress progress nor wake subscribers.
        assert!(!state.notify_local_progress(initial));
        assert!(!rx.has_changed().unwrap());

        // A seal-only update preserves the higher tail and notifies subscribers.
        let mut sealed = initial;
        sealed.seal();
        assert!(state.notify_local_progress(sealed));
        let sealed = LocalLogletProgress::new(LogletOffset::new(10), true);
        assert!(rx.has_changed().unwrap());
        assert_eq!(*rx.borrow_and_update(), sealed);
        assert!(!state.notify_local_progress(committed));
        assert!(!rx.has_changed().unwrap());

        // Repair can advance a sealed tail, but cannot reopen it.
        committed.update_tail(LogletOffset::new(12));
        assert!(state.notify_local_progress(committed));
        assert!(rx.has_changed().unwrap());
        assert_eq!(
            *rx.borrow_and_update(),
            LocalLogletProgress::new(LogletOffset::new(12), true),
        );
        assert_eq!(snapshot.tail_offset(), LogletOffset::new(10));
        assert!(!snapshot.is_sealed());
        assert_eq!(independent.local_progress(), initial);
    }
}
