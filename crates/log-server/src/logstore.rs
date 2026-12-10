// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use tokio::sync::SetOnce;

use restate_bifrost::loglet::OperationError;
use restate_types::health::{HealthStatus, LogServerStatus};
use restate_types::logs::{LogletId, LogletOffset};
use restate_types::net::log_server::{Digest, GetDigest, GetRecords, Payloads, Records};

use crate::metadata::{LogStoreMarker, LogletState};
use crate::tasks::{SealStorageTask, StoreStorageTask, SyncGlobalTailStorageTask, TrimStorageTask};

pub type Result<T, E = OperationError> = std::result::Result<T, E>;

// --- Store-level health state ---

/// Reason why the log store has disabled writes.
#[derive(Debug)]
#[allow(unused)]
#[non_exhaustive]
pub enum WriteDisableReason {
    /// Store writes disabled due to shutdown
    Shutdown,
    /// Store manually disabled (e.g., admin/maintenance operation).
    Manual,
    /// An error occurred while writing to storage.
    Error(Box<dyn std::error::Error + Send + Sync + 'static>),
}

impl fmt::Display for WriteDisableReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Shutdown => write!(f, "shutdown"),
            Self::Manual => write!(f, "manual"),
            Self::Error(source) => write!(f, "log-store error: {}", source),
        }
    }
}

/// Shared store-level state that tracks whether writes are disabled.
///
/// This is a store-wide singleton (one per `LogStore` instance) shared between
/// the writer task and all loglet workers. Once writes are disabled, the reason
/// is permanently recorded via [`SetOnce`].
///
/// The writer task calls [`disable_writes`] on failsafe. Loglet workers observe
/// the state via [`wait_disabled`] (async) or [`write_disable_reason`] (sync).
///
/// [`disable_writes`]: LogStoreState::disable_writes
/// [`wait_disabled`]: LogStoreState::wait_disabled
/// [`write_disable_reason`]: LogStoreState::write_disable_reason
#[derive(Clone)]
pub struct LogStoreState {
    disabled_writes: Arc<SetOnce<WriteDisableReason>>,
    health_status: HealthStatus<LogServerStatus>,
}

impl LogStoreState {
    pub fn new(health_status: HealthStatus<LogServerStatus>) -> Self {
        Self {
            disabled_writes: Arc::new(SetOnce::new()),
            health_status,
        }
    }

    pub fn update_health_status(&self, status: LogServerStatus) {
        self.health_status.update(status);
    }

    /// Disables writes with the given reason. If writes are already disabled,
    /// the call is a no-op (first reason wins).
    pub fn disable_writes(&self, reason: WriteDisableReason) {
        // Ignore the error — it means someone else already set the reason.
        let _ = self.disabled_writes.set(reason);
        self.health_status.update(LogServerStatus::Failsafe);
    }

    /// Waits until writes are disabled and returns the reason.
    pub async fn wait_disabled(&self) -> &WriteDisableReason {
        self.disabled_writes.wait().await
    }

    pub fn accepting_writes(&self) -> bool {
        !self.disabled_writes.initialized()
    }
}

/// Storage backend for the log-server.
///
/// `LogStore` provides setup and read operations. All write operations go
/// through a [`LogletWriter`] handle obtained via [`new_loglet_writer`].
/// This ensures that every writer is registered with the underlying writer
/// task and automatically unregistered when the handle is dropped.
///
/// [`new_loglet_writer`]: LogStore::new_loglet_writer
pub trait LogStore: Clone + Send + 'static {
    /// A per-loglet write handle. Created via [`LogStore::new_loglet_writer`].
    type Writer: LogletWriter;

    /// What one read of a loglet sees. Taken with [`LogStore::read_snapshot`].
    type ReadSnapshot: Send + 'static;

    /// Loads the [`LogStoreMarker`] for this node
    fn load_marker(&self) -> impl Future<Output = Result<Option<LogStoreMarker>>> + Send + '_;
    /// Unconditionally stores this marker value on this node
    fn store_marker(&self, marker: LogStoreMarker) -> impl Future<Output = Result<()>> + Send;
    /// Loads a loglet's state from storage, as a new [`LogletState`].
    ///
    /// Nothing may write to the loglet during the load: it reads several keys
    /// without a snapshot. The new state is shared only with its own clones; a
    /// state loaded earlier won't see its updates.
    fn load_loglet_state(
        &self,
        loglet_id: LogletId,
    ) -> impl Future<Output = Result<LogletState, OperationError>> + Send;

    /// Returns the shared store-level state.
    fn state(&self) -> &LogStoreState;

    /// Creates a per-loglet writer handle. This registers the loglet's state
    /// with the underlying writer task so it can publish local progress after
    /// durable commits. When the returned handle (and all its clones) are
    /// dropped, the loglet is automatically unregistered.
    fn new_loglet_writer(&self, loglet_id: LogletId, loglet_state: &LogletState) -> Self::Writer;

    /// Takes a snapshot of a loglet for one read, on the calling thread. Take it
    /// before handing the read to a background task.
    ///
    /// The snapshot fixes the stored records, durable local tail, and logical
    /// trim point for the read. Trim covers every deletion visible in the
    /// storage snapshot below the captured tail, and stays below that tail.
    /// It may include deletions not yet persisted. A read reports everything
    /// up to trim as trimmed and reads stored records after it and below the
    /// tail. Later writes and trims, even while the read runs, don't change
    /// what it sees.
    ///
    /// The response header reports the known global tail as of this call. It
    /// may be behind by the time the response is sent.
    ///
    /// Fails with [`OperationError::Shutdown`] once the store is shutting down.
    fn read_snapshot(&self, loglet_state: &LogletState) -> Result<Self::ReadSnapshot>;

    /// Reads the requested records, as `snapshot` sees them.
    fn read_records(
        &self,
        get_records_message: GetRecords,
        snapshot: Self::ReadSnapshot,
    ) -> impl Future<Output = Result<Records, OperationError>> + Send;

    /// Lists, as ranges, which of the requested offsets this node stores and
    /// which were trimmed, as `snapshot` sees them.
    fn get_records_digest(
        &self,
        get_records_message: GetDigest,
        snapshot: Self::ReadSnapshot,
    ) -> impl Future<Output = Result<Digest, OperationError>> + Send;
}

/// Per-loglet write handle.
///
/// Created via [`LogStore::new_loglet_writer`]. Provides all write
/// operations (store, seal, trim) and exposes the store-level state.
///
/// All write methods are fire-and-forget: they enqueue the operation and
/// return immediately. Tasks complete after the write is durable. Local progress
/// on [`LogletState`] also notifies tail/seal waiters; the store state notifies
/// them when writes are disabled.
pub trait LogletWriter: Send + 'static {
    /// Enqueues a store batch for writing. The writer derives the committed
    /// offset from the store message and publishes the registered loglet's local
    /// progress after the batch is durably committed.
    fn enqueue_store(
        &mut self,
        first_offset: LogletOffset,
        last_offset: LogletOffset,
        payloads: Payloads,
        task: StoreStorageTask,
    ) -> bool;

    /// Enqueues a seal operation. After durable commit, the writer publishes the seal
    /// through the registered loglet's local progress.
    fn enqueue_seal(&mut self, task: SealStorageTask) -> bool;

    /// Enqueues a trim operation. The task completes after durable commit.
    fn enqueue_trim(&mut self, task: TrimStorageTask) -> bool;

    /// Best-effort store the known global tail in the log-store.
    fn set_known_global_tail(&mut self, task: SyncGlobalTailStorageTask);

    /// Closes this log-store writer and unregisters from the writer task.
    fn close(&mut self);
}
