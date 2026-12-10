// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::io::IoSlice;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::thread;

use ahash::HashMap;
use anyhow::Context;
use bytes::BytesMut;
use metrics::{Histogram, histogram};
use rocksdb::{BoundColumnFamily, WriteBatch};
use smallvec::SmallVec;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, error, trace};

use restate_rocksdb::reads::ColumnFamilies;
use restate_rocksdb::{IoMode, Priority, RocksDb, RocksError};
use restate_types::GenerationalNodeId;
use restate_types::config::{Configuration, LogServerOptions};
use restate_types::logs::{LogletId, LogletOffset, SequenceNumber};
use restate_types::net::log_server::{Payloads, Status};
use restate_util_lifecycle::Scope;

use super::keys::{DataRecordKey, KeyPrefixKind, MetadataKey};
use super::record_format::DataRecordEncoder;
use super::store::{Cf, LogStoreColumnFamilies};

use crate::logstore::{LogStoreState, WriteDisableReason};
use crate::metadata::{LocalLogletProgress, LogletState};
use crate::metric_definitions::LOG_SERVER_WRITE_BATCH_SIZE_BYTES;
use crate::tasks::{
    SealStorageTask, StoreStorageTask, SyncGlobalTailStorageTask, TrimStorageTask, WriteStorageTask,
};

/// Commands sent to the [`LogStoreWriter`] over the mpsc channel.
enum LogStoreWriteCommand {
    Shutdown,
    /// A data/metadata write to RocksDB.
    Write(WriteCommand),
    /// Register a loglet's state so the writer can advance its tail watch.
    Register {
        loglet_id: LogletId,
        loglet_state: LogletState,
    },
    /// Unregister a loglet's state. Only removes the entry if the watch in the
    /// map is the same instance (identity check via `same_watch()`).
    Unregister {
        loglet_id: LogletId,
        loglet_state: LogletState,
    },
}

impl std::fmt::Debug for LogStoreWriteCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LogStoreWriteCommand::Shutdown => write!(f, "Shutdown"),
            LogStoreWriteCommand::Write(cmd) => {
                write!(f, "Write(")?;
                match &cmd.data_update {
                    Some(DataUpdate::StoreBatch {
                        first_offset,
                        last_offset,
                        ..
                    }) => write!(f, "Store[{first_offset}..{last_offset}]")?,
                    Some(DataUpdate::TrimLogRecords { .. }) => write!(f, "Trim")?,
                    None if cmd.metadata_update.is_none() => write!(f, "Noop!")?,
                    None => {}
                }
                if let Some(update) = &cmd.metadata_update {
                    match update {
                        MetadataUpdate::Seal => write!(f, "+Seal")?,
                        MetadataUpdate::SetSequencer { .. } => write!(f, "+SetSequencer")?,
                        MetadataUpdate::UpdateTrimPoint { .. } => write!(f, "+UpdateTrimPoint")?,
                        MetadataUpdate::UpdateGlobalTail { .. } => write!(f, "+UpdateGlobalTail")?,
                        MetadataUpdate::UpdateLocalTail { .. } => write!(f, "+UpdateLocalTail")?,
                    }
                }
                write!(f, ")")
            }
            LogStoreWriteCommand::Register {
                loglet_id,
                loglet_state,
            } => {
                let local = loglet_state.local_progress();
                let tail = local.tail();
                write!(
                    f,
                    "Register(loglet={loglet_id}, local_tail={tail}, global_tail={})",
                    loglet_state.known_global_tail(),
                )
            }
            LogStoreWriteCommand::Unregister {
                loglet_id,
                loglet_state,
            } => {
                let local = loglet_state.local_progress();
                let tail = local.tail();
                write!(
                    f,
                    "Unregister(loglet={loglet_id}, local_tail={tail}, global_tail={})",
                    loglet_state.known_global_tail(),
                )
            }
        }
    }
}

struct WriteCommand {
    /// A storage task that will be notified when the write is complete.
    task: Option<Box<dyn WriteStorageTask>>,
    data_update: Option<DataUpdate>,
    metadata_update: Option<MetadataUpdate>,
}

enum DataUpdate {
    StoreBatch {
        payloads: Payloads,
        first_offset: LogletOffset,
        last_offset: LogletOffset,
    },
    TrimLogRecords {
        trim_point: LogletOffset,
    },
}

enum MetadataUpdate {
    SetSequencer {
        sequencer: GenerationalNodeId,
    },
    UpdateTrimPoint {
        new_trim_point: LogletOffset,
    },
    UpdateGlobalTail {
        known_global_tail: LogletOffset,
    },
    /// Can be used to write the local-tail directly to metadata cf as of v1.8
    #[allow(dead_code)]
    UpdateLocalTail {
        new_local_tail: LogletOffset,
    },
    Seal,
}

pub(crate) struct LogStoreWriterBuilder {
    /// The column families the writer writes to, shared with the store's reads.
    scope: Scope<LogStoreColumnFamilies>,
    /// Store-level state shared with loglet workers. The writer sets the
    /// disable reason on failsafe to unblock all store waiters.
    log_store_state: LogStoreState,
}

impl LogStoreWriterBuilder {
    pub(super) fn new(
        scope: Scope<LogStoreColumnFamilies>,
        log_store_state: LogStoreState,
    ) -> Self {
        Self {
            scope,
            log_store_state,
        }
    }

    pub async fn start(self) -> std::io::Result<(RocksDbLogWriterHandle, RocksDbLogWriterOwner)> {
        // The channel is bounded by the ability to acquire memory for those writes via the memory
        // pool.
        let (tx, rx) = mpsc::unbounded_channel();
        let state = self.log_store_state.clone();
        let (ready_tx, ready_rx) = oneshot::channel();
        let (done_tx, done_rx) = oneshot::channel();
        let thread = thread::Builder::new()
            .name("log-server-rocksdb-writer".into())
            .spawn(move || {
                set_writer_io_priority();
                // The writer only needs task scheduling and channel wakeups, not
                // Tokio's I/O or timer drivers.
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .build_local(tokio::runtime::LocalOptions::default());
                let ready = runtime
                    .as_ref()
                    .map(|_| ())
                    .map_err(|e| std::io::Error::new(e.kind(), e.to_string()));
                let _ = ready_tx.send(ready);
                let completed = match runtime {
                    Ok(runtime) => {
                        let result =
                            catch_unwind(AssertUnwindSafe(|| runtime.block_on(self.run(rx))));
                        drop(runtime);
                        if result.is_err() {
                            state.disable_writes(WriteDisableReason::Shutdown);
                        }
                        result.ok()
                    }
                    Err(_) => {
                        state.disable_writes(WriteDisableReason::Shutdown);
                        None
                    }
                };
                let _ = done_tx.send(completed);
            })?;
        let mut owner = RocksDbLogWriterOwner {
            tx: tx.clone(),
            thread: Some(thread),
            done_rx: Some(done_rx),
        };
        match ready_rx.await {
            Ok(Ok(())) => Ok((RocksDbLogWriterHandle { tx }, owner)),
            Ok(Err(e)) => {
                owner.shutdown().await.ok();
                Err(e)
            }
            Err(e) => {
                owner.shutdown().await.ok();
                Err(std::io::Error::other(e))
            }
        }
    }

    async fn run(self, mut rx: mpsc::UnboundedReceiver<LogStoreWriteCommand>) -> WriterExit {
        let cfs = self.scope.payload().handles();
        let mut writer = LogStoreWriter {
            rocksdb: cfs.database(),
            data_cf: cfs.get(Cf::Data),
            metadata_cf: cfs.get(Cf::Metadata),
            state_map: HashMap::default(),
            arena: BytesMut::default(),
            log_store_state: self.log_store_state.clone(),
            write_size_histogram: histogram!(LOG_SERVER_WRITE_BATCH_SIZE_BYTES),
        };
        debug!("Start running LogStoreWriter");
        let mut config = Configuration::live();
        let mut batch = Batch::default();
        let exit = loop {
            let Some(cmd) = rx.recv().await else {
                break WriterExit::Shutdown;
            };
            if matches!(cmd, LogStoreWriteCommand::Shutdown) {
                rx.close();
                continue;
            }
            writer.handle_command(cmd, &mut batch);

            let config = &config.live_load().log_server;
            let batch_bytes_limit = config.write_batch_commit_bytes();

            while batch.size_in_bytes() < batch_bytes_limit
                && config
                    .write_batch_commit_count
                    .is_none_or(|c| batch.len() < c.get())
                && let Ok(cmd) = rx.try_recv()
            {
                if matches!(cmd, LogStoreWriteCommand::Shutdown) {
                    rx.close();
                    break;
                }
                writer.handle_command(cmd, &mut batch);
            }

            if !writer.commit(config, &mut batch).await {
                break WriterExit::Failsafe;
            }
        };

        if self.log_store_state.accepting_writes() {
            if !batch.is_empty() {
                writer
                    .commit(&config.live_load().log_server, &mut batch)
                    .await;
            }
            debug!("LogStore writer shutdown complete");
            self.log_store_state
                .disable_writes(WriteDisableReason::Shutdown);
        } else {
            let reason = self.log_store_state.wait_disabled().await;
            error!(
                "Writes to log-server have been disabled until the node is manually restarted and \
                 the underlying reason has been resolved. Reason: {reason}",
            );
        }
        exit
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum WriterExit {
    Shutdown,
    Failsafe,
}

/// Owns the writer thread; only the log-server decides when to drain and join it.
pub struct RocksDbLogWriterOwner {
    tx: mpsc::UnboundedSender<LogStoreWriteCommand>,
    thread: Option<thread::JoinHandle<()>>,
    done_rx: Option<oneshot::Receiver<Option<WriterExit>>>,
}

impl RocksDbLogWriterOwner {
    pub async fn shutdown(&mut self) -> anyhow::Result<()> {
        if self.done_rx.is_none() {
            return Ok(());
        }
        let _ = self.tx.send(LogStoreWriteCommand::Shutdown);
        self.wait_for_exit().await.map(|_| ())
    }

    /// Wait for the writer to exit without requesting shutdown.
    pub(crate) async fn wait_for_exit(&mut self) -> anyhow::Result<WriterExit> {
        let Some(done_rx) = &mut self.done_rx else {
            anyhow::bail!("log-server writer already joined");
        };
        let result = done_rx.await;
        self.done_rx = None;
        let thread = self
            .thread
            .take()
            .expect("writer thread exists until joined");
        if thread.join().is_err() {
            anyhow::bail!("log-server writer thread panicked");
        }
        result
            .context("writer thread exited unexpectedly")?
            .context("log-server writer thread panicked")
    }

    #[cfg(test)]
    pub(crate) fn inject_unexpected_exit(&self) {
        self.tx
            .send(LogStoreWriteCommand::Shutdown)
            .expect("writer is running");
    }
}

impl Drop for RocksDbLogWriterOwner {
    fn drop(&mut self) {
        if let Some(thread) = self.thread.take() {
            // Last-resort cleanup for aborted startup or unexpected role exit.
            // Normal shutdown awaits the completion signal without blocking a runtime worker.
            let _ = self.tx.send(LogStoreWriteCommand::Shutdown);
            if thread.join().is_err() {
                error!("Log-server writer thread panicked during cleanup");
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn set_writer_io_priority() {
    // IOPRIO_WHO_PROCESS = 1, IOPRIO_CLASS_BE = 2, priority 0 (highest
    // best-effort level). `who = 0` selects the calling thread.
    const BEST_EFFORT_HIGH: libc::c_int = 2 << 13;
    // SAFETY: ioprio_set only reads its scalar arguments and changes the
    // calling thread's I/O priority; it does not access caller-owned memory.
    let result = unsafe { libc::syscall(libc::SYS_ioprio_set, 1, 0, BEST_EFFORT_HIGH) };
    if result == -1 {
        tracing::warn!(error = %std::io::Error::last_os_error(), "Cannot raise log-server writer I/O priority");
    }
}

#[cfg(not(target_os = "linux"))]
fn set_writer_io_priority() {}

#[derive(Default)]
struct LogletBatch {
    /// max committed offset for the current batch.
    max_offset: Option<LogletOffset>,
    notify_seal: bool,
    tasks: SmallVec<[Box<dyn WriteStorageTask>; 2]>,
    unregister: bool,
}

#[derive(Default)]
struct Batch {
    write_batch: WriteBatch,
    loglets: HashMap<LogletId, LogletBatch>,
    sync_write_is_required: bool,
}

impl Batch {
    /// Resets the batch for the next commit cycle.
    fn clear(&mut self) {
        self.write_batch.clear();
        self.loglets.clear();
        self.sync_write_is_required = false;
    }

    fn is_empty(&self) -> bool {
        self.write_batch.is_empty()
    }

    #[allow(dead_code)]
    fn len(&self) -> usize {
        self.write_batch.len()
    }

    fn size_in_bytes(&self) -> usize {
        self.write_batch.size_in_bytes()
    }
}

struct LogStoreWriter<'a> {
    rocksdb: &'a Arc<RocksDb>,
    data_cf: &'a Arc<BoundColumnFamily<'a>>,
    metadata_cf: &'a Arc<BoundColumnFamily<'a>>,
    /// Registered loglet states. The writer uses these to advance tail watches
    /// after durable commit.
    state_map: HashMap<LogletId, LogletState>,
    arena: BytesMut,
    /// Store-level state shared with loglet workers. The writer sets the
    /// disable reason on failsafe to unblock all store waiters.
    log_store_state: LogStoreState,
    write_size_histogram: Histogram,
}

impl LogStoreWriter<'_> {
    fn handle_command(&mut self, command: LogStoreWriteCommand, batch: &mut Batch) {
        trace!("LogStoreWriter: {command:?}");
        match command {
            LogStoreWriteCommand::Shutdown => unreachable!("shutdown handled by writer loop"),
            LogStoreWriteCommand::Register {
                loglet_id,
                loglet_state,
            } => {
                if let Some(batch_loglet) = batch.loglets.get_mut(&loglet_id) {
                    batch_loglet.unregister = false;
                } else {
                    self.state_map.insert(loglet_id, loglet_state);
                }
            }
            LogStoreWriteCommand::Unregister {
                loglet_id,
                loglet_state,
            } => {
                // Only remove if the watch in the map is the same instance
                // as the one being unregistered (identity check). This prevents
                // a stale unregister from Worker A removing Worker B's fresh
                // registration.
                if let Some(existing) = self.state_map.get(&loglet_id)
                    && existing.same_state(&loglet_state)
                {
                    if batch.loglets.contains_key(&loglet_id) {
                        // mark this loglet for unregistration at the end of the batch
                        batch.loglets.get_mut(&loglet_id).unwrap().unregister = true;
                    } else {
                        self.state_map.remove(&loglet_id);
                    }
                }
            }
            LogStoreWriteCommand::Write(command) => {
                let WriteCommand {
                    task,
                    data_update,
                    metadata_update,
                } = command;

                let mut task = task.expect("task must be set");
                let loglet_id = task.loglet_id();
                let loglet_batch = batch.loglets.entry(loglet_id).or_default();
                task.on_start();
                loglet_batch.tasks.push(task);

                if let Some(metadata_update) = metadata_update {
                    // We won't write the seal again to the database, but we
                    // will still consider the Token for this operation as flushed.
                    if let MetadataUpdate::Seal = metadata_update {
                        // We'd like to always sync-write the seal
                        batch.sync_write_is_required = true;
                        loglet_batch.notify_seal = true;
                    }
                    Self::update_metadata(
                        self.metadata_cf,
                        &mut batch.write_batch,
                        loglet_id,
                        &metadata_update,
                    )
                }

                match data_update {
                    Some(DataUpdate::StoreBatch {
                        payloads,
                        first_offset,
                        last_offset,
                        ..
                    }) => {
                        // Track the max committed offset per loglet in this batch.
                        // Multiple stores for the same loglet coalesce into a single
                        // local-progress notification with the highest offset. Progress
                        // merges monotonically, so we only need to track the
                        // batch-local max here.
                        loglet_batch.max_offset = loglet_batch.max_offset.max(Some(last_offset));
                        Self::process_store_message(
                            loglet_id,
                            first_offset,
                            payloads,
                            self.data_cf,
                            &mut batch.write_batch,
                            &mut self.arena,
                        );
                    }
                    Some(DataUpdate::TrimLogRecords { trim_point }) => {
                        Self::trim_log_records(
                            self.data_cf,
                            &mut batch.write_batch,
                            loglet_id,
                            trim_point,
                        );
                    }
                    None => {}
                }
            }
        }
    }

    fn process_store_message(
        loglet_id: LogletId,
        first_offset: LogletOffset,
        payloads: Payloads,
        data_cf: &Arc<BoundColumnFamily>,
        write_batch: &mut WriteBatch,
        arena: &mut BytesMut,
    ) {
        let mut offset = first_offset;
        for payload in payloads.iter() {
            let key_bytes = DataRecordKey::new(loglet_id, offset).to_binary_array();
            let encoder = DataRecordEncoder::from(payload);
            let value_bytes = encoder.encode_to_disk_format(arena);
            // Shortcut: we know that the chain is 2 slices wide, todo is to introduce an
            // IoBufQueue that can be used in ropes of owned byte slices like this case.
            let dst = [
                IoSlice::new(value_bytes.first_ref()),
                IoSlice::new(value_bytes.last_ref()),
            ];
            write_batch
                .put_cf_vectored(data_cf, &[IoSlice::new(&key_bytes)], &dst)
                .expect("write batch has no byte limit and slice counts are tiny");
            // advance the offset for the next record
            offset = offset.next();
        }
    }

    fn update_metadata(
        metadata_cf: &Arc<BoundColumnFamily>,
        write_batch: &mut WriteBatch,
        loglet_id: LogletId,
        update: &MetadataUpdate,
    ) {
        match update {
            MetadataUpdate::SetSequencer { sequencer } => {
                let key = MetadataKey::new(KeyPrefixKind::Sequencer, loglet_id).to_binary_array();
                let value = sequencer.to_binary_array();
                write_batch.put_cf(metadata_cf, key, value);
            }
            MetadataUpdate::UpdateTrimPoint { new_trim_point } => {
                let key = MetadataKey::new(KeyPrefixKind::TrimPoint, loglet_id).to_binary_array();
                let value = new_trim_point.to_binary_array();
                write_batch.merge_cf(metadata_cf, key, value);
            }
            MetadataUpdate::Seal => {
                let key = MetadataKey::new(KeyPrefixKind::Seal, loglet_id).to_binary_array();
                let now = chrono::Utc::now().to_rfc3339();
                write_batch.put_cf(metadata_cf, key, now);
            }
            MetadataUpdate::UpdateLocalTail { new_local_tail } => {
                let key = MetadataKey::new(KeyPrefixKind::LocalTail, loglet_id).to_binary_array();
                write_batch.put_cf(metadata_cf, key, new_local_tail.to_binary_array());
            }
            MetadataUpdate::UpdateGlobalTail { known_global_tail } => {
                let key = MetadataKey::new(KeyPrefixKind::LastKnownGlobalTail, loglet_id)
                    .to_binary_array();
                write_batch.put_cf(metadata_cf, key, known_global_tail.to_binary_array());
            }
        }
    }

    fn trim_log_records(
        data_cf: &Arc<BoundColumnFamily>,
        write_batch: &mut WriteBatch,
        loglet_id: LogletId,
        trim_point: LogletOffset,
    ) {
        // the upper bound is exclusive for range deletions, therefore we need to increase it
        let from_key = DataRecordKey::new(loglet_id, LogletOffset::OLDEST).to_binary_array();
        let to_key = DataRecordKey::new(loglet_id, trim_point.next()).to_binary_array();

        write_batch.delete_range_cf(data_cf, from_key, to_key);
    }

    /// Returns true if the write batch was committed successfully (no rocksdb errors).
    async fn commit(&mut self, opts: &LogServerOptions, batch: &mut Batch) -> bool {
        if batch.write_batch.is_empty() {
            // committing an empty batch is not an error
            batch.clear();
            return true;
        };

        let write_batch = std::mem::take(&mut batch.write_batch);

        self.write_size_histogram
            .record(write_batch.size_in_bytes() as f64);

        let mut write_opts = rocksdb::WriteOptions::new();
        if opts.rocksdb_disable_wal() {
            write_opts.disable_wal(true);
        } else {
            write_opts.disable_wal(false);
            if batch.sync_write_is_required {
                write_opts.set_sync(true);
            } else {
                write_opts.set_sync(!opts.rocksdb_disable_wal_fsync());
            }
        }

        // hint to rocksdb to insert the memtable position hint for the batch, our writes per batch
        // are mostly ordered.
        write_opts.set_memtable_insert_hint_per_batch(true);

        let result = if opts.read_only {
            Err(RocksError::ReadOnly)
        } else {
            self.rocksdb
                .write_batch(
                    "loglet-write-batch",
                    Priority::High,
                    IoMode::AllowBlockingIO,
                    write_opts,
                    write_batch,
                )
                .await
        };

        match result {
            Ok(write_batch) => {
                // Reuse the batch for the next commit, we must clear it first. Otherwise,
                // the same batch will be re-appended in the next round.
                batch.write_batch = write_batch;

                for (loglet_id, loglet_batch) in batch.loglets.drain() {
                    let Some(loglet_state) = self.state_map.get(&loglet_id) else {
                        error!(
                            "Storage task completed after the loglet was unregistered from log-server writer."
                        );
                        // panic in debug mode.
                        debug_assert!(
                            false,
                            "Storage task completed after the loglet {loglet_id} was unregistered from log-server writer."
                        );
                        continue;
                    };

                    // Publish local progress before completing any requests.
                    if let Some(max_offset) = loglet_batch.max_offset {
                        loglet_state.notify_local_progress(LocalLogletProgress::new(
                            max_offset.next(),
                            loglet_batch.notify_seal,
                            LogletOffset::INVALID,
                        ));
                    } else if loglet_batch.notify_seal {
                        loglet_state.notify_local_progress(LocalLogletProgress::new(
                            LogletOffset::INVALID,
                            true,
                            LogletOffset::INVALID,
                        ));
                    }

                    let local = loglet_state.local_progress();
                    // Notify tasks
                    for mut task in loglet_batch.tasks {
                        task.on_complete(&local, loglet_state.known_global_tail(), Status::Ok);
                    }

                    // perform unregistration if it was requested
                    if loglet_batch.unregister {
                        self.state_map.remove(&loglet_id);
                    }
                }

                batch.clear();
                true
            }
            Err(e) => {
                // Disable writes to unblock all store waiters and to prevent future writes until
                // the node has been manually restarted.
                error!("Cannot write to log-server database: {e}");
                let reason = if matches!(e, RocksError::ReadOnly) {
                    WriteDisableReason::Manual
                } else {
                    WriteDisableReason::Error(e.into())
                };

                self.log_store_state.disable_writes(reason);
                batch.clear();
                // Stops the writer
                false
            }
        }
    }
}

#[derive(Clone)]
pub struct RocksDbLogWriterHandle {
    tx: mpsc::UnboundedSender<LogStoreWriteCommand>,
}

impl RocksDbLogWriterHandle {
    /// Registers a loglet's state with the writer so it can publish local progress
    /// after durable commits.
    pub fn register_loglet(&self, loglet_id: LogletId, loglet_state: LogletState) -> bool {
        self.tx
            .send(LogStoreWriteCommand::Register {
                loglet_id,
                loglet_state,
            })
            .is_ok()
    }

    /// Unregisters a loglet's state. Uses identity check (`same_state()`) to
    /// prevent a stale unregister from removing a fresh registration.
    pub fn unregister_loglet(&self, loglet_id: LogletId, loglet_state: LogletState) -> bool {
        // Using the normal channel to ensure unregistration happens after processing all
        // commands/tasks
        self.tx
            .send(LogStoreWriteCommand::Unregister {
                loglet_id,
                loglet_state,
            })
            .is_ok()
    }

    pub fn enqueue_seal(&self, task: SealStorageTask) -> bool {
        self.tx
            .send(LogStoreWriteCommand::Write(WriteCommand {
                task: Some(Box::new(task)),
                data_update: None,
                metadata_update: Some(MetadataUpdate::Seal),
            }))
            .is_ok()
    }

    /// Enqueues a store batch for writing to RocksDB. The writer will derive
    /// the committed offset from the store message and advance the registered
    /// loglet's tail watch after the batch is durably committed.
    pub fn enqueue_put_records(
        &self,
        first_offset: LogletOffset,
        last_offset: LogletOffset,
        payloads: Payloads,
        task: StoreStorageTask,
    ) -> bool {
        let metadata_update = task
            .sequencer()
            .map(|sequencer| MetadataUpdate::SetSequencer { sequencer });
        trace!(loglet_id = %task.loglet_id(), "Sending store [{first_offset}..{last_offset}] to writer");
        let data_update = DataUpdate::StoreBatch {
            payloads,
            first_offset,
            last_offset,
        };
        self.send_command(WriteCommand {
            task: Some(Box::new(task)),
            data_update: Some(data_update),
            metadata_update,
        })
    }

    pub fn enqueue_trim(&self, task: TrimStorageTask) -> bool {
        let data_update = DataUpdate::TrimLogRecords {
            trim_point: task.trim_point(),
        };
        let metadata_update = Some(MetadataUpdate::UpdateTrimPoint {
            new_trim_point: task.trim_point(),
        });

        self.send_command(WriteCommand {
            task: Some(Box::new(task)),
            data_update: Some(data_update),
            metadata_update,
        })
    }

    pub fn enqueue_set_global_tail(&self, task: SyncGlobalTailStorageTask) {
        let metadata_update = Some(MetadataUpdate::UpdateGlobalTail {
            known_global_tail: task.global_tail(),
        });

        let _ = self.tx.send(LogStoreWriteCommand::Write(WriteCommand {
            task: Some(Box::new(task)),
            data_update: None,
            metadata_update,
        }));
    }

    fn send_command(&self, cmd: WriteCommand) -> bool {
        self.tx.send(LogStoreWriteCommand::Write(cmd)).is_ok()
    }
}
