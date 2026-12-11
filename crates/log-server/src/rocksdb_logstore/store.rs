// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cmp::Ordering;
use std::sync::Arc;

use rocksdb::{ReadOptions, WriteBatch, WriteOptions};
use tracing::{error, trace};

use restate_bifrost::loglet::OperationError;
use restate_core::io::{AdmissionClosed, Lease};
use restate_rocksdb::reads::{ColumnFamilies, ReadSnapshot, ScopedReads};
use restate_rocksdb::{CfHandles, IoMode, Priority, RocksDb, RocksError};
use restate_types::GenerationalNodeId;
use restate_types::config::Configuration;
use restate_types::logs::{LogletId, LogletOffset, OffsetRange, SequenceNumber};
use restate_types::net::log_server::{
    Digest, DigestEntry, Gap, GetDigest, GetRecords, LogServerResponseHeader, MaybeRecord,
    Payloads, RecordStatus, Records, Status,
};
use restate_types::protobuf::common::LogServerStatus;
use restate_util_lifecycle::{KeepAlive, Scope, ScopePayload};

use super::keys::{KeyPrefixKind, MARKER_KEY, MetadataKey};
use super::record_format::DataRecordDecoder;
use super::writer::RocksDbLogWriterHandle;
use super::{DATA_CF, METADATA_CF, RocksDbLogStoreError};

use crate::logstore::{LogStore, LogStoreState, LogletWriter};
use crate::metadata::{LocalLogletProgress, LogStoreMarker, LogletState};
use crate::rocksdb_logstore::keys::DataRecordKey;
use crate::tasks::{
    OnComplete, SealStorageTask, StoreStorageTask, SyncGlobalTailStorageTask, TrimStorageTask,
};

#[derive(Clone)]
pub struct RocksDbLogStore {
    /// The store's column families. Reads take their leases and snapshots from
    /// its gate, so database shutdown waits for them. The writer uses the same
    /// handles.
    pub(super) read_scope: Scope<LogStoreColumnFamilies>,
    pub(super) store_state: LogStoreState,
    pub(super) writer_handle: RocksDbLogWriterHandle,
}

/// One of the log store's two column families.
#[derive(Clone, Copy, enum_map::Enum)]
pub(super) enum Cf {
    /// Log records, keyed by loglet and offset.
    Data,
    /// Per-loglet metadata (tail, trim point, seal, ...) and the store marker.
    Metadata,
}

/// The store's column family handles, looked up once when the store opens and
/// shared by reads and the writer. Holding them keeps the database open.
pub(super) struct LogStoreColumnFamilies {
    cfs: CfHandles<Cf>,
}

impl LogStoreColumnFamilies {
    pub(super) fn new(rocksdb: &Arc<RocksDb>) -> Result<Self, RocksError> {
        Ok(Self {
            cfs: CfHandles::new(rocksdb, [DATA_CF, METADATA_CF], |cf| cf as usize)?,
        })
    }
}

impl ScopePayload for LogStoreColumnFamilies {
    type Parent = RocksDb;

    fn parent(&self) -> &KeepAlive<RocksDb> {
        self.cfs.database()
    }
}

// SAFETY: `cfs` is never replaced and keeps the database and its column families alive.
unsafe impl ColumnFamilies for LogStoreColumnFamilies {
    type Cf = Cf;

    fn handles(&self) -> &CfHandles<Cf> {
        &self.cfs
    }
}

/// What one read of a loglet sees. See [`LogStore::read_snapshot`].
///
/// Database shutdown waits until every snapshot is dropped, so drop it as soon
/// as the read is done.
#[derive(Clone)]
pub struct RocksDbLogStoreReadSnapshot {
    /// The stored records and metadata.
    inner: ReadSnapshot<LogStoreColumnFamilies>,
    /// The read stops before this tail and reports this seal flag and logical trim.
    local: LocalLogletProgress,
    /// Only reported in the response header; it may move ahead while the read runs.
    known_global_tail: LogletOffset,
}

impl RocksDbLogStore {
    /// Lets one read in, or fails once the database is shutting down. Shutdown
    /// waits until the returned lease is dropped.
    fn admit_read(&self) -> Result<Lease<'_>, RocksDbLogStoreError> {
        self.read_scope
            .gate()
            .try_acquire()
            .ok_or(AdmissionClosed)
            .map_err(RocksError::from)
            .map_err(RocksDbLogStoreError::from)
    }

    /// A RocksDB snapshot of the store. Like [`Self::admit_read`], it fails once
    /// the database is shutting down, and shutdown waits for it.
    fn storage_snapshot(
        &self,
    ) -> Result<ReadSnapshot<LogStoreColumnFamilies>, RocksDbLogStoreError> {
        ReadSnapshot::new(&self.read_scope, self.read_scope.gate())
            .map_err(RocksError::from)
            .map_err(RocksDbLogStoreError::from)
    }

    /// Implements [`LogStore::read_snapshot`]. Tests use `before_snapshot` and
    /// `after_snapshot` to write between its steps.
    ///
    /// The order of the steps is what makes the snapshot consistent:
    ///
    /// 1. Tail first. The writer moves the tail only after a write is stored,
    ///    so the snapshot taken next holds every record below it.
    /// 2. Then the RocksDB snapshot.
    /// 3. Trim point last. Before deletion, the writer refreshes the trim
    ///    published by the worker to cover any earlier appends that committed
    ///    since trim admission. It covers every deletion below the captured tail.
    ///
    /// For example, with records 1..=3 stored, a trim to 2 runs between steps 1
    /// and 3. Whether or not records 1 and 2 are gone from the snapshot, step 3
    /// sees trim point 2, and the read reports them as a trim gap. Reading the
    /// trim point first could see 0 and a snapshot without records 1 and 2: the
    /// read would skip them without a gap.
    fn capture_read_snapshot(
        &self,
        loglet_state: &LogletState,
        #[cfg(test)] before_snapshot: impl FnOnce(),
        #[cfg(test)] after_snapshot: impl FnOnce(),
    ) -> Result<RocksDbLogStoreReadSnapshot, OperationError> {
        let mut local = loglet_state.local_progress();
        #[cfg(test)]
        before_snapshot();
        let inner = self.storage_snapshot()?;
        #[cfg(test)]
        after_snapshot();
        // Appends and a trim after step 1 can move the trim point to or past
        // our tail. The read stops before that tail, so its trim gap must too.
        local.update_trim_point(local.cap_trim_point(loglet_state.local_progress().trim_point()));
        Ok(RocksDbLogStoreReadSnapshot {
            inner,
            local,
            known_global_tail: loglet_state.known_global_tail(),
        })
    }
}

/// Per-loglet write handle for the RocksDB log store.
///
/// Created via [`RocksDbLogStore::new_loglet_writer`]. Each write carries the
/// loglet's state, so the shared writer needs no per-loglet registration.
pub struct RocksDbLogletWriter {
    inner: LogletWriterState,
}

enum LogletWriterState {
    Active {
        loglet_state: LogletState,
        writer_handle: RocksDbLogWriterHandle,
    },
    Disabled,
}

impl LogletWriter for RocksDbLogletWriter {
    fn enqueue_store(
        &mut self,
        first_offset: LogletOffset,
        last_offset: LogletOffset,
        payloads: Payloads,
        task: StoreStorageTask,
    ) -> bool {
        match self.inner {
            LogletWriterState::Active {
                ref loglet_state,
                ref writer_handle,
            } => writer_handle.enqueue_put_records(
                loglet_state.clone(),
                first_offset,
                last_offset,
                payloads,
                task,
            ),
            LogletWriterState::Disabled => false,
        }
    }

    fn enqueue_seal(&mut self, mut task: SealStorageTask) -> bool {
        match self.inner {
            LogletWriterState::Active {
                ref loglet_state,
                ref writer_handle,
            } => writer_handle.enqueue_seal(loglet_state.clone(), task),
            LogletWriterState::Disabled => {
                task.on_complete(
                    &LocalLogletProgress::new(LogletOffset::INVALID, false, LogletOffset::INVALID),
                    LogletOffset::INVALID,
                    Status::Disabled,
                );
                false
            }
        }
    }

    fn enqueue_trim(&mut self, task: TrimStorageTask) -> bool {
        match self.inner {
            LogletWriterState::Active {
                ref loglet_state,
                ref writer_handle,
            } => writer_handle.enqueue_trim(loglet_state.clone(), task),
            LogletWriterState::Disabled => false,
        }
    }

    fn set_known_global_tail(&mut self, task: SyncGlobalTailStorageTask) {
        if let LogletWriterState::Active {
            ref loglet_state,
            ref writer_handle,
        } = self.inner
        {
            writer_handle.enqueue_set_global_tail(loglet_state.clone(), task);
        }
    }

    fn close(&mut self) {
        self.inner = LogletWriterState::Disabled;
    }
}

impl LogStore for RocksDbLogStore {
    type Writer = RocksDbLogletWriter;
    type ReadSnapshot = RocksDbLogStoreReadSnapshot;

    async fn load_marker(&self) -> Result<Option<LogStoreMarker>, OperationError> {
        let _lease = self.admit_read()?;
        let reader = self.read_scope.reader();
        let value = reader
            .get_pinned(Cf::Metadata, MARKER_KEY)
            .map_err(RocksDbLogStoreError::from)?;

        let marker = value
            .map(LogStoreMarker::from_slice)
            .transpose()
            .map_err(RocksDbLogStoreError::from)?;
        Ok(marker)
    }

    fn state(&self) -> &LogStoreState {
        &self.store_state
    }

    async fn store_marker(&self, marker: LogStoreMarker) -> Result<(), OperationError> {
        if Configuration::pinned().log_server.read_only {
            return Err(RocksDbLogStoreError::ReadOnly.into());
        }

        let mut batch = WriteBatch::default();
        let mut write_opts = WriteOptions::default();
        write_opts.disable_wal(false);
        write_opts.set_sync(true);
        let cfs = self.read_scope.payload().handles();
        batch.put_cf(cfs.get(Cf::Metadata), MARKER_KEY, marker.to_bytes());

        cfs.database()
            .write_batch(
                "logstore-metadata-batch",
                Priority::High,
                IoMode::default(),
                write_opts,
                batch,
            )
            .await
            .map(|_| ())
            .map_err(RocksDbLogStoreError::from)?;
        Ok(())
    }

    async fn load_loglet_state(&self, loglet_id: LogletId) -> Result<LogletState, OperationError> {
        let _lease = self.admit_read()?;
        block_in_place(|| {
            // No snapshot needed: the state map loads this state before the loglet's
            // worker starts, so nothing writes to the loglet while we read.
            let keys = [
                // keep byte-wise sorted
                &MetadataKey::new(KeyPrefixKind::LastKnownGlobalTail, loglet_id).to_binary_array(),
                &MetadataKey::new(KeyPrefixKind::LocalTail, loglet_id).to_binary_array(),
                &MetadataKey::new(KeyPrefixKind::Sequencer, loglet_id).to_binary_array(),
                &MetadataKey::new(KeyPrefixKind::TrimPoint, loglet_id).to_binary_array(),
                &MetadataKey::new(KeyPrefixKind::Seal, loglet_id).to_binary_array(),
            ];
            // no need to cache those metadata records since we won't read them again.
            let reader = self.read_scope.reader().with_fill_cache(false);
            let results = reader
                .multi_get_pinned(Cf::Metadata, keys, true)
                .map_err(RocksDbLogStoreError::from)?;
            debug_assert_eq!(5, results.len());
            // If the key exists, it means a seal is set.
            let is_sealed = results
                .get(4)
                .map_err(RocksDbLogStoreError::from)?
                .is_some();
            let trim_point = results
                .get(3)
                .map_err(RocksDbLogStoreError::from)?
                .map(LogletOffset::decode)
                .unwrap_or(LogletOffset::INVALID);
            let sequencer = results
                .get(2)
                .map_err(RocksDbLogStoreError::from)?
                .map(GenerationalNodeId::decode);
            let local_tail = results
                .get(1)
                .map_err(RocksDbLogStoreError::from)?
                .map(LogletOffset::decode);

            let known_global_tail = results
                .get(0)
                .map_err(RocksDbLogStoreError::from)?
                .map(LogletOffset::decode)
                .unwrap_or(LogletOffset::OLDEST);

            let mut local_tail = match local_tail {
                Some(local_tail) => local_tail,
                None => {
                    // Find the last locally committed offset
                    let oldest_key = DataRecordKey::new(loglet_id, LogletOffset::INVALID);
                    let max_legal_record = DataRecordKey::new(loglet_id, LogletOffset::MAX);
                    let upper_bound = DataRecordKey::exclusive_upper_bound(loglet_id);
                    let mut readopts = ReadOptions::default();
                    readopts.fill_cache(false);
                    readopts.set_total_order_seek(false);
                    readopts.set_prefix_same_as_start(true);
                    readopts.set_iterate_lower_bound(oldest_key.to_binary_array());
                    // upper bound is exclusive
                    readopts.set_iterate_upper_bound(upper_bound);
                    let mut iterator = self.read_scope.iterator(Cf::Data, readopts);
                    // see to the max key that exists
                    iterator.seek_for_prev(&max_legal_record.to_binary_array());
                    if let Some((key, _)) = iterator.item().map_err(RocksDbLogStoreError::from)? {
                        let decoded_key = DataRecordKey::from_slice(key);
                        trace!(
                            %loglet_id,
                            "Found last record of loglet {} is {}",
                            decoded_key.loglet_id(),
                            decoded_key.offset(),
                        );
                        decoded_key.offset().next()
                    } else {
                        trace!(
                            %loglet_id,
                            "No data records for loglet {}", loglet_id
                        );
                        LogletOffset::OLDEST
                    }
                }
            };
            // If the loglet is trimmed (all records were removed) and we know the trim_point, then we
            // use the trim_point.next() as the local_tail.
            if trim_point >= local_tail {
                local_tail = trim_point.next();
            }

            // We can only trim records that are known to be globally committed, let's use that trim
            // point to adjust our known_global_tail
            let known_global_tail = known_global_tail.max(trim_point.next());

            let mut local = LocalLogletProgress::new(local_tail, is_sealed, trim_point);
            local.update_durable_trim_point(trim_point);
            Ok(LogletState::new(
                loglet_id,
                sequencer,
                local,
                known_global_tail,
            ))
        })
    }

    fn new_loglet_writer(&self, loglet_state: &LogletState) -> RocksDbLogletWriter {
        let inner = if self.writer_handle.is_closed() {
            LogletWriterState::Disabled
        } else {
            LogletWriterState::Active {
                loglet_state: loglet_state.clone(),
                writer_handle: self.writer_handle.clone(),
            }
        };
        RocksDbLogletWriter { inner }
    }

    fn read_snapshot(
        &self,
        loglet_state: &LogletState,
    ) -> Result<Self::ReadSnapshot, OperationError> {
        self.capture_read_snapshot(
            loglet_state,
            #[cfg(test)]
            || {},
            #[cfg(test)]
            || {},
        )
    }

    async fn read_records(
        &self,
        msg: GetRecords,
        snapshot: Self::ReadSnapshot,
    ) -> Result<Records, OperationError> {
        block_in_place(|| {
            let loglet_id = msg.header.loglet_id;
            let local = snapshot.local;
            // Read only what the snapshot covers: after the trim point, before the tail.
            let read = OffsetRange::from_inclusive(msg.from_offset, msg.to_offset)
                .intersect(local.readable());

            let mut size_budget = msg.total_limit_in_bytes.unwrap_or(usize::MAX);

            // why +1? to have enough room for the initial trim_gap if we have one.
            let mut records =
                Vec::with_capacity(usize::try_from(read.len()).expect("no overflow") + 1);

            // Everything from `from_offset` through the trim point is trimmed. The gap
            // may end past `to_offset`.
            if msg.from_offset <= local.trim_point() {
                records.push((
                    msg.from_offset,
                    MaybeRecord::TrimGap(Gap {
                        to: local.trim_point(),
                    }),
                ));
            }

            // setup the iterator
            let mut readopts = rocksdb::ReadOptions::default();
            let oldest_key = DataRecordKey::new(loglet_id, read.start());
            let upper_bound = DataRecordKey::exclusive_upper_bound(loglet_id);

            readopts.set_prefix_same_as_start(true);
            readopts.set_total_order_seek(false);
            // Don't fill the block cache: readers rarely read the same record twice.
            // Several nodes back-filling from disk might, but even then we'd rather
            // keep the most recent data cached.
            readopts.fill_cache(false);
            let oldest_key_bytes = oldest_key.to_binary_array();
            readopts.set_iterate_lower_bound(oldest_key_bytes);
            readopts.set_iterate_upper_bound(upper_bound);
            let mut iterator = snapshot.inner.iterator(Cf::Data, readopts);

            // read_pointer points to the next offset we should attempt to read (or expect to read)
            let mut read_pointer = read.start();
            iterator.seek(&oldest_key_bytes);
            let mut first_record_inserted = false;

            while read_pointer < read.end() {
                let Some((key, value)) = iterator.item().map_err(|e| {
                    error!("Failed to iterate over log store: {}", e);
                    self.store_state
                        .update_health_status(LogServerStatus::Failsafe);
                    RocksDbLogStoreError::from(e)
                })?
                else {
                    break;
                };
                let loaded_key = DataRecordKey::from_slice(key);
                let offset = loaded_key.offset();
                // We found a record but it's beyond what we want to read
                if offset >= read.end() {
                    // reset the pointer
                    read_pointer = read.end();
                    break;
                }

                // Is this a filtered record?
                let decoder = DataRecordDecoder::new(value).map_err(RocksDbLogStoreError::from)?;

                if !decoder.matches_key_query(&msg.filter) {
                    records.push((offset, MaybeRecord::FilteredGap(Gap { to: offset })));
                } else {
                    if first_record_inserted && size_budget < decoder.size() {
                        // we have reached the limit
                        read_pointer = offset;
                        break;
                    }
                    first_record_inserted = true;
                    size_budget = size_budget.saturating_sub(decoder.size());
                    let data_record = decoder.decode().map_err(RocksDbLogStoreError::from)?;
                    records.push((offset, MaybeRecord::Data(data_record)));
                }

                read_pointer = offset.next();
                if read_pointer >= read.end() {
                    break;
                }
                iterator.next();
            }

            Ok(Records {
                header: LogServerResponseHeader::new(
                    *local.tail(),
                    local.trim_point(),
                    snapshot.known_global_tail,
                ),
                next_offset: read_pointer,
                records,
            })
        })
    }

    async fn get_records_digest(
        &self,
        msg: GetDigest,
        snapshot: Self::ReadSnapshot,
    ) -> Result<Digest, OperationError> {
        block_in_place(|| {
            let loglet_id = msg.header.loglet_id;
            let local = snapshot.local;
            // Read only what the snapshot covers: after the trim point, before the tail.
            let read = OffsetRange::from_inclusive(msg.from_offset, msg.to_offset)
                .intersect(local.readable());

            // allocate for near-worst-case.
            let mut entries =
                Vec::with_capacity(usize::try_from(read.len()).expect("no overflow") + 1);

            // Everything from `from_offset` through the trim point is trimmed. The gap
            // may end past `to_offset`.
            if msg.from_offset <= local.trim_point() {
                entries.push(DigestEntry {
                    from_offset: msg.from_offset,
                    to_offset: local.trim_point(),
                    status: RecordStatus::Trimmed,
                });
            }

            // setup the iterator
            let mut readopts = rocksdb::ReadOptions::default();
            let oldest_key = DataRecordKey::new(loglet_id, read.start());
            // the iterator's upper bound is exclusive, like the range's end
            let upper_bound_bytes = DataRecordKey::new(loglet_id, read.end()).to_binary_array();

            readopts.set_prefix_same_as_start(true);
            readopts.set_total_order_seek(false);
            // don't fill up the cache as the reader might actually end up reading very few records and
            // we don't want to evict more important records from the cache.
            readopts.fill_cache(false);
            let oldest_key_bytes = oldest_key.to_binary_array();
            readopts.set_iterate_lower_bound(oldest_key_bytes);
            readopts.set_iterate_upper_bound(upper_bound_bytes);
            let mut iterator = snapshot.inner.iterator(Cf::Data, readopts);

            // read_pointer points to the next offset we should attempt to read (or expect to read)
            let mut read_pointer = read.start();
            iterator.seek(&oldest_key_bytes);

            let mut current_open_entry: Option<DigestEntry> = None;

            while read_pointer < read.end() {
                let Some((key, _)) = iterator.item().map_err(|e| {
                    self.store_state
                        .update_health_status(LogServerStatus::Failsafe);
                    RocksDbLogStoreError::from(e)
                })?
                else {
                    break;
                };
                let loaded_key = DataRecordKey::from_slice(key);
                let offset = loaded_key.offset();
                match offset.cmp(&read_pointer) {
                    Ordering::Greater => {
                        // We found a record but it's beyond what we expect as next (local gap)
                        // close the entry if we had one
                        if let Some(open) = current_open_entry.take() {
                            entries.push(open);
                        }
                        if offset >= read.end() {
                            // we are done.
                            break;
                        }

                        // open a new entry
                        current_open_entry = Some(DigestEntry {
                            from_offset: offset,
                            to_offset: offset,
                            status: RecordStatus::Exists,
                        });
                        // reset the pointer
                        read_pointer = offset.next();
                    }
                    Ordering::Equal => {
                        if let Some(open) = current_open_entry.as_mut() {
                            open.to_offset = read_pointer;
                        } else {
                            // open a new entry
                            current_open_entry = Some(DigestEntry {
                                from_offset: offset,
                                to_offset: offset,
                                status: RecordStatus::Exists,
                            });
                        }
                        read_pointer = read_pointer.next();
                    }
                    Ordering::Less => {
                        // offset < read_pointer?
                        panic!("Bad logic, iterator is going backward!");
                    }
                }
                iterator.next();
            }

            if let Some(last) = current_open_entry.take() {
                // close the last entry
                entries.push(last);
            }

            Ok(Digest {
                header: LogServerResponseHeader::new(
                    *local.tail(),
                    local.trim_point(),
                    snapshot.known_global_tail,
                ),
                entries,
            })
        })
    }
}

#[track_caller]
pub fn block_in_place<F, R>(f: F) -> R
where
    F: FnOnce() -> R,
{
    if cfg!(any(test, feature = "test-util")) {
        f()
    } else {
        tokio::task::block_in_place(f)
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Waker};

    use bytes::{Buf, BytesMut};
    use googletest::prelude::*;
    use rocksdb::{WriteBatch, WriteOptions};
    use test_log::test;

    use restate_bifrost::loglet::OperationError;
    use restate_core::network::Reciprocal;
    use restate_memory::MemoryLease;
    use restate_rocksdb::RocksDbManager;
    use restate_rocksdb::reads::{ColumnFamilies, ScopedReads};
    use restate_types::config::{Configuration, set_current_config};
    use restate_types::logs::{KeyFilter, LogletId, LogletOffset, Record, SequenceNumber};
    use restate_types::net::log_server::{
        DigestEntry, GetDigest, GetRecords, LogServerRequestHeader, MaybeRecord, RecordStatus,
        Status, Store, StoreFlags,
    };
    use restate_types::{GenerationalNodeId, PlainNodeId};

    use super::{Cf, RocksDbLogStore};
    use crate::grpc_svc_handler::LogServerSvcHandler;
    use crate::logstore::{LogStore, LogletWriter};
    use crate::metadata::{LocalLogletProgress, LogStoreMarker, LogletState, LogletStateMap};
    use crate::protobuf::log_server_svc_server::LogServerSvc;
    use crate::protobuf::{GetDigestRequest, GetLogletInfoRequest};
    use crate::rocksdb_logstore::keys::DataRecordKey;
    use crate::rocksdb_logstore::record_format::DataRecordEncoder;
    use crate::rocksdb_logstore::{RocksDbLogStoreBuilder, RocksDbLogWriterOwner, WriterExit};
    use crate::tasks::{SealStorageTask, StoreStorageTask, TrimStorageTask};

    async fn setup() -> Result<(RocksDbLogStore, RocksDbLogWriterOwner)> {
        RocksDbManager::init();
        // create logstore.
        let builder = RocksDbLogStoreBuilder::create().await?;
        Ok(builder.start(Default::default()).await?)
    }

    /// Helper: enqueue a store and wait for it to be durably committed.
    ///
    /// Creates a temporary `LogletState` and writer handle, enqueues the
    /// store, and waits for local progress to advance.
    async fn enqueue_store_and_wait(
        log_store: &RocksDbLogStore,
        store_msg: Store,
        set_sequencer_in_metadata: bool,
    ) -> Result<()> {
        let loglet_id = store_msg.header.loglet_id;
        let committed_up_to = store_msg.last_offset().expect("non-empty store").next();
        let loglet_state = LogletState::new(
            loglet_id,
            Some(store_msg.sequencer),
            LocalLogletProgress::new(LogletOffset::OLDEST, false, LogletOffset::INVALID),
            LogletOffset::OLDEST,
        );
        let mut writer = log_store.new_loglet_writer(&loglet_state);
        let (reciprocal, _rx) = restate_core::network::Reciprocal::mock();
        let mut task = StoreStorageTask::new(loglet_id, MemoryLease::unlinked(), reciprocal);
        if set_sequencer_in_metadata {
            task.set_sequencer(store_msg.sequencer);
        }
        assert!(
            writer.enqueue_store(
                store_msg.first_offset,
                store_msg.last_offset().unwrap(),
                store_msg.payloads,
                task,
            ),
            "writer channel open"
        );
        loglet_state
            .subscribe_local_progress()
            .wait_for(|local| local.tail_offset() >= committed_up_to)
            .await
            .map_err(|_| {
                restate_bifrost::loglet::OperationError::Shutdown(restate_core::ShutdownError)
            })?;
        Ok(())
    }

    #[test(restate_core::test(start_paused = true))]
    async fn writer_drains_before_shutdown() -> Result<()> {
        let (log_store, mut writer_owner) = setup().await?;
        let loglet_id = LogletId::new_unchecked(91);
        let loglet_state = LogletState::new(
            loglet_id,
            None,
            LocalLogletProgress::new(LogletOffset::OLDEST, false, LogletOffset::INVALID),
            LogletOffset::OLDEST,
        );
        let mut writer = log_store.new_loglet_writer(&loglet_state);
        let (reciprocal, _rx) = restate_core::network::Reciprocal::mock();
        let task = StoreStorageTask::new(loglet_id, MemoryLease::unlinked(), reciprocal);
        assert!(writer.enqueue_store(
            LogletOffset::OLDEST,
            LogletOffset::OLDEST,
            vec![Record::from("drained record".to_owned())].into(),
            task,
        ));

        writer_owner.shutdown().await.expect("writer shutdown");
        assert!(!log_store.state().accepting_writes());
        assert!(log_store.writer_handle.is_closed());
        assert_that!(
            loglet_state.local_progress().tail_offset(),
            eq(LogletOffset::OLDEST.next())
        );
        let loaded = log_store.load_loglet_state(loglet_id).await?;
        assert_that!(
            loaded.local_progress().tail_offset(),
            eq(LogletOffset::OLDEST.next())
        );
        writer.close();
        Ok(())
    }

    /// A restarted loglet worker can open its writer before the previous
    /// worker's writer is dropped. Both share the loglet's cached state, and
    /// dropping the older writer must not break writes through the newer one.
    #[test(restate_core::test)]
    async fn writes_complete_after_an_older_writer_for_the_loglet_drops() -> Result<()> {
        let (log_store, mut writer_owner) = setup().await?;
        let loglet_id = LogletId::new_unchecked(97);
        let state_map = LogletStateMap::default();
        let loglet_state = state_map.get_or_load(loglet_id, &log_store).await?;
        let older = log_store.new_loglet_writer(&loglet_state);
        let mut newer = log_store.new_loglet_writer(&loglet_state);
        drop(older);

        let (reciprocal, reply) = Reciprocal::mock();
        assert!(newer.enqueue_store(
            LogletOffset::OLDEST,
            LogletOffset::OLDEST,
            vec![Record::from("record 1".to_owned())].into(),
            StoreStorageTask::new(loglet_id, MemoryLease::unlinked(), reciprocal),
        ));
        let stored = reply.recv().await;
        assert_eq!(stored.status, Status::Ok);
        assert_eq!(stored.local_tail, LogletOffset::new(2));
        assert_eq!(
            loglet_state.local_progress().tail_offset(),
            LogletOffset::new(2)
        );

        drop(newer);
        writer_owner.shutdown().await.expect("writer shutdown");
        Ok(())
    }

    #[test(restate_core::test)]
    async fn unexpected_writer_exit_is_observable_while_serving() -> Result<()> {
        let (log_store, mut writer_owner) = setup().await?;
        writer_owner.inject_unexpected_exit();
        assert_eq!(
            writer_owner.wait_for_exit().await.expect("writer exited"),
            WriterExit::Shutdown
        );
        assert!(!log_store.state().accepting_writes());
        writer_owner
            .shutdown()
            .await
            .expect("writer already joined");
        Ok(())
    }

    #[test(restate_core::test)]
    async fn read_only_writer_exit_preserves_reads() -> Result<()> {
        let (log_store, mut writer_owner) = setup().await?;
        let mut config = Configuration::default();
        config.log_server.read_only = true;
        set_current_config(config);

        let loglet_id = LogletId::new_unchecked(93);
        let loglet_state = LogletState::new(
            loglet_id,
            None,
            LocalLogletProgress::new(LogletOffset::OLDEST, false, LogletOffset::INVALID),
            LogletOffset::new(10),
        );
        let mut writer = log_store.new_loglet_writer(&loglet_state);
        let (reciprocal, rx) = restate_core::network::Reciprocal::mock();
        let task = TrimStorageTask::new(LogletOffset::new(9), reciprocal);
        assert!(writer.enqueue_trim(task));
        assert_eq!(rx.recv().await.status, Status::Disabled);

        assert_eq!(
            writer_owner.wait_for_exit().await.expect("writer exited"),
            WriterExit::Failsafe
        );
        assert!(!log_store.state().accepting_writes());
        // A failed trim must not manufacture durable tail or trim progress.
        let recovered = log_store.load_loglet_state(loglet_id).await?;
        assert_eq!(loglet_state.local_progress(), recovered.local_progress());
        assert_eq!(
            recovered.local_progress().tail_offset(),
            LogletOffset::OLDEST
        );
        assert_eq!(
            recovered.local_progress().durable_trim_point(),
            LogletOffset::INVALID
        );
        writer_owner
            .shutdown()
            .await
            .expect("writer already joined");
        Ok(())
    }

    #[test(restate_core::test(start_paused = true))]
    async fn writer_outlives_startup_runtime() -> Result<()> {
        restate_rocksdb::RocksDbManager::init();
        let builder = RocksDbLogStoreBuilder::create().await?;
        let (store_tx, store_rx) = tokio::sync::oneshot::channel();
        let runtime = restate_core::TaskCenter::start_runtime(
            restate_core::TaskKind::SystemBoot,
            "log-server-writer-startup",
            None,
            move || async move {
                let store = builder.start(Default::default()).await?;
                let _ = store_tx.send(store);
                Ok(())
            },
        )?;
        let (store, mut writer_owner) = store_rx.await?;
        runtime.await.expect("writer startup succeeded");

        let loglet_id = LogletId::new_unchecked(92);
        enqueue_store_and_wait(
            &store,
            Store {
                header: LogServerRequestHeader::new(loglet_id, LogletOffset::INVALID),
                timeout_at: None,
                sequencer: GenerationalNodeId::new(1, 1),
                known_archived: LogletOffset::INVALID,
                first_offset: LogletOffset::OLDEST,
                flags: StoreFlags::empty(),
                payloads: vec![Record::from("after startup".to_owned())].into(),
            },
            false,
        )
        .await?;
        writer_owner.shutdown().await.expect("writer shutdown");
        assert!(!store.state().accepting_writes());
        Ok(())
    }

    #[test(restate_core::test(start_paused = true))]
    async fn log_store_marker() -> Result<()> {
        let (log_store, _writer_owner) = setup().await?;

        let marker = log_store.load_marker().await?;
        assert!(marker.is_none());
        let marker = LogStoreMarker::new(PlainNodeId::new(111));
        log_store.store_marker(marker.clone()).await?;

        let marker_again = log_store.load_marker().await?;
        assert_that!(marker_again, some(eq(marker)));

        // unconditionally store again.
        let marker = LogStoreMarker::new(PlainNodeId::new(999));
        log_store.store_marker(marker.clone()).await?;
        let marker_again = log_store.load_marker().await?;
        assert_that!(marker_again, some(eq(marker)));

        Ok(())
    }

    #[test(restate_core::test(start_paused = true))]
    async fn load_loglet_state() -> Result<()> {
        let (log_store, _writer_owner) = setup().await?;
        // fresh/unknown loglet
        let loglet_id_1 = LogletId::new_unchecked(88);
        let loglet_id_2 = LogletId::new_unchecked(89);
        let sequencer_1 = GenerationalNodeId::new(5, 213);
        let sequencer_2 = GenerationalNodeId::new(2, 212);

        let state = log_store.load_loglet_state(loglet_id_1).await?;
        assert!(!state.local_progress().is_sealed());
        assert_that!(
            state.local_progress().tail_offset(),
            eq(LogletOffset::OLDEST)
        );
        assert_that!(
            state.local_progress().trim_point(),
            eq(LogletOffset::INVALID)
        );

        // store records
        let payloads = vec![Record::from("a sample record".to_owned())];

        let store_msg_1 = Store {
            header: LogServerRequestHeader::new(loglet_id_1, LogletOffset::INVALID),
            timeout_at: None,
            sequencer: sequencer_1,
            known_archived: LogletOffset::INVALID,
            first_offset: LogletOffset::OLDEST,
            flags: StoreFlags::empty(),
            payloads: payloads.into(),
        };
        // add record at offset=1, no sequencer set.
        enqueue_store_and_wait(&log_store, store_msg_1.clone(), false).await?;

        let state = log_store.load_loglet_state(loglet_id_1).await?;
        assert!(!state.local_progress().is_sealed());
        assert_that!(
            state.local_progress().tail_offset(),
            eq(LogletOffset::new(2))
        );
        assert_that!(
            state.local_progress().trim_point(),
            eq(LogletOffset::INVALID)
        );
        assert!(state.sequencer().is_none());

        let store_msg_2 = Store {
            first_offset: LogletOffset::new(u32::MAX - 1),
            ..store_msg_1.clone()
        };

        // add record at end of range (4B) (and set sequencer)
        enqueue_store_and_wait(&log_store, store_msg_2, true).await?;

        let state = log_store.load_loglet_state(loglet_id_1).await?;
        assert!(!state.local_progress().is_sealed());
        assert_that!(
            state.local_progress().tail_offset(),
            eq(LogletOffset::new(u32::MAX))
        );
        assert_that!(
            state.local_progress().trim_point(),
            eq(LogletOffset::INVALID)
        );
        assert_that!(
            state.sequencer(),
            some(eq(&GenerationalNodeId::new(5, 213)))
        );
        // make sure we can still get it if adjacent log has records
        let store_msg_3 = Store {
            header: LogServerRequestHeader {
                loglet_id: loglet_id_2,
                ..store_msg_1.header
            },
            first_offset: LogletOffset::OLDEST,
            sequencer: sequencer_2,
            ..store_msg_1
        };
        enqueue_store_and_wait(&log_store, store_msg_3, true).await?;

        let state = log_store.load_loglet_state(loglet_id_1).await?;
        assert!(!state.local_progress().is_sealed());
        assert_that!(
            state.local_progress().tail_offset(),
            eq(LogletOffset::new(u32::MAX))
        );
        assert_that!(
            state.local_progress().trim_point(),
            eq(LogletOffset::INVALID)
        );
        assert_that!(
            state.sequencer(),
            some(eq(&GenerationalNodeId::new(5, 213)))
        );

        // the adjacent log is at 2
        let state = log_store
            .load_loglet_state((*loglet_id_1 + 1).into())
            .await?;
        assert!(!state.local_progress().is_sealed());
        assert_that!(
            state.local_progress().tail_offset(),
            eq(LogletOffset::new(2))
        );
        assert_that!(
            state.local_progress().trim_point(),
            eq(LogletOffset::INVALID)
        );
        assert_that!(
            state.sequencer(),
            some(eq(&GenerationalNodeId::new(2, 212)))
        );

        Ok(())
    }

    /// Snapshots keep what they saw, while trims, appends and a seal change the
    /// loglet, and while the database shuts down:
    ///
    /// | snapshot       | taken                                    | trimmed | records | tail |
    /// |----------------|------------------------------------------|---------|---------|------|
    /// | `empty_tail`   | while the first append races capture     | -       | -       | 1    |
    /// | `before_trim`  | with records 1..=3 stored                | -       | 1..=3   | 4    |
    /// | `logical_trim` | while an append and two trims race it    | 1..=3   | -       | 4    |
    /// | `after_writes` | after trimming 1..=4, storing 5, sealing | 1..=4   | 5       | 6    |
    ///
    /// Shutdown then refuses new reads, and waits for these snapshots.
    #[test(restate_core::test(start_paused = true))]
    async fn admitted_reads_survive_trim_append_seal_and_admission_close() -> Result<()> {
        let (log_store, mut writer_owner) = setup().await?;
        let loglet_id = LogletId::new_unchecked(94);
        let header = LogServerRequestHeader::new(loglet_id, LogletOffset::INVALID);
        let state_map = LogletStateMap::default();
        let state = state_map.get_or_load(loglet_id, &log_store).await?;
        let grpc = LogServerSvcHandler::new(log_store.clone(), state_map);
        let empty_tail = log_store.capture_read_snapshot(
            &state,
            || {
                // After capturing the empty tail (1), commit records 1..=3.
                // The native snapshot contains them, but both read APIs must
                // exclude every record at or beyond the captured tail.
                let cfs = log_store.read_scope.payload().handles();
                let mut batch = WriteBatch::default();
                let mut scratch = BytesMut::new();
                for offset in 1..=3 {
                    let record = Record::from(format!("record {offset}"));
                    let mut value =
                        DataRecordEncoder::from(&record).encode_to_disk_format(&mut scratch);
                    batch.put_cf(
                        cfs.get(Cf::Data),
                        DataRecordKey::new(loglet_id, LogletOffset::new(offset)).to_binary_array(),
                        value.copy_to_bytes(value.remaining()),
                    );
                }
                let mut opts = WriteOptions::default();
                opts.set_sync(true);
                cfs.database().inner().write_batch(&batch, &opts).unwrap();
                state.notify_local_progress(LocalLogletProgress::new(
                    LogletOffset::new(4),
                    false,
                    LogletOffset::INVALID,
                ));
                state.notify_known_global_tail(LogletOffset::new(4));
            },
            || {},
        )?;
        let mut writer = log_store.new_loglet_writer(&state);
        let before_trim = log_store.read_snapshot(&state)?;
        // A read holds its snapshot from the start, before it is first polled.
        // This one is never polled; dropping it at the end lets shutdown finish.
        let abandoned_read = log_store.read_records(
            GetRecords {
                header: header.clone(),
                total_limit_in_bytes: None,
                filter: KeyFilter::Any,
                from_offset: LogletOffset::OLDEST,
                to_offset: LogletOffset::new(10),
            },
            before_trim.clone(),
        );

        let before_snapshot_state = state.clone();
        let after_snapshot_state = state.clone();
        let logical_trim = log_store.capture_read_snapshot(
            &state,
            || {
                // After the tail (4) is read, before the snapshot: store record 4,
                // trim and delete record 1, and move the tail to 5. Writing straight
                // to RocksDB puts these writes exactly here.
                let cfs = log_store.read_scope.payload().handles();
                let reader = log_store.read_scope.reader();
                let value = reader
                    .get_pinned(
                        Cf::Data,
                        &DataRecordKey::new(loglet_id, LogletOffset::new(3)).to_binary_array(),
                    )
                    .unwrap()
                    .unwrap();
                let mut batch = WriteBatch::default();
                batch.put_cf(
                    cfs.get(Cf::Data),
                    DataRecordKey::new(loglet_id, LogletOffset::new(4)).to_binary_array(),
                    value.as_ref(),
                );
                before_snapshot_state.update_trim_point(LogletOffset::OLDEST);
                batch.delete_range_cf(
                    cfs.get(Cf::Data),
                    DataRecordKey::new(loglet_id, LogletOffset::OLDEST).to_binary_array(),
                    DataRecordKey::new(loglet_id, LogletOffset::new(2)).to_binary_array(),
                );
                let mut opts = WriteOptions::default();
                opts.set_sync(true);
                cfs.database().inner().write_batch(&batch, &opts).unwrap();
                before_snapshot_state.notify_local_progress(LocalLogletProgress::new(
                    LogletOffset::new(5),
                    false,
                    LogletOffset::INVALID,
                ));
                before_snapshot_state.notify_known_global_tail(LogletOffset::new(5));
            },
            || {
                // After the snapshot: trim to 4, without deleting yet. That reaches
                // the tail read earlier (4), so the snapshot caps the trim point at 3.
                after_snapshot_state.update_trim_point(LogletOffset::new(4));
            },
        )?;

        // Trim and delete records 1..=4, before any read through the earlier
        // snapshots has started.
        let (reciprocal, reply) = Reciprocal::mock();
        assert!(writer.enqueue_trim(TrimStorageTask::new(LogletOffset::new(4), reciprocal)));
        let reply = reply.recv().await;
        assert_eq!(reply.status, Status::Ok);
        assert_eq!(reply.trim_point, LogletOffset::new(4));

        let (reciprocal, reply) = Reciprocal::mock();
        assert!(writer.enqueue_store(
            LogletOffset::new(5),
            LogletOffset::new(5),
            vec![Record::from("record 5".to_owned())].into(),
            StoreStorageTask::new(loglet_id, MemoryLease::unlinked(), reciprocal),
        ));
        let reply = reply.recv().await;
        assert_eq!(reply.status, Status::Ok);
        assert_eq!(reply.trim_point, LogletOffset::new(4));
        let (reciprocal, reply) = Reciprocal::mock();
        assert!(writer.enqueue_seal(SealStorageTask::new(loglet_id, reciprocal)));
        let reply = reply.recv().await;
        assert_eq!(reply.status, Status::Ok);
        assert_eq!(reply.trim_point, LogletOffset::new(4));
        state.notify_known_global_tail(LogletOffset::new(6));
        let after_writes = log_store.read_snapshot(&state)?;

        let info = grpc
            .get_loglet_info(tonic::Request::new(GetLogletInfoRequest {
                loglet_id: *loglet_id,
            }))
            .await?
            .into_inner()
            .info
            .unwrap();
        assert_eq!(info.trim_point, 4);
        assert_eq!(info.header.unwrap().trim_point, 4);

        // As in node shutdown, stop the writer before shutting down the database.
        drop(writer);
        writer_owner.shutdown().await.expect("writer shutdown");
        let mut shutdown = pin!(RocksDbManager::get().shutdown());
        assert!(
            shutdown
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        // Shutdown refuses new reads, but waits for the snapshots already taken.
        let gate = log_store.read_scope.gate();
        assert!(matches!(
            log_store.read_snapshot(&state),
            Err(OperationError::Shutdown(_))
        ));
        assert!(matches!(
            log_store.load_loglet_state(loglet_id).await,
            Err(OperationError::Shutdown(_))
        ));
        assert!(matches!(
            log_store.load_marker().await,
            Err(OperationError::Shutdown(_))
        ));
        assert!(!gate.is_idle());

        // gRPC reports shutdown as `Unavailable`, whether the loglet state is
        // cached (taking the snapshot fails) or must be loaded (loading fails).
        for loglet_id in [*loglet_id, *loglet_id + 1] {
            let error = grpc
                .get_digest(tonic::Request::new(GetDigestRequest {
                    loglet_id,
                    from_offset: 1,
                    to_offset: 10,
                }))
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::Unavailable);
        }
        let error = grpc
            .get_loglet_info(tonic::Request::new(GetLogletInfoRequest {
                loglet_id: *loglet_id + 1,
            }))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);

        // Each snapshot still reads what the table in the test's doc says, both
        // as records and as a digest. Reads start at the first offset, and at the
        // trim point itself: a read from the last trimmed offset still gets a gap.
        for (snapshot, trim, tail, global_tail, sealed) in [
            (empty_tail, 0, 1, 4, false),
            (before_trim, 0, 4, 4, false),
            (logical_trim, 3, 4, 5, false),
            (after_writes, 4, 6, 6, true),
        ] {
            for from in [1, trim.max(1)] {
                let records = log_store
                    .read_records(
                        GetRecords {
                            header: header.clone(),
                            total_limit_in_bytes: None,
                            filter: KeyFilter::Any,
                            from_offset: LogletOffset::new(from),
                            to_offset: LogletOffset::new(10),
                        },
                        snapshot.clone(),
                    )
                    .await?;
                let digest = log_store
                    .get_records_digest(
                        GetDigest {
                            header: header.clone(),
                            from_offset: LogletOffset::new(from),
                            to_offset: LogletOffset::new(10),
                        },
                        snapshot.clone(),
                    )
                    .await?;
                for header in [&records.header, &digest.header] {
                    assert_eq!(header.status, Status::Ok);
                    assert_eq!(header.local_tail, LogletOffset::new(tail));
                    assert_eq!(header.trim_point, LogletOffset::new(trim));
                    assert_eq!(header.known_global_tail, LogletOffset::new(global_tail));
                    assert_eq!(header.sealed, sealed);
                }
                assert_eq!(records.next_offset, LogletOffset::new(tail));
                let mut entries = Vec::new();
                let mut records = records.records.into_iter();
                if trim > 0 {
                    let (offset, record) = records.next().expect("trim gap");
                    assert_eq!(offset, LogletOffset::new(from));
                    assert!(
                        matches!(record, MaybeRecord::TrimGap(gap) if gap.to == LogletOffset::new(trim))
                    );
                    entries.push(DigestEntry {
                        from_offset: LogletOffset::new(from),
                        to_offset: LogletOffset::new(trim),
                        status: RecordStatus::Trimmed,
                    });
                }
                for expected in (trim + 1)..tail {
                    let (offset, record) = records.next().expect("snapshot record");
                    assert_eq!(offset, LogletOffset::new(expected));
                    assert!(matches!(record, MaybeRecord::Data(_)));
                }
                assert!(records.next().is_none());
                if trim + 1 < tail {
                    entries.push(DigestEntry {
                        from_offset: LogletOffset::new(trim + 1),
                        to_offset: LogletOffset::new(tail - 1),
                        status: RecordStatus::Exists,
                    });
                }
                assert_eq!(digest.entries, entries);
            }
        }
        // The finished reads dropped their snapshots, but the unpolled read still
        // holds one, so shutdown keeps waiting.
        assert!(!gate.is_idle());
        assert!(
            shutdown
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        // Dropping it releases its snapshot, and shutdown finishes.
        drop(abandoned_read);
        assert!(gate.is_idle());
        shutdown.await;
        Ok(())
    }

    #[test(restate_core::test(start_paused = true))]
    async fn digest() -> Result<()> {
        let (log_store, _writer_owner) = setup().await?;
        let loglet_id_1 = LogletId::new_unchecked(88);
        let loglet_id_2 = LogletId::new_unchecked(89);
        let sequencer_1 = GenerationalNodeId::new(5, 213);
        let sequencer_2 = GenerationalNodeId::new(2, 212);

        let state = log_store.load_loglet_state(loglet_id_1).await?;
        assert!(!state.local_progress().is_sealed());
        assert_that!(
            state.local_progress().tail_offset(),
            eq(LogletOffset::OLDEST)
        );
        assert_that!(
            state.local_progress().trim_point(),
            eq(LogletOffset::INVALID)
        );

        // get digest for empty log.
        let msg = GetDigest {
            // global offset is ignored by the log-store, it's safe to set it to any value.
            header: LogServerRequestHeader::new(loglet_id_1, LogletOffset::new(10)),
            from_offset: LogletOffset::new(5),
            to_offset: LogletOffset::new(200),
        };
        let snapshot = log_store.read_snapshot(&state)?;
        let digest = log_store.get_records_digest(msg, snapshot).await?;
        assert_that!(digest.header.status, eq(Status::Ok));
        assert_that!(digest.header.local_tail, eq(LogletOffset::OLDEST));
        assert!(digest.entries.is_empty());

        // store some records

        // loglet_1 will have those offsets
        // [5 7 10 11 12 13 18].
        let payloads = vec![Record::from("a sample record".to_owned())];

        for offset in [5, 7, 10, 11, 12, 13, 18] {
            let offset = LogletOffset::new(offset);
            let store_msg = Store {
                // fake movement of global commit to allow this store
                header: LogServerRequestHeader::new(loglet_id_1, offset),
                timeout_at: None,
                sequencer: sequencer_1,
                known_archived: LogletOffset::INVALID,
                first_offset: offset,
                flags: StoreFlags::empty(),
                payloads: payloads.clone().into(),
            };
            enqueue_store_and_wait(&log_store, store_msg, true).await?;
        }

        // the store doesn't update local-state, so we update it manually here to 20
        state.notify_local_progress(LocalLogletProgress::new(
            LogletOffset::new(20),
            false,
            LogletOffset::INVALID,
        ));

        assert!(!state.local_progress().is_sealed());
        assert_that!(
            state.local_progress().tail_offset(),
            eq(LogletOffset::new(20))
        );
        assert_that!(
            state.local_progress().trim_point(),
            eq(LogletOffset::INVALID)
        );
        // add records to the adjacent log just to validate we are not spilling over.
        let store_msg = Store {
            header: LogServerRequestHeader::new(loglet_id_2, LogletOffset::OLDEST),
            timeout_at: None,
            first_offset: LogletOffset::OLDEST,
            sequencer: sequencer_2,
            known_archived: LogletOffset::INVALID,
            flags: StoreFlags::empty(),
            payloads: payloads.into(),
        };
        enqueue_store_and_wait(&log_store, store_msg, true).await?;
        // the adjacent log is at 2
        let state2 = log_store.load_loglet_state(loglet_id_2).await?;
        assert!(!state2.local_progress().is_sealed());
        assert_that!(
            state2.local_progress().tail_offset(),
            eq(LogletOffset::new(2))
        );
        assert_that!(
            state2.local_progress().trim_point(),
            eq(LogletOffset::INVALID)
        );

        // Get the digest of loglet_1
        // Scenario 1. Reasonable request bounds
        let msg = GetDigest {
            // global offset is ignored by the log-store, it's safe to set it to any value.
            header: LogServerRequestHeader::new(loglet_id_1, LogletOffset::new(200)),
            from_offset: LogletOffset::new(1),
            to_offset: LogletOffset::new(200),
        };
        let snapshot = log_store.read_snapshot(&state)?;
        let digest = log_store.get_records_digest(msg, snapshot).await?;
        assert_that!(digest.header.status, eq(Status::Ok));
        assert_that!(digest.header.local_tail, eq(LogletOffset::new(20)));
        // we expect [5..5] X,[7..7] X, [10..13] X, [18..18] X
        assert_that!(digest.entries.len(), eq(4));
        // left intentionally to debug tests
        println!("Scenario 1");
        for entry in &digest.entries {
            println!("{entry}");
        }

        assert_that!(
            digest.entries,
            elements_are![
                eq(DigestEntry {
                    from_offset: 5.into(),
                    to_offset: 5.into(),
                    status: RecordStatus::Exists,
                }),
                eq(DigestEntry {
                    from_offset: 7.into(),
                    to_offset: 7.into(),
                    status: RecordStatus::Exists,
                }),
                eq(DigestEntry {
                    from_offset: 10.into(),
                    to_offset: 13.into(),
                    status: RecordStatus::Exists,
                }),
                eq(DigestEntry {
                    from_offset: 18.into(),
                    to_offset: 18.into(),
                    status: RecordStatus::Exists,
                }),
            ]
        );

        // Scenario 2.
        // Get the digest, with a trim gap that eats up offset 11.
        state.update_trim_point(LogletOffset::new(11));
        let msg = GetDigest {
            // global offset is ignored by the log-store, it's safe to set it to any value.
            header: LogServerRequestHeader::new(loglet_id_1, LogletOffset::new(200)),
            // start from 5 this time
            from_offset: LogletOffset::new(5),
            to_offset: LogletOffset::new(200),
        };
        let snapshot = log_store.read_snapshot(&state)?;
        let digest = log_store.get_records_digest(msg, snapshot).await?;
        assert_that!(digest.header.status, eq(Status::Ok));
        assert_that!(digest.header.local_tail, eq(LogletOffset::new(20)));
        // we expect [5..11] T, [12..13] X, [18..18] X
        assert_that!(digest.entries.len(), eq(3));
        // left intentionally to debug tests
        println!("Scenario 2");
        for entry in &digest.entries {
            println!("{entry}");
        }

        assert_that!(
            digest.entries,
            elements_are![
                eq(DigestEntry {
                    from_offset: 5.into(),
                    to_offset: 11.into(),
                    status: RecordStatus::Trimmed,
                }),
                eq(DigestEntry {
                    from_offset: 12.into(),
                    to_offset: 13.into(),
                    status: RecordStatus::Exists,
                }),
                eq(DigestEntry {
                    from_offset: 18.into(),
                    to_offset: 18.into(),
                    status: RecordStatus::Exists,
                }),
            ]
        );

        Ok(())
    }
}
