// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use rocksdb::{DBPinnableSlice, ReadOptions};

use restate_core::io::{Gate, IoExecutor};
use restate_memory::{ClaimedMemoryPool, LocalMemoryLease};
use restate_storage_api::{Result, StorageError};
use restate_types::identifiers::WithPartitionKey;
use restate_types::sharding::KeyRange;

use crate::budgeted_reads::BudgetedScan;
use crate::features::StorageFeatures;
use crate::keys::{EncodeTableKeyPrefix, KeyKind};
use crate::offloaded_reads::{OffloadedRead, call_cached_or_offload};
use crate::partition_store::{StorageRead, assert_partition_key_or_err};
use crate::read_snapshot::PartitionSnapshotValue;
use crate::scan::{PhysicalScan, TableScan};
use crate::{
    PartitionReadSnapshot, PartitionSnapshotReader, PartitionSnapshotScan,
    TableScanIterationDecision,
};

/// Read-only access to the tables of a partition as they were when the snapshot was taken,
/// created with [`PartitionStore::snapshot`](crate::PartitionStore::snapshot).
///
/// Unlike a [`PartitionStoreTransaction`](crate::PartitionStoreTransaction), it doesn't see
/// writes made after it was taken, including uncommitted ones.
pub struct PartitionStoreSnapshot<'a> {
    // The gate of the session the snapshot was taken in, which its scans and
    // offloaded point reads count in.
    gate: &'a Arc<Gate>,
    snapshot: PartitionReadSnapshot,
    // Point lookups. Each lookup chooses the column family of its key kind.
    reader: PartitionSnapshotReader<'static>,
    key_buffer: &'a mut BytesMut,
    storage_features: StorageFeatures,
    key_range: KeyRange,
}

impl<'a> PartitionStoreSnapshot<'a> {
    pub(crate) fn new(
        gate: &'a Arc<Gate>,
        snapshot: PartitionReadSnapshot,
        key_buffer: &'a mut BytesMut,
        storage_features: StorageFeatures,
        key_range: KeyRange,
    ) -> Self {
        Self {
            gate,
            reader: snapshot.owned_reader(),
            snapshot,
            key_buffer,
            storage_features,
            key_range,
        }
    }

    pub(crate) fn storage_features(&self) -> StorageFeatures {
        self.storage_features
    }

    pub(crate) fn assert_partition_key(&self, partition_key: &impl WithPartitionKey) -> Result<()> {
        assert_partition_key_or_err(self.key_range, partition_key)
    }

    /// Prepares a scan of `scan` that streams the rows `decode` builds.
    /// Nothing is read until the returned scan is run, which says where its
    /// rows are read.
    ///
    /// Each row's `cost` is reserved from `budget` before `decode` gets the row
    /// with its lease. `decode` builds the row to stream and decides whether
    /// the scan goes on, and may run more than once for a row. If the decoded
    /// row needs more budget, `top_up` returns how much more and the row's own
    /// lease; the extra is merged into that lease before the row is streamed.
    /// While waiting for the extra, the lease may be released and reserved
    /// again for the combined size.
    ///
    /// `name` labels the scan's RocksDB perf metrics.
    pub(crate) fn prepare_budgeted_scan<'s, T, C, D, U>(
        &'s self,
        name: &'static str,
        scan: PhysicalScan<Bytes>,
        budget: ClaimedMemoryPool<'s>,
        cost: C,
        decode: D,
        top_up: U,
    ) -> BudgetedScan<'s, C, D, U>
    where
        C: Fn(&[u8], &[u8]) -> usize + Send + 'static,
        D: Fn(&[u8], &[u8], LocalMemoryLease) -> TableScanIterationDecision<T> + Send + 'static,
        U: Fn(&mut T) -> Option<(usize, &mut LocalMemoryLease)> + Send + 'static,
    {
        BudgetedScan {
            gate: self.gate,
            snapshot: &self.snapshot,
            name,
            scan,
            budget,
            cost,
            decode,
            top_up,
        }
    }
}

impl StorageRead for PartitionStoreSnapshot<'_> {
    type Iterator<'b>
        = PartitionSnapshotScan<'b>
    where
        Self: 'b;

    fn iterator_from<K: EncodeTableKeyPrefix>(
        &self,
        scan: TableScan<K>,
    ) -> Result<Self::Iterator<'_>> {
        Ok(self
            .snapshot
            .scan(PhysicalScan::<Bytes>::from(scan), ReadOptions::default()))
    }

    #[inline]
    fn get<K: AsRef<[u8]>>(
        &self,
        key_kind: KeyKind,
        key: K,
    ) -> Result<Option<DBPinnableSlice<'_>>> {
        self.reader
            .get_pinned(key_kind, key.as_ref())
            .map_err(|error| StorageError::Generic(error.into()))
    }

    #[inline]
    fn cleared_key_buffer_mut(&mut self, min_size: usize) -> &mut BytesMut {
        self.key_buffer.clear();
        self.key_buffer.reserve(min_size);
        self.key_buffer
    }
}

impl OffloadedRead for PartitionStoreSnapshot<'_> {
    type Value = PartitionSnapshotValue;

    fn get_cached_or_offload<'a>(
        &'a self,
        name: &'static str,
        key_kind: KeyKind,
        key: &'a [u8],
        executor: &(impl IoExecutor + Sync),
    ) -> Result<impl Future<Output = Result<Option<Self::Value>>> + Send + 'static> {
        let read = self.snapshot.prepare_get(self.gate, key_kind, key);
        call_cached_or_offload(read, name, executor)
    }
}
