// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Write;
use std::sync::Arc;

use axum::extract::State;
use metrics_exporter_prometheus::formatting;
use rocksdb::statistics::{Histogram, Ticker};
use tracing::warn;

use restate_clock::WallClock;
use restate_core::task_center::TaskCenterMonitoring;
use restate_rocksdb::{CfName, RocksDb, RocksDbManager};
use restate_types::protobuf::common::DatabaseKind;

use crate::network_server::prometheus_helpers::{
    MetricUnit, format_rocksdb_histogram_for_prometheus, format_rocksdb_property_for_prometheus,
    format_rocksdb_stat_ticker_for_prometheus,
};
use crate::network_server::state::NodeCtrlHandlerState;

const ROCKSDB_TICKERS: &[Ticker] = &[
    Ticker::BlockCacheBytesRead,
    Ticker::BlockCacheBytesWrite,
    Ticker::BlockCacheHit,
    Ticker::BlockCacheMiss,
    Ticker::BloomFilterUseful,
    Ticker::BytesRead,
    Ticker::BytesWritten,
    Ticker::CompactReadBytes,
    Ticker::CompactWriteBytes,
    Ticker::FlushWriteBytes,
    Ticker::IterBytesRead,
    Ticker::MemtableHit,
    Ticker::MemtableMiss,
    Ticker::NoIteratorCreated,
    Ticker::NoIteratorDeleted,
    Ticker::NumberDbNext,
    Ticker::NumberDbSeek,
    Ticker::NumberIterSkip,
    Ticker::NumberKeysRead,
    Ticker::NumberKeysUpdated,
    Ticker::NumberKeysWritten,
    Ticker::NumberOfReseeksInIteration,
    Ticker::StallMicros,
    Ticker::WalFileBytes,
    Ticker::WalFileSynced,
    Ticker::WriteWithWal,
    Ticker::BlockCacheAdd,
    // Merge Operator
    Ticker::MergeOperationTotalTime,
    // Flushes
    Ticker::MemtablePayloadBytesAtFlush,
    Ticker::MemtableGarbageBytesAtFlush,
    // Block Cache | Data
    Ticker::BlockCacheDataHit,
    Ticker::BlockCacheDataMiss,
    Ticker::BlockCacheDataAdd,
    // Block Cache | Index
    Ticker::BlockCacheIndexHit,
    Ticker::BlockCacheIndexMiss,
    Ticker::BlockCacheIndexAdd,
    Ticker::BlockCacheIndexBytesInsert,
    Ticker::BlockCacheIndexAddRedundant,
    // Block Cache | Filters
    Ticker::BlockCacheFilterAdd,
    Ticker::BlockCacheFilterMiss,
    Ticker::BlockCacheFilterHit,
    Ticker::BlockCacheFilterBytesInsert,
    Ticker::BlockCacheFilterAddRedundant,
    // Get Efficiency
    Ticker::GetHitL2AndUp,
    Ticker::GetHitL0,
    Ticker::GetHitL1,
    Ticker::DbMutexWaitMicros,
    // Compaction
    Ticker::CompactionCpuTotalTime,
    Ticker::CompactionKeyDropObsolete,
    Ticker::CompactionKeyDropNewerEntry,
    Ticker::CompactionKeyDropRangeDel,
    Ticker::CompactionRangeDelDropObsolete,
    // Compression
    Ticker::BytesCompressedTo,
    Ticker::BytesCompressedFrom,
    Ticker::BytesCompressionRejected,
    Ticker::BytesCompressionBypassed,
];

const ROCKSDB_HISTOGRAMS: &[(Histogram, &str, MetricUnit)] = &[
    (Histogram::DbGet, "rocksdb.db.get", MetricUnit::Micros),
    (
        Histogram::DbMultiget,
        "rocksdb.db.multiget",
        MetricUnit::Micros,
    ),
    (Histogram::DbWrite, "rocksdb.db.write", MetricUnit::Micros),
    (Histogram::DbSeek, "rocksdb.db.seek", MetricUnit::Micros),
    (Histogram::FlushTime, "rocksdb.db.flush", MetricUnit::Micros),
    (
        Histogram::WriteStall,
        "rocksdb.db.write.stall",
        MetricUnit::Micros,
    ),
    (
        Histogram::ReadBlockGetMicros,
        "rocksdb.read.block.get",
        MetricUnit::Micros,
    ),
    (
        Histogram::SstReadMicros,
        "rocksdb.sst.read",
        MetricUnit::Micros,
    ),
    (
        Histogram::SstWriteMicros,
        "rocksdb.sst.write",
        MetricUnit::Micros,
    ),
    (
        Histogram::ReadNumMergeOperands,
        Histogram::ReadNumMergeOperands.name(),
        MetricUnit::Count,
    ),
    (
        Histogram::NumSstReadPerLevel,
        Histogram::NumSstReadPerLevel.name(),
        MetricUnit::Count,
    ),
    (
        Histogram::WalFileSyncMicros,
        "rocksdb.wal.file.sync",
        MetricUnit::Micros,
    ),
    (
        Histogram::AsyncReadBytes,
        "rocksdb.async.read",
        MetricUnit::Bytes,
    ),
    (
        Histogram::PollWaitMicros,
        "rocksdb.poll.wait",
        MetricUnit::Micros,
    ),
    (
        Histogram::CompactionTime,
        "rocksdb.compaction.times",
        MetricUnit::Micros,
    ),
    (
        Histogram::SstBatchSize,
        Histogram::SstBatchSize.name(),
        MetricUnit::Bytes,
    ),
    (
        Histogram::BytesPerWrite,
        Histogram::BytesPerWrite.name(),
        MetricUnit::Bytes,
    ),
    (
        Histogram::BytesPerRead,
        Histogram::BytesPerRead.name(),
        MetricUnit::Bytes,
    ),
    (
        Histogram::BytesPerMultiget,
        Histogram::BytesPerMultiget.name(),
        MetricUnit::Bytes,
    ),
];

// Per database properties
const ROCKSDB_DB_PROPERTIES: &[(&str, MetricUnit)] = &[
    ("rocksdb.actual-delayed-write-rate", MetricUnit::Bytes),
    ("rocksdb.background-errors", MetricUnit::Count),
    ("rocksdb.block-cache-capacity", MetricUnit::Bytes),
    ("rocksdb.block-cache-pinned-usage", MetricUnit::Bytes),
    ("rocksdb.block-cache-usage", MetricUnit::Bytes),
    ("rocksdb.is-write-stopped", MetricUnit::Count),
    ("rocksdb.num-running-compactions", MetricUnit::Count),
    ("rocksdb.num-running-flushes", MetricUnit::Count),
];

// Per column-family properties
const ROCKSDB_CF_PROPERTIES: &[(&str, MetricUnit)] = &[
    ("rocksdb.num-immutable-mem-table", MetricUnit::Count),
    ("rocksdb.mem-table-flush-pending", MetricUnit::Count),
    ("rocksdb.compaction-pending", MetricUnit::Count),
    ("rocksdb.cur-size-active-mem-table", MetricUnit::Bytes),
    ("rocksdb.cur-size-all-mem-tables", MetricUnit::Bytes),
    ("rocksdb.size-all-mem-tables", MetricUnit::Bytes),
    ("rocksdb.num-entries-active-mem-table", MetricUnit::Count),
    ("rocksdb.num-entries-imm-mem-tables", MetricUnit::Count),
    ("rocksdb.num-deletes-active-mem-table", MetricUnit::Count),
    ("rocksdb.num-deletes-imm-mem-tables", MetricUnit::Count),
    ("rocksdb.estimate-num-keys", MetricUnit::Count),
    ("rocksdb.estimate-table-readers-mem", MetricUnit::Bytes),
    ("rocksdb.num-live-versions", MetricUnit::Count),
    ("rocksdb.estimate-live-data-size", MetricUnit::Bytes),
    ("rocksdb.live-sst-files-size", MetricUnit::Bytes),
    ("rocksdb.obsolete-sst-files-size", MetricUnit::Bytes),
    ("rocksdb.live-blob-file-size", MetricUnit::Bytes),
    ("rocksdb.live-blob-file-garbage-size", MetricUnit::Bytes),
    ("rocksdb.total-sst-files-size", MetricUnit::Bytes),
    (
        "rocksdb.estimate-pending-compaction-bytes",
        MetricUnit::Bytes,
    ),
    ("rocksdb.num-files-at-level0", MetricUnit::Count),
    ("rocksdb.num-files-at-level1", MetricUnit::Count),
    // Add more as needed.
    ("rocksdb.num-files-at-level2", MetricUnit::Count),
    ("rocksdb.num-files-at-level3", MetricUnit::Count),
    ("rocksdb.num-files-at-level4", MetricUnit::Count),
    ("rocksdb.num-files-at-level5", MetricUnit::Count),
    ("rocksdb.num-files-at-level6", MetricUnit::Count),
];

// -- Direct HTTP Handlers --

pub async fn render_metrics(State(state): State<NodeCtrlHandlerState>) -> String {
    // Getting tickers and properties is blocking, rocksdb needs to collect tickers from all cores
    // and holds a lock during the aggregation. This is exaggerated by the fact that we perform
    // this many times per database/cf. A potentially better approach is to expose getTickerMap via
    // the rust binding.
    let result = tokio::task::spawn_blocking(move || {
        let mut out = String::new();
        // Response content type is plain/text and that's expected.
        if let Some(prometheus_handle) = state.prometheus_handle.handle() {
            // Default tokio runtime metrics
            state.task_center.submit_metrics();
            // jemalloc memory statistics
            #[cfg(not(target_env = "msvc"))]
            super::jemalloc::submit_metrics();
            // Memory Pools
            state.task_center.memory_controller().submit_metrics();
            // Queries this node coordinates, and the snapshots query reads hold
            restate_storage_query_api::submit_metrics();
            restate_partition_store::query_read::submit_metrics();
            // Internal system metrics
            let _ = write!(&mut out, "{}", prometheus_handle.render());
        }

        let manager = RocksDbManager::get();
        let all_dbs = manager.get_all_dbs();

        let mut labels = state.prometheus_handle.global_labels().clone();

        // Overall write buffer manager stats
        format_rocksdb_property_for_prometheus(
            &mut out,
            &labels,
            MetricUnit::Bytes,
            "rocksdb.memory.write_buffer_manager_capacity",
            manager.get_total_write_buffer_capacity(),
        );

        format_rocksdb_property_for_prometheus(
            &mut out,
            &labels,
            MetricUnit::Bytes,
            "rocksdb.memory.write_buffer_manager_usage",
            manager.get_total_write_buffer_usage(),
        );

        // db-level tickers
        for db in &all_dbs {
            labels.insert("db".to_owned(), formatting::sanitize_label_value(db.name()));

            // Tickers (Counters)
            for ticker in ROCKSDB_TICKERS {
                format_rocksdb_stat_ticker_for_prometheus(&mut out, db, &labels, *ticker);
            }
            // Histograms
            for (histogram, name, unit) in ROCKSDB_HISTOGRAMS {
                format_rocksdb_histogram_for_prometheus(
                    &mut out,
                    name,
                    db.get_histogram_data(*histogram),
                    *unit,
                    &labels,
                );
            }

            // Memory Usage Stats (Gauges)
            let memory_usage = manager
                .get_db_memory_usage_stats(db)
                .expect("get_memory_usage_stats");

            format_rocksdb_property_for_prometheus(
                &mut out,
                &labels,
                MetricUnit::Bytes,
                "rocksdb.memory.approx-memtable",
                memory_usage.approximate_mem_table_total(),
            );

            format_rocksdb_property_for_prometheus(
                &mut out,
                &labels,
                MetricUnit::Bytes,
                "rocksdb.memory.approx-memtable-unflushed",
                memory_usage.approximate_mem_table_unflushed(),
            );

            format_rocksdb_property_for_prometheus(
                &mut out,
                &labels,
                MetricUnit::Bytes,
                "rocksdb.memory.approx-memtable-readers",
                memory_usage.approximate_mem_table_readers_total(),
            );

            // Other per-database properties
            for (property, unit) in ROCKSDB_DB_PROPERTIES {
                format_rocksdb_property_for_prometheus(
                    &mut out,
                    &labels,
                    *unit,
                    property,
                    db_property(db, property),
                );
            }

            // A partition store's snapshots, and how long ago its oldest was taken, or
            // 0 without one. Compactions keep every version a snapshot sees, in all
            // column families, for as long as it lives.
            if db.kind() == DatabaseKind::PartitionStore {
                format_rocksdb_property_for_prometheus(
                    &mut out,
                    &labels,
                    MetricUnit::Count,
                    "rocksdb.num-snapshots",
                    db_property(db, "rocksdb.num-snapshots"),
                );
                format_rocksdb_property_for_prometheus(
                    &mut out,
                    &labels,
                    MetricUnit::Seconds,
                    "rocksdb.snapshot-max-age",
                    snapshot_age(
                        db_property(db, "rocksdb.oldest-snapshot-time"),
                        WallClock::now_ms().as_u64() / 1000,
                    ),
                );
            }
        }

        for db in &all_dbs {
            let mut labels = state.prometheus_handle.global_labels().clone();
            labels.insert("db".to_owned(), formatting::sanitize_label_value(db.name()));
            // Properties (Gauges)
            // For properties, we need to get them for each column family.
            for cf in &db.cfs() {
                labels.insert("cf".to_owned(), formatting::sanitize_label_value(cf));
                for (property, unit) in ROCKSDB_CF_PROPERTIES {
                    format_rocksdb_property_for_prometheus(
                        &mut out,
                        &labels,
                        *unit,
                        property,
                        db.inner()
                            .get_property_int_cf(cf, property)
                            .unwrap_or_default()
                            .unwrap_or_default(),
                    );
                }
            }
        }
        out
    })
    .await;

    match result {
        Ok(result) => result,
        Err(e) => {
            warn!("Failed to render metrics: {}", e);
            String::default()
        }
    }
}

/// A database-wide property of `db`, or 0 if it can't be read. Every database has a
/// default column family to read it through, a partition's own database too.
fn db_property(db: &Arc<RocksDb>, property: &str) -> u64 {
    static DEFAULT_CF_NAME: CfName = CfName::from_static("default");
    db.inner()
        .get_property_int_cf(&DEFAULT_CF_NAME, property)
        .unwrap_or_default()
        .unwrap_or_default()
}

/// Seconds from `taken`, RocksDB's `rocksdb.oldest-snapshot-time` (Unix seconds, or
/// 0 without a snapshot), to `now` (Unix seconds).
fn snapshot_age(taken: u64, now: u64) -> u64 {
    if taken == 0 {
        return 0;
    }
    now.saturating_sub(taken)
}

#[cfg(test)]
mod tests {
    use restate_partition_store::PartitionStoreManager;
    use restate_types::partitions::Partition;
    use restate_types::sharding::{KeyRange, PartitionId};

    use super::*;

    /// A partition's database is reported as a partition store, with the snapshots
    /// taken on it, whether all partitions share one database or each has its own.
    #[restate_core::test]
    async fn each_partition_database_reports_its_snapshots() {
        RocksDbManager::init();
        for multi_db in [false, true] {
            let manager = PartitionStoreManager::create(multi_db).await.unwrap();
            let partition = Partition::new(
                PartitionId::from(if multi_db { 4 } else { 2 }),
                KeyRange::FULL,
            );
            let mut store = manager.open(&partition, None).await.unwrap();
            let db = RocksDbManager::get()
                .get_db(restate_rocksdb::DbName::from(partition.db_name(multi_db)))
                .expect("the partition's database");
            assert_eq!(db.kind(), DatabaseKind::PartitionStore);
            let snapshots = |db: &Arc<RocksDb>| db_property(db, "rocksdb.num-snapshots");
            let before = snapshots(&db);

            let snapshot = store.snapshot().unwrap();
            assert_eq!(snapshots(&db), before + 1, "multi_db={multi_db}");
            assert_ne!(db_property(&db, "rocksdb.oldest-snapshot-time"), 0);
            drop(snapshot);
            assert_eq!(snapshots(&db), before, "multi_db={multi_db}");
        }
    }

    #[test]
    fn a_database_without_snapshots_has_no_snapshot_age() {
        let now = 1_000;
        assert_eq!(snapshot_age(0, now), 0);
        assert_eq!(snapshot_age(900, now), 100);
        // Taken a moment after `now` was read.
        assert_eq!(snapshot_age(1_001, now), 0);
    }
}
