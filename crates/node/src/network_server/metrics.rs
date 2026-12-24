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

use axum::extract::State;
use metrics::Key;
use metrics_exporter_prometheus::{LabelSet, formatting};
use rocksdb::statistics::{Histogram, Ticker};
use tracing::warn;

use restate_clock::WallClock;
use restate_core::task_center::TaskCenterMonitoring;
use restate_rocksdb::{CfName, RocksDb, RocksDbManager};
use restate_types::protobuf::common::DatabaseKind;

use crate::network_server::prometheus_helpers::{
    MetricUnit, write_counters, write_gauges, write_summaries,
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
            out = prometheus_handle.render();
        }

        let manager = RocksDbManager::get();
        let global = state.prometheus_handle.global_labels();
        let labels = |db: Option<&str>, cf: Option<&str>| {
            let mut values = global.clone();
            for (key, value) in [("db", db), ("cf", cf)] {
                if let Some(value) = value {
                    values.insert(key.to_owned(), formatting::sanitize_label_value(value));
                }
            }
            LabelSet::from_key_and_global(&Key::from_static_name("unused"), &values)
        };
        let global_labels = labels(None, None);
        write_gauges(
            &mut out,
            "rocksdb.memory.write_buffer_manager_capacity",
            MetricUnit::Bytes,
            [(&global_labels, manager.get_total_write_buffer_capacity())],
        );
        write_gauges(
            &mut out,
            "rocksdb.memory.write_buffer_manager_usage",
            MetricUnit::Bytes,
            [(&global_labels, manager.get_total_write_buffer_usage())],
        );

        // Reuse the label set and the memory stats for each database.
        let dbs: Vec<_> = manager
            .get_all_dbs()
            .into_iter()
            .map(|db| {
                let db_labels = labels(Some(db.name()), None);
                let usage = manager
                    .get_db_memory_usage_stats(&db)
                    .expect("get_memory_usage_stats");
                (db, db_labels, usage)
            })
            .collect();
        for &ticker in ROCKSDB_TICKERS {
            write_counters(
                &mut out,
                ticker,
                dbs.iter()
                    .map(|(db, labels, _)| (labels, db.get_ticker_count(ticker))),
            );
        }
        for &(histogram, name, unit) in ROCKSDB_HISTOGRAMS {
            write_summaries(
                &mut out,
                name,
                unit,
                dbs.iter()
                    .map(|(db, labels, _)| (labels, db.get_histogram_data(histogram))),
            );
        }
        write_gauges(
            &mut out,
            "rocksdb.memory.approx-memtable",
            MetricUnit::Bytes,
            dbs.iter()
                .map(|(_, labels, usage)| (labels, usage.approximate_mem_table_total())),
        );
        write_gauges(
            &mut out,
            "rocksdb.memory.approx-memtable-unflushed",
            MetricUnit::Bytes,
            dbs.iter()
                .map(|(_, labels, usage)| (labels, usage.approximate_mem_table_unflushed())),
        );
        write_gauges(
            &mut out,
            "rocksdb.memory.approx-memtable-readers",
            MetricUnit::Bytes,
            dbs.iter()
                .map(|(_, labels, usage)| (labels, usage.approximate_mem_table_readers_total())),
        );
        for &(property, unit) in ROCKSDB_DB_PROPERTIES {
            write_gauges(
                &mut out,
                property,
                unit,
                dbs.iter()
                    .map(|(db, labels, _)| (labels, db_property(db, property))),
            );
        }

        // Compactions retain the versions visible to every open snapshot.
        let partitions = dbs
            .iter()
            .filter(|(db, _, _)| db.kind() == DatabaseKind::PartitionStore);
        write_gauges(
            &mut out,
            "rocksdb.num-snapshots",
            MetricUnit::Count,
            partitions
                .clone()
                .map(|(db, labels, _)| (labels, db_property(db, "rocksdb.num-snapshots"))),
        );
        write_gauges(
            &mut out,
            "rocksdb.snapshot-max-age",
            MetricUnit::Seconds,
            partitions.map(|(db, labels, _)| {
                (
                    labels,
                    snapshot_age(
                        db_property(db, "rocksdb.oldest-snapshot-time"),
                        WallClock::now_ms().as_u64() / 1000,
                    ),
                )
            }),
        );

        let mut cfs = Vec::new();
        for (db, _, _) in &dbs {
            for cf in db.cfs() {
                let cf_labels = labels(Some(db.name()), Some(&cf));
                cfs.push((db, cf, cf_labels));
            }
        }
        for &(property, unit) in ROCKSDB_CF_PROPERTIES {
            write_gauges(
                &mut out,
                property,
                unit,
                cfs.iter().map(|(db, cf, labels)| {
                    let value = db
                        .inner()
                        .get_property_int_cf(cf, property)
                        .unwrap_or_default()
                        .unwrap_or_default();
                    (labels, value)
                }),
            );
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

    #[restate_core::test]
    async fn rocksdb_metrics_share_one_type_line_across_databases() {
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        let mut stores = Vec::new();
        for id in [1, 2] {
            let partition = Partition::new(PartitionId::from(id), KeyRange::FULL);
            stores.push(manager.open(&partition, None).await.unwrap());
        }

        let metrics = render_metrics(State(NodeCtrlHandlerState {
            prometheus_handle: Default::default(),
            task_center: restate_core::TaskCenter::current(),
        }))
        .await;
        let mut families = std::collections::HashSet::new();
        for line in metrics.lines() {
            if let Some(header) = line.strip_prefix("# TYPE ") {
                let name = header.split_whitespace().next().unwrap();
                assert!(families.insert(name), "duplicate TYPE for {name}");
            }
        }
        let counter = "restate_rocksdb_block_cache_bytes_read_total";
        assert!(families.contains(counter));
        let samples = metrics.lines().filter(|line| line.starts_with(counter));
        assert_eq!(samples.count(), stores.len());
    }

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
