// Copyright (c) 2023 - 2025 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use metrics::{Unit, describe_counter, describe_gauge, describe_histogram};

pub(crate) const SNAPSHOT_UPLOAD_SUCCESS: &str = "restate.partition_store.snapshots.upload.total";
pub(crate) const SNAPSHOT_UPLOAD_FAILED: &str =
    "restate.partition_store.snapshots.upload.failed.total";
pub(crate) const SNAPSHOT_UPLOAD_DURATION: &str =
    "restate.partition_store.snapshots.upload.duration.seconds";
pub(crate) const SNAPSHOT_DOWNLOAD_DURATION: &str =
    "restate.partition_store.snapshots.download.duration.seconds";
pub(crate) const SNAPSHOT_DOWNLOAD_FAILED: &str =
    "restate.partition_store.snapshots.download.failed.total";
pub(crate) const SNAPSHOT_UPLOAD_INFLIGHT: &str =
    "restate.partition_store.snapshots.upload.inflight";
pub(crate) const SNAPSHOT_UPLOAD_BYTES: &str =
    "restate.partition_store.snapshots.upload.bytes.total";
pub(crate) const SNAPSHOT_DOWNLOAD_INFLIGHT: &str =
    "restate.partition_store.snapshots.download.inflight";
pub(crate) const SNAPSHOT_DOWNLOAD_BYTES: &str =
    "restate.partition_store.snapshots.download.bytes.total";
pub(crate) const PARTITION_MEMTABLE_BUDGET: &str = "restate.partition_store.memtable_budget.bytes";
pub(crate) const NUM_OPEN_PARTITIONS: &str = "restate.partition_store.num_open";
pub(crate) const RECLAIM_FLUSH: &str = "restate.partition_store.reclaim_flush.total";
pub(crate) const SNAPSHOT_DOWNLOAD_FALLBACK: &str =
    "restate.partition_store.snapshots.download.fallback.total";
pub(crate) const SNAPSHOT_FAST_FORWARD_FAILED: &str =
    "restate.partition_store.snapshots.fast_forward.failed.total";
pub(crate) const QUERY_SNAPSHOTS: &str = "restate.query.snapshots";
pub(crate) const QUERY_SNAPSHOT_MAX_AGE: &str = "restate.query.snapshot_max_age.seconds";
pub(crate) const SNAPSHOT_UPLOAD_BYTES_DEDUPLICATED: &str =
    "restate.partition_store.snapshots.upload.bytes.deduplicated.total";
pub(crate) const SNAPSHOT_UPLOADED_BYTES: &str =
    "restate.partition_store.snapshots.uploaded_bytes.total";
pub(crate) const SNAPSHOT_ROUNDS_SKIPPED: &str =
    "restate.partition_store.snapshots.rounds_skipped.total";
pub(crate) const SNAPSHOT_BACKSTOP_FLUSHES: &str =
    "restate.partition_store.snapshots.backstop_flushes.total";
pub(crate) const SNAPSHOT_FINGERPRINT_FALLBACK: &str =
    "restate.partition_store.snapshots.fingerprint.fallback.total";
pub(crate) const SNAPSHOT_ORPHAN_SCAN_TOTAL: &str =
    "restate.partition_store.snapshots.orphan_scan.total";
pub(crate) const SNAPSHOT_ORPHAN_SCAN_FAILED: &str =
    "restate.partition_store.snapshots.orphan_scan.failed.total";
pub(crate) const SNAPSHOT_ORPHAN_FILES_DELETED: &str =
    "restate.partition_store.snapshots.orphan_files_deleted.total";

pub(crate) fn describe_metrics() {
    describe_counter!(
        SNAPSHOT_UPLOAD_SUCCESS,
        Unit::Count,
        "Number of successful partition snapshot uploads"
    );

    describe_counter!(
        SNAPSHOT_UPLOAD_FAILED,
        Unit::Count,
        "Number of failed partition snapshot uploads"
    );

    describe_counter!(
        SNAPSHOT_UPLOAD_BYTES_DEDUPLICATED,
        Unit::Bytes,
        "Total bytes deduplicated (not uploaded) for partition snapshots"
    );

    describe_counter!(
        SNAPSHOT_UPLOADED_BYTES,
        Unit::Bytes,
        "Bytes actually uploaded after snapshot deduplication"
    );

    describe_counter!(
        SNAPSHOT_ROUNDS_SKIPPED,
        Unit::Count,
        "Snapshot rounds skipped because churn was below the threshold or nothing was flushed"
    );

    describe_counter!(
        SNAPSHOT_BACKSTOP_FLUSHES,
        Unit::Count,
        "Flushes triggered by the unflushed-age snapshot backstop"
    );

    describe_counter!(
        SNAPSHOT_FINGERPRINT_FALLBACK,
        Unit::Count,
        "SST fingerprints that fell back to hashing the whole file"
    );

    describe_histogram!(
        SNAPSHOT_UPLOAD_DURATION,
        Unit::Seconds,
        "Duration of partition snapshot upload operations"
    );

    describe_histogram!(
        SNAPSHOT_DOWNLOAD_DURATION,
        Unit::Seconds,
        "Duration of partition snapshot restores: download, import and checksum verification"
    );

    describe_counter!(
        SNAPSHOT_DOWNLOAD_FAILED,
        Unit::Count,
        "Number of failed partition snapshot restores, in download, import or verification"
    );

    describe_gauge!(
        SNAPSHOT_UPLOAD_INFLIGHT,
        Unit::Count,
        "Number of partition snapshot uploads in progress"
    );

    describe_counter!(
        SNAPSHOT_UPLOAD_BYTES,
        Unit::Bytes,
        "Bytes of partition snapshot files uploaded to the snapshot repository"
    );

    describe_gauge!(
        SNAPSHOT_DOWNLOAD_INFLIGHT,
        Unit::Count,
        "Number of partition snapshot downloads in progress"
    );

    describe_counter!(
        SNAPSHOT_DOWNLOAD_BYTES,
        Unit::Bytes,
        "Bytes of partition snapshot files downloaded from the snapshot repository"
    );

    describe_gauge!(
        PARTITION_MEMTABLE_BUDGET,
        Unit::Bytes,
        "The current memtable budget for a single partition on this node"
    );

    describe_gauge!(
        NUM_OPEN_PARTITIONS,
        Unit::Count,
        "The number of open partition stores on this node"
    );

    describe_counter!(
        RECLAIM_FLUSH,
        Unit::Count,
        "How many flushes were triggered by the partition store memory reclaimer"
    );

    describe_counter!(
        SNAPSHOT_DOWNLOAD_FALLBACK,
        Unit::Count,
        "Number of snapshot downloads that succeeded using a fallback (non-latest) snapshot"
    );

    describe_counter!(
        SNAPSHOT_FAST_FORWARD_FAILED,
        Unit::Count,
        "Number of failed fast-forwards from trim gap (no suitable snapshot available)"
    );

    describe_gauge!(
        QUERY_SNAPSHOTS,
        Unit::Count,
        "RocksDB snapshots that query reads hold on this node's partition stores"
    );

    describe_gauge!(
        QUERY_SNAPSHOT_MAX_AGE,
        Unit::Seconds,
        "How long ago the oldest snapshot a query read holds on this node's partition stores \
        was taken; 0 when none is open"
    );

    describe_counter!(
        SNAPSHOT_ORPHAN_SCAN_TOTAL,
        Unit::Count,
        "Number of orphan scan operations performed"
    );

    describe_counter!(
        SNAPSHOT_ORPHAN_SCAN_FAILED,
        Unit::Count,
        "Number of orphan scan failures"
    );

    describe_counter!(
        SNAPSHOT_ORPHAN_FILES_DELETED,
        Unit::Count,
        "Number of orphaned shared SST files and snapshot directories deleted during cleanup"
    );
}
