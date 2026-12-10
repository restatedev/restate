// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::{NonZeroU32, NonZeroUsize};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use tracing::warn;

use restate_util_bytecount::NonZeroByteCount;

use super::{
    BackgroundWorkBudget, CommonOptions, RocksDbCompaction, RocksDbCompression,
    RocksDbCompressionType, RocksDbOptions,
};

const MIN_ROCKSDB_MEMORY: NonZeroByteCount =
    NonZeroByteCount::new(NonZeroUsize::new(32 * 1024 * 1024).unwrap());
// We need at least 2 write buffers so we can accept writes while a flush is in progress.
const MIN_WRITE_BUFFERS: u32 = 2;
const WRITE_BUFFERS_TO_MERGE: u32 = 1;
/// Matches rocksdb default (target_file_size_base * 25)
const COMPACTION_BYTES_MULTIPLIER: u32 = 25;
/// Try to keep the table files above this size if partition write buffers are too small
const MIN_FILE_SIZE: usize = 8 * 1024 * 1024;

/// # Log server options
///
/// Configuration is only used on nodes running with `log-server` role.
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(rename = "LogServer", default))]
#[serde(rename_all = "kebab-case")]
#[builder(default)]
pub struct LogServerOptions {
    #[serde(flatten)]
    pub rocksdb: RocksDbOptions,

    /// The memory budget for rocksdb memtables in bytes
    ///
    /// If this value is set, it overrides the ratio defined in `rocksdb-memory-ratio`.
    ///
    /// The memory budget is automatically sanitized to the minimum of 32 MiB if set to
    /// a smaller value.
    #[serde(skip_serializing_if = "Option::is_none")]
    rocksdb_memory_budget: Option<NonZeroByteCount>,

    /// The memory budget for rocksdb memtables as ratio
    ///
    /// This defines the total memory for rocksdb as a ratio of the node's total budget
    /// for rocksdb memtables.
    ///
    /// (See `rocksdb-total-memtables-ratio` in common).
    rocksdb_memory_ratio: f32,

    /// Disable fsync of WAL on every batch
    rocksdb_disable_wal_fsync: bool,

    /// # WAL bytes per sync
    ///
    /// With `rocksdb-disable-wal-fsync`, appended records stay in the OS page cache until the
    /// kernel writes them back (once they're older than `vm.dirty_expire_centisecs`, 30 s by
    /// default on Linux) or a flush syncs the WAL. A crash of the process loses none of them, but a
    /// crash or power loss of the machine loses what wasn't written back yet. A flush may also
    /// first have to sync several memtables' worth of WAL.
    ///
    /// This option asks the OS to start writing the WAL to disk each time this many bytes have
    /// been appended since the last request (RocksDB's `wal_bytes_per_sync`, issued as
    /// `sync_file_range`). RocksDB leaves the most recent 1 MiB out of these requests, so the
    /// window of records a machine crash can lose narrows to about this many bytes plus 1 MiB, and
    /// the cost of writing the WAL is spread out over time instead of paid in bursts at flushes.
    /// It doesn't make appends durable: it doesn't wait for the writes, flush the disk's write
    /// cache or sync file metadata.
    ///
    /// The cost moves to the appends: the requests come from the thread that appends records, so
    /// when the OS throttles writeback, appends wait instead of flushes. On a disk shared with
    /// compactions, where reads make the OS throttle writes, appends can get slower; it fits best
    /// when the WAL has a device of its own (`rocksdb-wal-dir`).
    ///
    /// 1 MiB is a reasonable value on SSDs, EBS-like network volumes and HDDs alike: smaller values
    /// add requests without narrowing the window by much, and larger ones make each request hold
    /// up appends for longer.
    ///
    /// Has little effect when `rocksdb-disable-wal-fsync` is `false`, since every batch is
    /// already synced.
    ///
    /// [default] unset: WAL writeback is left to the OS.
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rocksdb_wal_bytes_per_sync: Option<NonZeroByteCount>,

    /// The maximum number of subcompactions to run in parallel.
    ///
    /// Setting this to 1 means no sub-compactions are allowed.
    ///
    /// Default is 1
    rocksdb_max_sub_compactions: u32,

    /// Enable storing large values in separate blob files
    ///
    /// [Experimental]
    /// Enables BlobDB key-value separation for the data column family. Values at or
    /// above `rocksdb-blob-min-size` are written to dedicated blob files, leaving only
    /// small pointers in the LSM tree. This dramatically reduces write amplification
    /// during compaction at the cost of some space amplification from unreferenced blobs
    /// awaiting garbage collection.
    ///
    /// This is safe to enable/disable at any time.
    ///
    /// Since v1.7.0
    pub rocksdb_enable_blob_separation: bool,

    /// Minimum value size for blob file separation
    ///
    /// Values at or above this threshold are stored in separate blob files when
    /// blob separation is enabled. Smaller values remain inline in SST files.
    /// Lower thresholds reduce write amplification (compactions only rewrite small
    /// BlobIndex pointers) at the cost of an extra read indirection on cache misses.
    ///
    /// Only takes effect when `rocksdb-enable-blob-separation` is true.
    ///
    /// [default] is 512 KiB
    ///
    /// Since v1.7.0
    #[serde(skip_serializing_if = "Option::is_none")]
    rocksdb_blob_min_size: Option<NonZeroByteCount>,

    /// Disable compression for blob files
    ///
    /// When false (default), blob files are compressed with Zstd. Set to true to
    /// store blobs uncompressed, trading higher disk usage for reduced CPU overhead
    /// on writes and blob-GC reads.
    ///
    /// Only takes effect when `rocksdb-enable-blob-separation` is true.
    ///
    /// Since v1.7.0
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub rocksdb_disable_blob_compression: bool,

    /// # Max background compactions
    ///
    /// Maximum number of concurrent compaction operations for this database.
    ///
    /// If unset, defaults are computed based on CPU count and active node roles.
    ///
    /// Since v1.7.0
    #[serde(skip_serializing_if = "Option::is_none")]
    rocksdb_max_background_compactions: Option<NonZeroU32>,

    /// # Write Batch (in bytes)
    ///
    /// If unset, a reasonable value is automatically derived from the memory budget
    /// available for memtables of the log-server.
    ///
    /// If `write-batch-commit-count` is set, the write batch will be limited to whichever
    /// of the two is reached first. The value is clamped to the size of a single memtable
    /// which is derived from rocksdb-memory-budget.
    #[serde(skip_serializing_if = "Option::is_none")]
    write_batch_commit_bytes: Option<NonZeroByteCount>,

    /// # Write Batch (count)
    ///
    /// The number of records to batch in a single write batch. This is a (soft) upper bound
    /// and the actual number of records may be lower in low-throughput scenarios or if
    /// the write batch size (in bytes) is reached first.
    ///
    /// If unset, the write batch will only be limited by its size in bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_batch_commit_count: Option<NonZeroUsize>,

    /// Custom Path for WAL files
    ///
    /// If unset, the default data directory is used for WAL files. If set, the path
    /// must point to a directory that exists and is writable. The directory will be
    /// used to store WAL files.
    ///
    /// The recommendation is to use low-latency NVMe SSD for the WAL directory with
    /// sufficient IOPS capacity and bandwidth to your sustained workload. The `fdatasync`
    /// latency of the storage device is a significant factor in the WAL performance if
    /// `rocksdb-disable-wal-fsync` is set to `false`.
    ///
    /// Since v1.7.0
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rocksdb_wal_dir: Option<PathBuf>,

    /// Disable WAL for the log-server
    ///
    /// [DANGEROUS] Not recommended for production use.
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    rocksdb_disable_wal: bool,

    /// # Target size for SST files
    ///
    /// The target size for sst files. Restate uses this value to internally determine
    /// the number of memtables to keep in memory and how much to merge before flushing.
    ///
    /// The value is automatically sanitized to 8 MiB if set to a smaller value.
    /// When blob separation is enabled, non-L0 SST files instead target 8 MiB.
    ///
    /// [default] is 128 MiB
    ///
    /// Since v1.7.0
    pub rocksdb_max_file_size: NonZeroByteCount,

    /// # Buffer size used for writing to SST files
    ///
    /// Sets the maximum buffer size that is used to write SST files to disk.
    /// Larger values translate to larger IO operations which can be helpful
    /// for slow or network-attached storage devices.
    ///
    /// [default] is 1 MiB
    ///
    /// Since v1.7.7
    pub rocksdb_writable_file_max_buffer_size: NonZeroByteCount,

    /// # Number of L0 files to trigger compaction
    ///
    /// Sets the number of files to trigger level-0 compaction. Applies to leveled compaction only;
    /// see `rocksdb-compaction`.
    ///
    /// [default] is 8
    ///
    /// Since v1.7.7
    pub rocksdb_l0_num_compaction_trigger: NonZeroU32,

    /// # Compaction
    ///
    /// How RocksDB compacts the log-server's records: `style = "level"` (default) or
    /// `style = "universal"`, which also takes `sorted-runs-compaction-trigger` and
    /// `max-size-amplification-percent`.
    ///
    /// Universal compaction rewrites records far less often than leveled compaction, which saves
    /// disk bandwidth and CPU, at the cost of disk space:
    ///
    /// - Trimmed records keep taking disk space until a merge rewrites the sorted runs that hold
    ///   them.
    /// - With the default `max-size-amplification-percent` of 100, the data grows to up to about
    ///   twice its live size before its sorted runs are merged into one.
    /// - The merge writes a new copy of the live data before it deletes the old files, so the data
    ///   briefly takes up to about three times its live size.
    /// - With `rocksdb-enable-blob-separation`, blob files are not part of these bounds, and
    ///   universal compaction doesn't schedule compactions to collect their garbage. Trimmed records
    ///   in blob files keep taking space until merges rewrite the SST files that point to them. By
    ///   default, periodic compaction also rewrites SST files older than 30 days.
    ///
    /// ```toml
    /// [log-server.rocksdb-compaction]
    /// style = "universal"
    /// max-size-amplification-percent = 100
    /// ```
    ///
    /// Switching styles needs no migration. Takes effect on restart.
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rocksdb_compaction: Option<RocksDbCompaction>,

    /// # Max open files
    ///
    /// Sets the number of open files that can be used by the DB. You may need to
    /// increase this if your database has a large working set. Unset means
    /// files opened are always kept open.
    ///
    /// [default] is unset
    ///
    /// Since v1.7.7
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rocksdb_max_open_files: Option<NonZeroU32>,

    /// Disable RocksDB paranoid checks
    ///
    /// Since v1.7.0
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rocksdb_disable_paranoid_checks: bool,

    /// # Partition SST files by log ID
    ///
    /// Splits SST files by the log ID.
    ///
    /// [default] is true
    ///
    /// Since v1.7.7
    pub rocksdb_partition_sst_by_log: bool,

    /// # Partition SST files by loglet ID
    ///
    /// Splits SST files by the loglet ID. Enabling this option may reduce the cost of compaction
    /// and trimming but may increase the number of SST files. If the number of SST files became a
    /// concern, consider setting `rocksdb-max-open-files` to a reasonable value.
    ///
    /// This overrides `rocksdb-partition-sst-by-log` if both are enabled.
    ///
    /// [default] is false
    ///
    /// Since v1.7.7
    pub rocksdb_partition_sst_by_loglet: bool,

    /// Starts in read-only mode
    ///
    /// This is useful for testing, debugging, and development.
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_only: bool,

    /// [DANGEROUS] Starts in in-memory
    /// This is useful for testing, and development.
    ///
    /// Since v1.7.0
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub in_memory: bool,
}

impl LogServerOptions {
    pub fn apply_common(&mut self, common: &CommonOptions) {
        // Lz4 on every level, Zstd included: records are trimmed minutes after they're written, so
        // little stays in the bottommost level, and RocksDB never moves a file down into a level
        // with another compression. With Zstd there, every file reaching it would be rewritten.
        let lz4 = RocksDbCompressionType::Lz4;
        self.rocksdb.apply_common_with_default_compression(
            &common.rocksdb,
            RocksDbCompression {
                l0: lz4,
                middle: lz4,
                bottommost: lz4,
            },
        );
        if self.rocksdb_memory_budget.is_none() {
            self.rocksdb_memory_budget = Some(
                NonZeroByteCount::try_from(
                    ((common.rocksdb_total_memtables_size().as_u64() as f64
                        * self.rocksdb_memory_ratio as f64) as u64)
                        .max(MIN_ROCKSDB_MEMORY.as_u64()),
                )
                .unwrap(),
            );
        }
    }

    pub fn apply_background_work_budget(&mut self, budget: &BackgroundWorkBudget) {
        // for log-server, we only need the budget for compactions, not flushes
        // since flushes are internally capped. This is due to the nature of
        // this database (number of column families).
        if self.rocksdb_max_background_compactions.is_none() {
            self.rocksdb_max_background_compactions = Some(budget.max_background_compactions);
        }
    }

    pub fn rocksdb_max_background_compactions(&self) -> NonZeroU32 {
        self.rocksdb_max_background_compactions
            .unwrap_or(NonZeroU32::new(2).unwrap())
    }

    pub fn rocksdb_disable_wal(&self) -> bool {
        self.rocksdb_disable_wal
    }

    pub fn rocksdb_disable_wal_fsync(&self) -> bool {
        self.rocksdb_disable_wal_fsync
    }

    pub fn rocksdb_wal_bytes_per_sync(&self) -> Option<NonZeroByteCount> {
        self.rocksdb_wal_bytes_per_sync
    }

    pub fn rocksdb_max_sub_compactions(&self) -> u32 {
        if self.rocksdb_max_sub_compactions == 0 {
            1
        } else {
            self.rocksdb_max_sub_compactions
        }
    }

    pub fn rocksdb_memory_budget(&self) -> NonZeroByteCount {
        self.rocksdb_memory_budget
            .unwrap_or_else(|| {
                warn!(
                    "LogServer's rocksdb_memory_budget is not set, defaulting to {}",
                    MIN_ROCKSDB_MEMORY
                );
                MIN_ROCKSDB_MEMORY
            })
            .max(MIN_ROCKSDB_MEMORY)
    }

    /// Minimum value size for blob separation. Defaults to 512 KiB.
    pub fn rocksdb_blob_min_size(&self) -> NonZeroByteCount {
        self.rocksdb_blob_min_size.unwrap_or(NonZeroByteCount::new(
            NonZeroUsize::new(512 * 1024).unwrap(),
        ))
    }

    pub fn data_dir(&self) -> PathBuf {
        super::data_dir("log-store")
    }

    pub fn wal_dir(&self) -> PathBuf {
        self.rocksdb_wal_dir
            .clone()
            .unwrap_or_else(|| self.data_dir())
    }

    pub fn write_batch_commit_bytes(&self) -> usize {
        // let's decide on the absolute maximum batch size we'd like to accept
        let upper_bound = self.write_buffer_size();

        if let Some(user_limits) = self.write_batch_commit_bytes {
            // sanitize the user-provided limit to the write buffer size
            user_limits.as_usize().min(upper_bound)
        } else {
            // we come up with a reasonable default. That's 10% of the write buffer size
            // to put an upper bound over the ballooning per individual memtables to 10%
            // over its budget.
            self.write_buffer_size().div_ceil(10)
        }
    }

    /// Memory budget for the data service admission-control pool.
    ///
    /// Derived from memory available for write buffers, but clamped to at least `min_size` (the maximum
    /// accepted record/message size). Otherwise a low-memory configuration could size the pool
    /// below the largest valid append and reject it with `CapacityExceeded` before the writer
    /// ever sees it (see `BackPressureMode::Lossy`).
    pub fn data_service_memory_size(&self, min_size: NonZeroByteCount) -> NonZeroByteCount {
        self.rocksdb_memory_budget().max(min_size)
    }

    pub fn write_buffer_size(&self) -> usize {
        let all_memtables_memory = self.rocksdb_memory_budget().as_usize();
        let write_buffers = self.num_write_buffers() as usize;
        all_memtables_memory.div_ceil(write_buffers)
    }

    pub const fn min_write_buffer_number_to_merge(&self) -> u32 {
        WRITE_BUFFERS_TO_MERGE
    }

    pub fn num_write_buffers(&self) -> u32 {
        let all_memtables_memory = self.rocksdb_memory_budget().as_usize();
        // We want to have a minimum of 2 write buffers. If the sst file is too large,
        // we will sanitize it (make it smaller) to still meet this requirement.
        MIN_WRITE_BUFFERS.max(
            all_memtables_memory
                .div_ceil(self.max_file_size())
                .min(i32::MAX as usize) as u32,
        )
    }

    /// The configured compaction, leveled if unset. The log-server reads it once, when it opens
    /// its database: a change takes a restart.
    pub fn rocksdb_compaction(&self) -> RocksDbCompaction {
        self.rocksdb_compaction.unwrap_or_default()
    }

    /// Number of L0 files (leveled compaction) or sorted runs (universal compaction) that
    /// triggers a compaction of the data column family, for a database opened with `compaction`.
    pub fn level_zero_file_num_compaction_trigger(&self, compaction: &RocksDbCompaction) -> u32 {
        compaction
            .compaction_trigger(self.rocksdb_l0_num_compaction_trigger)
            .get()
            .min(i32::MAX as u32)
    }

    pub fn max_bytes_for_level_base(&self, compaction: &RocksDbCompaction) -> usize {
        if self.rocksdb_enable_blob_separation {
            // See performance tuning remarks https://github.com/facebook/rocksdb/wiki/BlobDB#performance-tuning
            self.target_file_size_base().saturating_mul(10)
        } else {
            self.write_buffer_size()
                .saturating_mul(self.min_write_buffer_number_to_merge() as usize)
                .saturating_mul(self.level_zero_file_num_compaction_trigger(compaction) as usize)
        }
    }

    pub fn target_file_size_base(&self) -> usize {
        // Set the target file within the range of acceptable values
        if self.rocksdb_enable_blob_separation {
            // Note: If blob-separation is enabled, the target file size in > L0 should
            // be much smaller than L0 since most of of the data will be keys and value
            // references. This makes compactions cheaper and more concurrent.
            //
            // todo(asoli): Consider making this configurable if needed.
            MIN_FILE_SIZE
        } else {
            self.write_buffer_size().max(self.max_file_size())
        }
    }

    pub fn max_compaction_bytes(&self) -> usize {
        self.target_file_size_base()
            .saturating_mul(COMPACTION_BYTES_MULTIPLIER as usize)
    }

    pub fn max_wal_total_size(&self) -> usize {
        const SAFETY_MULTIPLIER: usize = 8;
        self.write_buffer_size()
            .saturating_mul(self.num_write_buffers() as usize)
            .saturating_mul(SAFETY_MULTIPLIER)
    }

    pub fn max_file_size(&self) -> usize {
        MIN_FILE_SIZE.max(self.rocksdb_max_file_size.as_usize())
    }
}

impl Default for LogServerOptions {
    fn default() -> Self {
        Self {
            read_only: false,
            rocksdb: RocksDbOptions::default(),
            in_memory: false,
            // set by apply_common in runtime
            rocksdb_memory_budget: None,
            rocksdb_memory_ratio: 0.5,
            rocksdb_max_sub_compactions: 1,
            rocksdb_wal_dir: None,
            rocksdb_disable_wal: false,
            rocksdb_disable_wal_fsync: false,
            rocksdb_wal_bytes_per_sync: None,
            rocksdb_disable_paranoid_checks: false,
            rocksdb_enable_blob_separation: false,
            rocksdb_blob_min_size: None,
            rocksdb_disable_blob_compression: false,
            rocksdb_max_background_compactions: None,
            write_batch_commit_bytes: None,
            write_batch_commit_count: None,
            rocksdb_max_file_size: NonZeroByteCount::new(
                NonZeroUsize::new(128 * 1024 * 1024).unwrap(),
            ),
            rocksdb_writable_file_max_buffer_size: NonZeroByteCount::new(
                NonZeroUsize::new(1024 * 1024).unwrap(),
            ),
            rocksdb_l0_num_compaction_trigger: NonZeroU32::new(8).unwrap(),
            rocksdb_compaction: None,
            rocksdb_max_open_files: None,
            rocksdb_partition_sst_by_log: true,
            rocksdb_partition_sst_by_loglet: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_rocksdb_sizing_limits() {
        let mut options = LogServerOptions {
            rocksdb_memory_budget: Some(NonZeroByteCount::new(NonZeroUsize::MIN)),
            rocksdb_l0_num_compaction_trigger: NonZeroU32::MAX,
            ..Default::default()
        };

        assert_eq!(options.rocksdb_memory_budget(), MIN_ROCKSDB_MEMORY);
        assert_eq!(
            options.level_zero_file_num_compaction_trigger(&RocksDbCompaction::Level),
            i32::MAX as u32
        );

        options.rocksdb_memory_budget = Some(NonZeroByteCount::new(NonZeroUsize::MAX));
        assert_eq!(options.num_write_buffers(), i32::MAX as u32);

        options.rocksdb_max_file_size = NonZeroByteCount::new(NonZeroUsize::MAX);
        assert_eq!(options.max_compaction_bytes(), usize::MAX);
        assert_eq!(options.max_wal_total_size(), usize::MAX);
    }
}
