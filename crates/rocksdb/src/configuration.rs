// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::NonZeroU32;

use rocksdb::{BlockBasedOptions, WriteBufferManager};

use restate_types::config::{
    RocksDbCompaction, RocksDbCompressionType, RocksDbLogLevel, RocksDbOptions, StatisticsLevel,
};

use crate::logging::LoggingEventListener;
use crate::{DbEnv, DbName, OpenMode, RocksAccess};

/// A trait for customizing database options when it's being opened and enables live reaction to
/// configuration changes.
pub trait DbConfigurator {
    fn get_db_open_mode(&self) -> OpenMode {
        OpenMode::ReadWrite
    }

    /// Builds options using supplied resources where present. Missing resources
    /// leave this configurator's choices and native defaults in control.
    fn get_db_options(&self, db_name: &DbName, env: &DbEnv) -> rocksdb::Options;

    fn apply_db_opts_from_config(
        &self,
        db_options: &mut rocksdb::Options,
        config: &RocksDbOptions,
    ) {
        if !config.rocksdb_disable_statistics() {
            db_options.enable_statistics();
            db_options
                .set_statistics_level(convert_statistics_level(config.rocksdb_statistics_level()));
        }

        db_options.set_compaction_readahead_size(config.rocksdb_compaction_readahead_size().get());

        // Use Direct I/O for reads, do not use OS page cache to cache compressed blocks.
        db_options.set_use_direct_reads(!config.rocksdb_disable_direct_io_for_reads());
        db_options.set_use_direct_io_for_flush_and_compaction(
            !config.rocksdb_disable_direct_io_for_flush_and_compaction(),
        );
        db_options.set_use_direct_io_for_compaction_reads(
            !config.rocksdb_disable_direct_io_for_compaction_reads(),
        );

        // Configure info logs
        db_options.set_keep_log_file_num(config.rocksdb_log_keep_file_num());
        db_options.set_max_log_file_size(config.rocksdb_log_max_file_size().as_usize());
        db_options.set_log_level(convert_log_level(config.rocksdb_log_level()));
    }

    /// Called when configuration is updated.
    fn note_config_update(&self, _db: &RocksAccess) {}
}

pub fn create_empty_db_options(db_name: DbName) -> rocksdb::Options {
    let mut db_options = rocksdb::Options::default();
    db_options.add_event_listener(LoggingEventListener::new(db_name));
    db_options
}

pub fn create_default_db_options(env: &DbEnv, db_name: &DbName) -> rocksdb::Options {
    let mut db_options = rocksdb::Options::default();
    if let Some(native_env) = &env.native_env {
        db_options.set_env(native_env);
    }
    if let Some(limiter) = &env.rate_limiter {
        db_options.set_shared_ratelimiter(limiter);
    }
    db_options.create_if_missing(true);
    db_options.create_missing_column_families(true);
    if let Some(write_buffer_manager) = &env.write_buffer_manager {
        db_options.set_write_buffer_manager(write_buffer_manager);
    }
    db_options.set_avoid_unnecessary_blocking_io(true);
    // Let rocksdb decide for level sizes.
    db_options.set_level_compaction_dynamic_level_bytes(true);
    //
    // [Not important setting, consider removing], allows to shard compressed
    // block cache to up to 64 shards in memory.
    //
    db_options.set_table_cache_num_shard_bits(6);

    // Speed up database open, useful for large databases and slow disk.
    db_options.set_skip_stats_update_on_db_open(true);

    // Disable WAL archiving.
    // the following two options has to be both 0 to disable WAL log archive.
    db_options.set_wal_size_limit_mb(0);
    db_options.set_wal_ttl_seconds(0);

    db_options.add_event_listener(LoggingEventListener::new(db_name.clone()));

    db_options
}

pub fn create_default_block_options(
    opts: &RocksDbOptions,
    block_cache: Option<&rocksdb::Cache>,
) -> rocksdb::BlockBasedOptions {
    // bloom filters and block cache.
    //
    let mut block_opts = BlockBasedOptions::default();
    block_opts.set_bloom_filter(10.0, true);
    // use the latest Rocksdb table format.
    // https://github.com/facebook/rocksdb/blob/56359da69132d769e97f0a7cc89681d3500e166d/include/rocksdb/table.h#L571
    block_opts.set_format_version(6);
    block_opts.set_optimize_filters_for_memory(true);
    block_opts.set_index_block_restart_interval(4);
    block_opts.set_cache_index_and_filter_blocks(true);
    block_opts.set_pin_l0_filter_and_index_blocks_in_cache(true);
    block_opts.set_block_size(opts.rocksdb_block_size().get());

    if let Some(block_cache) = block_cache {
        block_opts.set_block_cache(block_cache);
    }
    block_opts
}

pub fn create_default_cf_options(
    write_buffer_manager: Option<&WriteBufferManager>,
) -> rocksdb::Options {
    let mut cf_options = rocksdb::Options::default();
    // write buffer
    if let Some(write_buffer_manager) = write_buffer_manager {
        cf_options.set_write_buffer_manager(write_buffer_manager);
    }
    cf_options.set_avoid_unnecessary_blocking_io(true);
    cf_options.set_optimize_filters_for_hits(true);

    cf_options
}

/// A trait for customizing the column family option when it's being opened.
///
/// A blanked implementation exists for `Fn(rocksdb::Options) -> rocksdb::Options + Send + Sync`
/// to allow easy default -> custom_options transformation.
///
/// The environment is the same bundle selected at database open, including for
/// subsequent column family creation and import. Resources may be absent.
pub trait CfConfigurator {
    fn get_cf_options(&self, db_name: &DbName, cf_name: &str, env: &DbEnv) -> rocksdb::Options;
}

/// Sets the background flush and compaction concurrency for a database.
///
/// We intentionally use the deprecated `set_max_background_flushes` and
/// `set_max_background_compactions` instead of the combined `set_max_background_jobs` to get
/// precise control over how many slots are allocated to flushes vs compactions. When either of
/// these deprecated options is set, RocksDB ignores `max_background_jobs` for the split
/// calculation and uses the explicit values directly.
pub fn set_background_work_budget(
    db_options: &mut rocksdb::Options,
    max_background_flushes: NonZeroU32,
    max_background_compactions: NonZeroU32,
) {
    #[allow(deprecated)]
    {
        db_options.set_max_background_flushes(max_background_flushes.get() as i32);
        db_options.set_max_background_compactions(max_background_compactions.get() as i32);
    }
}

pub fn convert_statistics_level(input: StatisticsLevel) -> rocksdb::statistics::StatsLevel {
    use rocksdb::statistics::StatsLevel;
    match input {
        StatisticsLevel::DisableAll => StatsLevel::DisableAll,
        StatisticsLevel::ExceptHistogramOrTimers => StatsLevel::ExceptHistogramOrTimers,
        StatisticsLevel::ExceptTimers => StatsLevel::ExceptTimers,
        StatisticsLevel::ExceptDetailedTimers => StatsLevel::ExceptDetailedTimers,
        StatisticsLevel::ExceptTimeForMutex => StatsLevel::ExceptTimeForMutex,
        StatisticsLevel::All => StatsLevel::All,
    }
}

pub fn convert_log_level(input: RocksDbLogLevel) -> rocksdb::LogLevel {
    use rocksdb::LogLevel;
    match input {
        RocksDbLogLevel::Debug => LogLevel::Debug,
        RocksDbLogLevel::Error => LogLevel::Error,
        RocksDbLogLevel::Fatal => LogLevel::Fatal,
        RocksDbLogLevel::Header => LogLevel::Header,
        RocksDbLogLevel::Info => LogLevel::Info,
        RocksDbLogLevel::Warn => LogLevel::Warn,
    }
}

fn convert_compression(input: RocksDbCompressionType) -> rocksdb::DBCompressionType {
    match input {
        RocksDbCompressionType::None => rocksdb::DBCompressionType::None,
        RocksDbCompressionType::Lz4 => rocksdb::DBCompressionType::Lz4,
        RocksDbCompressionType::Zstd => rocksdb::DBCompressionType::Zstd,
    }
}

/// Sets the SST compression of every level from `rocksdb-compression`. RocksDB repeats the last
/// entry of the per-level list for every level below it, and the bottommost setting takes
/// precedence for the last level that holds data.
pub fn set_compression(cf_options: &mut rocksdb::Options, opts: &RocksDbOptions) {
    let compression = opts.rocksdb_compression();
    cf_options.set_compression_per_level(&[
        convert_compression(compression.l0),
        convert_compression(compression.middle),
    ]);
    cf_options.set_bottommost_compression_type(convert_compression(compression.bottommost));
}

/// Sets the compaction style and, for universal compaction, its options. The compaction trigger,
/// `level0_file_num_compaction_trigger`, is left to the caller: see
/// [`RocksDbCompaction::compaction_trigger`]. Later updates of the trigger must use the same
/// `compaction`, as RocksDB rejects a trigger above the `max_read_amp` set here.
///
/// Keep the number of levels the same for both styles. Universal compaction then opens a database
/// written with leveled compaction without a migration, every non-empty level becoming one sorted
/// run, and the other way round.
pub fn set_compaction(cf_options: &mut rocksdb::Options, compaction: &RocksDbCompaction) {
    match compaction {
        RocksDbCompaction::Level => {
            cf_options.set_compaction_style(rocksdb::DBCompactionStyle::Level);
        }
        RocksDbCompaction::Universal(universal) => {
            let to_c_int = |v: u32| i32::try_from(v).unwrap_or(i32::MAX);
            let mut options = rocksdb::UniversalCompactOptions::default();
            options.set_size_ratio(to_c_int(universal.size_ratio));
            options.set_min_merge_width(to_c_int(universal.effective_min_merge_width()));
            if let Some(max_merge_width) = universal.effective_max_merge_width() {
                options.set_max_merge_width(to_c_int(max_merge_width));
            }
            options.set_max_size_amplification_percent(to_c_int(
                universal.max_size_amplification_percent,
            ));
            options.set_allow_trivial_move(universal.allow_trivial_move);
            if let Some(max_read_amp) = universal.effective_max_read_amp() {
                options.set_max_read_amp(to_c_int(max_read_amp));
            }
            cf_options.set_compaction_style(rocksdb::DBCompactionStyle::Universal);
            cf_options.set_universal_compaction_options(&options);
        }
    }
}
