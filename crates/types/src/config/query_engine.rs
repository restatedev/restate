// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use serde::{Deserialize, Serialize};
use serde_with::serde_as;

use restate_util_bytecount::NonZeroByteCount;
use restate_util_time::NonZeroFriendlyDuration;

use crate::config::throttling::ThrottlingOptions;

/// # Storage query engine options
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(rename = "QueryEngineOptions"))]
#[cfg_attr(feature = "schemars", schemars(default))]
#[serde(rename_all = "kebab-case")]
pub struct QueryEngineOptions {
    /// # Memory size limit
    ///
    /// The total memory in bytes that can be used to preform sql queries
    #[cfg_attr(feature = "schemars", schemars(with = "NonZeroByteCount"))]
    #[serde_as(as = "NonZeroByteCount")]
    pub memory_size: NonZeroUsize,

    /// # Temp folder to use for spill
    ///
    /// The path to spill to
    pub tmp_dir: Option<String>,

    /// # Default query parallelism
    ///
    /// The degree of parallelism to use for query execution (Defaults to the number of available cores).
    query_parallelism: Option<NonZeroUsize>,

    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    pub datafusion_options: HashMap<String, String>,

    /// # Query rate limiting
    ///
    /// Per-node rate limiting options for datafusion query execution. When exceeded,
    /// the query will fail with TOO_MANY_REQUESTS. If unset, no rate limiting is applied.
    ///
    /// Since v1.7.1
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_limiting: Option<ThrottlingOptions>,

    /// # Batch compression
    ///
    /// Compression of the record batches that the experimental query engine V2 sends from one
    /// node to another: `none`, `lz4` or `zstd`. A node compresses the batches it sends and
    /// reads batches compressed either way, so nodes with different settings can talk to each
    /// other. Lz4 uses little CPU; Zstd sends fewer bytes at a higher CPU cost.
    ///
    /// Batches a node sends to itself are never compressed. Nor are any batches while
    /// `networking.disable-compression` is `false`, since the connection compresses them
    /// already.
    ///
    /// Default: `none`
    ///
    /// Applies to the query tasks installed after a change.
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "is_default_batch_compression")]
    pub batch_compression: QueryBatchCompression,

    /// # Task request timeout
    ///
    /// How long the experimental query engine V2 waits for each reply from a node that
    /// runs part of a query: to installing that part, to starting it, to each request for
    /// its next batch of rows, and to closing it. A reply that takes longer fails the
    /// query. A part that sends its first rows only after reading its whole input, such
    /// as a sort or an aggregate over a large table, needs this to cover that read.
    ///
    /// A node applies its own setting to the requests it sends. Takes effect for the next
    /// request, also in running queries.
    ///
    /// Default: 10 minutes
    ///
    /// Since v1.8.2
    #[cfg_attr(feature = "schemars", schemars(skip))]
    pub task_request_timeout: NonZeroFriendlyDuration,

    /// # Index catalog refresh interval
    ///
    /// How often an admin node checks the state of the indexes and statistics, from
    /// `restate.cluster.registry`. The `/version` endpoint reports the result: for
    /// example, `query_engine.stats_tables` turns false when a partition's leader,
    /// which statistics reads go to, answers with its store open and lacks a
    /// complete status gauge, for instance before the partition has fully
    /// migrated to vqueues, and true again once no such leader is left. Partitions without a known
    /// leader, and leaders that are down, don't answer or have no open store, don't
    /// count.
    /// A check that fails as a whole, or takes longer than this interval, keeps
    /// the last result and is retried sooner: after 5 seconds, then twice as
    /// long each time, up to this interval. Without `experimental-enable-indexes`,
    /// nothing is checked and the result is `false`.
    ///
    /// Default: 1 minute
    ///
    /// Since v1.8.2
    pub index_catalog_refresh_interval: NonZeroFriendlyDuration,

    /// # Disable index reads
    ///
    /// Turns off the V2 planner's index reads on this node: queries scan, and look
    /// up rows by key, instead of reading the entry indexes. The indexes stay
    /// built and maintained, so turning this off again uses them right away. Meant
    /// as an emergency switch, for example for a bug in an index read. Only
    /// meaningful with `experimental-enable-indexes`; the statistics tables are not
    /// affected.
    ///
    /// Takes effect for the next query planned on this node, also in existing
    /// sessions.
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub disable_index_reads: bool,

    /// # Disable dynamic filters
    ///
    /// Turns off the dynamic filters of query engine V2's partition reads on this
    /// node: conditions a query finds while it runs, such as the keys a join's
    /// build side holds, which the reads below the join use to drop rows early, or
    /// to read those keys alone. Joins then read their other side as before. Meant
    /// as an emergency switch, for example for a bug in a filtered read. V1 and
    /// DataFusion's own use of dynamic filters inside its operators are not
    /// affected; `datafusion.optimizer.enable_dynamic_filter_pushdown` in
    /// `datafusion-options` turns those off, at the node's next start.
    ///
    /// Takes effect for the next query planned on this node, also in existing
    /// sessions. A query follows the setting of the node that planned it, as
    /// it was when the query started, including its reads on other nodes.
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    pub disable_dynamic_filters: bool,

    /// # Disable key-pinned scans
    ///
    /// By default, query engine V2 reads a table's rows of the exact partition
    /// keys a query's conditions pin directly, instead of an index: one scope's
    /// rows (`scope = 'tenant-1'`), or one unscoped virtual object's
    /// (`scope IS NULL AND target_service_key = 'alice'`). Those rows are stored
    /// together, so reading them is usually faster than walking an index over
    /// the whole partition, even for a page of the newest rows. Turn this off
    /// where one scope or object holds so many rows that reading them all costs
    /// more than the index's page.
    ///
    /// Takes effect for the next query planned on this node, also in existing
    /// sessions. A query follows the setting of the node that planned it.
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    pub disable_key_pinned_scans: bool,

    /// # Max index read share
    ///
    /// The largest share of an index, by RocksDB's estimate of its bytes, that a
    /// V2 read fetching the row of every key it spans reads through the index;
    /// a partition where the read spans more scans the table instead. For
    /// example, `count(status)` of the invocations created since a time reads
    /// `entry_by_created/1`'s keys since then and fetches each one's status by
    /// key, a random read, where a scan reads every status in order: past
    /// some share of the index, fetching costs more than scanning. `1.0` never
    /// scans instead; `0.0` always does.
    ///
    /// Takes effect for the next query planned on this node, also in existing
    /// sessions. A query follows the setting of the node that planned it.
    ///
    /// Default: 0.125
    ///
    /// Since v1.8.2
    #[serde(
        default = "default_max_index_read_share",
        skip_serializing_if = "is_default_max_index_read_share"
    )]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    pub max_index_read_share: f32,

    /// # Disable sorted index fetches
    ///
    /// By default, a V2 read of an index that fetches the row of every key it
    /// spans, such as `count(status)` of the invocations created since a time,
    /// collects a batch of the keys and fetches their rows sorted by the rows'
    /// own keys, rather than in the index's order. Rows stored near each other
    /// share a storage block, so the batch reads each block once where the
    /// index's order would read about one block per row. Each read's batch
    /// holds up to 1/64 of `memory-size`. Meant as an emergency switch, for
    /// example for a bug in the sorted fetch: reads then fetch in the index's
    /// order.
    ///
    /// Takes effect for the next query planned on this node, also in existing
    /// sessions. A query follows the setting of the node that planned it.
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    pub disable_sorted_index_fetches: bool,
}

fn default_max_index_read_share() -> f32 {
    0.125
}

fn is_default_max_index_read_share(share: &f32) -> bool {
    *share == default_max_index_read_share()
}

fn is_default_batch_compression(compression: &QueryBatchCompression) -> bool {
    *compression == QueryBatchCompression::default()
}

/// # Query batch compression
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "kebab-case")]
pub enum QueryBatchCompression {
    /// No compression.
    #[default]
    None,
    /// LZ4: fast, with a moderate compression ratio.
    Lz4,
    /// Zstandard: slower, with a higher compression ratio.
    Zstd,
}

impl QueryEngineOptions {
    pub fn query_parallelism(&self) -> Option<usize> {
        self.query_parallelism.map(Into::into)
    }
}

impl Default for QueryEngineOptions {
    fn default() -> Self {
        #[allow(deprecated)]
        Self {
            memory_size: NonZeroUsize::new(1024 * 1024 * 1024).unwrap(), // 1GiB
            tmp_dir: None,
            query_parallelism: None,
            datafusion_options: HashMap::new(),
            rate_limiting: None,
            batch_compression: QueryBatchCompression::default(),
            task_request_timeout: NonZeroFriendlyDuration::from_secs_unchecked(600),
            index_catalog_refresh_interval: NonZeroFriendlyDuration::from_secs_unchecked(60),
            disable_index_reads: false,
            disable_dynamic_filters: false,
            disable_key_pinned_scans: false,
            max_index_read_share: default_max_index_read_share(),
            disable_sorted_index_fetches: false,
        }
    }
}
