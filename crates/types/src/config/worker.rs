// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::{NonZero, NonZeroU8, NonZeroU32, NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use tracing::warn;

use restate_serde_util::SerdeableHeaderHashMap;
use restate_util_bytecount::{ByteCount, NonZeroByteCount};
use restate_util_time::{FriendlyDuration, NonZeroFriendlyDuration};

use super::{
    BackgroundWorkBudget, CommonOptions, DEFAULT_MESSAGE_SIZE_LIMIT, NetworkingOptions,
    ObjectStoreOptions, RocksDbCompaction, RocksDbOptions, SelfProposerCongestionControl,
};
use crate::config::throttling::ThrottlingOptions;
use crate::config::{
    AwsLambdaOptions, DeprecatedAwsLambdaOptions, DeprecatedHttpOptions, GcpFederationOptions,
    HttpOptions, IngestionOptions,
};
use crate::identifiers::PartitionId;
use crate::net::connect_opts::RECORD_SIZE_OVERHEAD;
use crate::retries::RetryPolicy;

/// Object stores require parts of a multipart upload to be at least this large, except the last.
const MIN_MULTIPART_UPLOAD_PART_SIZE: usize = 5 * 1024 * 1024;
/// Default part size for snapshot uploads.
const DEFAULT_UPLOAD_PART_SIZE: usize = 32 * 1024 * 1024;
/// The largest object that S3 accepts in a single PUT request.
const MAX_OBJECT_STORE_SINGLE_PUT_SIZE: u64 = 5 * 1024 * 1024 * 1024;

const MIN_ROCKSDB_MEMORY: NonZeroByteCount =
    NonZeroByteCount::new(NonZeroUsize::new(32 * 1024 * 1024).unwrap());

/// Room the invoker accepts on top of the configured message size limit for the service
/// protocol framing around a payload, so that a payload of the configured size still fits.
///
/// Carved out of [`RECORD_SIZE_OVERHEAD`]: the rest of it is left for the envelope that turns an
/// accepted message into a Bifrost record, so that the record stays within the record size limit.
const SERVICE_PROTOCOL_FRAMING_OVERHEAD: usize = RECORD_SIZE_OVERHEAD.div_ceil(2);
const _: () = assert!(SERVICE_PROTOCOL_FRAMING_OVERHEAD < RECORD_SIZE_OVERHEAD);

const X_RESTATE_CLUSTER_NAME: http::HeaderName =
    http::HeaderName::from_static("x-restate-cluster-name");

// Max successive merges are disabled by default to reduce the CPU during
// writes/flushes.
const DEFAULT_MAX_SUCCESSIVE_MERGES: u16 = 0;

/// # Worker options
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(rename = "WorkerOptions", default))]
#[serde(rename_all = "kebab-case")]
#[builder(default)]
pub struct WorkerOptions {
    /// # Internal queue for partition processor communication
    internal_queue_length: NonZeroUsize,

    /// # Num timers in memory limit
    ///
    /// The number of timers in memory limit is used to bound the amount of timers loaded in memory. If this limit is set, when exceeding it, the timers farther in the future will be spilled to disk.
    num_timers_in_memory_limit: Option<NonZeroUsize>,

    /// # Cleanup interval
    ///
    /// In order to clean up completed invocations, that is invocations invoked with an idempotency id, or workflows,
    /// Restate periodically scans among the completed invocations to check whether they need to be removed or not.
    /// This interval sets the scan interval of the cleanup procedure. Default: 1 hour.
    cleanup_interval: NonZeroFriendlyDuration,

    /// Deprecated since v1.8.2 and ignored: the self-proposer congestion control paces the
    /// cleanup procedure. Its `background-share` sets the purges kept in flight per partition.
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cleanup_max_in_flight_purges: Option<NonZeroU32>,

    pub storage: StorageOptions,

    /// # Disable scheduler
    ///
    /// Prevents this worker from scheduling VQueue entries.
    ///
    /// Since v1.7.5
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub disable_scheduler: bool,

    pub invoker: InvokerOptions,

    /// # Maximum command batch size (count) for partition processors
    ///
    /// The maximum number of Bifrost log records a partition processor will process opportunistically
    /// in a single batch. The larger this value is, the higher the throughput and latency are.
    max_command_batch_size: NonZeroUsize,

    /// # Maximum command batch size (in bytes) for partition processors
    ///
    /// Caps the size of the write batch a partition processor commits to its partition store for
    /// the Bifrost log records it processes opportunistically in a single iteration. Applying a
    /// record usually writes more than the record's own size. A batch can exceed this limit by
    /// what its last record writes beyond its own size, or when a single record writes more than
    /// the limit. This works in conjunction with `max-command-batch-size` which caps the number of
    /// records. The processor will process the batch when whichever limit is hit first.
    ///
    /// Background migrations, such as backfilling query indexes and statistics, keep the writes of
    /// each slice within the same budget (see `worker.storage.background-migrations-max-slice-entries`).
    ///
    /// Default: 1 MiB
    ///
    /// Since v1.7.1
    pub max_command_batch_bytes: NonZeroByteCount,

    /// # Quantized action size
    ///
    /// If set, partition leaders emit the `restate.usage.leader_quantized_action_count.total`
    /// metric, where a journal entry accounts for `max(1, ceil(entry size / quantized-action-size))`
    /// quantized actions. Changes take effect when a partition processor becomes leader.
    ///
    /// Default: unset (metric disabled)
    ///
    /// Since v1.8.1
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    quantized_action_size: Option<NonZeroByteCount>,

    /// # Hot key threshold
    ///
    /// If set, partition leaders emit the `restate.usage.leader_hot_key_count.total` metric,
    /// counting the partition keys whose journal entries reach this many actions within a
    /// one-minute window. Entries count as quantized actions if `quantized-action-size` is set,
    /// and as one action otherwise. A partition key that stays hot counts once per window.
    /// Changes take effect when a partition processor becomes leader.
    ///
    /// Default: unset (metric disabled)
    ///
    /// Since v1.8.2
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hot_key_threshold: Option<NonZeroU64>,

    /// # Snapshots
    ///
    /// Snapshots provide a mechanism for safely trimming the log and efficient bootstrapping of new
    /// worker nodes.
    #[serde(default)]
    pub snapshots: SnapshotsOptions,

    /// # Durability mode
    ///
    /// Every partition store is backed up by a durable log that is used to recover the state of
    /// the partition on restart or failover. The durability mode defines the criteria used
    /// to determine whether a partition is considered fully durable or not at a given point in the
    /// log history. Once a partition is fully durable, its backing log is allowed to be trimmed to
    /// the durability point.
    ///
    /// This helps keeping the log's disk usage under control but it forces nodes that need to restore
    /// the state of the partition to fetch a snapshot of that partition that covers the changes up to
    /// and including the "durability point".
    ///
    /// Since v1.4.2 (not compatible with earlier versions)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub durability_mode: Option<DurabilityMode>,
    /// # Delayed log trimming
    ///
    /// Log trimming normally happens immediately after the partition becomes fully durable. A
    /// partition is considered fully durable when one of the following conditions is met:
    ///
    /// 1. The partition has been fully replicated and flushed to all nodes in its replica-set.
    /// 2. The partition has been snapshotted into the snapshot repository.
    ///
    /// The delay interval is the time that Restate will wait before trimming the log _after_ the
    /// durability condition is met. It's useful to set this to a non-zero duration if you want to
    /// cover the time needed for the snapshot repository (i.e. S3) to replicate the snapshot
    /// across regions (typically a few seconds, but can be longer. Check S3's guidelines and
    /// cross-region replication SLA for more information).
    #[serde(default, skip_serializing_if = "FriendlyDuration::is_zero")]
    trim_delay_interval: FriendlyDuration,

    /// # Worker Shuffle Options
    ///
    /// Settings for the shared ingestion client used by all workers to
    /// manage record ingestion across partitions (shuffle).
    pub shuffle: IngestionOptions,

    /// Memory limit for incoming partition data service messages (Ingestion).
    ///
    /// Default is 256 MiB.
    pub data_service_memory_limit: NonZeroByteCount,

    /// # Rule book poll interval
    ///
    /// How often each node's `RuleBookCache` polls the metadata store
    /// for rule-book updates. The cache also receives push-style
    /// notifications when partition processors apply
    /// `Command::UpsertRuleBook` from Bifrost, so this poll interval
    /// is mainly a fallback for cross-node propagation when no
    /// partition leader has yet observed the change. Default: 30 s.
    /// *Since v1.7.0*
    pub rule_book_poll_interval: NonZeroFriendlyDuration,

    /// Create a database per partition
    ///
    /// This asks the node to create a database per partition. Enabling this is only
    /// effective for fresh empty nodes. If this was enabled on a node that already has
    /// the single db layout, the node will continue to use the single db layout.
    ///
    /// It's possible in future versions (>=v1.8.0+) to include automatic migration
    /// facility when enabling this option on a legacy node.
    /// *Since v1.7.0*
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub use_multi_db_layout: bool,

    /// # Self-proposal queue memory limit
    ///
    /// The amount of memory a partition leader may use to buffer commands it proposes to its
    /// own log (timers, invoker effects, RPCs, etc.) before pushing back on their producers.
    /// Larger values improve append batching and throughput at the cost of memory usage and
    /// commit tail latency. The limit applies to each partition individually.
    ///
    /// Default: 64 MiB
    ///
    /// Since v1.7.3
    #[cfg_attr(feature = "schemars", schemars(skip))]
    pub self_proposal_queue_memory_limit: NonZeroByteCount,

    /// # Self-proposer congestion control
    ///
    /// Limits how many records a partition leader keeps in flight, i.e. proposed to its own log
    /// but not yet applied. Changes take effect when a partition processor becomes leader.
    ///
    /// Default: a static limit of 500 records
    ///
    /// Since v1.8.2
    #[serde(
        default,
        skip_serializing_if = "SelfProposerCongestionControl::is_default"
    )]
    pub self_proposer_congestion_control: SelfProposerCongestionControl,

    /// # VQueue metadata cache size
    ///
    /// The target number of VQueue metadata entries to cache per partition. Each entry uses
    /// approximately 300 bytes. Active VQueues remain cached even when this target is exceeded.
    ///
    /// Default: 32,000 (approximately 9 MiB per partition)
    ///
    /// Since v1.8.0
    #[serde(
        default = "serde_helpers::vqueue_metadata_cache_size_default",
        skip_serializing_if = "serde_helpers::is_vqueue_metadata_cache_default"
    )]
    vqueue_metadata_cache_size: u32,
}

impl WorkerOptions {
    /// set networking-derived values if they are not configured to reduce verbose configurations
    pub fn set_derived_values(&mut self, common: &CommonOptions, opts: &NetworkingOptions) {
        self.invoker.merge(common, opts);
        if self.cleanup_max_in_flight_purges.is_some() {
            warn!(
                "'worker.cleanup-max-in-flight-purges' is deprecated and ignored. The cleanup \
                 is now paced by 'worker.self-proposer-congestion-control', whose \
                 'background-share' sets the purges kept in flight per partition."
            );
        }
    }

    pub fn internal_queue_length(&self) -> usize {
        self.internal_queue_length.into()
    }

    pub fn max_command_batch_size(&self) -> usize {
        self.max_command_batch_size.into()
    }

    pub fn num_timers_in_memory_limit(&self) -> Option<usize> {
        self.num_timers_in_memory_limit.map(Into::into)
    }

    pub fn cleanup_interval(&self) -> Duration {
        self.cleanup_interval.into()
    }

    pub fn quantized_action_size(&self) -> Option<NonZeroByteCount> {
        self.quantized_action_size
    }

    pub fn hot_key_threshold(&self) -> Option<NonZeroU64> {
        self.hot_key_threshold
    }

    pub fn trim_delay_interval(&self) -> Duration {
        self.trim_delay_interval.into()
    }

    pub const fn vqueue_metadata_cache_capacity(&self) -> usize {
        self.vqueue_metadata_cache_size as usize
    }
}

impl Default for WorkerOptions {
    fn default() -> Self {
        Self {
            internal_queue_length: NonZeroUsize::new(1000).expect("Non zero number"),
            num_timers_in_memory_limit: None,
            cleanup_interval: NonZeroFriendlyDuration::from_secs_unchecked(60 * 60),
            cleanup_max_in_flight_purges: None,
            storage: StorageOptions::default(),
            disable_scheduler: false,
            invoker: Default::default(),
            max_command_batch_size: NonZeroUsize::new(32).expect("Non zero number"),
            max_command_batch_bytes: NonZeroByteCount::new(NonZeroUsize::new(1024 * 1024).unwrap()),
            quantized_action_size: None,
            hot_key_threshold: None,
            snapshots: SnapshotsOptions::default(),
            // 10 minutes delayed trimming by default to give time for followers to catch up
            // to the new durable LSN before observing the trim gap.
            trim_delay_interval: FriendlyDuration::from_secs(10 * 60),
            durability_mode: None,
            shuffle: IngestionOptions {
                inflight_memory_budget: NonZeroByteCount::new(
                    NonZeroUsize::new(10 * 1024 * 1024).expect("non zero"),
                ), // 10 MiB
                connection_retry_policy: RetryPolicy::exponential(
                    Duration::from_millis(250),
                    2.0,
                    None,
                    Some(Duration::from_secs(3)),
                ),
                request_batch_size: NonZeroByteCount::new(
                    NonZeroUsize::new(50 * 1024).expect("non zero"),
                ),
            },
            data_service_memory_limit: NonZeroByteCount::new(
                NonZeroUsize::new(256 * 1024 * 1024).unwrap(),
            ),
            rule_book_poll_interval: NonZeroFriendlyDuration::from_secs_unchecked(30),
            use_multi_db_layout: false,
            self_proposal_queue_memory_limit: NonZeroByteCount::new(
                NonZeroUsize::new(64 * 1024 * 1024).expect("non zero"),
            ),
            vqueue_metadata_cache_size: serde_helpers::vqueue_metadata_cache_size_default(),
            self_proposer_congestion_control: SelfProposerCongestionControl::default(),
        }
    }
}

#[serde_as]
#[derive(Debug, Clone, Copy, PartialEq, Eq, derive_more::Display, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "kebab-case")]
pub enum DurabilityMode {
    /// This disables durability tracking and trimming completely.
    ///
    /// Trims and snapshots are still possible if performed manually or by an external
    /// component.
    None,

    /// In this mode, a partition is considered durable when its state can be restored from
    /// any of members of the replica-set as well as the latest snapshot.
    ///
    /// In other words, do not trim unless **all** replicas cover this Lsn, **and** the snapshot.
    ///
    /// [requires snapshot repository]
    /// DurabilityPoint = Min(Min(ReplicaSetDurablePoints), SnapshotDurablePoint)
    SnapshotAndReplicaSet,

    // A partition is fully durable if the _entire_ replica-set is durable at this Lsn
    // **or** if a snapshot is available.
    //
    // Do not trim unless the Lsn is covered by a snapshot, **or** by _all_ the replicas
    // in the replica-set.
    //
    // DurabilityPoint = Max(Min(ReplicaSetDurablePoints), SnapshotDurablePoint)
    //
    // [Requires node-to-node sharing of ad-hoc snapshots] so it's commented until support is
    // added
    // SnapshotOrReplicaSet,
    // -----
    //
    /// In this mode, a partition is considered durable when its state can be restored from
    /// the snapshot and at least a single replica.
    ///
    /// Do not trim unless the Lsn is covered (durably) by _any_ of the replicas **and** by
    /// the snapshot. Gives weight to snapshots over the durability of the replica-set but
    /// without ignoring the replica-set completely.
    ///
    /// In practice, this means that after a snapshot has been created on the leader, the
    /// system will wait for the nearest memtable flush that cover this Lsn before considering
    /// this Lsn for trimming. If the leader crashes before the memtable flush, we are confident
    /// that the leader will be able to replay the log without any trim-gaps. This is under the
    /// condition that the leader didn't move to another node. In the latter case, the system will
    /// fetch the snapshot as usual.
    ///
    /// [requires snapshot repository]
    /// [default] if restate-server is in cluster mode.
    /// DurabilityPoint = Min(Max(ReplicaSetDurablePoints), SnapshotDurablePoint)
    Balanced,

    /// A partition is considered durable once all nodes in the replica-set are durable, regardless
    /// of the state of snapshots.
    ///
    /// Do not trim unless all replicas durably include this Lsn.
    ///
    /// default in standalone-mode with no snapshot repository configured
    ///
    /// [default] if restate-server is in single-node mode.
    /// DurabilityPoint = Min(ReplicaSetDurablePoints)
    // [Requires node-to-on-node sharing of ad-hoc snapshots] if used in cluster mode.
    ReplicaSetOnly,

    /// A partition is durable ONLY after a snapshot has been created.
    /// [requires snapshot repository]
    ///
    /// Do not trim unless the Lsn is covered by the snapshot with no regard to the
    /// state of durability of the replica-set members.
    ///
    /// DurabilityPoint = SnapshotDurablePoint
    SnapshotOnly,
}

pub const DEFAULT_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);
// Changed from 60s to 10min in response to issue #3961
pub const DEFAULT_ABORT_TIMEOUT: Duration = Duration::from_secs(600);
pub const DEFAULT_REPLAY_TIMEOUT: NonZeroFriendlyDuration =
    NonZeroFriendlyDuration::new_unchecked(Duration::from_secs(600));
/// Default per-invocation initial memory for the outbound budget.
pub const DEFAULT_PER_INVOCATION_INITIAL_MEMORY: NonZeroByteCount =
    NonZeroByteCount::new(NonZeroUsize::new(32 * 1024).unwrap());

/// # Invoker options
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(rename = "InvokerOptions", default))]
#[builder(default)]
#[serde(rename_all = "kebab-case")]
pub struct InvokerOptions {
    /// # Inactivity timeout
    ///
    /// This timer guards against stalled service/handler invocations. Once it expires,
    /// Restate triggers a graceful termination by asking the service invocation to
    /// suspend (which preserves intermediate progress).
    ///
    /// The 'abort timeout' is used to abort the invocation, in case it doesn't react to
    /// the request to suspend.
    pub inactivity_timeout: FriendlyDuration,

    /// # Abort timeout
    ///
    /// This timer guards against stalled service/handler invocations that are supposed to
    /// terminate. The abort timeout is started after the 'inactivity timeout' has expired
    /// and the service/handler invocation has been asked to gracefully terminate. Once the
    /// timer expires, it will abort the service/handler invocation.
    ///
    /// This timer potentially **interrupts** user code. If the user code needs longer to
    /// gracefully terminate, then this value needs to be set accordingly.
    pub abort_timeout: FriendlyDuration,

    /// # Message size warning
    ///
    /// Threshold to log a warning in case protocol messages coming from a service are larger than the specified amount.
    pub message_size_warning: NonZeroByteCount,

    /// # Message size limit
    ///
    /// Maximum size of journal messages that can be received from a service. If a service sends a message
    /// larger than this limit, the invocation will fail.
    ///
    /// If unset, defaults to `networking.message-size-limit`. If set, it will be clamped at
    /// the value of `networking.message-size-limit` since larger messages cannot be transmitted
    /// over the cluster internal network.
    #[serde(skip_serializing_if = "Option::is_none")]
    message_size_limit: Option<NonZeroByteCount>,

    /// # Limit number of concurrent invocations from this node
    ///
    /// Number of invocations that can be concurrently processed by this node.
    ///
    /// Note: Default has been increased from 1000 to 24000 since v1.8.0. This value
    /// sets the limit on per restate-server node level. In prior versions, the limit
    /// was applied per-partition.
    concurrent_invocations_limit: Option<NonZeroUsize>,

    /// # Eager state size limit (since v1.7.0)
    ///
    /// Maximum total size (in bytes) of state entries to send eagerly in the StartMessage.
    /// When the total size of state entries exceeds this limit, only a partial state is sent
    /// and the service will fetch remaining state lazily using GetEagerState commands.
    ///
    /// Set to `0` to disable eager state entirely (equivalent to enabling lazy state).
    ///
    /// This helps reduce memory pressure on deployments for services with large state.
    /// If unset, defaults to `message-size-limit` (clamped to that value if set higher).
    #[serde(skip_serializing_if = "Option::is_none")]
    eager_state_size_limit: Option<ByteCount>,

    /// # Disable eager suspension
    ///
    /// By default, when invocations wait for a free slot of the node's concurrent invocations
    /// limit or of a concurrency rule, Restate suspends one running invocation that holds such a
    /// slot and is idle, waiting on an await point (for example a call, a sleep or an awakeable).
    /// The slot is freed right away instead of after the inactivity timeout. Invocations resume as
    /// usual when what they wait for completes. Services and handlers can opt out of this in the
    /// SDK by declaring themselves as not preemptable.
    ///
    /// Set this to `true` to never suspend invocations eagerly: idle invocations then keep their
    /// slots until the inactivity timeout fires.
    ///
    /// Eager suspension needs services that use service protocol V7 or newer. Invocations of
    /// older services are never suspended eagerly.
    ///
    /// Changes take effect without a restart.
    ///
    /// Since v1.8.2
    #[serde(default)]
    pub disable_eager_suspension: bool,

    // -- Private config options (not exposed in the schema)
    /// Deprecated since v1.7.0: Use `eager_state_size_limit` with a value of `0` instead.
    /// When true, treated as `eager_state_size_limit = 0` (no eager state).
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub disable_eager_state: bool,

    /// # Replay timeout
    ///
    /// Maximum time an invocation attempt may take to send the invocation's state and
    /// journal to the service deployment. The attempt reads both from a consistent storage
    /// snapshot, which is held until everything has been handed over. If the timeout expires,
    /// the attempt fails and is retried, which releases the snapshot.
    ///
    /// This bound is independent of the inactivity and abort timeouts, and it cannot be
    /// overridden per service or handler. It must be greater than zero.
    ///
    /// Default: 10 minutes
    ///
    /// Since v1.8.2
    #[cfg_attr(feature = "schemars", schemars(skip))]
    pub replay_timeout: NonZeroFriendlyDuration,

    /// # Invocation throttling
    ///
    /// Configures throttling for service invocations at the node level.
    /// This throttling mechanism uses a token bucket algorithm to control the rate
    /// at which invocations can be processed, helping to prevent resource exhaustion
    /// and maintain system stability under high load.
    ///
    /// The throttling limit is shared across all partitions running on this node,
    /// providing a global rate limit for the entire node rather than per-partition limits.
    /// When `unset`, no throttling is applied and invocations are processed
    /// without throttling.
    pub invocation_throttling: Option<ThrottlingOptions>,

    /// # Action throttling
    ///
    /// Configures rate limiting for service actions at the node level.
    /// This throttling mechanism uses a token bucket algorithm to control the rate
    /// at which actions can be processed, helping to prevent resource exhaustion
    /// and maintain system stability under high load.
    ///
    /// The throttling limit is shared across all partitions running on this node,
    /// providing a global rate limit for the entire node rather than per-partition limits.
    /// When `unset`, no throttling is applied and actions are processed
    /// without throttling.
    pub action_throttling: Option<ThrottlingOptions>,

    /// # Memory limit
    ///
    /// Global memory budget for the invoker, shared across all partitions on this node.
    /// This controls how much memory can be used for in-flight journal entries, state,
    /// and protocol messages between the invoker and service deployments.
    ///
    /// To effectively disable memory limiting, set this to a very large value.
    ///
    /// Since v1.7.0
    pub memory_limit: NonZeroByteCount,

    /// # Per-invocation memory limit
    ///
    /// Maximum memory (in bytes) a single invocation may use per direction (inbound and
    /// outbound). Once an invocation's directional budget reaches this ceiling it must
    /// wait for in-flight data to be consumed or yield back to the scheduler.
    ///
    /// A single journal entry or state value larger than this limit cannot be sent to the
    /// service, and the invocation is paused or killed according to its retry policy.
    ///
    /// Defaults to, and is never smaller than, the largest journal entry Restate stores
    /// (`message-size-limit` plus room for internal framing and envelopes). It can be
    /// raised independently of `message-size-limit`; values above `memory-limit` have no
    /// additional effect.
    ///
    /// Since v1.7.0
    #[serde(skip_serializing_if = "Option::is_none")]
    per_invocation_memory_limit: Option<ByteCount>,

    /// # Per-invocation initial memory
    ///
    /// Memory (in bytes) reserved from the global memory pool before an invocation
    /// starts. Used for the outbound budget and acts as the minimum reserved floor.
    /// Also bounds how many bytes of output an invocation queues for the invoker
    /// before it stops reading from the deployment.
    ///
    /// Smaller values allow more concurrent invocations but may cause frequent
    /// round-trips to the global pool. Larger values reduce contention but limit
    /// maximum concurrency.
    ///
    /// Since v1.7.0
    pub per_invocation_initial_memory: NonZeroByteCount,

    /// # Service client options
    ///
    /// Configures the HTTP/Lambda client the invoker uses to call service deployments.
    /// Covers HTTP connection tuning (keep-alive, proxy, timeouts, HTTP/2 windows),
    /// AWS Lambda settings, the optional request-identity signing key, and any
    /// additional outbound headers applied to every invocation request.
    ///
    /// Since v1.7.0
    #[serde(flatten)]
    pub service_client: ServiceClientOptions,

    /// # Maximum awaited future nesting depth
    ///
    /// The maximum nesting depth allowed for the futures (promises) an invocation
    /// awaits on. Restate futures can be composed with combinators (e.g. `all`,
    /// `race`), and each level of composition adds one level of nesting. This limit
    /// bounds how deeply such futures may be nested, guarding against unbounded or
    /// runaway recursion in service code.
    ///
    /// When an invocation awaits on (or suspends on) a future whose nesting depth
    /// exceeds this limit, the attempt fails with a "maximum promise recursion
    /// reached" error, and the invocation is then handled according to
    /// `on-future-recursion-limit`.
    ///
    /// Default: `1000`.
    ///
    /// Since v1.7.3
    pub max_awaited_future_depth: usize,
}

impl InvokerOptions {
    pub fn concurrent_invocations_limit(&self) -> Option<NonZeroUsize> {
        self.concurrent_invocations_limit
    }

    fn configured_message_size_limit(&self) -> NonZeroUsize {
        self.message_size_limit
            .map(|v| v.as_non_zero_usize())
            .unwrap_or(DEFAULT_MESSAGE_SIZE_LIMIT)
    }

    /// Maximum size of a message the invoker accepts from a service deployment.
    pub fn message_size_limit(&self) -> NonZeroUsize {
        let limit = self.configured_message_size_limit();

        if cfg!(any(test, feature = "test-util")) {
            // In tests, we don't want to leave overhead
            limit
        } else {
            limit.saturating_add(SERVICE_PROTOCOL_FRAMING_OVERHEAD)
        }
    }

    /// Resolved per-invocation per-direction memory upper bound.
    ///
    /// Never smaller than [`Self::min_per_invocation_memory_limit`], so that every journal
    /// entry and state value the invoker accepted can be read back.
    pub fn per_invocation_memory_limit(&self) -> NonZeroByteCount {
        let min = self.min_per_invocation_memory_limit();
        NonZeroByteCount::new(
            self.per_invocation_memory_limit
                .and_then(|limit| NonZeroUsize::new(limit.as_usize()))
                .map_or(min, |limit| min.max(limit)),
        )
    }

    /// The largest record Bifrost accepts for the configured message size limit (see
    /// `BifrostOptions::record_size_limit`). It bounds every journal entry an invocation writes,
    /// so the read budget covers whatever the write path stored, including the envelope.
    fn min_per_invocation_memory_limit(&self) -> NonZeroUsize {
        self.configured_message_size_limit()
            .saturating_add(RECORD_SIZE_OVERHEAD)
    }

    /// Resolved eager state size limit in bytes. After `merge()`, this is guaranteed
    /// to be clamped to the message size limit. `0` means eager state is disabled.
    pub fn eager_state_size_limit(&self) -> usize {
        self.eager_state_size_limit
            .map(|v| v.as_usize())
            .unwrap_or_else(|| self.message_size_limit().get())
    }

    pub(crate) fn merge(&mut self, common: &CommonOptions, opts: &NetworkingOptions) {
        #[allow(deprecated)]
        self.service_client
            .apply_deprecated("worker.invoker", common.service_client.clone());

        if self.service_client.additional_request_headers.is_none() {
            let cluster_name_visible_ascii = common
                .cluster_name()
                .chars()
                .filter(|c| *c >= ' ' && *c <= '~')
                .collect::<String>();

            self.service_client.additional_request_headers = Some(
                std::collections::HashMap::from_iter([(
                    X_RESTATE_CLUSTER_NAME,
                    http::HeaderValue::from_str(&cluster_name_visible_ascii)
                        .expect("a visible ascii string must be a valid header value"),
                )])
                .into(),
            )
        }

        self.message_size_limit = Some(
            self.message_size_limit
                .map(|limit| limit.min(opts.message_size_limit))
                .unwrap_or(opts.message_size_limit),
        );

        let min_per_invocation_memory_limit = self.min_per_invocation_memory_limit();
        if let Some(limit) = self.per_invocation_memory_limit
            && limit.as_usize() < min_per_invocation_memory_limit.get()
        {
            warn!(
                "'worker.invoker.per-invocation-memory-limit' ({limit}) is smaller than the \
                 largest journal entry or state value the invoker accepts; raising it to {}.",
                ByteCount::from(min_per_invocation_memory_limit.get())
            );
        }
        self.per_invocation_memory_limit = Some(self.per_invocation_memory_limit().into());

        // Fuse deprecated disable_eager_state into eager_state_size_limit
        if self.disable_eager_state {
            if self.eager_state_size_limit.is_some_and(|v| v.as_u64() > 0) {
                warn!(
                    "Both 'disable-eager-state' and 'eager-state-size-limit' are set; \
                     'eager-state-size-limit' takes precedence. \
                     'disable-eager-state' is deprecated, use 'eager-state-size-limit = \"0\"' instead."
                );
            } else if self.eager_state_size_limit.is_none() {
                self.eager_state_size_limit = Some(ByteCount::ZERO);
            }
        }

        // Clamp eager_state_size_limit to the resolved message_size_limit.
        // The eager_state_size_limit must not be larger than the per_invocation_memory_limit
        // because that's the maximum amount of memory used for the outbound/inbound direction.
        self.eager_state_size_limit = Some(
            self.eager_state_size_limit
                .unwrap_or_else(|| opts.message_size_limit.into()),
        )
        .map(|limit| {
            limit
                .min(opts.message_size_limit.into())
                .min(self.per_invocation_memory_limit().into())
        });
    }
}

impl Default for InvokerOptions {
    fn default() -> Self {
        Self {
            inactivity_timeout: FriendlyDuration::new(DEFAULT_INACTIVITY_TIMEOUT),
            abort_timeout: FriendlyDuration::new(DEFAULT_ABORT_TIMEOUT),
            message_size_warning: NonZeroByteCount::new(
                NonZeroUsize::new(10 * 1024 * 1024).unwrap(),
            ),
            message_size_limit: None,
            concurrent_invocations_limit: Some(NonZeroUsize::new(24000).expect("is non zero")),
            eager_state_size_limit: None,
            disable_eager_state: false,
            disable_eager_suspension: false,
            replay_timeout: DEFAULT_REPLAY_TIMEOUT,
            invocation_throttling: None,
            action_throttling: None,
            memory_limit: NonZeroByteCount::new(
                NonZeroUsize::new(1536 * 1024 * 1024).unwrap(), // 1.5 GiB
            ),
            per_invocation_memory_limit: None,
            per_invocation_initial_memory: DEFAULT_PER_INVOCATION_INITIAL_MEMORY,
            service_client: ServiceClientOptions::default(),
            max_awaited_future_depth: 1000,
        }
    }
}

/// # Service Client options
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(
    feature = "schemars",
    schemars(rename = "ServiceClientOptions", default)
)]
#[builder(default)]
#[serde(rename_all = "kebab-case")]
pub struct ServiceClientOptions {
    #[serde(flatten)]
    pub http: HttpOptions,
    #[serde(flatten)]
    pub lambda: AwsLambdaOptions,

    /// # Request identity private key PEM file
    ///
    /// A path to a file, such as "/var/secrets/key.pem", which contains exactly one ed25519 private
    /// key in PEM format. Such a file can be generated with `openssl genpkey -algorithm ed25519`.
    /// If provided, this key will be used to attach JWTs to requests from this client which
    /// SDKs may optionally verify, proving that the caller is a particular Restate instance.
    ///
    /// This file is currently only read on client creation, but this may change in future.
    /// Parsed public keys will be logged at INFO level in the same format that SDKs expect.
    pub request_identity_private_key_pem_file: Option<PathBuf>,

    /// # Request identity expiration leeway
    ///
    /// The validity window of the JWTs attached to outgoing requests when a request identity key is
    /// configured. The token's `exp` (expiry) is set to `now + leeway` and its `nbf` (not-before) to
    /// `now - leeway`, so this value bounds both how long a token remains valid and how much clock
    /// skew between this client and the receiving SDK is tolerated.
    ///
    /// The minimum expiration leeway is 1s and lower values will be automatically clamped.
    /// Default: 60s.
    ///
    /// Since v1.7.0
    request_identity_expiration: NonZeroFriendlyDuration,

    /// # Additional request headers
    ///
    /// Headers that should be applied to all outgoing requests (HTTP and Lambda).
    /// Defaults to `x-restate-cluster-name: <cluster name>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub additional_request_headers: Option<SerdeableHeaderHashMap>,

    /// # GCP workload identity federation
    ///
    /// Enables minting Google ID tokens for deployments that set `workload_identity_provider` in
    /// their `auth` block, using an operator-configured AWS federation role. New federated
    /// registrations also require `experimental-enable-gcp-workload-identity-federation = true`.
    /// Unset by default: deployments requesting this authentication fail registration and mint
    /// with an actionable error until this block is configured.
    ///
    /// Since v1.8.0
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gcp_federation: Option<GcpFederationOptions>,
}

const DEFAULT_REQUEST_IDENTITY_EXPIRATION: NonZeroFriendlyDuration =
    NonZeroFriendlyDuration::new_unchecked(Duration::from_secs(60));

impl Default for ServiceClientOptions {
    fn default() -> Self {
        Self {
            http: HttpOptions::default(),
            lambda: AwsLambdaOptions::default(),
            request_identity_private_key_pem_file: None,
            request_identity_expiration: DEFAULT_REQUEST_IDENTITY_EXPIRATION,
            additional_request_headers: None,
            gcp_federation: None,
        }
    }
}

impl ServiceClientOptions {
    // todo: Remove in Restate v1.8
    pub(crate) fn apply_deprecated(
        &mut self,
        new_base: &str,
        deprecated: DeprecatedServiceClientOptions,
    ) {
        let DeprecatedServiceClientOptions {
            http,
            lambda,
            request_identity_private_key_pem_file,
            additional_request_headers,
        } = deprecated;

        self.http.apply_deprecated(new_base, http);
        self.lambda.apply_deprecated(new_base, lambda);

        super::apply_deprecated_field_optional(
            &mut self.request_identity_private_key_pem_file,
            request_identity_private_key_pem_file,
            new_base,
            "request-identity-private-key-pem-file",
            None,
        );
        super::apply_deprecated_field_optional(
            &mut self.additional_request_headers,
            additional_request_headers,
            new_base,
            "additional-request-headers",
            None,
        );
    }

    pub fn request_identity_expiration(&self) -> NonZeroFriendlyDuration {
        self.request_identity_expiration
            .max(NonZeroFriendlyDuration::from_secs_unchecked(1))
    }
}

/// Shadow of [`ServiceClientOptions`] for the deprecated `service-client` root location. Every
/// leaf field is `Option<T>` so `None` means "user didn't set it" and `Some(_)` means "user set
/// this value".
// todo: Remove in Restate v1.8
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(default, rename_all = "kebab-case")]
pub(crate) struct DeprecatedServiceClientOptions {
    #[serde(flatten)]
    pub http: DeprecatedHttpOptions,
    #[serde(flatten)]
    pub lambda: DeprecatedAwsLambdaOptions,
    pub request_identity_private_key_pem_file: Option<PathBuf>,
    pub additional_request_headers: Option<SerdeableHeaderHashMap>,
}

/// # Storage options
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(rename = "StorageOptions", default))]
#[serde(rename_all = "kebab-case")]
#[builder(default)]
pub struct StorageOptions {
    #[serde(flatten)]
    pub rocksdb: RocksDbOptions,

    /// The memory budget for rocksdb memtables in bytes
    ///
    /// The total is divided evenly across partitions. The server will rebalance the memory budget
    /// periodically depending on the number of running partitions on this node.
    ///
    /// If this value is set, it overrides the ratio defined in `rocksdb-memory-ratio`.
    #[serde(skip_serializing_if = "Option::is_none")]
    rocksdb_memory_budget: Option<NonZeroByteCount>,

    /// The memory budget for rocksdb memtables as ratio
    ///
    /// This defines the total memory for rocksdb as a ratio of all memory available to memtables
    /// (See `rocksdb-total-memtables-ratio` in common). The budget is then divided evenly across
    /// partitions.
    rocksdb_memory_ratio: f32,

    /// Whether to perform commits in background IO thread pools eagerly or not
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub always_commit_in_background: bool,

    /// # Enable L6 filters
    ///
    /// Build Ribbon filters for L6 SST files to avoid unnecessary reads for missing keys.
    /// Other levels continue to use Bloom filters. Disabled by default.
    ///
    /// L6 holds most of the keys, so these filters are about 4x smaller with
    /// `rocksdb-disable-whole-key-filtering` set.
    ///
    /// Takes effect when partition stores are opened and applies to newly generated SST files.
    ///
    /// Since v1.8.0
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub rocksdb_enable_l6_filters: bool,

    /// # Disable whole-key filtering
    ///
    /// Build partition-store filters from key prefixes only, instead of prefixes and whole keys.
    /// Filters get much smaller and point lookups still use the prefix filters. Files written
    /// before v1.8 have no usable prefix filters for point lookups, so only set this once
    /// compaction has rewritten them.
    ///
    /// Takes effect when partition stores are opened and applies to newly generated SST files.
    ///
    /// Temporary: this option will be removed in v1.9.0 (or earlier), when disabling whole-key
    /// filtering becomes the default.
    ///
    /// Since v1.8.0
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub rocksdb_disable_whole_key_filtering: bool,

    /// # Disable compact-on-deletion collector
    ///
    /// When set to `true`, disables RocksDB's CompactOnDeletionCollector for partition stores.
    /// The collector automatically triggers compaction when SST files accumulate a high density
    /// of tombstones (deletion markers), helping reclaim disk space after bulk deletions.
    ///
    /// This helps control space amplification when invocation journal retention expires and
    /// the cleaner purges completed invocations.
    ///
    /// Consider disabling this if you observe frequent unnecessary compactions triggered by
    /// the collector causing performance issues.
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub rocksdb_disable_compact_on_deletion: bool,

    /// # Compact-on-deletion sliding window size
    ///
    /// The number of consecutive keys examined by the CompactOnDeletionCollector. If the window
    /// contains at least `rocksdb-compact-on-deletions-count` tombstones, the SST file is marked
    /// for compaction.
    ///
    /// Larger windows detect sparser deletion patterns but increase scanning overhead.
    ///
    /// Default is 50000
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(
        skip_serializing_if = "serde_helpers::is_default_compact_on_deletions_window",
        default = "serde_helpers::default_compact_on_deletions_window"
    )]
    pub rocksdb_compact_on_deletions_window: NonZeroUsize,

    /// # Compact-on-deletion tombstone count trigger
    ///
    /// Minimum number of tombstones within the sliding window that triggers compaction.
    /// With default values (window=50000, count=30000), compaction triggers when roughly 60%
    /// of keys in any window are tombstones. The effective window is the configured size rounded
    /// up to a multiple of 128. Set the count higher than this effective window to disable the
    /// sliding-window trigger.
    ///
    /// Default is 30000
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(
        skip_serializing_if = "serde_helpers::is_default_compact_on_deletions_count",
        default = "serde_helpers::default_compact_on_deletions_count"
    )]
    pub rocksdb_compact_on_deletions_count: NonZeroUsize,

    /// # Compact-on-deletion ratio trigger
    ///
    /// Overall deletion ratio threshold for the entire SST file. If the proportion of
    /// tombstones to total entries exceeds this ratio, the file is marked for compaction
    /// regardless of the sliding window check.
    ///
    /// Valid range is (0.0, 1.0]. Values outside this range disable ratio-based triggering,
    /// relying solely on the sliding window.
    ///
    /// Default is 0.5
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(
        skip_serializing_if = "serde_helpers::is_default_compact_on_deletions_ratio",
        default = "serde_helpers::default_compact_on_deletions_ratio"
    )]
    pub rocksdb_compact_on_deletions_ratio: f64,

    /// # Compact-on-deletion minimum SST file size
    ///
    /// Minimum SST file size in bytes before the compact-on-deletion collector will consider
    /// marking the file for compaction. Files smaller than this threshold are ignored even if
    /// they exceed the deletion count or ratio triggers.
    ///
    /// Set to 0 to disable the minimum file size check.
    ///
    /// Default is 32 MiB (half of the default `rocksdb-max-file-size`) to reduce compaction churn
    /// triggered by small files in non-bottom-most levels.
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(
        skip_serializing_if = "serde_helpers::is_default_compact_on_deletions_min_sst_file_size",
        default = "serde_helpers::default_compact_on_deletions_min_sst_file_size"
    )]
    pub rocksdb_compact_on_deletions_min_sst_file_size: ByteCount,

    /// # Disable automatic rocksdb memory reclaimer
    ///
    /// When set to `true`, disables RocksDB's memory reclaimer for partition stores.
    /// The reclaimer automatically reclaims memory from memtables when they are no longer
    /// needed, or when the total memtable budget is exceeded. Disabling this will cause
    /// rocksdb to exceed the specific budget under extreme conditions and when flushes
    /// are falling behind. The benefit of disabling the reclaimer is reduce the chances
    /// of rocksdb write stalls under heavy load.
    ///
    /// [Supports configuration hot-reloading]
    pub rocksdb_disable_auto_memory_reclaimer: bool,

    /// # Max background flushes
    ///
    /// Maximum number of concurrent flush operations for the partition-store database.
    /// Flushes are latency-critical (they unblock writes) and are allocated equally
    /// across databases.
    ///
    /// If unset, defaults are computed based on CPU count and active node roles.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    rocksdb_max_background_flushes: Option<NonZeroU32>,

    /// # Max background compactions
    ///
    /// Maximum number of concurrent compaction operations for the partition-store database.
    /// The partition-store typically has many column families generating compaction demand,
    /// so it gets a larger share of the compaction budget (~65%).
    ///
    /// If unset, defaults are computed based on CPU count and active node roles.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    rocksdb_max_background_compactions: Option<NonZeroU32>,

    /// The maximum number of subcompactions to run in parallel.
    ///
    /// Setting this to 1 means no sub-compactions are allowed.
    ///
    /// Default is 1
    ///
    /// Since v1.7.5
    rocksdb_max_sub_compactions: u32,

    /// # Target size for SST files
    ///
    /// The target size for sst files. Restate uses this value to internally determine
    /// the number of memtables to keep in memory and how much to merge before flushing.
    ///
    /// The value is automatically sanitized to 8 MiB if set to a smaller value.
    ///
    /// [default] is 64 MiB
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
    /// [default] is 2
    ///
    /// Since v1.7.7
    pub rocksdb_l0_num_compaction_trigger: NonZeroU32,

    /// # Compaction
    ///
    /// How RocksDB compacts the partition stores: `style = "level"` (default) or
    /// `style = "universal"`, which also takes `sorted-runs-compaction-trigger` and
    /// `max-size-amplification-percent`.
    ///
    /// Universal compaction rewrites data far less often than leveled compaction, which saves disk
    /// bandwidth and CPU, at the cost of disk space. With the default
    /// `max-size-amplification-percent` of 100, a partition store grows to up to about twice its
    /// live data before its sorted runs are merged into one. The merge writes a new copy of the
    /// live data before it deletes the old files, so the partition store briefly takes up to about
    /// three times its live data. Each partition store is merged on its own, but partition stores
    /// that grow at the same pace merge at about the same time.
    ///
    /// ```toml
    /// [worker.storage.rocksdb-compaction]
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

    /// # Max Successive Merge Operations
    ///
    /// When a merge operation is added to the memtable and the maximum number of
    /// successive merges is reached, the value of the key will be calculated and
    /// inserted into the memtable instead of the merge operation. This will
    /// ensure that there are never more than max_successive_merges merge
    /// operations in the memtable.
    ///
    /// Since v1.7.8
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(
        default = "default_max_successive_merges",
        skip_serializing_if = "is_default_max_successive_merges"
    )]
    pub rocksdb_max_successive_merges: u16,

    /// # VQueue metadata full-write probability
    ///
    /// VQueue metadata updates are written as RocksDB merge operands. With this probability, an
    /// update is instead written as a full value put instead.
    ///
    /// Valid range is [0.0, 1.0]. `0.0` never samples full writes (metadata untouched for over
    /// an hour is still fully written), `1.0` always writes full values and disables merges.
    ///
    /// Since v1.8.0
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(
        default = "serde_helpers::default_vqueue_meta_full_write_probability",
        skip_serializing_if = "serde_helpers::is_default_vqueue_meta_full_write_probability"
    )]
    pub vqueue_meta_full_write_probability: f64,

    /// # Disable journal entry blobs
    ///
    /// Stops storing journal entries in the blob table, even on partition stores that enabled
    /// `experimental-enable-write-blob-table`. Entries already stored there stay readable.
    /// Takes effect for transactions started after the change.
    ///
    /// Since v1.8.2
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub disable_journal_entry_blobs: bool,

    /// # Enable RocksDB blob files for partition stores
    ///
    /// [Experimental]
    /// Stores values at or above `experimental-rocksdb-blob-min-size` in dedicated blob files
    /// instead of inline in the partition's SST files. Requires `worker.use-multi-db-layout`,
    /// because a partition with blob files can only be snapshotted and restored as a whole
    /// database.
    ///
    /// Since v1.8.2
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub experimental_rocksdb_enable_blob_files: bool,

    /// # Minimum value size for partition-store blob files
    ///
    /// Values at or above this threshold are stored in blob files when
    /// `experimental-rocksdb-enable-blob-files` is on. Smaller values stay inline in SST files.
    ///
    /// Only takes effect when `experimental-rocksdb-enable-blob-files` is true.
    ///
    /// [default] is 512 KiB
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    pub experimental_rocksdb_blob_min_size: Option<NonZeroByteCount>,

    /// # Disable background migrations
    ///
    /// Stops partitions from running background migrations while they process commands,
    /// such as backfilling query indexes and statistics. Pending migrations then wait,
    /// while the partition keeps maintaining its indexes and statistics for the entries
    /// written from then on; indexes and statistics that are already complete stay
    /// complete.
    ///
    /// Takes effect when partition processors start.
    ///
    /// Since v1.8.2
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub disable_background_migrations: bool,

    /// # Background migrations throttling
    ///
    /// Token-bucket limit on the entries that background migrations examine on each
    /// partition replica, one token per entry. After a pause, they may examine up to the
    /// burst capacity at once. Unset by default: background migrations already yield to
    /// the partition's commands, and this limit further caps their I/O and CPU use. A
    /// lower rate makes them take correspondingly longer.
    ///
    /// Takes effect when partition processors start.
    ///
    /// Since v1.8.2
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub background_migrations_throttling: Option<ThrottlingOptions>,

    /// # Background migration slice entries
    ///
    /// The most existing entries one slice of a background migration processes. Background
    /// migrations, such as backfilling query indexes and statistics, run in slices between the
    /// partition's commands, and the commands wait while a slice runs. Slices aim at about 2 ms
    /// each: the number of entries they aim at adapts to how long entries take, between 16 (or
    /// this limit, if lower) and this limit. A lower limit keeps slices shorter; a higher one lets
    /// fast entries go in fewer, larger slices.
    ///
    /// A slice can process fewer entries: its writes stay within `worker.max-command-batch-bytes`,
    /// the budget of a batch of commands, though its first entry always goes in, however large.
    ///
    /// Takes effect when partition processors start.
    ///
    /// Since v1.8.2
    #[serde(
        default = "serde_helpers::default_background_migrations_max_slice_entries",
        skip_serializing_if = "serde_helpers::is_default_background_migrations_max_slice_entries"
    )]
    pub background_migrations_max_slice_entries: NonZeroUsize,

    /// # Finished migration jobs retention
    ///
    /// How long each partition replica keeps the record of a finished background
    /// migration, such as an index or statistic build, and the entry of a dropped
    /// index or statistic, for inspection. A record expires this long after its
    /// migration finished, and an entry this long after its index was dropped,
    /// with the retention configured then; either is then no longer shown and
    /// later deleted. Unfinished migrations, and indexes that aren't dropped, are
    /// always recorded. `0` keeps no finished migrations and no dropped indexes.
    ///
    /// Takes effect when partitions open.
    ///
    /// Since v1.8.2
    #[serde(
        default = "serde_helpers::default_finished_migration_jobs_retention",
        skip_serializing_if = "serde_helpers::is_default_finished_migration_jobs_retention"
    )]
    pub finished_migration_jobs_retention: FriendlyDuration,
}

impl StorageOptions {
    /// Minimum value size for partition-store blob files. Defaults to 512 KiB.
    pub fn experimental_rocksdb_blob_min_size(&self) -> NonZeroByteCount {
        self.experimental_rocksdb_blob_min_size
            .unwrap_or(NonZeroByteCount::new(
                NonZeroUsize::new(512 * 1024).unwrap(),
            ))
    }

    pub fn apply_common(&mut self, common: &CommonOptions) {
        self.rocksdb.apply_common(&common.rocksdb);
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
        if self.rocksdb_max_background_flushes.is_none() {
            self.rocksdb_max_background_flushes = Some(budget.max_background_flushes);
        }
        if self.rocksdb_max_background_compactions.is_none() {
            self.rocksdb_max_background_compactions = Some(budget.max_background_compactions);
        }
    }

    pub fn rocksdb_max_background_flushes(&self) -> NonZeroU32 {
        self.rocksdb_max_background_flushes
            .unwrap_or(NonZeroU32::new(1).unwrap())
    }

    pub fn rocksdb_max_background_compactions(&self) -> NonZeroU32 {
        self.rocksdb_max_background_compactions
            .unwrap_or(NonZeroU32::new(1).unwrap())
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
                    "PartitionStore rocksdb_memory_budget is not set, defaulting to {MIN_ROCKSDB_MEMORY}"
                );
                MIN_ROCKSDB_MEMORY
            })
    }

    /// The configured compaction, leveled if unset. A node reads it once, when it starts: a change
    /// takes a restart.
    pub fn rocksdb_compaction(&self) -> RocksDbCompaction {
        self.rocksdb_compaction.unwrap_or_default()
    }

    pub fn set_rocksdb_memory_budget(&mut self, budget: NonZeroByteCount) {
        self.rocksdb_memory_budget = Some(budget);
    }

    pub fn data_dir(&self, db_name: &str) -> PathBuf {
        super::data_dir(db_name)
    }

    pub fn snapshots_staging_dir(&self) -> PathBuf {
        super::data_dir("pp-snapshots")
    }
}

impl Default for StorageOptions {
    fn default() -> Self {
        #[allow(deprecated)]
        StorageOptions {
            rocksdb: RocksDbOptions::default(),
            // set by apply_common in runtime
            rocksdb_memory_budget: None,
            rocksdb_memory_ratio: 0.49,
            always_commit_in_background: false,
            rocksdb_enable_l6_filters: false,
            rocksdb_disable_whole_key_filtering: false,
            rocksdb_disable_compact_on_deletion: false,
            rocksdb_compact_on_deletions_window: serde_helpers::default_compact_on_deletions_window(
            ),
            rocksdb_compact_on_deletions_count: serde_helpers::default_compact_on_deletions_count(),
            rocksdb_compact_on_deletions_ratio: serde_helpers::default_compact_on_deletions_ratio(),
            rocksdb_compact_on_deletions_min_sst_file_size:
                serde_helpers::default_compact_on_deletions_min_sst_file_size(),
            rocksdb_disable_auto_memory_reclaimer: false,
            rocksdb_max_background_flushes: None,
            rocksdb_max_background_compactions: None,
            rocksdb_max_sub_compactions: 1,
            rocksdb_max_file_size: NonZeroByteCount::new(
                NonZeroUsize::new(64 * 1024 * 1024).unwrap(),
            ),
            rocksdb_writable_file_max_buffer_size: NonZeroByteCount::new(
                NonZeroUsize::new(1024 * 1024).unwrap(),
            ),
            rocksdb_l0_num_compaction_trigger: NonZeroU32::new(2).unwrap(),
            rocksdb_compaction: None,
            rocksdb_max_open_files: None,
            rocksdb_max_successive_merges: DEFAULT_MAX_SUCCESSIVE_MERGES,
            vqueue_meta_full_write_probability:
                serde_helpers::default_vqueue_meta_full_write_probability(),
            disable_journal_entry_blobs: false,
            experimental_rocksdb_enable_blob_files: false,
            experimental_rocksdb_blob_min_size: None,
            disable_background_migrations: false,
            background_migrations_throttling: None,
            background_migrations_max_slice_entries:
                serde_helpers::default_background_migrations_max_slice_entries(),
            finished_migration_jobs_retention:
                serde_helpers::default_finished_migration_jobs_retention(),
        }
    }
}

fn default_max_successive_merges() -> u16 {
    DEFAULT_MAX_SUCCESSIVE_MERGES
}

fn is_default_max_successive_merges(i: &u16) -> bool {
    *i == DEFAULT_MAX_SUCCESSIVE_MERGES
}

/// # Snapshot type
///
/// Controls whether snapshots use full or incremental mode.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "kebab-case")]
pub enum SnapshotType {
    /// Store each snapshot as a complete copy.
    #[default]
    Full,
    /// Reuse unchanged data between snapshots to reduce upload and storage costs.
    Incremental,
}

/// # Snapshot trigger
///
/// What makes the node take automatic partition snapshots.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "kebab-case")]
pub enum SnapshotTrigger {
    /// Snapshot when enough log records have been applied and enough time has passed.
    #[default]
    LogRecords,
    /// Periodically checkpoint the whole database without flushing, and publish it when enough
    /// newly durable files have accumulated. Requires blob files and the multi-database layout.
    NewFiles,
}

/// # Snapshot options
///
/// Partition store object-store snapshotting settings. Setting `destination` enables automatic
/// snapshots: by default, a partition is snapshotted once at least an hour **and** at least
/// 100,000 log records have passed since its previous snapshot. Use `snapshot-interval` and
/// `snapshot-interval-num-records` to change this, or set `snapshot-interval` to `0` to only
/// create snapshots manually with `restatectl`. For a complete example, see
/// [Snapshots](https://docs.restate.dev/server/snapshots).
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(rename = "SnapshotsOptions", default))]
#[serde(rename_all = "kebab-case")]
#[builder(default)]
pub struct SnapshotsOptions {
    /// # Snapshot destination URL
    ///
    /// Base URL for cluster snapshots, using the `s3://`, `gs://` or `az://` protocol scheme.
    /// S3-compatible object stores must support ETag-based conditional writes. For `gs://`,
    /// credentials come from the environment, as for a `gs://` metadata path.
    ///
    /// Default: `None`
    pub destination: Option<String>,

    /// # Automatic snapshot time interval
    ///
    /// Minimum time since a partition's previous snapshot before it is snapshotted again.
    ///
    /// If `snapshot-interval-num-records` is also set, a snapshot is only taken when **both**
    /// conditions are met: this much time has passed since the previous snapshot **and** at least
    /// that many log records have been applied since. Setting both avoids snapshotting partitions
    /// with little activity.
    ///
    /// Snapshot intervals are calculated based on the wall clock timestamps reported by cluster
    /// nodes, assuming a basic level of clock synchronization within the cluster.
    ///
    /// This setting does not influence explicitly requested snapshots triggered using `restatectl`.
    ///
    /// Set to `0` to disable automatic snapshots, leaving only manual snapshots.
    ///
    /// Default: `1h` if `destination` is set and neither this nor `snapshot-interval-num-records`
    /// is configured. Since v1.8.2, setting `destination` alone enables automatic snapshots
    /// (previously disabled).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub snapshot_interval: Option<FriendlyDuration>,

    /// # Automatic snapshot minimum records
    ///
    /// Minimum number of log records applied since a partition's previous snapshot before it is
    /// snapshotted again.
    ///
    /// If `snapshot-interval` is also set, a snapshot is only taken when **both** conditions are
    /// met: at least this many log records have been applied since the previous snapshot **and**
    /// that much time has passed.
    ///
    /// As snapshots are created asynchronously, the actual number of new records that will trigger
    /// a snapshot will vary. The counter for the subsequent snapshot begins from the LSN at which
    /// the previous snapshot export was initiated.
    ///
    /// This setting does not influence explicitly requested snapshots triggered using `restatectl`.
    ///
    /// Default: `100000` if `destination` is set and neither this nor `snapshot-interval` is
    /// configured. Since v1.8.2, setting `destination` alone enables automatic snapshots
    /// (previously disabled).
    pub snapshot_interval_num_records: Option<NonZeroU64>,

    #[serde(flatten)]
    pub object_store: ObjectStoreOptions,

    /// # Error retry policy
    ///
    /// A retry policy for dealing with retryable object store errors.
    pub object_store_retry_policy: RetryPolicy,

    /// # Snapshot retention count
    ///
    /// Number of most recent snapshots to retain. Older snapshots will be
    /// deleted automatically. Only snapshots created after this setting is enabled will
    /// be considered for pruning.
    ///
    /// Retaining multiple snapshots causes the partition archived LSN to be reported as that of the
    /// oldest retained snapshot. Therefore, retaining multiple snapshots will cause increased disk
    /// usage on log-server nodes.
    ///
    /// Default: `1`
    ///
    /// Since v1.7.0
    #[serde(default = "default_num_retained")]
    pub num_retained: NonZeroU8,

    /// # Export concurrency limit
    ///
    /// Maximum number of partition stores that this node exports for snapshots at the same
    /// time, for automatic and requested snapshots alike. An export captures the partition
    /// store in a local directory; uploading it to the snapshot repository afterwards doesn't
    /// count against this limit.
    ///
    /// Changes take effect after a restart.
    ///
    /// Default: 4
    ///
    /// Since v1.7.0
    #[serde(skip_serializing_if = "Option::is_none")]
    pub export_concurrency_limit: Option<NonZeroU32>,

    /// # Automatic snapshot concurrency limit
    ///
    /// Maximum number of snapshots in progress on this node before it stops starting automatic
    /// ones. A snapshot is in progress from exporting the partition store until it's uploaded to
    /// the snapshot repository. Snapshots requested with `restatectl` count toward the limit
    /// while they run, but are never held back by it.
    ///
    /// Exports are short and limited separately by `export-concurrency-limit`, so in practice
    /// this limits how many snapshots are uploaded at the same time. Each one keeps its export
    /// on local disk until its upload finishes.
    ///
    /// Changes take effect without a restart.
    ///
    /// Default: 4
    ///
    /// Since v1.8.2
    #[serde(skip_serializing_if = "Option::is_none")]
    pub automatic_snapshot_concurrency_limit: Option<NonZeroU32>,

    /// # Snapshot upload part size
    ///
    /// Size of each part when uploading a snapshot file to the object store in multiple parts.
    /// Every part, and the create and complete calls of each multipart upload, is a separate
    /// object store request, so larger parts mean fewer requests. For files that would need more
    /// than 10,000 parts, a larger part size is used automatically.
    ///
    /// Must be at least 5 MiB. One part at a time is buffered in memory for each file upload
    /// in progress.
    ///
    /// Default: 32 MiB
    ///
    /// Changes take effect after a restart.
    ///
    /// Since v1.8.2
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upload_part_size: Option<NonZeroByteCount>,

    /// # Snapshot single PUT threshold
    ///
    /// Snapshot files smaller than this are uploaded with a single object store request instead
    /// of a multipart upload. Raising it reduces the number of requests for mid-sized files.
    ///
    /// Such a file is read into memory in full, so the worst-case memory use is this value times
    /// the number of uploads in progress. That is at most `automatic-snapshot-concurrency-limit`
    /// automatic snapshots, plus any requested with `restatectl`, each uploading one file at a
    /// time. Values up to 256 MiB are recommended.
    ///
    /// Must be at least `upload-part-size`, and at most 5 GiB.
    ///
    /// Default: the value of `upload-part-size`
    ///
    /// Changes take effect after a restart.
    ///
    /// Since v1.8.2
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upload_single_put_threshold: Option<NonZeroByteCount>,

    #[cfg(any(test, feature = "test-util"))]
    pub enable_cleanup: bool,

    /// # Snapshot type
    ///
    /// Controls whether snapshots use full or incremental mode.
    /// - Full: Each snapshot is stored as a complete copy (default)
    /// - Incremental: Snapshots reuse unchanged data to reduce uploads and storage
    ///
    /// Incremental mode reduces network and storage usage for frequent snapshots.
    ///
    /// Changes take effect after a restart.
    ///
    /// Default: `Full`
    ///
    /// Since v1.8.2
    #[serde(default)]
    pub experimental_snapshot_type: SnapshotType,

    /// # Snapshot trigger
    ///
    /// [Experimental]
    /// `log-records` (default) keeps the record-count and elapsed-time triggers. `new-files`
    /// periodically creates a whole-database checkpoint without flushing, and uploads it only when
    /// enough of its SST and blob files are not in the repository yet. It requires
    /// `experimental-rocksdb-enable-blob-files` and `worker.use-multi-db-layout`.
    ///
    /// Since v1.8.2
    #[serde(default)]
    pub experimental_snapshot_trigger: SnapshotTrigger,

    /// # Minimum newly durable snapshot bytes
    ///
    /// [Experimental]
    /// With `experimental-snapshot-trigger = "new-files"`, upload a checkpoint only when at least
    /// this many bytes of its SST and blob files are not in the repository yet.
    ///
    /// Default: 64 MiB
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_min_new_bytes: Option<NonZeroByteCount>,

    /// # Maximum age of unflushed state
    ///
    /// [Experimental]
    /// With `experimental-snapshot-trigger = "new-files"`, flush and snapshot a partition when it
    /// has had applied writes that the partition store hasn't persisted for longer than this.
    ///
    /// Default: `6h`
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_max_unflushed_age: Option<FriendlyDuration>,

    /// # Snapshot check interval
    ///
    /// How frequently to check snapshot trigger conditions. Lower values will result in snapshots
    /// kicked off sooner, once preconditions are met. Jitter will be added to configured value.
    ///
    /// Default: `1s`
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_interval: Option<FriendlyDuration>,
}

fn default_num_retained() -> NonZero<u8> {
    NonZeroU8::new(1).unwrap()
}

/// Effective triggers for automatic partition snapshots. When both are set, both must be met.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutomaticSnapshots {
    /// Minimum time since the previous snapshot
    pub interval: Option<Duration>,
    /// Minimum number of log records since the previous snapshot
    pub min_records: Option<NonZeroU64>,
}

impl AutomaticSnapshots {
    /// Applies when a destination is set and neither trigger is configured.
    pub const DEFAULT: Self = Self {
        interval: Some(Duration::from_secs(60 * 60)),
        min_records: Some(NonZeroU64::new(100_000).unwrap()),
    };
}

impl Default for SnapshotsOptions {
    fn default() -> Self {
        Self {
            destination: None,
            snapshot_interval: None,
            snapshot_interval_num_records: None,
            object_store: Default::default(),
            object_store_retry_policy: Self::default_retry_policy(),
            num_retained: default_num_retained(),
            export_concurrency_limit: None,
            automatic_snapshot_concurrency_limit: None,
            upload_part_size: None,
            upload_single_put_threshold: None,
            #[cfg(any(test, feature = "test-util"))]
            enable_cleanup: true,
            experimental_snapshot_type: SnapshotType::default(),
            experimental_snapshot_trigger: SnapshotTrigger::default(),
            snapshot_min_new_bytes: None,
            snapshot_max_unflushed_age: None,
            check_interval: None,
        }
    }
}

impl SnapshotsOptions {
    fn default_retry_policy() -> RetryPolicy {
        RetryPolicy::exponential(
            Duration::from_millis(100),
            2.,
            Some(10),
            Some(Duration::from_secs(10)),
        )
    }

    pub fn export_concurrency_limit(&self) -> u32 {
        self.export_concurrency_limit.map(|v| v.get()).unwrap_or(4)
    }
    pub fn check_interval(&self) -> Duration {
        self.check_interval
            .map(|d| d.into())
            .unwrap_or_else(|| Duration::from_secs(1))
    }

    pub fn automatic_snapshot_concurrency_limit(&self) -> u32 {
        self.automatic_snapshot_concurrency_limit
            .map(|v| v.get())
            .unwrap_or(4)
    }

    /// Upload threshold for the `new-files` trigger. Defaults to 64 MiB.
    pub fn snapshot_min_new_bytes(&self) -> u64 {
        self.snapshot_min_new_bytes
            .map(|bytes| bytes.as_u64())
            .unwrap_or(64 * 1024 * 1024)
    }

    /// Staleness backstop for unflushed state with the `new-files` trigger. Defaults to 6 hours.
    pub fn snapshot_max_unflushed_age(&self) -> Duration {
        self.snapshot_max_unflushed_age
            .map(FriendlyDuration::to_std)
            .unwrap_or(Duration::from_secs(6 * 60 * 60))
    }

    /// Part size for multipart uploads, in bytes.
    pub fn upload_part_size(&self) -> usize {
        self.upload_part_size
            .map_or(DEFAULT_UPLOAD_PART_SIZE, |v| v.as_usize())
    }

    /// Files smaller than this many bytes are uploaded with a single request.
    pub fn upload_single_put_threshold(&self) -> u64 {
        self.upload_single_put_threshold
            .map_or_else(|| self.upload_part_size() as u64, |v| v.as_u64())
    }

    /// Checks the object store upload sizes against the limits of S3-compatible stores.
    pub fn validate_upload_sizes(&self) -> Result<(), String> {
        let (part_size, threshold) = (
            self.upload_part_size() as u64,
            self.upload_single_put_threshold(),
        );
        if part_size < MIN_MULTIPART_UPLOAD_PART_SIZE as u64 {
            return Err(format!(
                "upload-part-size ({}) must be at least {}",
                ByteCount::from(part_size),
                ByteCount::from(MIN_MULTIPART_UPLOAD_PART_SIZE),
            ));
        }
        if threshold < part_size {
            return Err(format!(
                "upload-single-put-threshold ({}) must be at least upload-part-size ({})",
                ByteCount::from(threshold),
                ByteCount::from(part_size),
            ));
        }
        if threshold > MAX_OBJECT_STORE_SINGLE_PUT_SIZE {
            return Err(format!(
                "upload-single-put-threshold ({}) must be at most {}",
                ByteCount::from(threshold),
                ByteCount::from(MAX_OBJECT_STORE_SINGLE_PUT_SIZE),
            ));
        }
        Ok(())
    }

    /// Returns the effective automatic snapshot triggers, or `None` if automatic snapshots are
    /// disabled: no destination is set, or `snapshot-interval` is zero.
    pub fn automatic_snapshots(&self) -> Option<AutomaticSnapshots> {
        self.destination.as_ref()?;
        if self.experimental_snapshot_trigger == SnapshotTrigger::NewFiles {
            let interval = self
                .snapshot_interval
                .map(FriendlyDuration::to_std)
                .unwrap_or(Duration::from_secs(5 * 60));
            return (!interval.is_zero()).then_some(AutomaticSnapshots {
                interval: Some(interval),
                // The new-files trigger ignores the record-count trigger.
                min_records: None,
            });
        }
        match (self.snapshot_interval, self.snapshot_interval_num_records) {
            (None, None) => Some(AutomaticSnapshots::DEFAULT),
            (Some(interval), _) if interval.is_zero() => None,
            (interval, min_records) => Some(AutomaticSnapshots {
                interval: interval.map(FriendlyDuration::to_std),
                min_records,
            }),
        }
    }

    pub fn snapshots_base_dir(&self) -> PathBuf {
        super::data_dir("db-snapshots")
    }

    pub fn snapshots_dir(&self, partition_id: PartitionId) -> PathBuf {
        self.snapshots_base_dir().join(partition_id.to_string())
    }
}

mod serde_helpers {
    use std::num::NonZeroUsize;

    use restate_util_bytecount::ByteCount;
    use restate_util_time::FriendlyDuration;

    pub const fn vqueue_metadata_cache_size_default() -> u32 {
        32_000
    }

    pub const fn is_vqueue_metadata_cache_default(i: &u32) -> bool {
        *i == vqueue_metadata_cache_size_default()
    }

    pub const fn default_compact_on_deletions_window() -> NonZeroUsize {
        // SAFETY: 50_000 is non-zero
        unsafe { NonZeroUsize::new_unchecked(50_000) }
    }

    pub fn is_default_compact_on_deletions_window(v: &NonZeroUsize) -> bool {
        *v == default_compact_on_deletions_window()
    }

    pub const fn default_compact_on_deletions_count() -> NonZeroUsize {
        // SAFETY: 30_000 is non-zero
        unsafe { NonZeroUsize::new_unchecked(30_000) }
    }

    pub fn is_default_compact_on_deletions_count(v: &NonZeroUsize) -> bool {
        *v == default_compact_on_deletions_count()
    }

    pub const fn default_compact_on_deletions_ratio() -> f64 {
        0.5
    }

    pub fn is_default_compact_on_deletions_ratio(v: &f64) -> bool {
        *v == default_compact_on_deletions_ratio()
    }

    pub const fn default_compact_on_deletions_min_sst_file_size() -> ByteCount {
        ByteCount::<true>::new(32 * 1024 * 1024)
    }

    pub fn is_default_compact_on_deletions_min_sst_file_size(v: &ByteCount) -> bool {
        *v == default_compact_on_deletions_min_sst_file_size()
    }

    pub const fn default_finished_migration_jobs_retention() -> FriendlyDuration {
        FriendlyDuration::from_secs(24 * 60 * 60)
    }

    pub fn is_default_finished_migration_jobs_retention(v: &FriendlyDuration) -> bool {
        *v == default_finished_migration_jobs_retention()
    }

    pub const fn default_background_migrations_max_slice_entries() -> NonZeroUsize {
        NonZeroUsize::new(1000).unwrap()
    }

    pub fn is_default_background_migrations_max_slice_entries(v: &NonZeroUsize) -> bool {
        *v == default_background_migrations_max_slice_entries()
    }

    pub const fn default_vqueue_meta_full_write_probability() -> f64 {
        1.0
    }

    pub fn is_default_vqueue_meta_full_write_probability(v: &f64) -> bool {
        *v == default_vqueue_meta_full_write_probability()
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn scheduler_is_enabled_by_default_and_can_be_disabled() {
        let options = WorkerOptions::default();
        assert!(!options.disable_scheduler);

        let mut value = serde_json::to_value(options).unwrap();
        value["disable-scheduler"] = true.into();

        let options: WorkerOptions = serde_json::from_value(value).unwrap();
        assert!(options.disable_scheduler);
    }

    #[test]
    fn background_migration_slices_take_at_most_a_thousand_entries_by_default() {
        let options = StorageOptions::default();
        assert_eq!(1000, options.background_migrations_max_slice_entries.get());

        let mut value = serde_json::to_value(options).unwrap();
        assert!(
            value
                .get("background-migrations-max-slice-entries")
                .is_none(),
            "the default isn't written out"
        );
        value["background-migrations-max-slice-entries"] = 200.into();
        let options: StorageOptions = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(200, options.background_migrations_max_slice_entries.get());

        value["background-migrations-max-slice-entries"] = 0.into();
        assert!(serde_json::from_value::<StorageOptions>(value).is_err());
    }

    #[test]
    fn automatic_snapshots_resolution() {
        let parse = |fields: serde_json::Value| -> SnapshotsOptions {
            let mut value = serde_json::to_value(SnapshotsOptions::default()).unwrap();
            let serde_json::Value::Object(fields) = fields else {
                unreachable!()
            };
            value.as_object_mut().unwrap().extend(fields);
            serde_json::from_value(value).unwrap()
        };

        // Triggers have no effect without a destination
        assert_eq!(None, SnapshotsOptions::default().automatic_snapshots());

        // A destination alone enables the defaults
        let options = parse(serde_json::json!({ "destination": "s3://bucket/prefix" }));
        assert_eq!(
            Some(AutomaticSnapshots::DEFAULT),
            options.automatic_snapshots()
        );

        // A single configured trigger is used as-is, without mixing in the other default
        let options = parse(serde_json::json!({
            "destination": "s3://bucket/prefix",
            "snapshot-interval-num-records": 1000,
        }));
        assert_eq!(
            Some(AutomaticSnapshots {
                interval: None,
                min_records: NonZeroU64::new(1000),
            }),
            options.automatic_snapshots()
        );

        // A zero interval disables automatic snapshots, even with a record trigger
        for interval in ["0s", "0"] {
            let options = parse(serde_json::json!({
                "destination": "s3://bucket/prefix",
                "snapshot-interval": interval,
                "snapshot-interval-num-records": 1000,
            }));
            assert_eq!(None, options.automatic_snapshots());
        }

        // The concurrency limit defaults to 4, and can't be set to 0
        assert_eq!(
            4,
            SnapshotsOptions::default().automatic_snapshot_concurrency_limit()
        );
        let options = parse(serde_json::json!({ "automatic-snapshot-concurrency-limit": 8 }));
        assert_eq!(8, options.automatic_snapshot_concurrency_limit());
        let mut value = serde_json::to_value(SnapshotsOptions::default()).unwrap();
        value["automatic-snapshot-concurrency-limit"] = 0.into();
        assert!(serde_json::from_value::<SnapshotsOptions>(value).is_err());
    }

    #[test]
    fn snapshot_upload_sizes_validation() {
        const MIB: u64 = 1024 * 1024;
        let validate = |part_size: u64, threshold: u64| {
            SnapshotsOptions {
                upload_part_size: NonZeroByteCount::try_from(part_size).ok(),
                upload_single_put_threshold: NonZeroByteCount::try_from(threshold).ok(),
                ..Default::default()
            }
            .validate_upload_sizes()
        };

        // The threshold follows the part size by default
        let defaults = SnapshotsOptions::default();
        assert_eq!(32 * MIB as usize, defaults.upload_part_size());
        assert_eq!(32 * MIB, defaults.upload_single_put_threshold());
        assert!(defaults.validate_upload_sizes().is_ok());

        // Setting only the part size raises the threshold with it
        let part_size_only = SnapshotsOptions {
            upload_part_size: NonZeroByteCount::try_from(32 * MIB).ok(),
            ..Default::default()
        };
        assert_eq!(32 * MIB, part_size_only.upload_single_put_threshold());
        assert!(part_size_only.validate_upload_sizes().is_ok());

        assert!(validate(32 * MIB, 128 * MIB).is_ok());
        assert!(validate(5 * MIB, 5 * MIB).is_ok());
        assert!(validate(5 * MIB - 1, 128 * MIB).is_err());
        assert!(validate(32 * MIB, 16 * MIB).is_err());
        assert!(validate(32 * MIB, 5 * 1024 * MIB + 1).is_err());
    }

    #[test]
    fn apply_deprecated_precedence() {
        let base = "worker.invoker";

        // empty shadow: canonical is untouched.
        let mut new = ServiceClientOptions::default();
        new.lambda.aws_profile = Some("kept".to_owned());
        new.apply_deprecated(base, DeprecatedServiceClientOptions::default());
        assert_eq!(new.lambda.aws_profile.as_deref(), Some("kept"));

        // deprecated-only: the value migrates from the old location into the new one
        // (also exercises delegation into the flattened `lambda` child).
        let mut new = ServiceClientOptions::default();
        let deprecated = DeprecatedServiceClientOptions {
            lambda: DeprecatedAwsLambdaOptions {
                aws_profile: Some("old".to_owned()),
                ..Default::default()
            },
            ..Default::default()
        };
        new.apply_deprecated(base, deprecated);
        assert_eq!(new.lambda.aws_profile.as_deref(), Some("old"));

        // both set: deprecated wins (preserves the user's prior effective behavior during the
        // migration window; warning fires telling them to remove the deprecated key).
        let mut new = ServiceClientOptions::default();
        new.http.connect_timeout = NonZeroFriendlyDuration::from_secs_unchecked(7);
        let deprecated = DeprecatedServiceClientOptions {
            http: DeprecatedHttpOptions {
                connect_timeout: Some(NonZeroFriendlyDuration::from_secs_unchecked(5)),
                ..Default::default()
            },
            ..Default::default()
        };
        new.apply_deprecated(base, deprecated);
        assert_eq!(
            new.http.connect_timeout,
            NonZeroFriendlyDuration::from_secs_unchecked(5)
        );

        // an own field migrates through the same logic
        let mut new = ServiceClientOptions::default();
        let deprecated = DeprecatedServiceClientOptions {
            request_identity_private_key_pem_file: Some("/key.pem".into()),
            ..Default::default()
        };
        new.apply_deprecated(base, deprecated);
        assert_eq!(
            new.request_identity_private_key_pem_file.as_deref(),
            Some(Path::new("/key.pem"))
        );
    }
    #[test]
    fn per_invocation_memory_limit_covers_message_size_limit() {
        const MIB: usize = 1024 * 1024;
        let mut networking = NetworkingOptions::default();
        networking.message_size_limit = NonZeroByteCount::new(NonZeroUsize::new(32 * MIB).unwrap());
        let merged = |message_size_limit: Option<usize>, per_invocation: Option<usize>| {
            let mut options = InvokerOptions {
                message_size_limit: message_size_limit
                    .map(|v| NonZeroByteCount::new(NonZeroUsize::new(v).unwrap())),
                per_invocation_memory_limit: per_invocation.map(ByteCount::from),
                ..Default::default()
            };
            options.merge(&CommonOptions::default(), &networking);
            options
        };
        // Tests run without the protocol framing overhead, so the floor is the configured limit
        // plus the record envelope, i.e. the largest record Bifrost accepts in production.
        let floor =
            |options: &InvokerOptions| options.message_size_limit().get() + RECORD_SIZE_OVERHEAD;

        // Default and too small values resolve to the floor above the accepted message size.
        for per_invocation in [None, Some(MIB), Some(32 * MIB)] {
            let options = merged(None, per_invocation);
            assert_eq!(options.message_size_limit().get(), 32 * MIB);
            assert_eq!(
                options.per_invocation_memory_limit().as_usize(),
                floor(&options)
            );
        }

        // It can be raised beyond the networking message size limit.
        let options = merged(None, Some(128 * MIB));
        assert_eq!(options.per_invocation_memory_limit().as_usize(), 128 * MIB);
        assert_eq!(options.eager_state_size_limit(), 32 * MIB);

        // The floor follows a lower invoker message size limit, and merging is idempotent.
        let mut options = merged(Some(8 * MIB), None);
        assert_eq!(options.message_size_limit().get(), 8 * MIB);
        assert_eq!(
            options.per_invocation_memory_limit().as_usize(),
            floor(&options)
        );
        options.merge(&CommonOptions::default(), &networking);
        assert_eq!(
            options.per_invocation_memory_limit().as_usize(),
            floor(&options)
        );
    }

    #[test]
    fn sanitize_rocksdb_max_sub_compactions() {
        let mut options = StorageOptions::default();
        assert_eq!(options.rocksdb_max_sub_compactions(), 1);

        options.rocksdb_max_sub_compactions = 0;
        assert_eq!(options.rocksdb_max_sub_compactions(), 1);

        options.rocksdb_max_sub_compactions = 4;
        assert_eq!(options.rocksdb_max_sub_compactions(), 4);
    }
}
