// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use ahash::{HashMap, HashMapExt, HashSet, HashSetExt};
use anyhow::{Context, anyhow, bail};
use bytes::BytesMut;
use futures::{StreamExt, TryStreamExt};
use metrics::Gauge;
use object_store::path::Path as ObjectPath;
use object_store::{
    MultipartUpload, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_with::{DefaultOnError, DisplayFromStr, FromInto, serde_as};
use tempfile::TempDir;
use tokio::io;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::io::StreamReader;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span, debug, info, instrument, trace, warn};
use url::Url;

use restate_clock::{Clock, WallClock};
use restate_core::Metadata;
use restate_memory::ByteCount;
use restate_metadata_store::MetadataStoreClient;
use restate_object_store_util::create_object_store_client;
use restate_rocksdb::RocksError;
use restate_types::GenerationalNodeId;
use restate_types::config::SnapshotsOptions;
use restate_types::identifiers::{PartitionId, SnapshotId};
use restate_types::logs::{LogId, Lsn};
use restate_types::nodes_config::ClusterFingerprint;
use restate_types::time::MillisSinceEpoch;

#[cfg(any(test, feature = "test-util"))]
use super::leases::NoOpLeaseManager;
use super::leases::{LeaseError, SnapshotLeaseGuard, SnapshotLeaseManager};
use super::sst_fingerprint::sst_fingerprint;
use super::{
    LocalPartitionSnapshot, PartitionSnapshotMetadata, SnapshotCompatibility, SnapshotDir,
    SnapshotFormatVersion,
};
use crate::metric_definitions::{
    SNAPSHOT_DOWNLOAD_BYTES, SNAPSHOT_DOWNLOAD_INFLIGHT, SNAPSHOT_UPLOAD_BYTES,
    SNAPSHOT_UPLOADED_BYTES,
};

#[derive(Clone)]
pub enum LeaseProvider {
    Real(SnapshotLeaseManager),
    #[cfg(any(test, feature = "test-util"))]
    NoOp(NoOpLeaseManager),
}

impl LeaseProvider {
    pub async fn acquire(
        &self,
        partition_id: PartitionId,
    ) -> Result<SnapshotLeaseGuard, super::leases::LeaseError> {
        match self {
            Self::Real(m) => m.acquire(partition_id).await,
            #[cfg(any(test, feature = "test-util"))]
            Self::NoOp(m) => m.acquire(partition_id).await,
        }
    }
}

/// Provides read and write access to the long-term partition snapshot storage destination.
///
/// The repository wraps access to an object store "bucket" that contains snapshot metadata and data
/// optimized for efficient retrieval. The bucket layout is split into two top-level prefixes for
/// snapshot metadata and data respectively. While full snapshot archives contain all relevant
/// metadata, this split layout allows for efficient retrieval of only the metadata upfront. It also
/// enables us to evolve the data storage layout independently in the future.
///
/// A single top-level `latest.json` file is the only key which is repeatedly overwritten; all other
/// data is immutable until the pruning policy allows for deletion.
///
/// Bucket layout:
/// - `[<prefix>/]<partition_id>/latest.json` - latest snapshot metadata for the partition
/// - `[<prefix>/]<partition_id>/{lsn}_{snapshot_id}/metadata.json` - snapshot descriptor
/// - `[<prefix>/]<partition_id>/{lsn}_{snapshot_id}/*.sst` - data files for full snapshots
/// - `[<prefix>/]<partition_id>/ssts/{fingerprint}.sst` - shared SST files for incremental
///   snapshots
///
/// Incremental snapshots store each SST under a key derived from its fingerprint (see
/// [`super::sst_fingerprint`]), a hash of the file's size and RocksDB table identity rather than
/// of the whole file. An SST keeps its key in every snapshot that contains it, including after a
/// restore on another node, so each SST is uploaded once.
#[derive(Clone)]
pub struct SnapshotRepository {
    object_store: Arc<dyn ObjectStore>,
    destination: Url,
    prefix: ObjectPath,
    staging_dir: PathBuf,
    num_retained: std::num::NonZeroU8,
    upload_part_size: usize,
    upload_single_put_threshold: u64,
    snapshot_type: restate_types::config::SnapshotType,
    orphan_cleanup: bool,
    /// When the orphan sweep is next due for each partition on this node.
    next_orphan_scan: Arc<parking_lot::Mutex<HashMap<PartitionId, std::time::Instant>>>,
    lease_provider: Option<LeaseProvider>,
    #[cfg(any(test, feature = "test-util"))]
    enable_cleanup: bool,
}

/// S3 and GCS reject multipart uploads with more parts than this.
const MULTIPART_UPLOAD_MAX_PARTS: u64 = 10_000;

/// Maximum number of keys per delete request; S3 DeleteObjects accepts up to 1000.
const DELETE_BATCH_SIZE: usize = 1000;

/// How long `acquire_lease` waits for a lease held by this same node before reporting it as held.
const SAME_NODE_LEASE_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
const SAME_NODE_LEASE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(200);

/// Maximum number of concurrent downloads when getting snapshots from the repository.
const DOWNLOAD_CONCURRENCY_LIMIT: usize = 8;

/// Minimum age for files to be considered orphan candidates during repository scan.
const ORPHAN_MIN_AGE: Duration = Duration::from_hours(24);

/// Minimum time between orphan sweeps of a partition. Each sweep LISTs the partition prefix.
const ORPHAN_SCAN_INTERVAL: Duration = Duration::from_hours(24);

/// Object store keys eligible for sweeping. Anything not matching a pattern here is never
/// deleted, so unrecognised files fail safe by leaking rather than by being swept. When adding
/// new repository layout entries, stay clear of the `ssts/` and `lsn_*` prefixes.
mod sweep_patterns {
    use super::*;

    /// SST files from incremental snapshots: `ssts/{fingerprint}.sst`, 32 lowercase hex chars.
    /// Matches `SstFingerprint`'s `{:032x}` format - keep these in sync.
    pub static SHARED_SST: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^ssts/[0-9a-f]{32}\.sst$").unwrap());

    /// Blob files from whole-database checkpoint snapshots: `ssts/{fingerprint}.blob`, with the
    /// same fingerprint format as shared SSTs.
    pub static SHARED_BLOB: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^ssts/[0-9a-f]{32}\.blob$").unwrap());

    /// Snapshot prefix: `lsn_{20-digit}-snap_1{base62}`
    pub static SNAPSHOT_PREFIX: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"lsn_\d{20}-snap_1[A-Za-z0-9]+").unwrap());

    /// Snapshot metadata files: `lsn_{lsn}-snap_1{base62}/metadata.json`
    pub static SNAPSHOT_METADATA: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^lsn_\d{20}-snap_1[A-Za-z0-9]+/metadata\.json$").unwrap());

    /// SST files from full snapshots: `lsn_{lsn}-snap_1{base62}/{number}.sst`
    pub static SNAPSHOT_SST: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^lsn_\d{20}-snap_1[A-Za-z0-9]+/\d+\.sst$").unwrap());

    /// Database-level files of a whole-database checkpoint snapshot: `MANIFEST-*`, `CURRENT` and
    /// `OPTIONS-*` next to its `metadata.json`.
    pub static SNAPSHOT_DB_FILE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^lsn_\d{20}-snap_1[A-Za-z0-9]+/(MANIFEST-\d+|CURRENT|OPTIONS-\d+)$").unwrap()
    });

    pub fn is_shared_file(relative_path: &str) -> bool {
        SHARED_SST.is_match(relative_path) || SHARED_BLOB.is_match(relative_path)
    }

    pub fn is_snapshot_file(relative_path: &str) -> bool {
        SNAPSHOT_METADATA.is_match(relative_path)
            || SNAPSHOT_SST.is_match(relative_path)
            || SNAPSHOT_DB_FILE.is_match(relative_path)
    }

    pub fn extract_snapshot_prefix(path: &str) -> Option<&str> {
        SNAPSHOT_PREFIX.find(path).map(|m| m.as_str())
    }
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum LatestSnapshotVersion {
    V1,
    /// V2 adds support for retained snapshots. Introduced in v1.6.
    #[default]
    V2,
}

#[serde_as]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct LatestSnapshot {
    pub version: LatestSnapshotVersion,

    pub partition_id: PartitionId,
    pub log_id: Option<LogId>, // mandatory in LatestSnapshotVersion::V2

    /// Restate cluster name which produced the snapshot.
    pub cluster_name: String,

    /// a unique fingerprint for this cluster.
    #[serde(default)]
    pub cluster_fingerprint: Option<ClusterFingerprint>,

    /// Node that produced this snapshot.
    pub node_name: String,

    /// Local node time when the snapshot was created.
    #[serde(with = "serde_with::As::<serde_with::DisplayFromStr>")]
    pub created_at: jiff::Timestamp,

    /// Unique snapshot id.
    pub snapshot_id: SnapshotId,

    /// The minimum LSN guaranteed to be applied in this snapshot. The actual
    /// LSN may be >= [minimum_lsn].
    pub min_applied_lsn: Lsn,

    /// The relative path within the snapshot repository where the snapshot data is stored.
    pub path: String,

    // The next fields, here and on each retained snapshot, are `None` when unknown. Servers that
    // predate them drop them when they publish a snapshot, both for that snapshot and for the
    // retained ones, so they are never carried over from a different snapshot.
    /// Generational id of the node that produced the snapshot.
    #[serde_as(as = "DefaultOnError<Option<DisplayFromStr>>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<GenerationalNodeId>,

    /// What a server needs in order to use the snapshot's data.
    #[serde_as(deserialize_as = "DefaultOnError")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compatibility: Option<SnapshotCompatibility>,

    /// Total size of the snapshot's data files, written as a number of bytes.
    #[serde_as(as = "DefaultOnError<Option<FromInto<u64>>>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_size_in_bytes: Option<ByteCount>,

    /// The LSN that the snapshot's log byte offset counts from, if the partition tracked byte
    /// offsets when the snapshot was taken.
    #[serde_as(deserialize_as = "DefaultOnError")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub byte_offsets_base_lsn: Option<Lsn>,

    /// How far the partition had applied its log in bytes, at the snapshot's applied LSN.
    #[serde_as(deserialize_as = "DefaultOnError")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_byte_offset: Option<u64>,

    /// Retained snapshots ordered by descending applied LSN (newest snapshot first). Pruning
    /// depends on correct ordering. Introduced in V2.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retained_snapshots: Vec<SnapshotReference>,
}

#[serde_as]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotReference {
    pub snapshot_id: SnapshotId,
    pub min_applied_lsn: Lsn,
    #[serde(with = "serde_with::As::<serde_with::DisplayFromStr>")]
    pub created_at: jiff::Timestamp,
    pub path: String,
    /// Generational id of the node that produced the snapshot.
    #[serde_as(as = "DefaultOnError<Option<DisplayFromStr>>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<GenerationalNodeId>,
    /// What a server needs in order to use the snapshot's data.
    #[serde_as(deserialize_as = "DefaultOnError")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compatibility: Option<SnapshotCompatibility>,
    /// Total size of the snapshot's data files, written as a number of bytes.
    #[serde_as(as = "DefaultOnError<Option<FromInto<u64>>>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_size_in_bytes: Option<ByteCount>,

    /// The LSN that the snapshot's log byte offset counts from, if the partition tracked byte
    /// offsets when the snapshot was taken.
    #[serde_as(deserialize_as = "DefaultOnError")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub byte_offsets_base_lsn: Option<Lsn>,

    /// How far the partition had applied its log in bytes, at the snapshot's applied LSN.
    #[serde_as(deserialize_as = "DefaultOnError")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_byte_offset: Option<u64>,
}

impl SnapshotReference {
    fn from_metadata(snapshot: &PartitionSnapshotMetadata) -> Self {
        SnapshotReference {
            snapshot_id: snapshot.snapshot_id,
            min_applied_lsn: snapshot.min_applied_lsn,
            created_at: snapshot.created_at,
            path: UniqueSnapshotKey::from_metadata(snapshot).padded_key(),
            node_id: snapshot.node_id,
            compatibility: snapshot.compatibility.clone(),
            data_size_in_bytes: Some(snapshot.data_size_in_bytes()),
            byte_offsets_base_lsn: snapshot.byte_offsets_base_lsn,
            log_byte_offset: snapshot.log_byte_offset,
        }
    }
}

#[derive(Debug, Default)]
struct SnapshotInventory {
    /// SST files found in the ssts/ directory with their last modified time.
    shared_sst_files: HashMap<ObjectPath, MillisSinceEpoch>,
    /// Snapshot prefixes found, mapped to the modification time of their newest file. Tracking
    /// the newest rather than the oldest keeps in-flight and partially replicated uploads out of
    /// the sweep, since the age threshold is applied to this value.
    snapshot_prefixes: HashMap<String, MillisSinceEpoch>,
}

#[derive(Debug, Default)]
struct OrphanedPaths {
    /// SST files not referenced by any retained snapshot.
    ssts: Vec<ObjectPath>,
    /// Snapshot prefixes not in the retained snapshots list.
    snapshots: Vec<String>,
}

impl LatestSnapshot {
    /// Returns retained snapshots in descending order of archived LSN, most recent first.
    /// This relies on the write-time invariant maintained by the snapshot put / eviction logic;
    /// callers should not assume re-sorting here.
    fn effective_retained_snapshots(&self) -> Vec<SnapshotReference> {
        if self.retained_snapshots.is_empty() {
            // Upgrade path from V1 - implicitly the "latest" snapshot is always retained.
            if self.snapshot_id == SnapshotId::INVALID {
                // this is a placeholder (no snapshot exists in repo) - skip
                vec![]
            } else {
                vec![SnapshotReference {
                    snapshot_id: self.snapshot_id,
                    min_applied_lsn: self.min_applied_lsn,
                    created_at: self.created_at,
                    path: self.path.clone(),
                    node_id: self.node_id,
                    compatibility: self.compatibility.clone(),
                    data_size_in_bytes: self.data_size_in_bytes,
                    byte_offsets_base_lsn: self.byte_offsets_base_lsn,
                    log_byte_offset: self.log_byte_offset,
                }]
            }
        } else {
            self.retained_snapshots.clone()
        }
    }

    pub fn validate(
        &self,
        cluster_name: &str,
        cluster_fingerprint: Option<ClusterFingerprint>,
    ) -> anyhow::Result<()> {
        if cluster_name != self.cluster_name {
            anyhow::bail!(
                "snapshot does not match the cluster name of this cluster, \
                 expected: '{cluster_name}' got: '{}'",
                self.cluster_name
            );
        }

        // Snapshots from earlier Restate versions might not have the fingerprint set. Hence, only
        // compare the fingerprints if both the snapshot and the cluster have fingerprints.
        if let (Some(incoming_fingerprint), Some(expected_fingerprint)) =
            (self.cluster_fingerprint, cluster_fingerprint)
            && expected_fingerprint != incoming_fingerprint
        {
            bail!(
                "cluster fingerprint mismatch, \
                 expected:'{expected_fingerprint}' {expected_fingerprint:?} got:'{incoming_fingerprint}' {incoming_fingerprint:?}. \
                 This often happens if this cluster is reusing a snapshot repository path from a different cluster"
            );
        }

        Ok(())
    }
}

/// Point-in-time representation of a given partition's known snapshot status
#[derive(PartialEq, Eq, PartialOrd, Ord, Debug, Clone, derive_more::Display)]
#[display("{}", latest_snapshot_id)]
pub struct PartitionSnapshotStatus {
    // Field ordering is intentional to naturally order items by LSN
    /// Safe to trim LSN for the partition
    pub archived_lsn: Lsn,
    pub latest_snapshot_lsn: Lsn,
    pub latest_snapshot_id: SnapshotId,
    pub log_id: LogId,
    pub latest_snapshot_created_at: MillisSinceEpoch,
    /// What a server needs in order to use the latest snapshot's data, if known.
    pub latest_snapshot_compatibility: Option<SnapshotCompatibility>,
    /// Total size of the latest snapshot's data files, if known.
    pub latest_snapshot_data_size_in_bytes: Option<ByteCount>,
    /// The log byte offset of the snapshot at the archived LSN, if it recorded one.
    pub archived_log_byte_offset: Option<u64>,
    /// The LSN that the archived snapshot's log byte offset counts from.
    pub archived_byte_offsets_base_lsn: Option<Lsn>,
}

impl PartitionSnapshotStatus {
    /// Creates a sentinel status indicating no snapshot exists for this partition
    pub fn none(log_id: LogId) -> Self {
        use restate_types::logs::SequenceNumber;
        Self {
            archived_lsn: Lsn::INVALID,
            latest_snapshot_lsn: Lsn::INVALID,
            latest_snapshot_id: SnapshotId::INVALID,
            log_id,
            latest_snapshot_created_at: WallClock::recent_ms(),
            latest_snapshot_compatibility: None,
            latest_snapshot_data_size_in_bytes: None,
            archived_log_byte_offset: None,
            archived_byte_offsets_base_lsn: None,
        }
    }
}

impl TryFrom<&LatestSnapshot> for PartitionSnapshotStatus {
    type Error = anyhow::Error;

    fn try_from(latest: &LatestSnapshot) -> Result<Self, Self::Error> {
        let log_id = match (latest.version, latest.log_id) {
            (_, Some(log_id)) => log_id,
            (LatestSnapshotVersion::V1, None) => {
                // V1 didn't store log_id, fall back to partition table lookup
                Metadata::with_current(|m| m.partition_table_ref())
                    .get(&latest.partition_id)
                    .map(|p| p.log_id())
                    .unwrap_or_else(|| LogId::default_for_partition(latest.partition_id))
            }
            (LatestSnapshotVersion::V2, None) => {
                return Err(anyhow!(
                    "LatestSnapshot V2 for partition {} (snapshot {}) missing required log_id",
                    latest.partition_id,
                    latest.snapshot_id
                ));
            }
        };

        let latest_byte_offsets = (latest.log_byte_offset, latest.byte_offsets_base_lsn);
        let (archived_lsn, archived_byte_offsets, latest_snapshot_created_at) = match latest.version
        {
            LatestSnapshotVersion::V1 => (
                latest.min_applied_lsn,
                latest_byte_offsets,
                latest.created_at.into(),
            ),
            LatestSnapshotVersion::V2 => {
                // Report the earliest as the archived LSN, enables restoring from any of them.
                // We deliberately iterate instead of relying on the descending sort order
                // invariant as a defensive measure against e.g. manually edited metadata.
                let archived = latest
                    .retained_snapshots
                    .iter()
                    .min_by_key(|s| s.min_applied_lsn);
                let archived_lsn = archived.map_or(latest.min_applied_lsn, |s| s.min_applied_lsn);
                let archived_byte_offsets = archived.map_or(latest_byte_offsets, |s| {
                    (s.log_byte_offset, s.byte_offsets_base_lsn)
                });

                let latest_snapshot_created_at = latest
                    .retained_snapshots
                    .iter()
                    .max_by_key(|s| s.min_applied_lsn)
                    .map(|s| s.created_at.into())
                    .unwrap_or_else(|| latest.created_at.into());

                (
                    archived_lsn,
                    archived_byte_offsets,
                    latest_snapshot_created_at,
                )
            }
        };

        Ok(PartitionSnapshotStatus {
            archived_lsn,
            latest_snapshot_lsn: latest.min_applied_lsn,
            latest_snapshot_created_at,
            latest_snapshot_id: latest.snapshot_id,
            log_id,
            latest_snapshot_compatibility: latest.compatibility.clone(),
            latest_snapshot_data_size_in_bytes: latest.data_size_in_bytes,
            archived_log_byte_offset: archived_byte_offsets.0,
            archived_byte_offsets_base_lsn: archived_byte_offsets.1,
        })
    }
}

struct UniqueSnapshotKey {
    lsn: Lsn,
    snapshot_id: SnapshotId,
}

impl UniqueSnapshotKey {
    fn from_metadata(snapshot: &PartitionSnapshotMetadata) -> Self {
        UniqueSnapshotKey {
            lsn: snapshot.min_applied_lsn,
            snapshot_id: snapshot.snapshot_id,
        }
    }

    /// Construct the unique path component for a snapshot, e.g. `lsn_00001234-snap_abc123`.
    /// The LSN is zero-padded for correct lexicographical sorting in object stores.
    fn padded_key(&self) -> String {
        format!(
            "lsn_{lsn:020}-{snapshot_id}",
            lsn = self.lsn,
            snapshot_id = self.snapshot_id
        )
    }
}

impl SnapshotRepository {
    /// The snapshot type this repository writes, read from the configuration at startup.
    pub fn snapshot_type(&self) -> restate_types::config::SnapshotType {
        self.snapshot_type
    }

    /// Creates a writable repository with a default metadata-backed lease manager
    pub async fn new_from_config(
        snapshots_options: &SnapshotsOptions,
        staging_dir: PathBuf,
        metadata_store_client: MetadataStoreClient,
    ) -> anyhow::Result<Option<SnapshotRepository>> {
        Self::new_internal(snapshots_options, staging_dir, Some(metadata_store_client)).await
    }

    /// Creates a repository without a lease manager; can not be used to upload snapshots
    pub async fn new_read_only_from_config(
        snapshots_options: &SnapshotsOptions,
        staging_dir: PathBuf,
    ) -> anyhow::Result<Option<SnapshotRepository>> {
        Self::new_internal(snapshots_options, staging_dir, None).await
    }

    async fn new_internal(
        snapshots_options: &SnapshotsOptions,
        staging_dir: PathBuf,
        metadata_store_client: Option<MetadataStoreClient>,
    ) -> anyhow::Result<Option<SnapshotRepository>> {
        snapshots_options
            .validate_upload_sizes()
            .map_err(|e| anyhow!("Invalid snapshot upload settings: {e}"))?;
        let mut destination = if let Some(ref destination) = snapshots_options.destination {
            Url::parse(destination).context("Failed parsing snapshot repository URL")?
        } else {
            return Ok(None);
        };
        // Prevent passing configuration options to object_store via the destination URL.
        destination
            .query()
            .inspect(|params| info!("Snapshot destination parameters ignored: {params}"));
        destination.set_query(None);

        let prefix = destination.path().to_string();
        let object_store = create_object_store_client(
            destination.clone(),
            &snapshots_options.object_store,
            &snapshots_options.object_store_retry_policy,
        )
        .await?;

        // Best-effort cleanup of leftover snapshot staging directories from a previous run
        // (e.g. downloads interrupted by a hard crash mid-import, which the per-download RAII
        // guard cannot clean up). Safe here because no downloads are in flight at startup.
        // See https://github.com/restatedev/restate/issues/4838.
        Self::sweep_staging_dir(&staging_dir).await;

        let lease_provider = metadata_store_client
            .map(|client| LeaseProvider::Real(SnapshotLeaseManager::new(client)));

        Ok(Some(SnapshotRepository {
            object_store,
            destination,
            prefix: ObjectPath::from(prefix),
            staging_dir,
            num_retained: snapshots_options.num_retained,
            upload_part_size: snapshots_options.upload_part_size(),
            upload_single_put_threshold: snapshots_options.upload_single_put_threshold(),
            snapshot_type: snapshots_options.experimental_snapshot_type,
            // The sweep is the only collector of leftovers in the shared `ssts/` prefix, so it runs
            // whenever snapshots are incremental. Full snapshots discard most failed uploads right
            // away; their rare leftovers, such as files whose delete failed, are not collected.
            orphan_cleanup: matches!(
                snapshots_options.experimental_snapshot_type,
                restate_types::config::SnapshotType::Incremental
            ),
            next_orphan_scan: Default::default(),
            #[cfg(any(test, feature = "test-util"))]
            enable_cleanup: snapshots_options.enable_cleanup,
            lease_provider,
        }))
    }

    #[cfg(any(test, feature = "test-util"))]
    pub async fn new_from_config_with_stub_leases(
        snapshots_options: &SnapshotsOptions,
        staging_dir: PathBuf,
    ) -> anyhow::Result<Option<SnapshotRepository>> {
        Ok(Self::new_internal(snapshots_options, staging_dir, None)
            .await?
            .map(|mut repository| {
                repository.lease_provider = Some(LeaseProvider::NoOp(NoOpLeaseManager::new()));
                repository
            }))
    }

    /// Acquire a lease for snapshot operations on this partition
    ///
    /// On success, returns a guard with background renewal already started. The guard should be
    /// held for the duration of snapshot operations and passed to `put`.
    ///
    /// Returns `LeaseError::Unavailable` if the repository was created without a lease provider.
    pub async fn acquire_lease(
        &self,
        partition_id: PartitionId,
    ) -> Result<Arc<SnapshotLeaseGuard>, LeaseError> {
        let provider = self
            .lease_provider
            .as_ref()
            .ok_or(LeaseError::Unavailable)?;
        // A lease held by this node usually belongs to the previous snapshot's cleanup task, which
        // releases it shortly. Wait for that briefly rather than failing back-to-back requests.
        //
        // This compares generations on purpose. A lease left by an earlier generation of this node,
        // e.g. one that crashed before releasing it, is not taken over: that process may still be
        // running and deleting objects. Snapshots of the partition then wait until the lease
        // expires, at most `LEASE_DURATION` after its last renewal.
        let my_node_id = Metadata::with_current(|m| m.my_node_id());
        let deadline = tokio::time::Instant::now() + SAME_NODE_LEASE_WAIT;
        let guard = loop {
            match provider.acquire(partition_id).await {
                Err(LeaseError::Held { holder, .. })
                    if holder == my_node_id && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(SAME_NODE_LEASE_POLL_INTERVAL).await;
                }
                result => break result?,
            }
        };
        let guard = Arc::new(guard);
        guard.start_renewal_task()?;
        Ok(guard)
    }

    /// Removes any entries left over in the snapshot staging directory by a previous run.
    ///
    /// This is best-effort: failures are logged and ignored. It must only be called at
    /// startup, before any snapshot download can be in flight.
    async fn sweep_staging_dir(staging_dir: &Path) {
        // Remove the whole staging directory; `get_snapshot` recreates it on demand before
        // the next download. No download can be in flight at startup, so this is safe.
        match tokio::fs::remove_dir_all(staging_dir).await {
            Ok(()) => debug!(
                path = %staging_dir.display(),
                "Cleared snapshot staging directory left over from a previous run",
            ),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => warn!(
                %err,
                path = %staging_dir.display(),
                "Failed to clear snapshot staging directory",
            ),
        }
    }

    /// Write a partition snapshot to the snapshot repository
    ///
    /// Returns the latest snapshot status on successful upload. Depending on retention settings,
    /// the archived LSN may be earlier than that of the snapshot which was just uploaded. This
    /// operation requires a valid lease obtained by calling `acquire_lease`.
    ///
    /// Takes ownership of the local snapshot directory via [`SnapshotDir`] and removes it once
    /// the upload completes (success or failure), so callers cannot leak it.
    #[instrument(
        level = "error",
        err,
        skip_all,
        fields(local_path = %local_snapshot.path().display())
    )]
    pub(crate) async fn put(
        &self,
        snapshot: &PartitionSnapshotMetadata,
        local_snapshot: SnapshotDir,
        lease_guard: Arc<SnapshotLeaseGuard>,
    ) -> anyhow::Result<PartitionSnapshotStatus> {
        use crate::metric_definitions::{
            SNAPSHOT_UPLOAD_DURATION, SNAPSHOT_UPLOAD_FAILED, SNAPSHOT_UPLOAD_INFLIGHT,
            SNAPSHOT_UPLOAD_SUCCESS,
        };

        debug!("Publishing partition snapshot to: {}", self.destination);

        let _inflight = InflightGuard::new(metrics::gauge!(SNAPSHOT_UPLOAD_INFLIGHT));
        let start = tokio::time::Instant::now();
        let put_result = self
            .put_snapshot_inner(snapshot, local_snapshot.path(), Arc::clone(&lease_guard))
            .await;

        // We own the local snapshot directory; remove it asynchronously (it may hold large SST
        // files) regardless of the upload outcome. Failure is only logged: if the snapshot was
        // uploaded we still want to return the result to the caller.
        local_snapshot.remove().await;

        metrics::histogram!(SNAPSHOT_UPLOAD_DURATION).record(start.elapsed());

        match put_result {
            Ok(PutOutcome::Published(status)) => {
                metrics::counter!(SNAPSHOT_UPLOAD_SUCCESS).increment(1);
                Ok(status)
            }
            Ok(PutOutcome::Superseded { latest, discarded }) => {
                // Not a failure: the repository already holds a snapshot at least this new, which
                // is what the caller asked for. Report it so the caller sees the newest snapshot.
                metrics::counter!(SNAPSHOT_UPLOAD_SUCCESS).increment(1);
                self.discard_uploaded_files(discarded, &lease_guard).await;
                Ok(latest)
            }
            Err(put_error) => {
                metrics::counter!(SNAPSHOT_UPLOAD_FAILED).increment(1);
                self.discard_uploaded_files(put_error.progress, &lease_guard)
                    .await;
                Err(put_error.error)
            }
        }
    }

    /// Deletes the objects of a snapshot that will not be published. Errors are only logged; the
    /// orphan sweep catches anything left behind.
    ///
    /// The snapshot's own objects are deleted unconditionally. Shared SSTs this upload created go
    /// last, only after confirming the lease in the metadata store and never past the operation
    /// deadline; whatever the lease refuses is left to the orphan sweep.
    async fn discard_uploaded_files<C>(
        &self,
        progress: SnapshotUploadProgress,
        lease_guard: &SnapshotLeaseGuard<C>,
    ) where
        C: Clock + Clone + Send + Sync + 'static,
    {
        for path in progress.own_objects {
            if let Err(err) = self.object_store.delete(&path).await {
                info!(%err, %path, "Failed to delete object of unpublished snapshot");
            }
        }

        self.delete_under_lease(progress.created_shared_ssts, lease_guard)
            .await;
    }

    /// Deletes `paths` in batches of up to [`DELETE_BATCH_SIZE`], each through
    /// [`SnapshotLeaseGuard::fenced`] using [`ObjectStore::delete_stream`]. Returns how many
    /// objects were deleted and whether all of them are gone. NotFound counts as gone; a batch the
    /// lease refuses, or any other error, means not all objects are gone.
    async fn delete_under_lease<C>(
        &self,
        paths: Vec<ObjectPath>,
        lease_guard: &SnapshotLeaseGuard<C>,
    ) -> (usize, bool)
    where
        C: Clock + Clone + Send + Sync + 'static,
    {
        let mut deleted = 0;
        let mut all_gone = true;

        for batch in paths.chunks(DELETE_BATCH_SIZE) {
            let batch = batch.to_vec();
            let results = lease_guard
                .fenced(async {
                    self.object_store
                        .delete_stream(futures::stream::iter(batch.into_iter().map(Ok)).boxed())
                        .collect::<Vec<_>>()
                        .await
                })
                .await;

            let Some(results) = results else {
                debug!(
                    "Snapshot lease no longer permits deletes; leaving the rest to the orphan sweep"
                );
                return (deleted, false);
            };

            for result in results {
                match result {
                    Ok(_) => deleted += 1,
                    Err(object_store::Error::NotFound { .. }) => {}
                    Err(err) => {
                        warn!(%err, "Failed to delete snapshot object");
                        all_gone = false;
                    }
                }
            }
        }

        (deleted, all_gone)
    }

    /// If snapshot type is incremental, we will skip existing SST objects in the store based on
    /// their fingerprint. Returns a LiveFile SST name to object key mapping, if SSTs are uploaded
    /// to a path different from their original name (i.e. when part of incremental snapshots).
    ///
    /// Whole-database checkpoints (V3) upload their SSTs and blob files to the shared `ssts/`
    /// prefix under a fingerprint and keep their database-level files under the snapshot prefix.
    async fn upload_snapshot_with_dedup(
        &self,
        snapshot: &PartitionSnapshotMetadata,
        local_snapshot_path: &Path,
        buf: &mut BytesMut,
        progress: &mut SnapshotUploadProgress,
    ) -> anyhow::Result<std::collections::BTreeMap<String, String>> {
        use restate_types::config::SnapshotType;

        let mut file_keys = std::collections::BTreeMap::new();
        let mut total_size = 0usize;
        let mut uploaded_size = 0usize;
        let mut files_uploaded = 0usize;
        let mut files_skipped = 0usize;

        for file in &snapshot.files {
            let filename = strip_leading_slash(&file.name);
            let local_path = local_snapshot_path.join(filename);
            total_size += file.size;

            // `creates_shared` marks a shared SST that did not exist before this upload. Only those
            // may be deleted if the snapshot is not published: any other shared key may be in use.
            let (repository_key, relative_key, must_upload, creates_shared) =
                match (snapshot.version, self.snapshot_type) {
                    (SnapshotFormatVersion::V3, _) | (_, SnapshotType::Incremental) => {
                        let fingerprint = sst_fingerprint(&local_path).await?;
                        let sst_name = format!("{fingerprint}.sst");
                        let sst_key = self
                            .partition_snapshots_prefix(snapshot.partition_id)
                            .join("ssts")
                            .join(sst_name.as_str());

                        let head = self.object_store.head(&sst_key).await;
                        let creates_shared =
                            matches!(head, Err(object_store::Error::NotFound { .. }));
                        let must_upload = match head {
                            Ok(meta) if meta.size as usize != file.size => {
                                warn!(
                                    sst = %filename,
                                    fingerprint = %fingerprint,
                                    expected_size = file.size,
                                    actual_size = meta.size,
                                    "Existing object at fingerprint key has unexpected size; \
                                    re-uploading to overwrite the corrupt object"
                                );
                                true
                            }
                            Ok(_) => {
                                debug!(
                                    sst = %filename,
                                    fingerprint = %fingerprint,
                                    size = file.size,
                                    "SST already exists in repository (same fingerprint), skipping"
                                );
                                files_skipped += 1;
                                false
                            }
                            Err(object_store::Error::NotFound { .. }) => true,
                            Err(e) => {
                                warn!(
                                    sst = %filename,
                                    error = %e,
                                    "Failed to check if SST exists, uploading to be safe"
                                );
                                true
                            }
                        };

                        let relative_key = format!("ssts/{sst_name}");
                        (sst_key, Some(relative_key), must_upload, creates_shared)
                    }
                    (_, SnapshotType::Full) => {
                        let key = self.snapshot_file_path(snapshot, filename);
                        (key, None, true, false)
                    }
                };

            if must_upload {
                put_snapshot_object(
                    &local_path,
                    &repository_key,
                    &self.object_store,
                    buf,
                    self.upload_part_size,
                    self.upload_single_put_threshold,
                )
                .await?;
                debug!(
                    sst = %filename,
                    size = file.size,
                    repository_key = %repository_key,
                    "Uploaded SST to repository"
                );

                files_uploaded += 1;
                uploaded_size += file.size;
                if relative_key.is_none() {
                    progress.own_objects.push(repository_key);
                } else if creates_shared {
                    progress.created_shared_ssts.push(repository_key);
                }
            }

            if let Some(key) = relative_key {
                file_keys.insert(file.name.clone(), key);
            }
        }

        if snapshot.version == SnapshotFormatVersion::V3 {
            for file in &snapshot.whole_db_files {
                let filename = strip_leading_slash(&file.name);
                let local_path = local_snapshot_path.join(filename);
                total_size += file.size;

                if filename.ends_with(".blob") {
                    let fingerprint = sst_fingerprint(&local_path).await?;
                    let blob_name = format!("{fingerprint}.blob");
                    let blob_key = self
                        .partition_snapshots_prefix(snapshot.partition_id)
                        .join("ssts")
                        .join(blob_name.as_str());
                    let head = self.object_store.head(&blob_key).await;
                    let creates_shared = matches!(head, Err(object_store::Error::NotFound { .. }));
                    let must_upload = match head {
                        Ok(meta) if meta.size as usize != file.size => {
                            warn!(
                                file = %filename,
                                fingerprint = %fingerprint,
                                expected_size = file.size,
                                actual_size = meta.size,
                                "Existing object at fingerprint key has unexpected size; \
                                re-uploading to overwrite the corrupt object"
                            );
                            true
                        }
                        Ok(_) => {
                            debug!(
                                file = %filename,
                                fingerprint = %fingerprint,
                                size = file.size,
                                "Blob file already exists in repository (same fingerprint), skipping"
                            );
                            files_skipped += 1;
                            false
                        }
                        Err(object_store::Error::NotFound { .. }) => true,
                        Err(e) => {
                            warn!(
                                file = %filename,
                                error = %e,
                                "Failed to check if blob file exists, uploading to be safe"
                            );
                            true
                        }
                    };
                    if must_upload {
                        put_snapshot_object(
                            &local_path,
                            &blob_key,
                            &self.object_store,
                            buf,
                            self.upload_part_size,
                            self.upload_single_put_threshold,
                        )
                        .await?;
                        files_uploaded += 1;
                        uploaded_size += file.size;
                        if creates_shared {
                            progress.created_shared_ssts.push(blob_key);
                        }
                    }
                    file_keys.insert(file.name.clone(), format!("ssts/{blob_name}"));
                } else {
                    // Database-level files (MANIFEST-*, CURRENT, OPTIONS-*) belong to this
                    // snapshot alone and live under its prefix.
                    let repository_key = self.snapshot_file_path(snapshot, filename);
                    put_snapshot_object(
                        &local_path,
                        &repository_key,
                        &self.object_store,
                        buf,
                        self.upload_part_size,
                        self.upload_single_put_threshold,
                    )
                    .await?;
                    files_uploaded += 1;
                    uploaded_size += file.size;
                    progress.own_objects.push(repository_key);
                }
            }
        }

        if snapshot.version == SnapshotFormatVersion::V3
            || matches!(self.snapshot_type, SnapshotType::Incremental)
        {
            use crate::metric_definitions::SNAPSHOT_UPLOAD_BYTES_DEDUPLICATED;

            let bytes_saved = total_size - uploaded_size;
            let dedup_rate = if total_size > 0 {
                (bytes_saved as f64 / total_size as f64) * 100.0
            } else {
                0.0
            };

            metrics::counter!(SNAPSHOT_UPLOAD_BYTES_DEDUPLICATED).increment(bytes_saved as u64);

            info!(
                partition_id = %snapshot.partition_id,
                snapshot_id = %snapshot.snapshot_id,
                files_uploaded = files_uploaded,
                files_skipped = files_skipped,
                bytes_uploaded = %ByteCount::from(uploaded_size),
                bytes_saved = %ByteCount::from(bytes_saved),
                dedup_rate = format!("{dedup_rate:.1}%"),
                "Snapshot file upload completed"
            );
        }

        Ok(file_keys)
    }

    // It is the outer put method's responsibility to clean up partial progress.
    async fn put_snapshot_inner(
        &self,
        snapshot: &PartitionSnapshotMetadata,
        local_snapshot_path: &Path,
        lease_guard: Arc<SnapshotLeaseGuard>,
    ) -> Result<PutOutcome, PutSnapshotError> {
        let snapshot_prefix = self.base_prefix(snapshot);
        debug!(
            "Uploading snapshot from {:?} to {}",
            local_snapshot_path, snapshot_prefix
        );

        let mut progress = SnapshotUploadProgress::with_snapshot_path(snapshot_prefix);

        let Some(upload_result) = lease_guard
            .run_under_lease(self.upload_snapshot(snapshot, local_snapshot_path, &mut progress))
            .await
        else {
            return Err(PutSnapshotError::from(
                anyhow::anyhow!("lease lost while uploading the snapshot"),
                progress,
            ));
        };
        upload_result?;

        let latest_path = self.latest_snapshot_pointer_path(snapshot.partition_id);
        let maybe_stored = self
            .get_latest_snapshot_metadata_for_update(&latest_path)
            .await
            .map_err(|e| PutSnapshotError::from(e, progress.clone()))?;

        let Some((new_latest, evicted_snapshots)) =
            self.build_latest_v2(snapshot, maybe_stored.as_ref().map(|(l, _)| l))
        else {
            let (stored, _) = maybe_stored.expect("only a stored snapshot can supersede");
            let latest = PartitionSnapshotStatus::try_from(&stored)
                .map_err(|e| PutSnapshotError::from(e, progress.clone()))?;
            return Ok(PutOutcome::Superseded {
                latest,
                discarded: progress,
            });
        };

        let latest_payload = PutPayload::from(
            serde_json::to_string_pretty(&new_latest)
                .map_err(|e| PutSnapshotError::from(e, progress.clone()))?,
        );

        // Uploads can outlive a lease duration, so re-check immediately before publishing rather
        // than trusting the lease we held when the upload started. This narrows, but cannot close,
        // the window: the lease may still lapse between here and the CAS landing. A late writer
        // that loses the race to a newer snapshot is turned away as superseded by build_latest_v2
        // or, if it checked first, by the conditional put.
        if !lease_guard.is_valid() {
            return Err(PutSnapshotError::from(
                anyhow::anyhow!(
                    "lease lost before publishing the snapshot pointer; abandoning snapshot"
                ),
                progress.clone(),
            ));
        }

        let conditions = self.conditional_put_options(maybe_stored.map(|(_, v)| v));
        match self
            .object_store
            .put_opts(&latest_path, latest_payload, conditions)
            .await
        {
            Ok(put_result) => debug!(
                key = ?latest_path,
                etag = %put_result.e_tag.unwrap_or_default(),
                "Successfully updated latest snapshot pointer",
            ),
            Err(err) => {
                let stored = self
                    .resolve_failed_pointer_update(snapshot, &latest_path, err, progress.clone())
                    .await?;
                // A newer snapshot was published on top of ours; it owns eviction from here, and
                // whatever ours would have evicted is left to the orphan sweep.
                if stored.snapshot_id != snapshot.snapshot_id {
                    return PartitionSnapshotStatus::try_from(&stored)
                        .map(PutOutcome::Published)
                        .map_err(|e| PutSnapshotError::from(e, progress));
                }
            }
        }

        #[cfg(not(any(test, feature = "test-util")))]
        let enable_cleanup = true;
        #[cfg(any(test, feature = "test-util"))]
        let enable_cleanup = self.enable_cleanup;

        if enable_cleanup
            && (!evicted_snapshots.is_empty() || self.orphan_scan_due(snapshot.partition_id))
        {
            // Cleanup task handles both evicted snapshot deletion and orphan sweep.
            // We spawn it even when no snapshots are evicted so the orphan sweep runs
            // at most once per ORPHAN_SCAN_INTERVAL.
            self.spawn_cleanup_task(snapshot.partition_id, evicted_snapshots, lease_guard);
        }

        PartitionSnapshotStatus::try_from(&new_latest)
            .map(PutOutcome::Published)
            .map_err(|e| PutSnapshotError::from(e, progress.clone()))
    }

    /// The conditional write of `latest.json` can land even though it returns an error, e.g. on a
    /// timeout, or when a retry finds the write it already made. Re-reads the pointer before
    /// anything is discarded, and returns it if it lists this snapshot: the snapshot is then
    /// published and its files must stay. Otherwise returns the write's error, with the files to
    /// discard only when the pointer is known not to reference them; if the pointer can't be
    /// read, the files are kept for the orphan sweep.
    async fn resolve_failed_pointer_update(
        &self,
        snapshot: &PartitionSnapshotMetadata,
        latest_path: &ObjectPath,
        error: object_store::Error,
        progress: SnapshotUploadProgress,
    ) -> Result<LatestSnapshot, PutSnapshotError> {
        let stored = match self
            .get_latest_snapshot_metadata_for_update(latest_path)
            .await
        {
            Ok(stored) => stored.map(|(latest, _)| latest),
            Err(read_err) => {
                warn!(
                    %error,
                    %read_err,
                    "Snapshot pointer update failed and the pointer can't be re-read; \
                    keeping the uploaded files"
                );
                return Err(PutSnapshotError::from(
                    error,
                    SnapshotUploadProgress::with_snapshot_path(progress.snapshot_complete_path),
                ));
            }
        };

        match stored {
            Some(latest)
                if latest.snapshot_id == snapshot.snapshot_id
                    || latest
                        .retained_snapshots
                        .iter()
                        .any(|retained| retained.snapshot_id == snapshot.snapshot_id) =>
            {
                info!(
                    %error,
                    snapshot_id = %snapshot.snapshot_id,
                    "Snapshot pointer update returned an error, but the pointer lists this snapshot"
                );
                Ok(latest)
            }
            // Only a failed precondition proves the write did not land. After a timeout or any
            // other error the store may still commit it later, after the read above, so keep the
            // files: the orphan sweep collects them if the pointer never lists this snapshot.
            _ if matches!(
                error,
                object_store::Error::Precondition { .. }
                    | object_store::Error::AlreadyExists { .. }
            ) =>
            {
                Err(PutSnapshotError::from(error, progress))
            }
            _ => {
                warn!(
                    %error,
                    snapshot_id = %snapshot.snapshot_id,
                    "Snapshot pointer update failed with an unknown outcome; keeping the uploaded files"
                );
                Err(PutSnapshotError::from(
                    error,
                    SnapshotUploadProgress::with_snapshot_path(progress.snapshot_complete_path),
                ))
            }
        }
    }

    /// Full snapshots keep format V1 so that released nodes can still restore from them;
    /// incremental ones are V2, which those nodes reject up front instead of failing to find
    /// the SSTs.
    fn with_file_keys(
        &self,
        snapshot: &PartitionSnapshotMetadata,
        file_keys: std::collections::BTreeMap<String, String>,
    ) -> PartitionSnapshotMetadata {
        use restate_types::config::SnapshotType;

        let mut snapshot = snapshot.clone();
        if snapshot.version != SnapshotFormatVersion::V3 {
            snapshot.version = match self.snapshot_type {
                SnapshotType::Full => SnapshotFormatVersion::V1,
                SnapshotType::Incremental => SnapshotFormatVersion::V2,
            };
        }
        snapshot.file_keys = file_keys;
        snapshot
    }

    async fn upload_snapshot(
        &self,
        snapshot: &PartitionSnapshotMetadata,
        local_snapshot_path: &Path,
        progress: &mut SnapshotUploadProgress,
    ) -> Result<(), PutSnapshotError> {
        let mut buf = BytesMut::new();

        let file_keys = self
            .upload_snapshot_with_dedup(snapshot, local_snapshot_path, &mut buf, progress)
            .await
            .map_err(|e| PutSnapshotError::from(e, progress.clone()))?;

        let snapshot_with_keys = self.with_file_keys(snapshot, file_keys);

        let metadata_key = self.snapshot_file_path(snapshot, "metadata.json");
        let metadata_json_payload = PutPayload::from(
            serde_json::to_string_pretty(&snapshot_with_keys).expect("Can always serialize JSON"),
        );

        let put_result = self
            .object_store
            .put(&metadata_key, metadata_json_payload)
            .await
            .map_err(|e| PutSnapshotError::from(e, progress.clone()))?;
        progress.own_objects.push(metadata_key.clone());

        debug!(
            key = %metadata_key,
            etag = %put_result.e_tag.unwrap_or_default(),
            "Successfully published snapshot metadata",
        );

        Ok(())
    }

    /// Builds V2 latest snapshot metadata.
    ///
    /// Returns `(LatestSnapshot, Vec<SnapshotReference>)` where the second element contains
    /// snapshots that no longer need to be retained following the metadata update.
    /// If cleanup fails, these snapshots will be orphaned until cleaned up by the sweeper.
    ///
    /// Returns `None` if the snapshot is superseded: it is older than a snapshot already in
    /// `current`, so publishing it would move the pointer backwards. In full mode a snapshot at
    /// the same LSN is published and refreshes the pointer. In incremental mode equal LSNs are
    /// refused too, so an idle partition's duplicate snapshots do not evict older fallback
    /// snapshots; full mode still publishes them, which lets a switch back to full age incremental
    /// snapshots out.
    fn build_latest_v2(
        &self,
        snapshot: &PartitionSnapshotMetadata,
        current: Option<&LatestSnapshot>,
    ) -> Option<(LatestSnapshot, Vec<SnapshotReference>)> {
        let new_snapshot_ref = SnapshotReference::from_metadata(snapshot);

        let mut retained_snapshots = current
            .map(|l| l.effective_retained_snapshots())
            .unwrap_or_default();

        // The retained list is checked too, because an older release could leave the top-level
        // pointer behind the newest retained snapshot.
        if let Some(current) = current {
            let newest_lsn = retained_snapshots
                .iter()
                .map(|s| s.min_applied_lsn)
                .fold(current.min_applied_lsn, Lsn::max);
            let superseded = match self.snapshot_type {
                restate_types::config::SnapshotType::Full => snapshot.min_applied_lsn < newest_lsn,
                restate_types::config::SnapshotType::Incremental => {
                    snapshot.min_applied_lsn <= newest_lsn
                }
            };
            if superseded && snapshot.min_applied_lsn == newest_lsn {
                debug!(
                    snapshot_lsn = %snapshot.min_applied_lsn,
                    "A snapshot at this LSN is already published; not publishing a duplicate"
                );
                return None;
            }
            if superseded {
                // Only a writer that lost its lease mid-upload can get here.
                warn!(
                    snapshot_id = %snapshot.snapshot_id,
                    snapshot_lsn = %snapshot.min_applied_lsn,
                    latest_snapshot_id = %current.snapshot_id,
                    newest_lsn = %newest_lsn,
                    "Abandoning snapshot: a newer snapshot was published meanwhile; \
                     leaving the latest snapshot pointer unchanged"
                );
                return None;
            }
        }

        // Retained snapshots are kept in descending LSN order, and the new one is the newest.
        retained_snapshots.insert(0, new_snapshot_ref.clone());

        let evicted_snapshots = retained_snapshots
            .split_off((self.num_retained.get() as usize).min(retained_snapshots.len()));

        let latest = LatestSnapshot {
            version: LatestSnapshotVersion::V2,
            partition_id: snapshot.partition_id,
            log_id: Some(snapshot.log_id),
            cluster_name: snapshot.cluster_name.clone(),
            cluster_fingerprint: snapshot.cluster_fingerprint,
            node_name: snapshot.node_name.clone(),
            created_at: snapshot.created_at,
            snapshot_id: snapshot.snapshot_id,
            min_applied_lsn: snapshot.min_applied_lsn,
            path: new_snapshot_ref.path,
            // Taken from the new snapshot alone, never from `current`.
            node_id: new_snapshot_ref.node_id,
            compatibility: new_snapshot_ref.compatibility,
            data_size_in_bytes: new_snapshot_ref.data_size_in_bytes,
            byte_offsets_base_lsn: new_snapshot_ref.byte_offsets_base_lsn,
            log_byte_offset: new_snapshot_ref.log_byte_offset,
            retained_snapshots,
        };

        Some((latest, evicted_snapshots))
    }

    fn conditional_put_options(&self, version: Option<UpdateVersion>) -> PutOptions {
        // The object_store file provider supports create-if-not-exists but not update-version on
        // put. The file:// protocol is only be enabled in test because of this.
        let use_conditional_update = !matches!(self.destination.scheme(), "file");

        let mode = match (use_conditional_update, version) {
            (true, Some(v)) if v.e_tag.is_some() || v.version.is_some() => PutMode::Update(v),
            (false, _) => PutMode::Overwrite,
            _ => PutMode::Create,
        };

        PutOptions {
            mode,
            ..PutOptions::default()
        }
    }

    fn orphan_scan_due(&self, partition_id: PartitionId) -> bool {
        if !self.orphan_cleanup {
            return false;
        }

        let now = std::time::Instant::now();
        let mut scans = self.next_orphan_scan.lock();
        let next = scans.entry(partition_id).or_insert_with(|| {
            // Spread the first sweep of every partition across the interval after a restart
            // instead of having all partitions sweep at once.
            now + Duration::from_millis(
                1 + restate_util_random::pseudo_random()
                    % (ORPHAN_SCAN_INTERVAL.as_millis() as u64 - 1),
            )
        });
        now >= *next
    }

    /// Returns whether the orphan sweep is due, and if so records it as started now.
    fn claim_orphan_scan(&self, partition_id: PartitionId) -> bool {
        if !self.orphan_scan_due(partition_id) {
            return false;
        }
        self.next_orphan_scan.lock().insert(
            partition_id,
            std::time::Instant::now() + ORPHAN_SCAN_INTERVAL,
        );
        true
    }

    fn spawn_cleanup_task(
        &self,
        partition_id: PartitionId,
        cleanup_snapshots: Vec<SnapshotReference>,
        lease_guard: Arc<SnapshotLeaseGuard>,
    ) {
        let repository = self.clone();
        let task_name = format!("snapshot-cleanup-{}", partition_id);

        let _ = restate_core::TaskCenter::spawn_unmanaged_child(
            restate_core::TaskKind::Disposable,
            task_name,
            async move {
                repository
                    .cleanup_evicted_snapshots(partition_id, cleanup_snapshots, lease_guard)
                    .await;
                Ok::<(), anyhow::Error>(())
            },
        );
    }

    #[instrument(level = "debug", skip_all, fields(%partition_id))]
    async fn cleanup_evicted_snapshots(
        &self,
        partition_id: PartitionId,
        evicted_snapshots: Vec<SnapshotReference>,
        lease_guard: Arc<SnapshotLeaseGuard>,
    ) {
        if !lease_guard.is_valid() {
            debug!("Lease expired before cleanup, aborting");
            return;
        }

        let result = lease_guard
            .run_under_lease(self.cleanup_evicted_snapshots_inner(
                partition_id,
                evicted_snapshots,
                &lease_guard,
            ))
            .await;

        match result {
            Some(Ok(())) => {
                debug!("Cleanup completed successfully");
            }
            Some(Err(e)) => {
                debug!(error = %e, "Cleanup failed");
            }
            None => {
                warn!("Cleanup aborted due to lease loss");
            }
        }
        // lease_guard dropped
    }

    async fn cleanup_evicted_snapshots_inner(
        &self,
        partition_id: PartitionId,
        evicted_snapshots: Vec<SnapshotReference>,
        lease_guard: &Arc<SnapshotLeaseGuard>,
    ) -> anyhow::Result<()> {
        if !lease_guard.is_valid() {
            anyhow::bail!("Lease expired before cleanup could start");
        }

        // Get currently retained snapshots to know which SSTs are still in use.
        // Abort cleanup if we cannot determine this to avoid deleting shared SSTs.
        let retained_snapshots = self
            .get_current_retained_snapshots(partition_id)
            .await
            .context("Cannot proceed with cleanup; aborting to prevent potential data loss")?;

        // Cleanup only runs after latest.json has been published, so an empty retained set means
        // the read was inconsistent. Do not delete evicted snapshots' SSTs without knowing which
        // SSTs the retained snapshots still reference.
        if retained_snapshots.is_empty() {
            warn!(
                %partition_id,
                "No retained snapshots found after publish; skipping evicted snapshot cleanup"
            );
            return Ok(());
        }

        let referenced_sst_keys = self
            .build_referenced_sst_keys(partition_id, &retained_snapshots)
            .await?;

        for snapshot_ref in &evicted_snapshots {
            if !lease_guard.is_valid() {
                debug!(
                    %partition_id,
                    "Lease approaching deadline, aborting remaining cleanup"
                );
                break;
            }

            // Errors are logged inside delete_snapshot_files; if cleanup fails,
            // these snapshots become orphans to be cleaned by future scan-sweep.
            self.delete_snapshot_files(
                partition_id,
                snapshot_ref,
                &referenced_sst_keys,
                lease_guard,
            )
            .await;
        }

        // The retained set is known and non-empty here; sweep anything it does not reference.
        if lease_guard.is_valid() && self.claim_orphan_scan(partition_id) {
            use crate::metric_definitions::{
                SNAPSHOT_ORPHAN_FILES_DELETED, SNAPSHOT_ORPHAN_SCAN_FAILED,
                SNAPSHOT_ORPHAN_SCAN_TOTAL,
            };

            debug!(%partition_id, "Running orphan scan");

            metrics::counter!(SNAPSHOT_ORPHAN_SCAN_TOTAL).increment(1);

            match self
                .find_orphaned_files(
                    partition_id,
                    &retained_snapshots,
                    ORPHAN_MIN_AGE,
                    &referenced_sst_keys,
                )
                .await
            {
                Ok(orphans) if !orphans.ssts.is_empty() || !orphans.snapshots.is_empty() => {
                    let (deleted_ssts, deleted_dirs, failed) = self
                        .cleanup_orphaned_files(partition_id, orphans, lease_guard)
                        .await;
                    metrics::counter!(SNAPSHOT_ORPHAN_FILES_DELETED)
                        .increment((deleted_ssts + deleted_dirs) as u64);
                    if failed {
                        warn!(%partition_id, "Failed to delete some orphaned files");
                        metrics::counter!(SNAPSHOT_ORPHAN_SCAN_FAILED).increment(1);
                    }
                }
                Ok(_) => {
                    debug!(%partition_id, "No orphaned files found during scan");
                }
                Err(err) => {
                    warn!(%partition_id, %err, "Failed to scan for orphaned files");
                    metrics::counter!(SNAPSHOT_ORPHAN_SCAN_FAILED).increment(1);
                }
            }
        }

        Ok(())
    }

    /// Get retained snapshots for cleanup coordination.
    ///
    /// Returns an error if latest.json exists but cannot be read or parsed, since we cannot
    /// safely determine which SSTs are still referenced by retained snapshots. Cleanup must
    /// abort in this case to avoid deleting shared SSTs that may still be in use.
    async fn get_current_retained_snapshots(
        &self,
        partition_id: PartitionId,
    ) -> anyhow::Result<Vec<SnapshotReference>> {
        let latest_path = self.latest_snapshot_pointer_path(partition_id);
        match self.object_store.get(&latest_path).await {
            Ok(result) => {
                let bytes = result.bytes().await.map_err(|e| {
                    warn!(
                        %partition_id,
                        error = %e,
                        "Failed to read latest.json bytes; cannot determine retained snapshots"
                    );
                    anyhow!("Failed to read latest.json bytes: {}", e)
                })?;
                let latest: LatestSnapshot = serde_json::from_slice(&bytes).map_err(|e| {
                    warn!(
                        %partition_id,
                        error = %e,
                        "Failed to parse latest.json; cannot determine retained snapshots"
                    );
                    anyhow!("Failed to parse latest.json: {}", e)
                })?;
                Ok(latest.effective_retained_snapshots())
            }
            Err(object_store::Error::NotFound { .. }) => {
                // No latest.json means no snapshots exist yet, so no SSTs to protect
                debug!(%partition_id, "No latest.json found; no retained snapshots to protect");
                Ok(vec![])
            }
            Err(e) => {
                warn!(
                    %partition_id,
                    error = %e,
                    "Failed to fetch latest.json; cannot determine retained snapshots"
                );
                Err(anyhow!("Failed to fetch latest.json: {}", e))
            }
        }
    }

    /// Best-effort deletion of snapshot files. Errors are logged but not propagated.
    #[instrument(
        level = "warn",
        skip(self, referenced_sst_keys, lease_guard),
        fields(%partition_id, snapshot_id = %snapshot_ref.snapshot_id)
    )]
    async fn delete_snapshot_files(
        &self,
        partition_id: PartitionId,
        snapshot_ref: &SnapshotReference,
        referenced_sst_keys: &HashSet<ObjectPath>,
        lease_guard: &SnapshotLeaseGuard,
    ) {
        let metadata_path = self
            .prefix
            .clone()
            .join(partition_id.to_string())
            .join(snapshot_ref.path.as_str())
            .join("metadata.json");

        let metadata = match self.object_store.get(&metadata_path).await {
            Ok(data) => {
                let bytes = match data.bytes().await {
                    Ok(b) => b,
                    Err(err) => {
                        warn!(%err, "Failed to read snapshot metadata bytes during cleanup");
                        return;
                    }
                };
                match serde_json::from_slice::<PartitionSnapshotMetadata>(&bytes) {
                    Ok(metadata) => {
                        if let Err(err) = metadata.validate_file_paths() {
                            warn!(%err, "Invalid snapshot metadata during cleanup");
                            return;
                        }
                        metadata
                    }
                    Err(err) => {
                        warn!(%err, "Failed to parse snapshot metadata during cleanup");
                        return;
                    }
                }
            }
            Err(object_store::Error::NotFound { .. }) => {
                // already deleted, this is fine
                return;
            }
            Err(err) => {
                warn!(%err, "Failed to fetch snapshot metadata during cleanup");
                return;
            }
        };

        let mut unreferenced = Vec::new();
        let files = metadata.files.iter().map(|file| file.name.as_str()).chain(
            metadata
                .whole_db_files
                .iter()
                .map(|file| file.name.as_str()),
        );
        for file_name in files {
            let filename = strip_leading_slash(file_name);
            let path = self.resolve_file_path(
                partition_id,
                metadata.file_keys.get(file_name).map(|s| s.as_str()),
                &snapshot_ref.path,
                filename,
            );

            if referenced_sst_keys.contains(&path) {
                debug!(%path, "Skipping deletion of file still referenced by retained snapshots");
                continue;
            }

            unreferenced.push(path);
        }

        let (_, files_gone) = self.delete_under_lease(unreferenced, lease_guard).await;
        let mut any_failed = !files_gone;

        // Only delete metadata.json after all SST deletions succeed.
        // This ensures retries can still identify which SSTs need to be deleted.
        // If we deleted metadata while SSTs remain, subsequent retries would see
        // NotFound for metadata.json and return Ok(()), leaving orphaned SSTs.
        if files_gone {
            // metadata.json belongs only to this snapshot, so deleting it needs no leased fence.
            match self.object_store.delete(&metadata_path).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(err) => {
                    warn!(%metadata_path, %err, "Failed to delete snapshot metadata");
                    any_failed = true;
                }
            }
        }

        if any_failed {
            warn!(
                "Failed to clean up old snapshot; repeated failures may lead to increased object store usage"
            );
        }
    }

    /// Returns the partition's retained snapshot references, most-recent first (descending archived
    /// LSN), or an empty vec if the repository holds no snapshot for the partition. Selecting a
    /// snapshot suitable for a given target LSN is the caller's responsibility.
    pub(crate) async fn get_snapshot_candidates(
        &self,
        partition_id: PartitionId,
    ) -> anyhow::Result<Vec<SnapshotReference>> {
        let latest_path = self.latest_snapshot_pointer_path(partition_id);

        let latest = match self.object_store.get(&latest_path).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => {
                debug!("Latest snapshot data not found in repository");
                return Ok(vec![]);
            }
            Err(err) => return Err(err.into()),
        };

        let latest: LatestSnapshot = serde_json::from_slice(&latest.bytes().await?)?;
        debug!(snapshot_id = %latest.snapshot_id, "Latest snapshot metadata: {latest:?}");

        Metadata::with_current(|m| {
            let nodes_config = m.nodes_config_ref();
            latest.validate(
                nodes_config.cluster_name(),
                nodes_config.cluster_fingerprint(),
            )?;
            anyhow::Ok(())
        })
        .with_context(|| format!("'{latest_path}' has validation errors"))?;

        Ok(latest.effective_retained_snapshots())
    }

    /// Downloads the partition's latest snapshot, or returns `None` if the repository holds no
    /// snapshot for the partition. Unlike [`super::Snapshots::download_snapshot`], this does not
    /// fall back to older retained snapshots. It is the caller's responsibility to delete the
    /// snapshot directory when it is no longer needed.
    pub async fn get_latest(
        &self,
        partition_id: PartitionId,
        cancellation: &CancellationToken,
    ) -> anyhow::Result<Option<LocalPartitionSnapshot>> {
        let candidates = self.get_snapshot_candidates(partition_id).await?;
        let Some(latest) = candidates.first() else {
            return Ok(None);
        };
        Ok(Some(
            self.get_snapshot(partition_id, latest, cancellation)
                .await?,
        ))
    }

    /// Downloads the snapshot `snapshot_ref` into a staging directory. It is the caller's
    /// responsibility to delete the snapshot directory when it is no longer needed.
    ///
    /// If `cancellation` fires mid-download, in-flight downloads are aborted and drained before
    /// the staging directory is removed, and an error is returned.
    #[instrument(
        level = "error",
        skip_all,
        fields(%partition_id, snapshot_id = %snapshot_ref.snapshot_id),
    )]
    pub(crate) async fn get_snapshot(
        &self,
        partition_id: PartitionId,
        snapshot_ref: &SnapshotReference,
        cancellation: &CancellationToken,
    ) -> Result<LocalPartitionSnapshot, GetSnapshotError> {
        let _inflight = InflightGuard::new(metrics::gauge!(SNAPSHOT_DOWNLOAD_INFLIGHT));

        let mut snapshot_metadata = self
            .get_snapshot_metadata(partition_id, snapshot_ref)
            .await?;

        if !self.staging_dir.exists() {
            std::fs::create_dir_all(&self.staging_dir).map_err(GetSnapshotError::unavailable)?;
        }

        // The snapshot ingest directory should be on the same filesystem as the partition store
        // to minimize IO and disk space usage during import.
        let snapshot_dir = TempDir::with_prefix_in(
            format!("{}-", snapshot_metadata.snapshot_id),
            &self.staging_dir,
        )
        .map_err(GetSnapshotError::unavailable)?;
        debug!(path = %snapshot_dir.path().display(), "Downloading snapshot");

        self.download_snapshot_files(
            partition_id,
            snapshot_ref,
            &mut snapshot_metadata,
            snapshot_dir.path(),
            cancellation,
        )
        .await?;

        info!(
            snapshot_id = %snapshot_metadata.snapshot_id,
            path = %snapshot_dir.path().display(),
            "Downloaded partition snapshot",
        );
        // Transfer ownership of the staging directory from the `TempDir` (which auto-cleans on
        // an early return mid-download) to the snapshot's `SnapshotDir`, which removes it on drop
        // whether the subsequent import succeeds or fails (see #4838).
        Ok(LocalPartitionSnapshot {
            base_dir: SnapshotDir::new(snapshot_dir.keep()),
            version: snapshot_metadata.version,
            log_id: snapshot_metadata.log_id,
            min_applied_lsn: snapshot_metadata.min_applied_lsn,
            db_comparator_name: snapshot_metadata.db_comparator_name,
            files: snapshot_metadata.files,
            whole_db_files: snapshot_metadata.whole_db_files,
            key_range: snapshot_metadata.key_range,
            compatibility: snapshot_metadata.compatibility,
            byte_offsets_base_lsn: snapshot_metadata.byte_offsets_base_lsn,
            log_byte_offset: snapshot_metadata.log_byte_offset,
            partition_store_byte_offset: snapshot_metadata.partition_store_byte_offset,
        })
    }

    /// Downloads the files of `snapshot_metadata` into `snapshot_dir`, which must exist.
    async fn download_snapshot_files(
        &self,
        partition_id: PartitionId,
        snapshot_ref: &SnapshotReference,
        snapshot_metadata: &mut PartitionSnapshotMetadata,
        snapshot_dir: &Path,
        cancellation: &CancellationToken,
    ) -> Result<(), GetSnapshotError> {
        let directory = snapshot_dir.to_string_lossy().to_string();
        let concurrency_limiter = Arc::new(Semaphore::new(DOWNLOAD_CONCURRENCY_LIMIT));
        let mut downloads = JoinSet::new();
        let mut task_handles = HashMap::with_capacity(
            snapshot_metadata.files.len() + snapshot_metadata.whole_db_files.len(),
        );

        let pending_files: Vec<(String, usize)> = snapshot_metadata
            .files
            .iter()
            .map(|file| (file.name.clone(), file.size))
            .chain(
                snapshot_metadata
                    .whole_db_files
                    .iter()
                    .map(|file| (file.name.clone(), file.size)),
            )
            .collect();

        for (file_name, expected_size) in pending_files {
            let filename = strip_leading_slash(&file_name);
            let key = self.resolve_file_path(
                partition_id,
                snapshot_metadata
                    .file_keys
                    .get(&file_name)
                    .map(String::as_str),
                &snapshot_ref.path,
                filename,
            );
            let local_path = snapshot_dir.join(filename);
            let concurrency_limiter = Arc::clone(&concurrency_limiter);
            let object_store = Arc::clone(&self.object_store);
            let snapshot_id = snapshot_metadata.snapshot_id;
            let snapshot_filename = filename.to_owned();
            let downloaded_bytes = metrics::counter!(SNAPSHOT_DOWNLOAD_BYTES);

            let handle = downloads.build_task().name(filename).spawn(async move {
                let _permit = concurrency_limiter.acquire().await.map_err(GetSnapshotError::unavailable)?;
                debug!(%key, "Downloading snapshot object");
                let mut file_data = StreamReader::new(
                    object_store
                        .get(&key)
                        .await
                        .map_err(|err| GetSnapshotError::from_object_store(err, format!("failed to download partition {partition_id} snapshot {snapshot_id} file {key:?}")))?
                        .into_stream()
                        .inspect_ok(|chunk| downloaded_bytes.increment(chunk.len() as u64)),
                );

                if let Some(parent) = local_path.parent() {
                    tokio::fs::create_dir_all(parent).await.map_err(GetSnapshotError::unavailable)?;
                }
                let mut snapshot_file =
                    tokio::fs::File::create_new(&local_path).await.map_err(|e| {
                        GetSnapshotError::Unavailable(anyhow!("Failed to create local partition {partition_id} snapshot file {local_path:?}: {e}"))
                    })?;
                let size = io::copy(&mut file_data, &mut snapshot_file)
                    .await
                    .map_err(|e| GetSnapshotError::Unavailable(anyhow!("Failed to download snapshot object {:?}: {}", key, e)))?;
                snapshot_file.shutdown().await.map_err(GetSnapshotError::unavailable)?;
                snapshot_file
                    .sync_all()
                    .await
                    .map_err(GetSnapshotError::unavailable)?;

                if size != expected_size as u64 {
                    return Err(GetSnapshotError::Defective(anyhow!("Downloaded partition {partition_id} snapshot {snapshot_id} component file {:?} has unexpected size: expected: {}, actual: {}", snapshot_filename, expected_size, size)));
                }
                debug!(
                    %key,
                    ?size,
                    "Downloaded snapshot object {}",
                    local_path.display(),
                );
                Ok(())
            }.instrument(Span::current())).map_err(GetSnapshotError::unavailable)?;
            task_handles.insert(handle.id(), filename.to_string());
        }
        // patch the directory path to reflect the actual location on the restoring node
        for file in &mut snapshot_metadata.files {
            file.directory.clone_from(&directory);
        }

        loop {
            let next = tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    abort_tasks(downloads).await;
                    return Err(GetSnapshotError::Unavailable(anyhow!("Snapshot download cancelled")));
                }
                next = downloads.join_next() => next,
            };
            match next {
                None => {
                    debug!(snapshot_id = %snapshot_metadata.snapshot_id, "All download tasks completed");
                    break;
                }
                Some(Err(join_error)) => {
                    let failed_id = task_handles.get(&join_error.id());
                    abort_tasks(downloads).await;
                    return Err(GetSnapshotError::Unavailable(anyhow!(
                        "Failed to download snapshot object {:?}: {}",
                        failed_id,
                        join_error
                    )));
                }
                Some(Ok(Err(error))) => {
                    abort_tasks(downloads).await;
                    return Err(error);
                }
                Some(Ok(Ok(_))) => {}
            }
        }
        Ok(())
    }

    /// Fetches the metadata of `snapshot_ref` without downloading its data files.
    pub(crate) async fn get_snapshot_metadata(
        &self,
        partition_id: PartitionId,
        snapshot_ref: &SnapshotReference,
    ) -> Result<PartitionSnapshotMetadata, GetSnapshotError> {
        let snapshot_metadata_path = self
            .prefix
            .clone()
            .join(partition_id.to_string())
            .join(snapshot_ref.path.as_str())
            .join("metadata.json");

        let snapshot_metadata = self
            .object_store
            .get(&snapshot_metadata_path)
            .await
            .map_err(|err| {
                GetSnapshotError::from_object_store(
                    err,
                    format!("failed to fetch snapshot metadata '{snapshot_metadata_path}'"),
                )
            })?
            .bytes()
            .await
            .map_err(GetSnapshotError::unavailable)?;
        parse_snapshot_metadata(&snapshot_metadata).map_err(GetSnapshotError::Defective)
    }

    /// Downloads a whole-database checkpoint's files into `destination`, which must not exist
    /// yet, and fsyncs them. The caller renames it into place only after this returns.
    pub(crate) async fn download_whole_db_snapshot(
        &self,
        partition_id: PartitionId,
        snapshot_ref: &SnapshotReference,
        snapshot_metadata: &mut PartitionSnapshotMetadata,
        destination: &Path,
        cancellation: &CancellationToken,
    ) -> Result<(), GetSnapshotError> {
        tokio::fs::create_dir_all(destination)
            .await
            .map_err(GetSnapshotError::unavailable)?;
        self.download_snapshot_files(
            partition_id,
            snapshot_ref,
            snapshot_metadata,
            destination,
            cancellation,
        )
        .await?;
        let directory = tokio::fs::File::open(destination)
            .await
            .map_err(GetSnapshotError::unavailable)?;
        directory
            .sync_all()
            .await
            .map_err(GetSnapshotError::unavailable)?;
        Ok(())
    }

    /// Retrieve the latest snapshot metadata from the snapshot repository
    ///
    /// If there are multiple retained snapshots, the archived LSN will be that of the earliest
    /// snapshot's LSN. This allows restoring any of the retained snapshots.
    pub async fn get_latest_partition_snapshot_status(
        &self,
        partition_id: PartitionId,
    ) -> anyhow::Result<Option<PartitionSnapshotStatus>> {
        let latest_path = self.latest_snapshot_pointer_path(partition_id);

        let latest = match self.object_store.get(&latest_path).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => {
                debug!("Latest snapshot data not found in repository");
                return Ok(None);
            }
            Err(err) => {
                return Err(anyhow::Error::new(err).context(format!(
                    "couldn't fetch '{latest_path}' from snapshot repository"
                )));
            }
        };

        let latest: LatestSnapshot = serde_json::from_slice(&latest.bytes().await?)?;
        debug!(partition_id = %partition_id, snapshot_id = %latest.snapshot_id, "Latest snapshot metadata: {:?}", latest);

        Ok(Some(PartitionSnapshotStatus::try_from(&latest)?))
    }

    async fn get_latest_snapshot_metadata_for_update(
        &self,
        path: &ObjectPath,
    ) -> anyhow::Result<Option<(LatestSnapshot, UpdateVersion)>> {
        debug!(%path, "Getting latest snapshot pointer for update");
        match self.object_store.get(path).await {
            Ok(result) => {
                let version = UpdateVersion {
                    e_tag: result.meta.e_tag.clone(),
                    version: result.meta.version.clone(),
                };
                let latest: LatestSnapshot = serde_json::from_slice(&result.bytes().await?)
                    .map_err(|e| anyhow!("Failed to parse latest snapshot metadata: {}", e))?;

                Metadata::with_current(|m| {
                    let nodes_config = m.nodes_config_ref();
                    let fingerprint = nodes_config.cluster_fingerprint();
                    let cluster_name = nodes_config.cluster_name();
                    latest.validate(cluster_name, fingerprint)?;
                    anyhow::Ok(())
                })?;

                Ok(Some((latest, version)))
            }
            Err(object_store::Error::NotFound { .. }) => {
                debug!("No latest snapshot pointer found, will create one");
                Ok(None)
            }
            Err(err) => {
                bail!("Failed to get latest snapshot pointer: {}", err);
            }
        }
    }

    fn latest_snapshot_pointer_path(&self, partition_id: PartitionId) -> ObjectPath {
        self.partition_snapshots_prefix(partition_id)
            .join("latest.json")
    }

    fn partition_snapshots_prefix(&self, partition_id: PartitionId) -> ObjectPath {
        self.prefix.clone().join(partition_id.to_string())
    }

    fn base_prefix(&self, snapshot_metadata: &PartitionSnapshotMetadata) -> ObjectPath {
        self.partition_snapshots_prefix(snapshot_metadata.partition_id)
            .join(UniqueSnapshotKey::from_metadata(snapshot_metadata).padded_key())
    }

    fn snapshot_file_path(
        &self,
        snapshot_metadata: &PartitionSnapshotMetadata,
        filename: &str,
    ) -> ObjectPath {
        self.base_prefix(snapshot_metadata).join(filename)
    }

    /// Resolves a file reference to its full object path.
    ///
    /// Handles two storage formats:
    /// - Incremental snapshots: `relative_key` contains "ssts/{fingerprint}.sst"
    /// - Legacy full snapshots: file is stored at `{snapshot_path}/{filename}`
    fn resolve_file_path(
        &self,
        partition_id: PartitionId,
        relative_key: Option<&str>,
        snapshot_path: &str,
        filename: &str,
    ) -> ObjectPath {
        if let Some(key) = relative_key {
            // Incremental snapshot: the key is relative to the partition prefix, e.g.
            // "ssts/{fingerprint}.sst". `join` escapes '/', so append it segment by segment.
            key.split('/').fold(
                self.prefix.clone().join(partition_id.to_string()),
                |path, segment| path.join(segment),
            )
        } else {
            // Legacy full snapshot: SST is in snapshot-specific directory
            self.prefix
                .clone()
                .join(partition_id.to_string())
                .join(snapshot_path)
                .join(filename)
        }
    }

    async fn scan_partition_files(
        &self,
        partition_id: PartitionId,
    ) -> anyhow::Result<SnapshotInventory> {
        let prefix = self.partition_snapshots_prefix(partition_id);
        let prefix_str = format!("{}/", prefix.as_ref());
        let stream = self.object_store.list(Some(&prefix));

        let mut scan = SnapshotInventory::default();

        futures::pin_mut!(stream);
        while let Some(meta) = stream.try_next().await? {
            let path_str = meta.location.as_ref();

            let object_path = match path_str.strip_prefix(&prefix_str) {
                Some(path) => path,
                None => continue,
            };

            let last_modified = MillisSinceEpoch::new(
                u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or_default(),
            );

            if sweep_patterns::is_shared_file(object_path) {
                scan.shared_sst_files.insert(meta.location, last_modified);
            } else if sweep_patterns::is_snapshot_file(object_path)
                && let Some(dir_name) =
                    sweep_patterns::extract_snapshot_prefix(object_path).map(String::from)
            {
                scan.snapshot_prefixes
                    .entry(dir_name)
                    .and_modify(|newest| *newest = (*newest).max(last_modified))
                    .or_insert(last_modified);
            }
        }

        trace!(
            %partition_id,
            sst_count = scan.shared_sst_files.len(),
            dir_count = scan.snapshot_prefixes.len(),
            "Scanned partition files"
        );

        Ok(scan)
    }

    /// Builds the set of SST keys referenced by the given retained snapshots.
    ///
    /// Returns an error if any retained snapshot's metadata cannot be read or parsed
    /// to prevent orphan cleanup from deleting SSTs that are still referenced.
    async fn build_referenced_sst_keys(
        &self,
        partition_id: PartitionId,
        retained_snapshots: &[SnapshotReference],
    ) -> anyhow::Result<HashSet<ObjectPath>> {
        let mut referenced_sst_keys = HashSet::new();

        for retained_ref in retained_snapshots {
            let retained_metadata_path = self
                .prefix
                .clone()
                .join(partition_id.to_string())
                .join(retained_ref.path.as_str())
                .join("metadata.json");

            let data = match self.object_store.get(&retained_metadata_path).await {
                Ok(data) => data,
                Err(object_store::Error::NotFound { .. }) => {
                    // Metadata missing - could be race condition or transient failure.
                    // Bail to prevent potential data loss as we can't know which SSTs are retained.
                    warn!(
                        path = %retained_ref.path,
                        "Retained snapshot metadata not found - aborting to prevent data loss"
                    );
                    return Err(anyhow::anyhow!(
                        "Cannot verify retained snapshot {}: metadata not found",
                        retained_ref.path
                    ));
                }
                Err(err) => {
                    return Err(anyhow::anyhow!(
                        "Failed to read metadata for retained snapshot {}: {}",
                        retained_ref.path,
                        err
                    ));
                }
            };

            let bytes = data.bytes().await.context(format!(
                "Failed to read metadata bytes for retained snapshot {}",
                retained_ref.path
            ))?;

            let retained_metadata: PartitionSnapshotMetadata = serde_json::from_slice(&bytes)
                .context(format!(
                    "Failed to parse metadata for retained snapshot {}",
                    retained_ref.path
                ))?;
            retained_metadata.validate_file_paths().context(format!(
                "Invalid metadata for retained snapshot {}",
                retained_ref.path
            ))?;

            let files = retained_metadata
                .files
                .iter()
                .map(|file| file.name.as_str())
                .chain(
                    retained_metadata
                        .whole_db_files
                        .iter()
                        .map(|file| file.name.as_str()),
                );
            for file_name in files {
                let filename = strip_leading_slash(file_name);
                let key = self.resolve_file_path(
                    partition_id,
                    retained_metadata
                        .file_keys
                        .get(file_name)
                        .map(|s| s.as_str()),
                    &retained_ref.path,
                    filename,
                );
                referenced_sst_keys.insert(key);
            }
        }

        Ok(referenced_sst_keys)
    }

    /// Finds orphaned files in the repository by scanning all files and comparing
    /// against the retained snapshots list.
    ///
    /// Files are only considered orphaned if they are older than `min_age` to avoid
    /// deleting files from in-flight uploads or CRR replication.
    async fn find_orphaned_files(
        &self,
        partition_id: PartitionId,
        retained_snapshots: &[SnapshotReference],
        min_age: Duration,
        referenced_ssts: &HashSet<ObjectPath>,
    ) -> anyhow::Result<OrphanedPaths> {
        let scan = self.scan_partition_files(partition_id).await?;
        let age_threshold = WallClock::now_ms() - min_age;

        let retained_prefixes: HashSet<&str> =
            retained_snapshots.iter().map(|r| r.path.as_str()).collect();

        let orphaned_ssts: Vec<ObjectPath> = scan
            .shared_sst_files
            .into_iter()
            .filter(|(path, modified)| !referenced_ssts.contains(path) && *modified < age_threshold)
            .map(|(path, _)| path)
            .collect();

        let orphaned_snapshots: Vec<String> = scan
            .snapshot_prefixes
            .into_iter()
            .filter(|(prefix, newest_modified)| {
                !retained_prefixes.contains(prefix.as_str()) && *newest_modified < age_threshold
            })
            .map(|(prefix, _)| prefix)
            .collect();

        if !orphaned_ssts.is_empty() || !orphaned_snapshots.is_empty() {
            info!(
                %partition_id,
                orphaned_sst_count = orphaned_ssts.len(),
                orphaned_snapshot_count = orphaned_snapshots.len(),
                "Found orphaned files during repository scan"
            );
        }

        Ok(OrphanedPaths {
            ssts: orphaned_ssts,
            snapshots: orphaned_snapshots,
        })
    }

    /// Cleans up orphaned files discovered during a repository scan.
    /// Should be called with an active lease to prevent races.
    async fn cleanup_orphaned_files(
        &self,
        partition_id: PartitionId,
        orphans: OrphanedPaths,
        lease_guard: &Arc<SnapshotLeaseGuard>,
    ) -> (usize, usize, bool) {
        let (deleted_ssts, ssts_gone) = self.delete_under_lease(orphans.ssts, lease_guard).await;
        let mut failed = !ssts_gone;

        let partition_prefix = self.partition_snapshots_prefix(partition_id);
        let partition_prefix_str = format!("{}/", partition_prefix.as_ref());
        let mut deleted_snapshots = 0;
        for snapshot_prefix in orphans.snapshots {
            if !lease_guard.is_valid() {
                debug!(%partition_id, "Lease expired during orphan cleanup, aborting");
                failed = true;
                break;
            }

            // Like the scan, leave objects that are not recognised snapshot files alone.
            let snapshot_path = partition_prefix.clone().join(snapshot_prefix.as_str());
            let files: Vec<ObjectPath> = match self
                .object_store
                .list(Some(&snapshot_path))
                .map_ok(|meta| meta.location)
                .try_filter(|location| {
                    std::future::ready(
                        location
                            .as_ref()
                            .strip_prefix(&partition_prefix_str)
                            .is_some_and(sweep_patterns::is_snapshot_file),
                    )
                })
                .try_collect()
                .await
            {
                Ok(files) => files,
                Err(err) => {
                    warn!(%snapshot_prefix, %err, "Failed to list files in orphaned snapshot prefix");
                    failed = true;
                    continue;
                }
            };

            let (_, files_gone) = self.delete_under_lease(files, lease_guard).await;
            if files_gone {
                debug!(%snapshot_prefix, "Deleted orphaned snapshot directory");
                deleted_snapshots += 1;
            } else {
                failed = true;
            }
        }

        if deleted_ssts > 0 || deleted_snapshots > 0 {
            info!(
                %partition_id,
                deleted_ssts,
                deleted_snapshots,
                "Cleaned up orphaned files"
            );
        }

        (deleted_ssts, deleted_snapshots, failed)
    }
}

// Strip the leading "/" character from RocksDB LiveFile names
fn strip_leading_slash(name: &str) -> &str {
    name.trim_start_matches('/')
}

/// Objects written by a snapshot upload, for deleting them if the snapshot is not published.
#[derive(Clone, Debug)]
struct SnapshotUploadProgress {
    pub snapshot_complete_path: ObjectPath,
    /// Objects under the snapshot's own prefix; nothing else references them.
    pub own_objects: Vec<ObjectPath>,
    /// Shared SSTs in the `ssts/` prefix that this upload created.
    pub created_shared_ssts: Vec<ObjectPath>,
}

impl SnapshotUploadProgress {
    fn with_snapshot_path(snapshot_complete_path: ObjectPath) -> Self {
        SnapshotUploadProgress {
            snapshot_complete_path,
            own_objects: vec![],
            created_shared_ssts: vec![],
        }
    }
}

enum PutOutcome {
    Published(PartitionSnapshotStatus),
    /// The repository already holds a snapshot at least as new; this one was not published and
    /// its uploaded files are to be discarded.
    Superseded {
        latest: PartitionSnapshotStatus,
        discarded: SnapshotUploadProgress,
    },
}

#[derive(Debug, thiserror::Error)]
#[error("failed to upload snapshot to {}: {error}", progress.snapshot_complete_path)]
struct PutSnapshotError {
    pub progress: SnapshotUploadProgress,
    pub error: anyhow::Error,
}

impl PutSnapshotError {
    fn from<E>(error: E, progress: SnapshotUploadProgress) -> Self
    where
        E: Into<anyhow::Error>,
    {
        PutSnapshotError {
            error: error.into(),
            progress,
        }
    }
}

// The object_store `put_multipart` method does not currently support PutMode, so we cannot pass
// a CAS condition here. Full snapshots write to per-snapshot-id paths, so collisions are not
// expected. Incremental snapshots write SSTs to keys derived from their fingerprint, where a
// concurrent writer of the same key writes identical bytes.
async fn put_snapshot_object(
    file_path: &Path,
    key: &ObjectPath,
    object_store: &Arc<dyn ObjectStore>,
    buf: &mut BytesMut,
    part_size: usize,
    single_put_threshold: u64,
) -> anyhow::Result<object_store::PutResult> {
    debug!(path = ?file_path, "Putting snapshot object from local file");
    let uploaded_bytes = metrics::counter!(SNAPSHOT_UPLOAD_BYTES);
    let uploaded_bytes_after_dedup = metrics::counter!(SNAPSHOT_UPLOADED_BYTES);
    let mut snapshot = tokio::fs::File::open(file_path).await?;

    let file_len = snapshot.metadata().await?.len();
    if file_len < single_put_threshold {
        let payload = PutPayload::from(tokio::fs::read(file_path).await?);
        let result = object_store.put(key, payload).await?;
        uploaded_bytes.increment(file_len);
        uploaded_bytes_after_dedup.increment(file_len);
        return Ok(result);
    }

    // Grow the parts of very large files to stay within the maximum number of parts.
    let part_size = part_size.max(file_len.div_ceil(MULTIPART_UPLOAD_MAX_PARTS) as usize);

    debug!("Performing multipart upload for {key}");
    let mut upload = object_store.put_multipart(key).await?;

    let result: anyhow::Result<_> = async {
        loop {
            let mut len = 0;
            buf.reserve(part_size);

            // Ensure full buffer unless at EOF
            while buf.len() < part_size {
                len = snapshot.read_buf(buf).await?;
                if len == 0 {
                    break;
                }
            }

            if !buf.is_empty() {
                let part = buf.split().freeze();
                let part_len = part.len() as u64;
                upload.put_part(PutPayload::from_bytes(part)).await?;
                uploaded_bytes.increment(part_len);
                uploaded_bytes_after_dedup.increment(part_len);
            }

            if len == 0 {
                break;
            }
        }
        upload.complete().await.map_err(|e| anyhow!(e))
    }
    .await;

    match result {
        Ok(r) => Ok(r),
        Err(err) => {
            debug!("Aborting failed multipart upload");
            if let Err(abort_err) = upload.abort().await {
                warn!(error = %abort_err, "Failed to abort multipart upload");
            }
            Err(err)
        }
    }
}

/// Why [`SnapshotRepository::get_snapshot`] failed, which decides whether restoring an older
/// retained snapshot instead can help.
#[derive(Debug, thiserror::Error)]
pub(crate) enum GetSnapshotError {
    /// The snapshot itself is missing or invalid; an older retained snapshot may still restore.
    #[error("snapshot is missing or invalid: {0:#}")]
    Defective(anyhow::Error),
    /// The repository, its credentials or the local node failed, or the download was cancelled.
    /// An older snapshot would fail the same way; retrying this one later may succeed.
    #[error(transparent)]
    Unavailable(anyhow::Error),
}

impl GetSnapshotError {
    fn unavailable(err: impl Into<anyhow::Error>) -> Self {
        Self::Unavailable(err.into())
    }

    /// Classifies the failure to import a downloaded snapshot into RocksDB.
    ///
    /// RocksDB reports a corrupt SST -- a bad footer or magic number, a block checksum mismatch,
    /// or corrupted keys -- as [`rocksdb::ErrorKind::Corruption`], which is the only import failure
    /// that says the snapshot itself is unusable. RocksDB raises it while it prepares the import,
    /// before it installs any of the snapshot's files, and drops the column family it created.
    /// Every other failure (local I/O, no space, shutdown) would hit an older snapshot the same
    /// way and still fails the restore.
    pub(crate) fn from_import(error: RocksError) -> Self {
        if matches!(&error, RocksError::Other(err) if err.kind() == rocksdb::ErrorKind::Corruption)
        {
            Self::Defective(
                anyhow::Error::new(error).context("RocksDB rejected the snapshot's SST files"),
            )
        } else {
            Self::unavailable(error)
        }
    }

    /// The object store has already retried transient failures, so only a missing object says
    /// something about the snapshot.
    fn from_object_store(err: object_store::Error, context: String) -> Self {
        match err {
            object_store::Error::NotFound { .. } => {
                Self::Defective(anyhow::Error::new(err).context(context))
            }
            err => Self::Unavailable(anyhow::Error::new(err).context(context)),
        }
    }
}

/// Parses and validates a snapshot's `metadata.json`. Any error means the snapshot is unusable.
fn parse_snapshot_metadata(bytes: &[u8]) -> anyhow::Result<PartitionSnapshotMetadata> {
    let snapshot_metadata: PartitionSnapshotMetadata = serde_json::from_slice(bytes)?;
    snapshot_metadata.validate_file_paths()?;
    Metadata::with_current(|m| {
        let nodes_config = m.nodes_config_ref();
        snapshot_metadata.validate(
            nodes_config.cluster_name(),
            nodes_config.cluster_fingerprint(),
        )
    })
    .with_context(|| {
        format!(
            "failed validating metadata of snapshot {}",
            snapshot_metadata.snapshot_id
        )
    })?;
    Ok(snapshot_metadata)
}

/// Holds a gauge incremented for as long as the guard lives, so cancelled transfers are released too.
struct InflightGuard(Gauge);

impl InflightGuard {
    fn new(gauge: Gauge) -> Self {
        gauge.increment(1);
        Self(gauge)
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.decrement(1);
    }
}

async fn abort_tasks<T: 'static>(mut join_set: JoinSet<T>) {
    join_set.abort_all();
    while join_set.join_next().await.is_some() {}
}

#[cfg(test)]
#[path = "compatibility_tests.rs"]
mod compatibility_tests;

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
    use std::time::{Duration, SystemTime};

    use ahash::HashSet;
    use bytes::{Bytes, BytesMut};
    use futures::TryStreamExt;
    use futures::stream::BoxStream;
    use jiff::Timestamp;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, UploadPart,
    };
    use tempfile::TempDir;
    use tokio::io::AsyncWriteExt;
    use tokio_util::sync::CancellationToken;
    use tracing::info;
    use url::Url;

    use restate_clock::time::MillisSinceEpoch;
    use restate_clock::{Clock, MockClock};
    use restate_core::{Metadata, TestCoreEnv};
    use restate_object_store_util::create_object_store_client;
    use restate_test_util::tempdir;
    use restate_types::config::{ObjectStoreOptions, SnapshotsOptions};
    use restate_types::identifiers::{PartitionId, SnapshotId};
    use restate_types::logs::{LogId, Lsn, SequenceNumber};
    use restate_types::partitions::PartitionFeatureChange;
    use restate_types::retries::RetryPolicy;
    use restate_types::sharding::KeyRange;
    use restate_types::{GenerationalNodeId, SemanticRestateVersion};

    use crate::snapshots::LEASE_DURATION;
    use crate::snapshots::SnapshotLeaseGuard;
    use crate::snapshots::SnapshotLeaseManager;
    use crate::snapshots::repository::{LatestSnapshotVersion, SnapshotUploadProgress};

    use super::{
        LatestSnapshot, SnapshotReference, SnapshotRepository, UniqueSnapshotKey,
        put_snapshot_object,
    };
    use super::{
        PartitionSnapshotMetadata, SnapshotCompatibility, SnapshotDir, SnapshotFormatVersion,
    };

    /// Wraps an in-memory store, counting single puts and multipart uploads and their parts. Can
    /// fail writes of `latest.json`: with [`FAIL_POINTER_AFTER_WRITE`] the write lands and then
    /// returns an error, with [`FAIL_POINTER_WITHOUT_WRITE`] it doesn't land and times out, and
    /// with [`FAIL_POINTER_PRECONDITION`] it doesn't land and reports a failed precondition.
    #[derive(Debug, Default)]
    struct CountingStore {
        inner: InMemory,
        puts: Arc<AtomicUsize>,
        multiparts: Arc<AtomicUsize>,
        parts: Arc<AtomicUsize>,
        fail_pointer: AtomicU8,
    }

    const FAIL_POINTER_AFTER_WRITE: u8 = 1;
    const FAIL_POINTER_WITHOUT_WRITE: u8 = 2;
    const FAIL_POINTER_PRECONDITION: u8 = 3;

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingStore")
        }
    }

    #[derive(Debug)]
    struct CountingUpload(Box<dyn MultipartUpload>, Arc<AtomicUsize>);

    #[async_trait::async_trait]
    impl MultipartUpload for CountingUpload {
        fn put_part(&mut self, data: PutPayload) -> UploadPart {
            self.1.fetch_add(1, Ordering::Relaxed);
            self.0.put_part(data)
        }

        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            self.0.complete().await
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.0.abort().await
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.puts.fetch_add(1, Ordering::Relaxed);
            let fail = location
                .as_ref()
                .ends_with("latest.json")
                .then(|| self.fail_pointer.load(Ordering::Relaxed))
                .filter(|mode| *mode != 0);
            let timeout = || object_store::Error::Generic {
                store: "CountingStore",
                source: "timed out".into(),
            };
            match fail {
                Some(FAIL_POINTER_AFTER_WRITE) => {
                    self.inner.put_opts(location, payload, opts).await?;
                    Err(timeout())
                }
                Some(FAIL_POINTER_PRECONDITION) => Err(object_store::Error::Precondition {
                    path: location.to_string(),
                    source: "version mismatch".into(),
                }),
                Some(_) => Err(timeout()),
                None => self.inner.put_opts(location, payload, opts).await,
            }
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.multiparts.fetch_add(1, Ordering::Relaxed);
            let upload = self.inner.put_multipart_opts(location, opts).await?;
            Ok(Box::new(CountingUpload(upload, self.parts.clone())))
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[restate_core::test]
    async fn upload_uses_single_put_below_threshold_and_multipart_above() -> anyhow::Result<()> {
        const MIB: usize = 1024 * 1024;

        let dir = tempdir()?;
        let store = Arc::new(CountingStore::default());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let counts = || {
            (
                store.puts.load(Ordering::Relaxed),
                store.multiparts.load(Ordering::Relaxed),
                store.parts.load(Ordering::Relaxed),
            )
        };
        let mut buf = BytesMut::new();

        // (file size, expected puts, multipart uploads, parts) with 5 MiB parts and a 12 MiB threshold
        for (size, expected) in [
            (11 * MIB, (1, 0, 0)),
            (12 * MIB + 1, (0, 1, 3)),
            (10 * MIB, (1, 0, 0)),
        ] {
            let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
            let path = dir.path().join("data.sst");
            tokio::fs::write(&path, &data).await?;
            let key = ObjectPath::from("snapshot/data.sst");

            let before = counts();
            put_snapshot_object(
                &path,
                &key,
                &object_store,
                &mut buf,
                5 * MIB,
                12 * MIB as u64,
            )
            .await?;
            let after = counts();
            assert_eq!(
                expected,
                (after.0 - before.0, after.1 - before.1, after.2 - before.2),
                "{size} byte file"
            );
            assert_eq!(data, object_store.get(&key).await?.bytes().await?.as_ref());
        }

        Ok(())
    }

    #[restate_core::test]
    async fn overwrite_unparsable_latest() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;

        let snapshot_source = tempdir()?;
        let source_dir = snapshot_source.path().to_path_buf();

        let data = b"snapshot-data";
        let mut data_file = tokio::fs::File::create(source_dir.join("data.sst")).await?;
        data_file.write_all(data).await?;
        data_file.shutdown().await?;

        let snapshot = mock_snapshot_metadata(
            "/data.sst".to_owned(),
            source_dir.to_string_lossy().to_string(),
            data.len(),
        );

        let snapshots_destination: TempDir = tempdir()?;
        let destination_dir = snapshots_destination.path().to_owned();
        let opts = SnapshotsOptions {
            destination: Some(
                Url::from_file_path(snapshots_destination.path())
                    .unwrap()
                    .to_string(),
            ),
            ..SnapshotsOptions::default()
        };
        let repository = SnapshotRepository::new_from_config(
            &opts,
            tempdir()?.keep(),
            env.metadata_store_client.clone(),
        )
        .await?
        .unwrap();

        // Write invalid JSON to latest.json
        let latest_path = destination_dir
            .join(PartitionId::MIN.to_string())
            .join("latest.json");
        tokio::fs::create_dir_all(latest_path.parent().unwrap()).await?;
        info!("Creating file: {:?}", latest_path);
        let mut latest = tokio::fs::File::create(&latest_path).await?;
        latest.write_all(b"not valid json").await?;
        latest.shutdown().await?;

        assert!(
            repository
                .put(
                    &snapshot,
                    SnapshotDir::new(source_dir),
                    Arc::new(SnapshotLeaseGuard::noop()),
                )
                .await
                .is_err()
        );

        Ok(())
    }

    #[restate_core::test]
    async fn put_snapshot_local_filesystem() -> anyhow::Result<()> {
        let snapshots_destination = tempdir()?;
        test_put_snapshot(
            Url::from_file_path(snapshots_destination.path())
                .unwrap()
                .to_string(),
        )
        .await
    }

    /// For this test to run, set RESTATE_S3_INTEGRATION_TEST_BUCKET_NAME to a writable S3 bucket name
    #[restate_core::test]
    async fn put_snapshot_s3() -> anyhow::Result<()> {
        let Ok(bucket_name) = std::env::var("RESTATE_S3_INTEGRATION_TEST_BUCKET_NAME") else {
            return Ok(());
        };
        test_put_snapshot(format!("s3://{bucket_name}/integration-test")).await
    }

    async fn test_put_snapshot(destination: String) -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;

        let snapshot_source = tempdir()?;
        let source_dir = snapshot_source.path().to_path_buf();

        let destination_url = Url::parse(destination.as_str())?;
        let latest_path = ObjectPath::from(destination_url.path().to_string())
            .join(PartitionId::MIN.to_string())
            .join("latest.json");
        let object_store = create_object_store_client(
            destination_url.clone(),
            &ObjectStoreOptions::default(),
            &RetryPolicy::None,
        )
        .await?;

        let latest = object_store.get(&latest_path).await;
        assert!(matches!(latest, Err(object_store::Error::NotFound { .. })));

        let data = b"snapshot-data";
        let mut data_file = tokio::fs::File::create(source_dir.join("data.sst")).await?;
        data_file.write_all(data).await?;
        data_file.shutdown().await?;

        let mut snapshot1 = mock_snapshot_metadata(
            "/data.sst".to_owned(),
            source_dir.to_string_lossy().to_string(),
            data.len(),
        );
        snapshot1.min_applied_lsn = Lsn::new(
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)?
                .as_millis() as u64,
        );

        let opts = SnapshotsOptions {
            destination: Some(destination),
            ..SnapshotsOptions::default()
        };

        let staging_dir = tempdir()?.keep();
        let repository = SnapshotRepository::new_from_config(
            &opts,
            staging_dir.clone(),
            env.metadata_store_client.clone(),
        )
        .await?
        .unwrap();

        repository
            .put(
                &snapshot1,
                SnapshotDir::new(source_dir.clone()),
                Arc::new(SnapshotLeaseGuard::noop()),
            )
            .await?;

        let partition_prefix =
            ObjectPath::from(destination_url.path()).join(snapshot1.partition_id.to_string());

        let snapshot_1_prefix = partition_prefix.clone().join(
            UniqueSnapshotKey::from_metadata(&snapshot1)
                .padded_key()
                .as_str(),
        );

        let data = object_store
            .get(&snapshot_1_prefix.clone().join("data.sst"))
            .await?;
        assert_eq!(data.bytes().await?, Bytes::from_static(b"snapshot-data"));

        let metadata = object_store
            .get(&snapshot_1_prefix.join("metadata.json"))
            .await?;
        let metadata: PartitionSnapshotMetadata = serde_json::from_slice(&metadata.bytes().await?)?;
        assert_eq!(snapshot1.snapshot_id, metadata.snapshot_id);

        let latest = object_store
            .get(&partition_prefix.clone().join("latest.json"))
            .await?;
        let latest: LatestSnapshot = serde_json::from_slice(&latest.bytes().await?)?;
        let (expected_latest, _) = repository.build_latest_v2(&snapshot1, None).unwrap();
        assert_eq!(expected_latest, latest);

        let snapshot_source = tempdir()?;
        let source_dir = snapshot_source.path().to_path_buf();

        let data = b"snapshot-data";
        let mut data_file = tokio::fs::File::create(source_dir.join("data.sst")).await?;
        data_file.write_all(data).await?;
        data_file.shutdown().await?;

        let mut snapshot2 = mock_snapshot_metadata(
            "/data.sst".to_owned(),
            source_dir.to_string_lossy().to_string(),
            data.len(),
        );
        snapshot2.min_applied_lsn = snapshot1.min_applied_lsn.next();

        repository
            .put(
                &snapshot2,
                SnapshotDir::new(source_dir),
                Arc::new(SnapshotLeaseGuard::noop()),
            )
            .await?;

        let latest = object_store
            .get(&partition_prefix.clone().join("latest.json"))
            .await?;
        let latest: LatestSnapshot = serde_json::from_slice(&latest.bytes().await?)?;
        let (expected_latest2, _) = repository.build_latest_v2(&snapshot2, None).unwrap();
        assert_eq!(expected_latest2, latest);

        // Publishing a lower-LSN snapshot after a higher one is abandoned: latest.json stays
        // byte-for-byte unchanged, the stale snapshot's files are deleted, and the caller gets the
        // newer published snapshot back.
        let latest_before = object_store
            .get(&partition_prefix.clone().join("latest.json"))
            .await?
            .bytes()
            .await?;
        let stale_source = tempdir()?;
        tokio::fs::write(stale_source.path().join("data.sst"), data).await?;
        let mut stale = mock_snapshot_metadata(
            "/data.sst".to_owned(),
            stale_source.path().to_string_lossy().to_string(),
            data.len(),
        );
        stale.min_applied_lsn = snapshot1.min_applied_lsn;
        let status = repository
            .put(
                &stale,
                SnapshotDir::new(stale_source.path().to_path_buf()),
                Arc::new(SnapshotLeaseGuard::noop()),
            )
            .await?;
        assert_eq!(status.latest_snapshot_id, snapshot2.snapshot_id);
        assert!(
            object_store
                .list(Some(&repository.base_prefix(&stale)))
                .try_next()
                .await?
                .is_none(),
            "a superseded snapshot's files are deleted"
        );
        let latest_after = object_store
            .get(&partition_prefix.clone().join("latest.json"))
            .await?
            .bytes()
            .await?;
        assert_eq!(latest_before, latest_after);
        let unchanged: LatestSnapshot = serde_json::from_slice(&latest_after)?;
        assert_eq!(unchanged.snapshot_id, snapshot2.snapshot_id);
        assert_eq!(unchanged.min_applied_lsn, snapshot2.min_applied_lsn);

        // A cancelled download fails and leaves nothing behind in the staging directory.
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let candidates = repository.get_snapshot_candidates(PartitionId::MIN).await?;
        assert!(
            repository
                .get_snapshot(PartitionId::MIN, &candidates[0], &cancelled)
                .await
                .is_err()
        );
        assert!(std::fs::read_dir(&staging_dir)?.next().is_none());

        let latest = repository
            .get_snapshot(PartitionId::MIN, &candidates[0], &CancellationToken::new())
            .await?;
        assert_eq!(latest.min_applied_lsn, snapshot2.min_applied_lsn);
        let local_path = latest.base_dir.path().to_string_lossy().to_string();

        // The staging directory exists while the snapshot is held...
        assert!(tokio::fs::try_exists(&local_path).await?);

        // ...and is removed by its owning SnapshotDir once the snapshot is dropped, so failed
        // restores no longer leak downloads (#4838).
        drop(latest);
        assert!(!tokio::fs::try_exists(&local_path).await?);

        Ok(())
    }

    async fn mock_snapshot(
        data: &[u8],
        lsn: Lsn,
    ) -> anyhow::Result<(PartitionSnapshotMetadata, PathBuf)> {
        let snapshot_dir = tempdir()?.keep();

        let mut data_file = tokio::fs::File::create(snapshot_dir.join("data.sst")).await?;
        data_file.write_all(data).await?;
        data_file.shutdown().await?;

        let mut snapshot = mock_snapshot_metadata(
            "/data.sst".to_owned(),
            snapshot_dir.to_string_lossy().to_string(),
            data.len(),
        );
        snapshot.min_applied_lsn = lsn;

        Ok((snapshot, snapshot_dir))
    }

    /// A snapshot published by a writer that lost its lease mid-upload can reach the pointer CAS
    /// after a newer snapshot was already published. It must be abandoned rather than regress the
    /// pointer fields or evict the newer snapshot.
    #[restate_core::test]
    async fn build_latest_v2_abandons_stale_snapshot() -> anyhow::Result<()> {
        let _env = TestCoreEnv::create_with_single_node(1, 1).await;
        let repository = mock_repository(2);

        let newest = SnapshotReference {
            snapshot_id: SnapshotId::new(),
            min_applied_lsn: Lsn::new(100),
            created_at: Timestamp::now(),
            path: "lsn_00000000000000000100-snap_1".to_owned(),
            node_id: None,
            compatibility: None,
            data_size_in_bytes: None,
            byte_offsets_base_lsn: None,
            log_byte_offset: None,
        };
        let current = mock_latest_snapshot(&newest);

        // An older LSN is abandoned.
        let mut late = mock_snapshot_metadata("/data.sst".to_owned(), "/".to_owned(), 0);
        late.min_applied_lsn = Lsn::new(50);
        assert!(
            repository.build_latest_v2(&late, Some(&current)).is_none(),
            "a snapshot older than the latest must be abandoned"
        );

        // An equal LSN is published like any newer snapshot, refreshing the pointer. This keeps
        // an idle partition's snapshot interval from being due again on every check tick.
        let mut equal = mock_snapshot_metadata("/data.sst".to_owned(), "/".to_owned(), 0);
        equal.min_applied_lsn = Lsn::new(100);
        let (latest, evicted) = repository.build_latest_v2(&equal, Some(&current)).unwrap();
        assert_eq!(latest.snapshot_id, equal.snapshot_id);
        assert_eq!(latest.created_at, equal.created_at);
        assert_eq!(latest.min_applied_lsn, Lsn::new(100));
        assert!(evicted.is_empty());

        // Incremental mode refuses an equal LSN instead, so an idle partition's duplicate
        // snapshots cannot evict the older snapshots a restore may fall back to.
        let mut incremental = mock_repository(2);
        incremental.snapshot_type = restate_types::config::SnapshotType::Incremental;
        assert!(
            incremental
                .build_latest_v2(&equal, Some(&current))
                .is_none(),
            "incremental mode must refuse an equal LSN"
        );
        let mut newer_incremental =
            mock_snapshot_metadata("/data.sst".to_owned(), "/".to_owned(), 0);
        newer_incremental.min_applied_lsn = Lsn::new(150);
        let (latest, _) = incremental
            .build_latest_v2(&newer_incremental, Some(&current))
            .expect("incremental mode publishes a newer LSN");
        assert_eq!(latest.snapshot_id, newer_incremental.snapshot_id);
        assert_eq!(latest.min_applied_lsn, Lsn::new(150));

        // A latest.json whose top-level pointer already regressed behind its retained list (as an
        // older release could write) is judged by the newest retained snapshot.
        let regressed_head = SnapshotReference {
            snapshot_id: SnapshotId::new(),
            min_applied_lsn: Lsn::new(80),
            path: "lsn_00000000000000000080-snap_2".to_owned(),
            ..newest.clone()
        };
        let mut regressed = mock_latest_snapshot(&regressed_head);
        regressed.retained_snapshots = vec![newest, regressed_head];
        let mut late = mock_snapshot_metadata("/data.sst".to_owned(), "/".to_owned(), 0);
        late.min_applied_lsn = Lsn::new(90);
        assert!(
            repository
                .build_latest_v2(&late, Some(&regressed))
                .is_none()
        );

        // The ordinary case - a genuinely newer snapshot - takes the head position and the
        // top-level pointer fields.
        let mut newer = mock_snapshot_metadata("/data.sst".to_owned(), "/".to_owned(), 0);
        newer.min_applied_lsn = Lsn::new(150);
        let (latest, evicted) = repository.build_latest_v2(&newer, Some(&current)).unwrap();
        assert_eq!(latest.snapshot_id, newer.snapshot_id);
        assert_eq!(latest.min_applied_lsn, Lsn::new(150));
        assert_eq!(
            latest
                .retained_snapshots
                .iter()
                .map(|s| s.min_applied_lsn)
                .collect::<Vec<_>>(),
            vec![Lsn::new(150), Lsn::new(100)]
        );
        assert!(evicted.is_empty());

        Ok(())
    }

    /// Back-to-back snapshots on one node: the second waits for the lease the first one's
    /// cleanup still holds instead of failing with `Held`.
    #[restate_core::test]
    async fn acquire_lease_waits_for_lease_held_by_same_node() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        let mut repository = mock_repository(1);
        repository.lease_provider = Some(super::LeaseProvider::Real(
            super::SnapshotLeaseManager::new(env.metadata_store_client.clone()),
        ));

        let first = repository.acquire_lease(PartitionId::MIN).await?;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            drop(first);
        });
        let second = repository.acquire_lease(PartitionId::MIN).await?;
        assert!(second.is_valid());

        Ok(())
    }

    /// A `latest.json` write can land and still return an error. The snapshot is then published,
    /// so its files must stay. They are discarded only when the error proves the write did not
    /// land; after a timeout it may still land later, so they stay for the sweep.
    #[restate_core::test]
    async fn failed_pointer_write_discards_files_only_if_unpublished() -> anyhow::Result<()> {
        let _env = TestCoreEnv::create_with_single_node(1, 1).await;
        let store = Arc::new(CountingStore::default());
        let repository = SnapshotRepository {
            object_store: store.clone(),
            ..mock_repository(2)
        };

        for (lsn, mode, published, kept) in [
            // No pointer yet, so this write is a conditional create.
            (100, FAIL_POINTER_AFTER_WRITE, true, true),
            // From here on the pointer exists, so writes are version-matched updates.
            (200, FAIL_POINTER_WITHOUT_WRITE, false, true),
            (300, FAIL_POINTER_PRECONDITION, false, false),
            (400, FAIL_POINTER_AFTER_WRITE, true, true),
        ] {
            let source_dir = tempdir()?.keep();
            tokio::fs::write(source_dir.join("data.sst"), b"snapshot-data").await?;
            let mut snapshot = mock_snapshot_metadata(
                "/data.sst".to_owned(),
                source_dir.to_string_lossy().to_string(),
                13,
            );
            snapshot.min_applied_lsn = Lsn::new(lsn);

            store.fail_pointer.store(mode, Ordering::Relaxed);
            let result = repository
                .put(
                    &snapshot,
                    SnapshotDir::new(source_dir),
                    Arc::new(SnapshotLeaseGuard::noop()),
                )
                .await;

            let prefix = repository.base_prefix(&snapshot);
            let files_kept = repository
                .object_store
                .head(&prefix.clone().join("data.sst"))
                .await
                .is_ok()
                && repository
                    .object_store
                    .head(&prefix.join("metadata.json"))
                    .await
                    .is_ok();
            assert_eq!(result.is_ok(), published, "put result for LSN {lsn}");
            assert_eq!(files_kept, kept, "files of the snapshot at LSN {lsn}");
            if published {
                assert_eq!(result?.latest_snapshot_id, snapshot.snapshot_id);
            }
        }
        Ok(())
    }

    /// Shared SSTs are deleted only while the store confirms the lease; a stale guard may still
    /// delete the unpublished snapshot's own files but must leave shared SSTs for the orphan sweep.
    #[restate_core::test]
    async fn discard_uploaded_files_fences_shared_ssts() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        let repository = mock_repository(1);
        let partition = repository.partition_snapshots_prefix(PartitionId::MIN);
        let store = repository.object_store.clone();

        let n1_clock = MockClock::new();
        let n2_clock = MockClock::with_timestamp(n1_clock.recent());
        let guard = SnapshotLeaseManager::new_with_clock(
            env.metadata_store_client.clone(),
            GenerationalNodeId::new(1, 1),
            n1_clock,
        )
        .acquire(PartitionId::MIN)
        .await?;
        let lease_lost = guard.lease_lost();

        let own = partition.clone().join("lsn_1-snap_1").join("data.sst");
        let shared = partition.clone().join("ssts").join("shared.sst");
        store.put(&own, PutPayload::from_static(b"own")).await?;
        store
            .put(&shared, PutPayload::from_static(b"shared"))
            .await?;

        // Another node takes over once its clock passes the expiry; the first guard's local clock
        // still considers its lease valid.
        n2_clock.advance(LEASE_DURATION + Duration::from_millis(1000));
        let _n2_guard = SnapshotLeaseManager::new_with_clock(
            env.metadata_store_client.clone(),
            GenerationalNodeId::new(2, 1),
            n2_clock,
        )
        .acquire(PartitionId::MIN)
        .await?;
        assert!(guard.is_valid());

        repository
            .discard_uploaded_files(
                SnapshotUploadProgress {
                    snapshot_complete_path: partition
                        .clone()
                        .join("lsn_1-snap_1")
                        .join("snapshot.json"),
                    own_objects: vec![own.clone()],
                    created_shared_ssts: vec![shared.clone()],
                },
                &guard,
            )
            .await;

        assert!(store.head(&own).await.is_err(), "own objects are deleted");
        assert!(
            store.head(&shared).await.is_ok(),
            "shared SST must survive a stale guard"
        );
        assert!(
            lease_lost.is_cancelled(),
            "a store mismatch fires lease_lost"
        );

        // A held lease may delete the shared SST.
        let shared_held = partition.clone().join("ssts").join("held.sst");
        store
            .put(&shared_held, PutPayload::from_static(b"held"))
            .await?;
        repository
            .discard_uploaded_files(
                SnapshotUploadProgress {
                    snapshot_complete_path: partition.join("lsn_2-snap_2").join("snapshot.json"),
                    own_objects: vec![],
                    created_shared_ssts: vec![shared_held.clone()],
                },
                &SnapshotLeaseGuard::noop(),
            )
            .await;
        assert!(
            store.head(&shared_held).await.is_err(),
            "held lease deletes shared SSTs"
        );

        Ok(())
    }

    #[test]
    fn orphan_scan_runs_at_most_once_per_interval_per_partition() {
        let mut repository = mock_repository(1);
        let (p0, p1) = (PartitionId::MIN, PartitionId::from(1));
        assert!(
            !repository.claim_orphan_scan(p0),
            "disabled sweep is never due"
        );

        repository.orphan_cleanup = true;
        // The first observation schedules a random point within the interval rather than sweeping
        // immediately, so that partitions do not all sweep at once after a restart.
        assert!(
            !repository.orphan_scan_due(p0),
            "first sweep is spread across the interval"
        );
        assert!(repository.next_orphan_scan.lock().contains_key(&p0));

        let due_now = std::time::Instant::now();
        repository.next_orphan_scan.lock().insert(p0, due_now);
        assert!(repository.claim_orphan_scan(p0));
        assert!(!repository.orphan_scan_due(p0) && !repository.claim_orphan_scan(p0));

        assert!(
            !repository.claim_orphan_scan(p1),
            "partitions are tracked separately and their first sweep is scheduled"
        );
        repository.next_orphan_scan.lock().insert(p1, due_now);
        assert!(repository.claim_orphan_scan(p1));
    }

    fn mock_repository(num_retained: u8) -> SnapshotRepository {
        SnapshotRepository {
            object_store: Arc::new(object_store::memory::InMemory::new()),
            destination: Url::parse("memory:///").unwrap(),
            prefix: ObjectPath::default(),
            staging_dir: PathBuf::new(),
            num_retained: std::num::NonZeroU8::new(num_retained).unwrap(),
            upload_part_size: SnapshotsOptions::default().upload_part_size(),
            upload_single_put_threshold: SnapshotsOptions::default().upload_single_put_threshold(),
            snapshot_type: restate_types::config::SnapshotType::default(),
            orphan_cleanup: false,
            next_orphan_scan: Default::default(),
            lease_provider: None,
            enable_cleanup: false,
        }
    }

    fn mock_latest_snapshot(reference: &SnapshotReference) -> LatestSnapshot {
        LatestSnapshot {
            version: LatestSnapshotVersion::V2,
            partition_id: PartitionId::MIN,
            log_id: Some(LogId::MIN),
            cluster_name: Metadata::with_current(|m| {
                m.nodes_config_ref().cluster_name().to_string()
            }),
            cluster_fingerprint: Metadata::with_current(|m| {
                m.nodes_config_ref().cluster_fingerprint()
            }),
            node_name: "node".to_string(),
            created_at: reference.created_at,
            snapshot_id: reference.snapshot_id,
            min_applied_lsn: reference.min_applied_lsn,
            path: reference.path.clone(),
            node_id: None,
            compatibility: None,
            data_size_in_bytes: None,
            byte_offsets_base_lsn: None,
            log_byte_offset: None,
            retained_snapshots: vec![reference.clone()],
        }
    }

    fn mock_snapshot_metadata(
        file_name: String,
        directory: String,
        size: usize,
    ) -> PartitionSnapshotMetadata {
        PartitionSnapshotMetadata {
            version: SnapshotFormatVersion::V1,
            cluster_name: Metadata::with_current(|m| {
                m.nodes_config_ref().cluster_name().to_string()
            }),
            cluster_fingerprint: Metadata::with_current(|m| {
                m.nodes_config_ref().cluster_fingerprint()
            }),
            node_name: "node".to_string(),
            node_id: Some(GenerationalNodeId::new(1, 1)),
            partition_id: PartitionId::MIN,
            created_at: jiff::Timestamp::now(),
            snapshot_id: SnapshotId::new(),
            key_range: KeyRange::FULL,
            log_id: LogId::MIN,
            min_applied_lsn: Lsn::new(1),
            db_comparator_name: "leveldb.BytewiseComparator".to_string(),
            compatibility: Some(SnapshotCompatibility {
                min_restate_version: SemanticRestateVersion::new(1, 7, 9),
                storage_features: vec!["scoped-state-table".into()],
                partition_features: vec!["journal_v2".into()],
            }),
            byte_offsets_base_lsn: None,
            log_byte_offset: None,
            partition_store_byte_offset: None,
            whole_db_files: Vec::new(),
            files: vec![rocksdb::LiveFile {
                column_family_name: "data-0".to_owned(),
                name: file_name,
                directory,
                size,
                level: 0,
                start_key: Some(vec![0]),
                end_key: Some(vec![0xff, 0xff]),
                num_entries: 0,
                num_deletions: 0,
                smallest_seqno: 0,
                largest_seqno: 0,
            }],
            file_keys: std::collections::BTreeMap::new(),
        }
    }

    #[restate_core::test]
    async fn snapshot_retention_v2() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;

        let snapshots_destination = tempdir()?;
        let destination = Url::from_file_path(snapshots_destination.path())
            .unwrap()
            .to_string();

        let opts = SnapshotsOptions {
            destination: Some(destination.clone()),
            num_retained: std::num::NonZeroU8::new(3).unwrap(),
            ..SnapshotsOptions::default()
        };

        let repository = SnapshotRepository::new_from_config(
            &opts,
            tempdir()?.keep(),
            env.metadata_store_client.clone(),
        )
        .await?
        .unwrap();

        for i in 1..=4 {
            let snapshot_source = tempdir()?;
            let source_dir = snapshot_source.path().to_path_buf();

            let data = format!("snapshot-data-{}", i);
            let mut data_file = tokio::fs::File::create(source_dir.join("data.sst")).await?;
            data_file.write_all(data.as_bytes()).await?;
            data_file.shutdown().await?;

            let mut snapshot = mock_snapshot_metadata(
                "/data.sst".to_owned(),
                source_dir.to_string_lossy().to_string(),
                data.len(),
            );
            snapshot.min_applied_lsn = Lsn::new(i * 1000);

            repository
                .put(
                    &snapshot,
                    SnapshotDir::new(source_dir),
                    Arc::new(SnapshotLeaseGuard::noop()),
                )
                .await?;
        }

        let latest_path = ObjectPath::from(Url::parse(&destination)?.path().to_string())
            .join(PartitionId::MIN.to_string())
            .join("latest.json");

        let object_store = create_object_store_client(
            Url::parse(&destination)?,
            &ObjectStoreOptions::default(),
            &RetryPolicy::None,
        )
        .await?;

        let latest_data = object_store.get(&latest_path).await?;
        let latest: LatestSnapshot = serde_json::from_slice(&latest_data.bytes().await?)?;

        assert_eq!(latest.version, LatestSnapshotVersion::V2);
        assert_eq!(latest.retained_snapshots.len(), 3);
        assert_eq!(latest.retained_snapshots[0].min_applied_lsn, Lsn::new(4000));
        assert_eq!(latest.retained_snapshots[1].min_applied_lsn, Lsn::new(3000));
        assert_eq!(latest.retained_snapshots[2].min_applied_lsn, Lsn::new(2000));

        Ok(())
    }

    #[restate_core::test]
    async fn get_snapshot_candidates_returns_retained_descending() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;

        let snapshots_destination = tempdir()?;
        let destination = Url::from_file_path(snapshots_destination.path())
            .unwrap()
            .to_string();
        let opts = SnapshotsOptions {
            destination: Some(destination),
            num_retained: std::num::NonZeroU8::new(3).unwrap(),
            ..SnapshotsOptions::default()
        };
        let repository = SnapshotRepository::new_from_config(
            &opts,
            tempdir()?.keep(),
            env.metadata_store_client.clone(),
        )
        .await?
        .unwrap();

        // No snapshots yet -> no candidates.
        assert!(
            repository
                .get_snapshot_candidates(PartitionId::MIN)
                .await?
                .is_empty()
        );

        // Put four snapshots; with num_retained = 3 the oldest (1000) is evicted.
        for i in 1..=4 {
            let (snapshot, source_dir) =
                mock_snapshot(format!("snapshot-data-{i}").as_bytes(), Lsn::new(i * 1000)).await?;
            repository
                .put(
                    &snapshot,
                    SnapshotDir::new(source_dir),
                    Arc::new(SnapshotLeaseGuard::noop()),
                )
                .await?;
        }

        // Retained candidates are returned most-recent-first.
        let candidates = repository.get_snapshot_candidates(PartitionId::MIN).await?;
        assert_eq!(
            candidates
                .iter()
                .map(|c| c.min_applied_lsn)
                .collect::<Vec<_>>(),
            vec![Lsn::new(4000), Lsn::new(3000), Lsn::new(2000)],
        );

        Ok(())
    }

    #[restate_core::test]
    async fn download_snapshot_falls_back_to_older_when_latest_fails() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;

        let snapshots_destination = tempdir()?;
        let destination = Url::from_file_path(snapshots_destination.path())
            .unwrap()
            .to_string();
        let opts = SnapshotsOptions {
            destination: Some(destination),
            num_retained: std::num::NonZeroU8::new(3).unwrap(),
            ..SnapshotsOptions::default()
        };
        let repository = SnapshotRepository::new_from_config(
            &opts,
            tempdir()?.keep(),
            env.metadata_store_client.clone(),
        )
        .await?
        .unwrap();

        // `SnapshotRepository` is cheaply cloneable and shares the underlying object store, so the
        // `Snapshots` wrapper observes snapshots we `put` through `repository` below.
        let snapshots = crate::snapshots::Snapshots {
            repository: Some(repository.clone()),
            concurrency_limit: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
            flush_count: Default::default(),
        };

        // An empty repository is "no snapshot present", not an error.
        assert!(
            snapshots
                .download_snapshot(PartitionId::MIN, None, &[], &CancellationToken::new())
                .await?
                .is_none()
        );

        // Older snapshot A (LSN 2000) then latest B (LSN 3000).
        let (snapshot_a, dir_a) = mock_snapshot(b"snapshot-A", Lsn::new(2000)).await?;
        repository
            .put(
                &snapshot_a,
                SnapshotDir::new(dir_a),
                Arc::new(SnapshotLeaseGuard::noop()),
            )
            .await?;
        // B doesn't have the partition feature journal_v2, unlike A.
        let (mut snapshot_b, dir_b) = mock_snapshot(b"snapshot-B", Lsn::new(3000)).await?;
        snapshot_b
            .compatibility
            .as_mut()
            .expect("mock snapshots record their compatibility")
            .partition_features
            .clear();
        repository
            .put(
                &snapshot_b,
                SnapshotDir::new(dir_b),
                Arc::new(SnapshotLeaseGuard::noop()),
            )
            .await?;
        let sst_path = |snapshot: &PartitionSnapshotMetadata| {
            snapshots_destination
                .path()
                .join(PartitionId::MIN.to_string())
                .join(UniqueSnapshotKey::from_metadata(snapshot).padded_key())
                .join("data.sst")
        };

        // Happy path: the latest snapshot is restored.
        let restored = snapshots
            .download_snapshot(PartitionId::MIN, None, &[], &CancellationToken::new())
            .await?
            .expect("a snapshot is available");
        assert_eq!(restored.min_applied_lsn, Lsn::new(3000));

        // A target LSN selects only snapshots at or above it: 2500 still allows the latest (3000).
        let restored = snapshots
            .download_snapshot(
                PartitionId::MIN,
                Some(Lsn::new(2500)),
                &[],
                &CancellationToken::new(),
            )
            .await?
            .expect("latest snapshot satisfies the target LSN");
        assert_eq!(restored.min_applied_lsn, Lsn::new(3000));

        // Required partition features select only snapshots known to have them.
        let restored = snapshots
            .download_snapshot(
                PartitionId::MIN,
                None,
                &[PartitionFeatureChange::EnableJournalV2],
                &CancellationToken::new(),
            )
            .await?
            .expect("snapshot A has journal_v2");
        assert_eq!(restored.min_applied_lsn, Lsn::new(2000));
        assert!(
            snapshots
                .download_snapshot(
                    PartitionId::MIN,
                    None,
                    &[PartitionFeatureChange::EnableByteOffsets],
                    &CancellationToken::new(),
                )
                .await?
                .is_none()
        );

        // A target above every retained snapshot yields no suitable candidate (Ok(None)).
        assert!(
            snapshots
                .download_snapshot(
                    PartitionId::MIN,
                    Some(Lsn::new(5000)),
                    &[],
                    &CancellationToken::new()
                )
                .await?
                .is_none()
        );

        // A failure that says nothing about the snapshot (here the store can't read B's data file,
        // a symlink loop) fails the download rather than falling back to A.
        #[cfg(unix)]
        {
            let sst = sst_path(&snapshot_b);
            let saved = sst.with_extension("saved");
            std::fs::rename(&sst, &saved)?;
            std::os::unix::fs::symlink(&sst, &sst)?;
            assert!(
                snapshots
                    .download_snapshot(PartitionId::MIN, None, &[], &CancellationToken::new())
                    .await
                    .is_err()
            );
            std::fs::remove_file(&sst)?;
            std::fs::rename(&saved, &sst)?;
        }

        // Corrupt the latest by removing its data file; the download must fall back to A.
        std::fs::remove_file(sst_path(&snapshot_b))?;
        let restored = snapshots
            .download_snapshot(PartitionId::MIN, None, &[], &CancellationToken::new())
            .await?
            .expect("falls back to the older snapshot");
        assert_eq!(restored.min_applied_lsn, Lsn::new(2000));

        // Remove A's data too: every candidate now fails -> error, not a silent "no snapshot".
        std::fs::remove_file(sst_path(&snapshot_a))?;
        assert!(
            snapshots
                .download_snapshot(PartitionId::MIN, None, &[], &CancellationToken::new())
                .await
                .is_err()
        );

        Ok(())
    }

    #[restate_core::test]
    async fn v1_to_v2_migration() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;

        let snapshots_destination = tempdir()?;
        let destination = Url::from_file_path(snapshots_destination.path())
            .unwrap()
            .to_string();

        let snapshot_source = tempdir()?;
        let source_dir = snapshot_source.path().to_path_buf();
        let data = b"snapshot-data-v1";
        let mut data_file = tokio::fs::File::create(source_dir.join("data.sst")).await?;
        data_file.write_all(data).await?;
        data_file.shutdown().await?;

        let mut snapshot = mock_snapshot_metadata(
            "/data.sst".to_owned(),
            source_dir.to_string_lossy().to_string(),
            data.len(),
        );
        snapshot.min_applied_lsn = Lsn::new(1000);

        let object_store = create_object_store_client(
            Url::parse(&destination)?,
            &ObjectStoreOptions::default(),
            &RetryPolicy::None,
        )
        .await?;

        let opts = SnapshotsOptions {
            destination: Some(destination.clone()),
            num_retained: std::num::NonZeroU8::new(2).unwrap(),
            ..SnapshotsOptions::default()
        };

        let repository = SnapshotRepository::new_from_config(
            &opts,
            tempdir()?.keep(),
            env.metadata_store_client.clone(),
        )
        .await?
        .unwrap();

        let mut progress =
            SnapshotUploadProgress::with_snapshot_path(repository.base_prefix(&snapshot));
        // upload the snapshot data
        repository
            .upload_snapshot(&snapshot, source_dir.as_path(), &mut progress)
            .await?;

        // store v1 latest snapshot pointer
        let latest_snapshot_v1 = LatestSnapshot {
            version: LatestSnapshotVersion::V1,
            cluster_name: snapshot.cluster_name.clone(),
            cluster_fingerprint: snapshot.cluster_fingerprint,
            node_name: snapshot.node_name.clone(),
            partition_id: snapshot.partition_id,
            log_id: Some(snapshot.log_id),
            snapshot_id: snapshot.snapshot_id,
            created_at: snapshot.created_at,
            min_applied_lsn: snapshot.min_applied_lsn,
            path: UniqueSnapshotKey::from_metadata(&snapshot).padded_key(),
            node_id: None,
            compatibility: None,
            data_size_in_bytes: None,
            byte_offsets_base_lsn: None,
            log_byte_offset: None,
            retained_snapshots: vec![],
        };

        let latest_path = repository.latest_snapshot_pointer_path(snapshot.partition_id);
        object_store
            .put(
                &latest_path,
                PutPayload::from(serde_json::to_string(&latest_snapshot_v1)?),
            )
            .await?;

        let snapshot_source_2 = tempdir()?;
        let source_dir_2 = snapshot_source_2.path().to_path_buf();
        let data2 = b"snapshot-data-v2";
        let mut data_file_2 = tokio::fs::File::create(source_dir_2.join("data.sst")).await?;
        data_file_2.write_all(data2).await?;
        data_file_2.shutdown().await?;

        let mut snapshot_v2 = mock_snapshot_metadata(
            "/data.sst".to_owned(),
            source_dir_2.to_string_lossy().to_string(),
            data2.len(),
        );
        snapshot_v2.min_applied_lsn = Lsn::new(2000);

        repository
            .put(
                &snapshot_v2,
                SnapshotDir::new(source_dir_2),
                Arc::new(SnapshotLeaseGuard::noop()),
            )
            .await?;

        let latest_data = object_store.get(&latest_path).await?;
        let latest: LatestSnapshot = serde_json::from_slice(&latest_data.bytes().await?)?;
        assert_eq!(latest.version, LatestSnapshotVersion::V2);
        assert_eq!(latest.retained_snapshots.len(), 2);

        Ok(())
    }

    #[restate_core::test]
    async fn archived_lsn_v2() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;

        let snapshots_destination = tempdir()?;
        let destination = Url::from_file_path(snapshots_destination.path())
            .unwrap()
            .to_string();

        let opts = SnapshotsOptions {
            destination: Some(destination.clone()),
            num_retained: std::num::NonZeroU8::new(3).unwrap(),
            ..SnapshotsOptions::default()
        };

        let repository = SnapshotRepository::new_from_config(
            &opts,
            tempdir()?.keep(),
            env.metadata_store_client.clone(),
        )
        .await?
        .unwrap();

        for i in 1..=3 {
            let snapshot_source = tempdir()?;
            let source_dir = snapshot_source.path().to_path_buf();

            let data = format!("snapshot-data-{}", i);
            let mut data_file = tokio::fs::File::create(source_dir.join("data.sst")).await?;
            data_file.write_all(data.as_bytes()).await?;
            data_file.shutdown().await?;

            let mut snapshot = mock_snapshot_metadata(
                "/data.sst".to_owned(),
                source_dir.to_string_lossy().to_string(),
                data.len(),
            );
            snapshot.min_applied_lsn = Lsn::new(i * 1000);

            repository
                .put(
                    &snapshot,
                    SnapshotDir::new(source_dir),
                    Arc::new(SnapshotLeaseGuard::noop()),
                )
                .await?;
        }

        let status = repository
            .get_latest_partition_snapshot_status(PartitionId::MIN)
            .await?;
        assert_eq!(
            status.unwrap().archived_lsn,
            Lsn::new(1000),
            "archived LSN = earliest retained snapshot as the safe to trim LSN"
        );

        Ok(())
    }

    #[restate_core::test]
    async fn cleanup() -> anyhow::Result<()> {
        // Required for mock_snapshot's use of Metadata::with_current
        let _env = TestCoreEnv::create_with_single_node(1, 1).await;

        let snapshots_destination = tempdir()?;
        let destination = Url::from_file_path(snapshots_destination.path())
            .unwrap()
            .to_string();

        let opts = SnapshotsOptions {
            destination: Some(destination.clone()),
            num_retained: std::num::NonZeroU8::new(3).unwrap(),
            enable_cleanup: true,
            ..SnapshotsOptions::default()
        };

        let repository =
            SnapshotRepository::new_from_config_with_stub_leases(&opts, tempdir()?.keep())
                .await?
                .unwrap();

        let mut all_snapshot_paths = Vec::new();
        for i in 1..=5 {
            let (snapshot, source_dir) =
                mock_snapshot(format!("data-{}", i).as_bytes(), Lsn::new(100 * i)).await?;
            all_snapshot_paths.push(SnapshotReference::from_metadata(&snapshot).path);
            repository
                .put(
                    &snapshot,
                    SnapshotDir::new(source_dir),
                    Arc::new(SnapshotLeaseGuard::noop()),
                )
                .await?;
        }

        let latest_path = repository.latest_snapshot_pointer_path(PartitionId::MIN);
        let partition_prefix = repository.partition_snapshots_prefix(PartitionId::MIN);
        let result = repository.object_store.get(&latest_path).await?;
        let latest: LatestSnapshot = serde_json::from_slice(&result.bytes().await?)?;
        assert_eq!(latest.retained_snapshots.len(), 3);
        assert_eq!(
            latest
                .retained_snapshots
                .iter()
                .map(|s| s.min_applied_lsn)
                .collect::<Vec<_>>(),
            vec![Lsn::new(500), Lsn::new(400), Lsn::new(300)]
        );

        let retained_snapshot_paths: HashSet<_> = latest
            .retained_snapshots
            .iter()
            .map(|s| s.path.to_string())
            .collect();

        // Wait for the spawned cleanup tasks, which also run the orphan sweep; a loaded CI runner
        // can take well over a second.
        let mut repository_snapshot_paths: HashSet<_> = HashSet::default();
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let repository_listing: Vec<_> = repository
                .object_store
                .list(Some(&partition_prefix))
                .try_collect()
                .await?;
            repository_snapshot_paths = repository_listing
                .iter()
                .filter_map(|obj| {
                    let path_str = obj.location.as_ref();
                    path_str
                        .split('/')
                        .find(|s| s.starts_with("lsn_"))
                        .map(|s| s.to_owned())
                })
                .collect();

            if repository_snapshot_paths == retained_snapshot_paths {
                break;
            }
        }

        // only retained snapshots should exist in the object store, ignoring order (HashSet comparison)
        assert_eq!(
            repository_snapshot_paths,
            retained_snapshot_paths,
            "only retained snapshots should exist in object store - uploaded: {:?}, expected to be deleted: {:?}",
            all_snapshot_paths,
            all_snapshot_paths
                .iter()
                .filter(|p| !retained_snapshot_paths.contains(p.as_str()))
                .collect::<Vec<_>>()
        );

        Ok(())
    }

    /// If the retained state cannot be read (missing or unparseable metadata, or a missing
    /// latest.json that reads as an empty retained set), cleanup cannot tell which shared SSTs
    /// are live and must delete nothing.
    #[restate_core::test]
    async fn cleanup_aborts_if_retained_state_unreadable() -> anyhow::Result<()> {
        let _env = TestCoreEnv::create_with_single_node(1, 1).await;
        let repository = mock_repository(1);
        let store = &repository.object_store;
        let partition = ObjectPath::from(PartitionId::MIN.to_string());

        let snapshot_with_shared_sst = |lsn: u64| {
            let mut s = mock_snapshot_metadata("/000001.sst".to_owned(), "/".to_owned(), 0);
            s.min_applied_lsn = Lsn::new(lsn);
            s.file_keys
                .insert("/000001.sst".to_owned(), "ssts/shared.sst".to_owned());
            s
        };
        let evicted = snapshot_with_shared_sst(1);
        let retained = snapshot_with_shared_sst(2);
        let evicted_ref = SnapshotReference::from_metadata(&evicted);
        let retained_ref = SnapshotReference::from_metadata(&retained);
        let evicted_metadata = partition
            .clone()
            .join(evicted_ref.path.as_str())
            .join("metadata.json");
        let retained_metadata = partition
            .clone()
            .join(retained_ref.path.as_str())
            .join("metadata.json");
        let sst = partition.join("ssts").join("shared.sst");

        store.put(&sst, PutPayload::from_static(b"sst")).await?;
        store
            .put(
                &evicted_metadata,
                PutPayload::from(serde_json::to_vec(&evicted)?),
            )
            .await?;
        store
            .put(
                &repository.latest_snapshot_pointer_path(PartitionId::MIN),
                PutPayload::from(serde_json::to_vec(&mock_latest_snapshot(&retained_ref))?),
            )
            .await?;

        let cleanup = || async {
            repository
                .cleanup_evicted_snapshots_inner(
                    PartitionId::MIN,
                    vec![evicted_ref.clone()],
                    &Arc::new(SnapshotLeaseGuard::noop()),
                )
                .await
        };

        // Retained metadata.json missing, then corrupt: cleanup errors and deletes nothing.
        for corrupt in [false, true] {
            if corrupt {
                store
                    .put(&retained_metadata, PutPayload::from_static(b"not json"))
                    .await?;
            }
            assert!(cleanup().await.is_err());
            assert!(store.head(&sst).await.is_ok());
            assert!(store.head(&evicted_metadata).await.is_ok());
        }

        // Once readable, the evicted snapshot's metadata goes but the SST the retained snapshot
        // still references stays.
        store
            .put(
                &retained_metadata,
                PutPayload::from(serde_json::to_vec(&retained)?),
            )
            .await?;
        cleanup().await?;
        assert!(store.head(&sst).await.is_ok());
        assert!(store.head(&evicted_metadata).await.is_err());

        // A missing latest.json after a publish reads as an empty retained set; eviction must not
        // delete the evicted snapshot's files against it.
        store
            .put(
                &evicted_metadata,
                PutPayload::from(serde_json::to_vec(&evicted)?),
            )
            .await?;
        store
            .delete(&repository.latest_snapshot_pointer_path(PartitionId::MIN))
            .await?;
        cleanup().await?;
        assert!(
            store.head(&sst).await.is_ok(),
            "shared SST survives an empty retained set"
        );
        assert!(
            store.head(&evicted_metadata).await.is_ok(),
            "evicted metadata survives an empty retained set"
        );

        Ok(())
    }

    /// Full snapshots stay V1 so released nodes can restore from them; incremental ones are V2 so
    /// those nodes reject them up front. New code reads both.
    #[restate_core::test]
    async fn snapshot_format_version_follows_snapshot_type() -> anyhow::Result<()> {
        use restate_types::config::SnapshotType;

        let _env = TestCoreEnv::create_with_single_node(1, 1).await;
        let mut repository = mock_repository(1);
        let snapshot = mock_snapshot_metadata("/data.sst".to_owned(), "/".to_owned(), 0);
        let keys = || {
            std::collections::BTreeMap::from([("/data.sst".to_owned(), "ssts/x.sst".to_owned())])
        };

        for (snapshot_type, version, name) in [
            (SnapshotType::Full, SnapshotFormatVersion::V1, "V1"),
            (SnapshotType::Incremental, SnapshotFormatVersion::V2, "V2"),
        ] {
            repository.snapshot_type = snapshot_type;
            let json = serde_json::to_string(&repository.with_file_keys(&snapshot, keys()))?;
            assert!(json.contains(&format!("\"version\":\"{name}\"")), "{json}");
            let parsed = super::parse_snapshot_metadata(json.as_bytes())?;
            assert_eq!(parsed.version, version);
        }

        Ok(())
    }

    #[restate_core::test]
    async fn archived_lsn_reports_earliest_retained_v2() -> anyhow::Result<()> {
        use super::PartitionSnapshotStatus;

        // Create a V2 latest snapshot with multiple retained snapshots.
        // The retained_snapshots list is intentionally out of order to verify that the
        // conversion code does NOT rely on the descending LSN sort invariant. This tests
        // defensive behavior against corrupted or manually edited metadata.
        let latest = LatestSnapshot {
            version: LatestSnapshotVersion::V2,
            partition_id: PartitionId::MIN,
            log_id: Some(LogId::MIN),
            cluster_name: "test".to_string(),
            cluster_fingerprint: None,
            node_name: "node1".to_string(),
            created_at: Timestamp::from_second(2).unwrap(),
            snapshot_id: SnapshotId::new(),
            min_applied_lsn: Lsn::new(3484), // This is the newest snapshot
            path: "newest".to_string(),
            node_id: None,
            compatibility: None,
            data_size_in_bytes: None,
            byte_offsets_base_lsn: None,
            log_byte_offset: None,
            retained_snapshots: vec![
                SnapshotReference {
                    snapshot_id: SnapshotId::new(),
                    min_applied_lsn: Lsn::new(3484), // Newest (index 0)
                    created_at: Timestamp::from_second(2).unwrap(),
                    path: "snap1".to_string(),
                    node_id: None,
                    compatibility: None,
                    data_size_in_bytes: None,
                    byte_offsets_base_lsn: None,
                    log_byte_offset: None,
                },
                SnapshotReference {
                    snapshot_id: SnapshotId::new(),
                    min_applied_lsn: Lsn::new(1342), // Oldest by LSN but at index 1
                    created_at: Timestamp::from_second(0).unwrap(),
                    path: "snap3".to_string(),
                    node_id: None,
                    compatibility: None,
                    data_size_in_bytes: None,
                    byte_offsets_base_lsn: None,
                    log_byte_offset: None,
                },
                SnapshotReference {
                    snapshot_id: SnapshotId::new(),
                    min_applied_lsn: Lsn::new(2839), // Middle LSN at index 2
                    created_at: Timestamp::from_second(1).unwrap(),
                    path: "snap2".to_string(),
                    node_id: None,
                    compatibility: None,
                    data_size_in_bytes: None,
                    byte_offsets_base_lsn: None,
                    log_byte_offset: None,
                },
            ],
        };

        let status = PartitionSnapshotStatus::try_from(&latest)?;

        assert_eq!(
            status.archived_lsn,
            Lsn::new(1342),
            "reports the earliest snapshot LSN as archived"
        );

        assert_eq!(
            status.latest_snapshot_created_at,
            MillisSinceEpoch::UNIX_EPOCH + Duration::from_secs(2),
            "reports the latest retained snapshot's created-at time"
        );

        Ok(())
    }

    #[test]
    fn extract_snapshot_prefix_from_path() {
        assert_eq!(
            super::sweep_patterns::extract_snapshot_prefix(
                "prefix/0/lsn_00000000000000001234-snap_1abc123DEF456ghi789/file"
            ),
            Some("lsn_00000000000000001234-snap_1abc123DEF456ghi789")
        );
    }

    #[test]
    fn sweep_eligible_patterns() {
        use super::sweep_patterns::*;

        // Exactly 32 lowercase hex chars (an SST fingerprint) is required.
        assert!(is_shared_file("ssts/0123456789abcdef0123456789abcdef.sst"));
        assert!(is_shared_file("ssts/fedcba9876543210fedcba9876543210.sst"));

        assert!(!is_shared_file("ssts/ignored.sst"));
        assert!(!is_shared_file("ssts/abc123def456789012345678901234.sst")); // 30 chars
        assert!(!is_shared_file(
            "ssts/0123456789abcdef0123456789abcdef00.sst"
        )); // 34 chars
        assert!(!is_shared_file("ssts/0123456789ABCDEF0123456789ABCDEF.sst")); // uppercase not allowed
        assert!(!is_shared_file("ssts/file with spaces.sst"));

        // Blob files use the same fingerprint format and are swept too.
        assert!(is_shared_file("ssts/0123456789abcdef0123456789abcdef.blob"));
        assert!(!is_shared_file("ssts/ignored.blob"));

        assert!(is_snapshot_file(
            "lsn_00000000000000001234-snap_1abc123DEF456ghi789/metadata.json"
        ));
        // Whole-database checkpoint files live in the snapshot prefix.
        assert!(is_snapshot_file(
            "lsn_00000000000000001234-snap_1abc123DEF456ghi789/MANIFEST-000005"
        ));
        assert!(is_snapshot_file(
            "lsn_00000000000000001234-snap_1abc123DEF456ghi789/CURRENT"
        ));
        assert!(is_snapshot_file(
            "lsn_00000000000000001234-snap_1abc123DEF456ghi789/OPTIONS-000007"
        ));
        assert!(!is_snapshot_file(
            "lsn_00000000000000001234-snap_1abc123DEF456ghi789/000001.blob"
        ));
        assert!(is_snapshot_file(
            "lsn_00000000000000001234-snap_1abc123DEF456ghi789/123456.sst"
        ));

        assert!(!is_snapshot_file("data.json"));
        assert!(!is_snapshot_file("something-else/metadata.json"));
        assert!(!is_snapshot_file(
            "lsn_00000000000000001234-snap1/metadata.json"
        ));
    }

    #[restate_core::test]
    async fn scan_partition_files() -> anyhow::Result<()> {
        let _env = TestCoreEnv::create_with_single_node(1, 1).await;

        let snapshots_destination = tempdir()?;
        let destination_url = Url::from_file_path(snapshots_destination.path())
            .unwrap()
            .to_string();

        let opts = SnapshotsOptions {
            destination: Some(destination_url.clone()),
            ..SnapshotsOptions::default()
        };
        let repository =
            SnapshotRepository::new_from_config_with_stub_leases(&opts, tempdir()?.keep())
                .await?
                .unwrap();

        let partition_id = PartitionId::MIN;

        let ssts_path = snapshots_destination
            .path()
            .join(partition_id.to_string())
            .join("ssts");
        tokio::fs::create_dir_all(&ssts_path).await?;
        tokio::fs::write(
            ssts_path.join("0123456789abcdef0123456789abcdef.sst"),
            b"sst1",
        )
        .await?;
        tokio::fs::write(
            ssts_path.join("fedcba9876543210fedcba9876543210.sst"),
            b"sst2",
        )
        .await?;
        tokio::fs::write(ssts_path.join("ignored.sst"), b"ignored").await?;

        let snapshot_path = snapshots_destination
            .path()
            .join(partition_id.to_string())
            .join("lsn_00000000000000000100-snap_1abc123DEF456ghi789");
        tokio::fs::create_dir_all(&snapshot_path).await?;
        tokio::fs::write(snapshot_path.join("metadata.json"), b"{}").await?;
        tokio::fs::write(snapshot_path.join("000001.sst"), b"data").await?;

        // missing metadata.json
        let incomplete_snapshot_path = snapshots_destination
            .path()
            .join(partition_id.to_string())
            .join("lsn_00000000000000000200-snap_1xyz789ABC456def123");
        tokio::fs::create_dir_all(&incomplete_snapshot_path).await?;
        tokio::fs::write(incomplete_snapshot_path.join("000001.sst"), b"data").await?;

        // invalid snapshot name
        let non_snapshot_path = snapshots_destination
            .path()
            .join(partition_id.to_string())
            .join("lsn_00000000000000000300-something");
        tokio::fs::create_dir_all(&non_snapshot_path).await?;
        tokio::fs::write(non_snapshot_path.join("metadata.json"), b"{}").await?;

        let scan = repository.scan_partition_files(partition_id).await?;

        assert_eq!(
            scan.shared_sst_files.len(),
            2,
            "should find 2 hex-named SST files"
        );

        assert_eq!(
            scan.snapshot_prefixes.len(),
            2,
            "should find 2 production-format snapshot directories"
        );
        // A directory is a sweep candidate whether or not it carries metadata.json: a snapshot
        // whose metadata upload never landed is exactly the aborted-upload case we want swept.
        assert!(
            scan.snapshot_prefixes
                .contains_key("lsn_00000000000000000100-snap_1abc123DEF456ghi789"),
            "snapshot directory with metadata should be found"
        );
        assert!(
            scan.snapshot_prefixes
                .contains_key("lsn_00000000000000000200-snap_1xyz789ABC456def123"),
            "snapshot directory without metadata should also be found"
        );

        assert!(
            !scan
                .snapshot_prefixes
                .contains_key("lsn_00000000000000000300-something"),
            "invalid snapshot prefix should be ignored"
        );

        Ok(())
    }

    /// A repository prefix that looks like a snapshot directory must not hide the partition's real
    /// snapshot directories from the sweep.
    #[restate_core::test]
    async fn scan_uses_partition_relative_snapshot_prefix() -> anyhow::Result<()> {
        let _env = TestCoreEnv::create_with_single_node(1, 1).await;
        let mut repository = mock_repository(1);
        repository.prefix = ObjectPath::from("backups/lsn_00000000000000000001-snap_1abc");
        let store = &repository.object_store;
        let partition = repository.partition_snapshots_prefix(PartitionId::MIN);

        let retained_dir = "lsn_00000000000000000100-snap_1abc123DEF456ghi789";
        let orphan_dir = "lsn_00000000000000000200-snap_1xyz789ABC456def123";
        let retained_ref = SnapshotReference {
            snapshot_id: SnapshotId::new(),
            min_applied_lsn: Lsn::new(100),
            created_at: jiff::Timestamp::now(),
            path: retained_dir.to_owned(),
            node_id: None,
            compatibility: None,
            data_size_in_bytes: None,
            byte_offsets_base_lsn: None,
            log_byte_offset: None,
        };

        for dir in [retained_dir, orphan_dir] {
            let dir = partition.clone().join(dir);
            store
                .put(
                    &dir.clone().join("metadata.json"),
                    PutPayload::from_static(b"{}"),
                )
                .await?;
            store
                .put(&dir.join("000001.sst"), PutPayload::from_static(b"data"))
                .await?;
        }

        // Ensure the objects are strictly older than the zero `min_age` threshold.
        tokio::time::sleep(Duration::from_millis(5)).await;

        let scan = repository.scan_partition_files(PartitionId::MIN).await?;
        let scanned_dirs: HashSet<_> = scan.snapshot_prefixes.into_keys().collect();
        let expected_dirs: HashSet<_> =
            HashSet::from_iter([retained_dir.to_owned(), orphan_dir.to_owned()]);
        assert_eq!(
            scanned_dirs, expected_dirs,
            "the base prefix must not be treated as a snapshot directory"
        );

        let orphans = repository
            .find_orphaned_files(
                PartitionId::MIN,
                std::slice::from_ref(&retained_ref),
                Duration::ZERO,
                &HashSet::default(),
            )
            .await?;
        assert_eq!(orphans.snapshots, vec![orphan_dir.to_owned()]);
        assert!(orphans.ssts.is_empty());

        Ok(())
    }

    /// The sweep deletes only unreferenced shared SSTs and the snapshot files of unretained
    /// snapshot directories, leaving retained snapshots, referenced SSTs and unrecognised files
    /// untouched, including those inside an unretained snapshot directory.
    #[restate_core::test]
    async fn orphan_sweep_deletes_only_unreferenced_files() -> anyhow::Result<()> {
        let _env = TestCoreEnv::create_with_single_node(1, 1).await;
        let repository = mock_repository(1);
        let store = &repository.object_store;
        let partition = ObjectPath::from(PartitionId::MIN.to_string());

        let retained_dir = "lsn_00000000000000000100-snap_1abc123DEF456ghi789";
        let unretained_dir = "lsn_00000000000000000200-snap_1xyz789ABC456def123";
        let retained_ref = SnapshotReference {
            snapshot_id: SnapshotId::new(),
            min_applied_lsn: Lsn::new(100),
            created_at: jiff::Timestamp::now(),
            path: retained_dir.to_owned(),
            node_id: None,
            compatibility: None,
            data_size_in_bytes: None,
            byte_offsets_base_lsn: None,
            log_byte_offset: None,
        };

        let latest_path = repository.latest_snapshot_pointer_path(PartitionId::MIN);
        let referenced_sst = partition
            .clone()
            .join("ssts")
            .join("0123456789abcdef0123456789abcdef.sst");
        let orphaned_sst = partition
            .clone()
            .join("ssts")
            .join("fedcba9876543210fedcba9876543210.sst");
        let unrelated = partition.clone().join("notes.txt");
        let unrecognised_in_orphan = partition.clone().join(unretained_dir).join("notes.txt");

        store
            .put(
                &latest_path,
                PutPayload::from(serde_json::to_vec(&mock_latest_snapshot(&retained_ref))?),
            )
            .await?;
        for dir in [retained_dir, unretained_dir] {
            let dir = partition.clone().join(dir);
            store
                .put(
                    &dir.clone().join("metadata.json"),
                    PutPayload::from_static(b"{}"),
                )
                .await?;
            store
                .put(&dir.join("000001.sst"), PutPayload::from_static(b"data"))
                .await?;
        }
        store
            .put(&referenced_sst, PutPayload::from_static(b"referenced"))
            .await?;
        store
            .put(&orphaned_sst, PutPayload::from_static(b"orphaned"))
            .await?;
        for path in [&unrelated, &unrecognised_in_orphan] {
            store.put(path, PutPayload::from_static(b"notes")).await?;
        }

        // Ensure the objects are strictly older than the zero `min_age` threshold.
        tokio::time::sleep(Duration::from_millis(5)).await;

        let mut referenced_ssts = HashSet::default();
        referenced_ssts.insert(referenced_sst.clone());

        let orphans = repository
            .find_orphaned_files(
                PartitionId::MIN,
                std::slice::from_ref(&retained_ref),
                Duration::ZERO,
                &referenced_ssts,
            )
            .await?;

        assert_eq!(orphans.ssts, vec![orphaned_sst.clone()]);
        assert_eq!(orphans.snapshots, vec![unretained_dir.to_owned()]);

        let (deleted_ssts, deleted_snapshots, failed) = repository
            .cleanup_orphaned_files(
                PartitionId::MIN,
                orphans,
                &Arc::new(SnapshotLeaseGuard::noop()),
            )
            .await;
        assert_eq!((deleted_ssts, deleted_snapshots, failed), (1, 1, false));

        // Only the orphaned SST and the unretained snapshot directory are gone.
        for deleted in [
            orphaned_sst.clone(),
            partition.clone().join(unretained_dir).join("metadata.json"),
            partition.clone().join(unretained_dir).join("000001.sst"),
        ] {
            assert!(
                store.head(&deleted).await.is_err(),
                "{deleted} should have been deleted"
            );
        }
        for kept in [
            latest_path,
            partition.clone().join(retained_dir).join("metadata.json"),
            partition.clone().join(retained_dir).join("000001.sst"),
            referenced_sst,
            unrelated,
            unrecognised_in_orphan,
        ] {
            assert!(store.head(&kept).await.is_ok(), "{kept} should be kept");
        }

        Ok(())
    }

    #[restate_core::test]
    async fn sweep_staging_dir_removes_leftovers() -> anyhow::Result<()> {
        let staging = tempdir()?;

        // A leftover snapshot directory with a file inside, plus a stray file.
        let leftover_dir = staging.path().join("snap-abc123");
        tokio::fs::create_dir_all(&leftover_dir).await?;
        tokio::fs::write(leftover_dir.join("data.sst"), b"x").await?;
        tokio::fs::write(staging.path().join("stray.tmp"), b"y").await?;

        SnapshotRepository::sweep_staging_dir(staging.path()).await;

        assert!(
            !staging.path().exists(),
            "staging directory should be removed by the sweep"
        );

        // A missing staging directory is a no-op (must not panic).
        SnapshotRepository::sweep_staging_dir(&staging.path().join("does-not-exist")).await;

        Ok(())
    }

    fn mock_local_snapshot(base_dir: super::SnapshotDir) -> super::LocalPartitionSnapshot {
        super::LocalPartitionSnapshot {
            base_dir,
            version: SnapshotFormatVersion::V1,
            log_id: LogId::MIN,
            min_applied_lsn: Lsn::new(1),
            db_comparator_name: "leveldb.BytewiseComparator".to_owned(),
            files: vec![],
            key_range: KeyRange::new(0, 100),
            compatibility: None,
            byte_offsets_base_lsn: None,
            log_byte_offset: None,
            partition_store_byte_offset: None,
            whole_db_files: Vec::new(),
        }
    }

    #[restate_core::test]
    async fn snapshot_dir_cleaned_on_drop_unless_disarmed() -> anyhow::Result<()> {
        let staging = tempdir()?;

        // An owned SnapshotDir removes its directory when the snapshot is dropped -- this is
        // what protects the import failure paths in #4838.
        let dir = TempDir::with_prefix_in("snap-", staging.path())?.keep();
        assert!(dir.exists());
        drop(mock_local_snapshot(SnapshotDir::new(dir.clone())));
        assert!(
            !dir.exists(),
            "an owned snapshot directory must be removed on drop"
        );

        // into_path() disarms the guard: the directory survives the snapshot.
        let dir = TempDir::with_prefix_in("snap-", staging.path())?.keep();
        let snapshot = mock_local_snapshot(SnapshotDir::new(dir.clone()));
        let kept = snapshot.base_dir.into_path();
        assert_eq!(kept, dir);
        assert!(dir.exists(), "into_path() must leave the directory intact");

        Ok(())
    }

    #[restate_core::test]
    async fn acquire_lease_read_only_repository_returns_unavailable() -> anyhow::Result<()> {
        use crate::snapshots::LeaseError;
        let snapshots_destination = tempdir()?;
        let destination = Url::from_file_path(snapshots_destination.path())
            .unwrap()
            .to_string();

        let opts = SnapshotsOptions {
            destination: Some(destination),
            ..SnapshotsOptions::default()
        };

        let repository = SnapshotRepository::new_read_only_from_config(&opts, tempdir()?.keep())
            .await?
            .unwrap();

        let result = repository.acquire_lease(PartitionId::MIN).await;
        assert!(
            matches!(result, Err(LeaseError::Unavailable)),
            "expected Err(LeaseError::Unavailable) from a read-only repository"
        );
        Ok(())
    }
}
