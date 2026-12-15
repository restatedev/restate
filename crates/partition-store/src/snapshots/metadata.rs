// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use rocksdb::LiveFile;
use serde::{Deserialize, Serialize};
use serde_with::hex::Hex;
use serde_with::{DefaultOnError, DeserializeAs, DisplayFromStr, SerializeAs, serde_as};
use tracing::warn;

use restate_memory::ByteCount;
use restate_types::identifiers::{PartitionId, SnapshotId};
use restate_types::logs::{LogId, Lsn};
use restate_types::nodes_config::ClusterFingerprint;
use restate_types::partitions::PartitionFeatureChange;
use restate_types::sharding::KeyRange;
use restate_types::{GenerationalNodeId, SemanticRestateVersion};
use restate_util_string::ReString;

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum SnapshotFormatVersion {
    #[default]
    V1,
    /// Incremental snapshot: SST files live in the shared `ssts/` prefix and are located through
    /// `file_keys`. Servers that only know V1 reject it up front instead of failing to find the
    /// files during restore.
    V2,
    /// Whole-database checkpoint: the snapshot holds every file of the partition's own RocksDB,
    /// including blob files and the database-level files (`MANIFEST-*`, `CURRENT`, `OPTIONS-*`).
    /// Restoring opens the checkpoint as a database instead of importing a column family, so
    /// servers that only know V1 or V2 reject it up front.
    V3,
}

/// A file of a whole-database checkpoint that is not an SST listed in
/// [`PartitionSnapshotMetadata::files`], such as a blob file or a database-level file.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SnapshotDataFile {
    /// File name relative to the checkpoint directory, e.g. `000123.blob` or `MANIFEST-000005`.
    pub name: String,
    pub size: usize,
}

/// What a server needs in order to use a snapshot's data, as of the moment it was exported.
///
/// Manifests carry it as an optional, advisory field. Servers that predate it ignore it, and it
/// is absent from snapshots they create. A value that can't be decoded reads as absent rather
/// than making the manifest unreadable. Absent means unknown, never compatible.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SnapshotCompatibility {
    /// The oldest Restate server version that can open the data: the partition's version
    /// barrier or the newest version its storage features require, whichever is newer.
    pub min_restate_version: SemanticRestateVersion,
    /// Names of the storage features enabled on the data, including ones the reader may not
    /// know.
    pub storage_features: Vec<ReString>,
    /// Names of the partition (state machine) features enabled on the data. Only features known
    /// to the server that created the snapshot are listed.
    pub partition_features: Vec<ReString>,
}

impl SnapshotCompatibility {
    /// Whether the snapshot's data has all of `features` enabled.
    pub fn has_partition_features(&self, features: &[PartitionFeatureChange]) -> bool {
        features.iter().all(|feature| {
            self.partition_features
                .iter()
                .any(|name| name.as_str() == feature.enabled_name())
        })
    }
}

/// A partition store snapshot. Metadata object which is published alongside with the partition
/// store RocksDB SST files that make up a particular checkpoint for a given partition. Snapshots
/// from older servers can record an applied LSN smaller than the actual LSN of their data, which
/// can only be determined when the snapshot is imported and opened for reading.
#[serde_as]
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(from = "PartitionSnapshotMetadataShadow")]
pub struct PartitionSnapshotMetadata {
    pub version: SnapshotFormatVersion,

    /// Restate cluster name which produced the snapshot.
    pub cluster_name: String,

    // a unique fingerprint for this cluster.
    #[serde(default)]
    pub cluster_fingerprint: Option<ClusterFingerprint>,

    /// Restate partition id.
    pub partition_id: PartitionId,

    /// Node that produced this snapshot.
    pub node_name: String,

    /// Generational id of the node that produced this snapshot. `None` if unknown.
    #[serde_as(as = "Option<DisplayFromStr>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<GenerationalNodeId>,

    /// Local node time when the snapshot was created.
    #[serde(with = "serde_with::As::<serde_with::DisplayFromStr>")]
    pub created_at: jiff::Timestamp,

    /// Snapshot id.
    pub snapshot_id: SnapshotId,

    /// The partition key range that the partition processor which generated this snapshot was
    /// responsible for, at the time the snapshot was generated.
    pub key_range: KeyRange,

    /// The log id backing the partition.
    pub log_id: LogId,

    /// The minimum LSN guaranteed to be applied in this snapshot. The actual
    /// LSN may be >= [minimum_lsn].
    pub min_applied_lsn: Lsn,

    /// The RocksDB comparator name used by the partition processor which generated this snapshot.
    pub db_comparator_name: String,

    /// What a server needs in order to use the snapshot's data. `None` if unknown, including
    /// when it couldn't be captured consistently with the exported data.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compatibility: Option<SnapshotCompatibility>,

    /// The LSN of the record that turned byte offsets on for the partition, which the byte
    /// offsets below count from. A log byte offset from elsewhere (another snapshot or a replica)
    /// can only be compared with this one if their base LSNs are equal. `None` if the partition
    /// didn't track byte offsets, or if unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub byte_offsets_base_lsn: Option<Lsn>,

    /// How far the partition had applied its log in bytes, at the snapshot's applied LSN.
    /// Replicas at that LSN normally have the same, but it can differ slightly between them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_byte_offset: Option<u64>,

    /// How far the node that created the snapshot had written its partition store in bytes, at
    /// the snapshot's applied LSN. Local to that node's store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_store_byte_offset: Option<u64>,

    /// The RocksDB SST files comprising the snapshot.
    #[serde_as(as = "Vec<SnapshotSstFile>")]
    pub files: Vec<LiveFile>,

    /// Mapping from SST filename to repository object key.
    /// Key: exact filename as it appears in LiveFile.name (e.g., "/000752.sst")
    /// Value: relative object store key (e.g., "`ssts/a1b2c3d4e5f67890a1b2c3d4e5f67890.sst`")
    ///
    /// Snapshots with format version V2 (incremental) must cover every entry in `files`; for
    /// V1 (full) snapshots the map is empty and SSTs live at `{lsn}-{snap_id}/{filename}`.
    /// Mixed (partial) coverage is not produced by any writer in this crate; readers treat
    /// per-file lookup misses as the legacy case for forward compatibility.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub file_keys: BTreeMap<String, String>,

    /// The blob and database-level files of a whole-database checkpoint snapshot (V3). SST
    /// files are listed in `files` as for other formats.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub whole_db_files: Vec<SnapshotDataFile>,
}

impl PartitionSnapshotMetadata {
    /// Total size of the snapshot's data files.
    pub fn data_size_in_bytes(&self) -> ByteCount {
        ByteCount::from(
            self.files
                .iter()
                .map(|file| file.size as u64)
                .chain(self.whole_db_files.iter().map(|file| file.size as u64))
                .sum::<u64>(),
        )
    }

    /// Rejects file names that could escape the snapshot or database directories. Every local
    /// file is a single normal path component, and every repository key is a relative path
    /// without `.` or `..` components.
    pub fn validate_file_paths(&self) -> anyhow::Result<()> {
        for file in &self.files {
            validate_local_file_name(file.name.trim_start_matches('/'))?;
        }
        for file in &self.whole_db_files {
            validate_local_file_name(&file.name)?;
        }
        for (name, key) in &self.file_keys {
            validate_local_file_name(name.trim_start_matches('/'))?;
            validate_relative_file_key(key)?;
        }
        Ok(())
    }

    pub fn validate(
        &self,
        cluster_name: &str,
        cluster_fingerprint: Option<ClusterFingerprint>,
    ) -> anyhow::Result<()> {
        if cluster_name != self.cluster_name {
            anyhow::bail!(
                "Snapshot does not match the cluster name of latest snapshot at destination!. Expected: {cluster_name}, got: {}",
                self.cluster_name
            );
        }

        // If either the snapshot or the nodes config doesn't have a fingerprint, skip the check.
        // Eventually all new snapshots will have a fingerprint and this check will be kept for
        // very old snapshots only.
        if let (Some(snapshot_cluster_fingerprint), Some(expected_fingerprint)) =
            (self.cluster_fingerprint, cluster_fingerprint)
            && snapshot_cluster_fingerprint != expected_fingerprint
        {
            // If nodes_config and snapshot both contain a fingerprint, they must match.
            anyhow::bail!(
                "Snapshot {} does not match the cluster fingerprint. Expected: '{expected_fingerprint}' {expected_fingerprint:?}, got: '{snapshot_cluster_fingerprint}' {snapshot_cluster_fingerprint:?}",
                self.snapshot_id,
            );
        }
        Ok(())
    }
}

#[serde_as]
#[derive(Clone, Debug, Deserialize)]
struct PartitionSnapshotMetadataShadow {
    pub version: SnapshotFormatVersion,
    pub cluster_name: String,
    #[serde(default)]
    pub cluster_fingerprint: Option<ClusterFingerprint>,
    pub partition_id: PartitionId,
    pub node_name: String,
    #[serde_as(deserialize_as = "DefaultOnError<Option<DisplayFromStr>>")]
    #[serde(default)]
    pub node_id: Option<GenerationalNodeId>,
    #[serde(with = "serde_with::As::<serde_with::DisplayFromStr>")]
    pub created_at: jiff::Timestamp,
    pub snapshot_id: SnapshotId,
    pub key_range: KeyRange,
    pub log_id: Option<LogId>,
    pub min_applied_lsn: Lsn,
    pub db_comparator_name: String,
    #[serde_as(deserialize_as = "DefaultOnError")]
    #[serde(default)]
    pub compatibility: Option<SnapshotCompatibility>,
    #[serde_as(deserialize_as = "DefaultOnError")]
    #[serde(default)]
    pub byte_offsets_base_lsn: Option<Lsn>,
    #[serde_as(deserialize_as = "DefaultOnError")]
    #[serde(default)]
    pub log_byte_offset: Option<u64>,
    #[serde_as(deserialize_as = "DefaultOnError")]
    #[serde(default)]
    pub partition_store_byte_offset: Option<u64>,
    #[serde_as(as = "Vec<SnapshotSstFile>")]
    pub files: Vec<LiveFile>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub file_keys: BTreeMap<String, String>,
    #[serde(default)]
    pub whole_db_files: Vec<SnapshotDataFile>,
}

impl From<PartitionSnapshotMetadataShadow> for PartitionSnapshotMetadata {
    fn from(value: PartitionSnapshotMetadataShadow) -> Self {
        PartitionSnapshotMetadata {
            version: value.version,
            cluster_name: value.cluster_name,
            cluster_fingerprint: value.cluster_fingerprint,
            partition_id: value.partition_id,
            node_name: value.node_name,
            node_id: value.node_id,
            created_at: value.created_at,
            snapshot_id: value.snapshot_id,
            key_range: value.key_range,
            // if a log id was not written into the snapshot metadata, then it wasn't available at
            // the time; the current log id stored in the partition table might be different now
            // todo: delete this in 1.5
            log_id: value
                .log_id
                .unwrap_or_else(|| LogId::default_for_partition(value.partition_id)),
            min_applied_lsn: value.min_applied_lsn,
            db_comparator_name: value.db_comparator_name,
            compatibility: value.compatibility,
            byte_offsets_base_lsn: value.byte_offsets_base_lsn,
            log_byte_offset: value.log_byte_offset,
            partition_store_byte_offset: value.partition_store_byte_offset,
            files: value.files,
            file_keys: value.file_keys,
            whole_db_files: value.whole_db_files,
        }
    }
}

fn validate_local_file_name(name: &str) -> anyhow::Result<()> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\\')
        || Path::new(name).is_absolute()
    {
        anyhow::bail!("invalid snapshot file name '{name}'");
    }
    Ok(())
}

fn validate_relative_file_key(key: &str) -> anyhow::Result<()> {
    if key.is_empty()
        || key.starts_with('/')
        || key.contains('\\')
        || Path::new(key).is_absolute()
        || key
            .split('/')
            .any(|component| component.is_empty() || component == "." || component == "..")
    {
        anyhow::bail!("invalid snapshot file key '{key}'");
    }
    Ok(())
}

/// Owns a snapshot's local on-disk directory and removes it when dropped.
///
/// This makes [`LocalPartitionSnapshot`] the sole owner of its staging directory: the files
/// never outlive the snapshot, so a failed restore or upload cannot leak them (see
/// <https://github.com/restatedev/restate/issues/4838>). A caller that genuinely needs the
/// directory to outlive the snapshot must explicitly take ownership via [`SnapshotDir::into_path`].
#[derive(Debug)]
#[must_use = "Dropping will immediately delete the underlying snapshot dir"]
pub struct SnapshotDir {
    // `None` only after `into_path` has relinquished ownership; the value is taken in both
    // `into_path` and `Drop`, so the directory is removed at most once.
    path: Option<PathBuf>,
}

impl SnapshotDir {
    pub fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    pub fn path(&self) -> &Path {
        self.path
            .as_deref()
            .expect("path is present until into_path() or drop")
    }

    /// Relinquishes ownership of the directory: returns its path and disables the drop-time
    /// cleanup. Use when the directory must outlive the snapshot.
    pub fn into_path(mut self) -> PathBuf {
        self.path
            .take()
            .expect("path is present until into_path() or drop")
    }

    /// Asynchronously removes the directory, consuming the guard. Prefer this over the
    /// synchronous drop-time cleanup when running on an async runtime and the directory may hold
    /// large files (e.g. a freshly exported snapshot before upload).
    pub async fn remove(self) {
        let path = self.into_path();
        if let Err(err) = tokio::fs::remove_dir_all(&path).await
            && err.kind() != std::io::ErrorKind::NotFound
        {
            warn!(
                %err,
                path = %path.display(),
                "Failed to remove local snapshot directory",
            );
        }
    }
}

impl Drop for SnapshotDir {
    fn drop(&mut self) {
        if let Some(path) = self.path.take()
            && let Err(err) = std::fs::remove_dir_all(&path)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            warn!(
                %err,
                path = %path.display(),
                "Failed to remove local snapshot directory",
            );
        }
    }
}

/// A locally-stored partition snapshot.
#[derive(Debug)]
pub struct LocalPartitionSnapshot {
    /// The snapshot's local directory. Owned by the snapshot and removed on drop unless
    /// explicitly relinquished via [`SnapshotDir::into_path`].
    pub base_dir: SnapshotDir,
    pub version: SnapshotFormatVersion,
    pub log_id: LogId,
    pub min_applied_lsn: Lsn,
    pub db_comparator_name: String,
    pub files: Vec<LiveFile>,
    pub key_range: KeyRange,
    /// What a server needs in order to use the snapshot's data. `None` if unknown.
    pub compatibility: Option<SnapshotCompatibility>,
    /// The base LSN of the byte offsets below, as in [`PartitionSnapshotMetadata`].
    pub byte_offsets_base_lsn: Option<Lsn>,
    /// The log byte offset at `min_applied_lsn`, as in [`PartitionSnapshotMetadata`].
    pub log_byte_offset: Option<u64>,
    /// The partition store byte offset at `min_applied_lsn`, as in [`PartitionSnapshotMetadata`].
    pub partition_store_byte_offset: Option<u64>,
    /// Blob and database-level files of a whole-database checkpoint (V3).
    pub whole_db_files: Vec<SnapshotDataFile>,
}
/// RocksDB SST file that is part of a snapshot. Serialization wrapper around [LiveFile].
#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "LiveFile")]
pub struct SnapshotSstFile {
    pub column_family_name: String,
    pub name: String,
    pub directory: String,
    pub size: usize,
    pub level: i32,
    #[serde_as(as = "Option<Hex>")]
    pub start_key: Option<Vec<u8>>,
    #[serde_as(as = "Option<Hex>")]
    pub end_key: Option<Vec<u8>>,
    pub smallest_seqno: u64,
    pub largest_seqno: u64,
    pub num_entries: u64,
    pub num_deletions: u64,
}

impl SerializeAs<LiveFile> for SnapshotSstFile {
    fn serialize_as<S>(value: &LiveFile, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        SnapshotSstFile::serialize(value, serializer)
    }
}

impl<'de> DeserializeAs<'de, LiveFile> for SnapshotSstFile {
    fn deserialize_as<D>(deserializer: D) -> Result<LiveFile, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        SnapshotSstFile::deserialize(deserializer)
    }
}
