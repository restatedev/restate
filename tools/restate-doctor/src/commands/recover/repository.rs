// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Component, Path};
use std::sync::Arc;

use anyhow::{Context, anyhow, ensure};
use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::Serialize;
use tokio::io::AsyncWriteExt;
use url::Url;

use restate_cli_util::c_warn;
use restate_object_store_util::create_object_store_client;
use restate_partition_store::snapshots::{
    LocalPartitionSnapshot, PartitionSnapshotMetadata, SnapshotDir, SnapshotFormatVersion,
};
use restate_types::config::{ObjectStoreOptions, SnapshotsOptions};
use restate_types::identifiers::PartitionId;
use restate_types::logs::Lsn;
use restate_types::nodes_config::ClusterFingerprint;
use restate_util_bytecount::ByteCount;

/// Pins the exact metadata read during planning, rather than following a moving latest pointer
/// during execution. No writes (including retention pins) are made to the source repository.
#[derive(Clone, Debug, Serialize)]
pub(super) struct Artifact {
    pub metadata_path: String,
    #[serde(skip)]
    object_path: ObjectPath,
    pub metadata: PartitionSnapshotMetadata,
}

pub(super) struct Discovery {
    pub artifacts: BTreeMap<PartitionId, Artifact>,
    pub object_sizes: HashMap<ObjectPath, u64>,
    pub fingerprints: BTreeMap<u64, ClusterFingerprint>,
    pub saw_unfingerprinted: bool,
}

struct RejectedCandidate {
    path: ObjectPath,
    dir_lsn: Option<Lsn>,
    error: anyhow::Error,
}

pub(super) struct Repository {
    store: Arc<dyn ObjectStore>,
    prefix: ObjectPath,
}

impl Repository {
    pub async fn new(url: Url, options: &ObjectStoreOptions) -> anyhow::Result<Self> {
        let (store, prefix) = if url.scheme() == "file" {
            // Reading a downloaded repository is useful offline. Only this tool enables local
            // file input; normal server snapshot destinations remain unchanged.
            let (store, prefix) = object_store::parse_url(&url)?;
            (Arc::from(store), prefix)
        } else {
            let store = create_object_store_client(
                url.clone(),
                options,
                &SnapshotsOptions::default().object_store_retry_policy,
            )
            .await?;
            let prefix = ObjectPath::from_url_path(url.path())
                .unwrap_or_else(|_| ObjectPath::from(url.path()));
            (store, prefix)
        };
        Ok(Self { store, prefix })
    }

    pub async fn discover(
        &self,
        excluded: &HashSet<PartitionId>,
        fingerprint_filter: Option<ClusterFingerprint>,
    ) -> anyhow::Result<Discovery> {
        // List immutable metadata, not only latest.json: infra loss may have left the pointer
        // missing while recoverable SSTs and metadata still exist. Partial uploads fail on
        // verification or import; an operator can select an older generation or skip the partition.
        let mut objects = self.store.list(Some(&self.prefix));
        let mut artifacts: BTreeMap<PartitionId, Artifact> = BTreeMap::new();
        let mut rejected: BTreeMap<PartitionId, Vec<RejectedCandidate>> = BTreeMap::new();
        let mut object_sizes: HashMap<ObjectPath, u64> = HashMap::new();
        let mut fingerprints: BTreeMap<u64, ClusterFingerprint> = BTreeMap::new();
        let mut saw_unfingerprinted = false;

        while let Some(object) = objects.try_next().await? {
            object_sizes.insert(object.location.clone(), object.size);
            if object.location.filename() != Some("metadata.json") {
                continue;
            }
            let relative = object
                .location
                .prefix_match(&self.prefix)
                .context("listing returned an object outside the repository")?
                .collect::<Vec<_>>();
            if relative.len() != 3 {
                c_warn!(
                    "Ignoring unexpected snapshot metadata layout at {}",
                    object.location
                );
                continue;
            }
            let Ok(parsed_id) = relative[0].as_ref().parse::<u16>() else {
                c_warn!(
                    "Ignoring snapshot metadata under non-partition directory at {}",
                    object.location
                );
                continue;
            };
            let directory_id = PartitionId::new_unchecked(parsed_id);
            if excluded.contains(&directory_id) {
                continue;
            }
            let dir_lsn = parse_dir_lsn(relative[1].as_ref());
            let artifact = match self.read(object.location.clone()).await {
                Ok(artifact) => artifact,
                Err(error) => {
                    rejected
                        .entry(directory_id)
                        .or_default()
                        .push(RejectedCandidate {
                            path: object.location,
                            dir_lsn,
                            error,
                        });
                    continue;
                }
            };
            let id = artifact.metadata.partition_id;
            if id != directory_id {
                rejected
                    .entry(directory_id)
                    .or_default()
                    .push(RejectedCandidate {
                        path: object.location,
                        dir_lsn,
                        error: anyhow!(
                            "snapshot partition ID {id} does not match repository directory {directory_id}"
                        ),
                    });
                continue;
            }
            if let Some(expected_fp) = fingerprint_filter {
                match artifact.metadata.cluster_fingerprint {
                    Some(fp) if fp == expected_fp => {}
                    _ => continue,
                }
            }
            match artifact.metadata.cluster_fingerprint {
                Some(fp) => {
                    fingerprints.insert(fp.to_u64(), fp);
                }
                None => saw_unfingerprinted = true,
            }
            let replace = artifacts.get(&id).is_none_or(|old| {
                (
                    artifact.metadata.min_applied_lsn,
                    artifact.metadata.created_at,
                    artifact.metadata.snapshot_id,
                ) > (
                    old.metadata.min_applied_lsn,
                    old.metadata.created_at,
                    old.metadata.snapshot_id,
                )
            });
            if replace {
                artifacts.insert(id, artifact);
            }
        }

        for (partition_id, failures) in rejected {
            let Some(chosen) = artifacts.get(&partition_id) else {
                let first = &failures[0];
                return Err(anyhow!(
                    "partition {partition_id} has invalid snapshot metadata at {} and no valid snapshot: {:#}; \
                     select a valid generation with --snapshot or discard with --skip-partition",
                    first.path,
                    first.error
                ));
            };
            for candidate in failures {
                // Only skip invalid metadata when its directory LSN is provably older than the
                // selected valid snapshot; otherwise refuse rather than silently falling back.
                if candidate
                    .dir_lsn
                    .is_some_and(|lsn| lsn < chosen.metadata.min_applied_lsn)
                {
                    c_warn!(
                        "Skipping invalid older snapshot metadata at {} for partition {partition_id}: {:#}",
                        candidate.path,
                        candidate.error
                    );
                } else {
                    return Err(anyhow!(
                        "partition {partition_id} has invalid snapshot metadata at {} that is not older than \
                         selected generation {} (LSN {}): {:#}; select a specific generation with --snapshot \
                         or discard with --skip-partition",
                        candidate.path,
                        chosen.metadata_path,
                        chosen.metadata.min_applied_lsn,
                        candidate.error
                    ));
                }
            }
        }

        Ok(Discovery {
            artifacts,
            object_sizes,
            fingerprints,
            saw_unfingerprinted,
        })
    }

    pub async fn select(&self, selection: &str) -> anyhow::Result<(PartitionId, Artifact)> {
        let (id, path) = selection
            .split_once('=')
            .context("--snapshot expects PARTITION_ID=RELATIVE_METADATA_PATH")?;
        let id = PartitionId::new_unchecked(id.parse::<u16>()?);
        ensure!(
            safe_relative_path(path),
            "snapshot metadata path must be relative and contain no traversal"
        );
        // join() takes ONE segment and escapes slashes. Preserve the validated relative path
        // instead of requesting a key with literal encoded slashes.
        let metadata_path = path
            .split('/')
            .fold(self.prefix.clone(), |prefix, segment| prefix.join(segment));
        let artifact = self.read(metadata_path).await?;
        ensure!(
            artifact.metadata.partition_id == id,
            "selected snapshot belongs to another partition"
        );
        Ok((id, artifact))
    }

    async fn read(&self, path: ObjectPath) -> anyhow::Result<Artifact> {
        let bytes = self.store.get(&path).await?.bytes().await?;
        let metadata: PartitionSnapshotMetadata = serde_json::from_slice(&bytes)
            .with_context(|| format!("invalid snapshot metadata at {path}"))?;
        // Exhaustive: a new format variant must explicitly opt into this offline importer.
        // Unknown versions are already rejected by deserialization.
        match metadata.version {
            SnapshotFormatVersion::V1 => {}
        }
        ensure!(
            !metadata.files.is_empty(),
            "snapshot at {path} contains no SST files"
        );
        let mut names = HashSet::new();
        for file in &metadata.files {
            let name = sst_name(&file.name)?;
            ensure!(
                names.insert(name),
                "snapshot at {path} lists the same SST more than once"
            );
        }
        Ok(Artifact {
            metadata_path: path.to_string(),
            object_path: path,
            metadata,
        })
    }

    /// Verify every SST referenced by `artifact` exists in the repository with its declared size.
    /// Uses sizes captured during `discover` when available, falling back to `head`.
    pub async fn verify_files(
        &self,
        artifact: &Artifact,
        listed_sizes: &HashMap<ObjectPath, u64>,
    ) -> anyhow::Result<()> {
        let parent = parent_object_path(&artifact.object_path);
        for file in &artifact.metadata.files {
            let name = sst_name(&file.name)?;
            let key = parent.clone().join(name);
            let actual_size = match listed_sizes.get(&key) {
                Some(&size) => size,
                None => {
                    self.store
                        .head(&key)
                        .await
                        .with_context(|| {
                            format!(
                                "snapshot SST {key} missing or unreadable (referenced by {})",
                                artifact.metadata_path
                            )
                        })?
                        .size
                }
            };
            let expected_size = u64::try_from(file.size).context("SST file size overflow")?;
            ensure!(
                actual_size == expected_size,
                "snapshot SST {key} has size {}, expected {}",
                ByteCount::from(actual_size),
                ByteCount::from(expected_size)
            );
        }
        Ok(())
    }

    pub async fn download(
        &self,
        artifact: &Artifact,
        staging: &Path,
    ) -> anyhow::Result<LocalPartitionSnapshot> {
        let directory = tempfile::tempdir_in(staging)?;
        let guard = SnapshotDir::new(directory.keep());
        let metadata = &artifact.metadata;
        let parent = parent_object_path(&artifact.object_path);
        let mut files = metadata.files.clone();
        // Bound memory independently of snapshot size. Download sequentially for this emergency
        // tool; concurrency can be added without changing the recovery format or server.
        for file in &mut files {
            let name = sst_name(&file.name)?;
            let key = parent.clone().join(name);
            let mut chunks = self.store.get(&key).await?.into_stream();
            let local_path = guard.path().join(name);
            let mut output = tokio::fs::File::create_new(&local_path).await?;
            let mut size: usize = 0;
            while let Some(chunk) = chunks.try_next().await? {
                size = size
                    .checked_add(chunk.len())
                    .context("SST file size overflow")?;
                ensure!(
                    size <= file.size,
                    "snapshot SST {key} exceeds its declared size of {}",
                    ByteCount::from(file.size as u64)
                );
                output.write_all(&chunk).await?;
            }
            ensure!(
                size == file.size,
                "snapshot SST {key} has size {}, expected {}",
                ByteCount::from(size as u64),
                ByteCount::from(file.size as u64)
            );
            output.sync_all().await?;
            guard
                .path()
                .to_str()
                .context("recovery path must be UTF-8")?
                .clone_into(&mut file.directory);
        }
        Ok(LocalPartitionSnapshot {
            base_dir: guard,
            log_id: metadata.log_id,
            min_applied_lsn: metadata.min_applied_lsn,
            db_comparator_name: metadata.db_comparator_name.clone(),
            files,
            key_range: metadata.key_range,
            compatibility: metadata.compatibility.clone(),
            byte_offsets_base_lsn: metadata.byte_offsets_base_lsn,
            log_byte_offset: metadata.log_byte_offset,
            partition_store_byte_offset: metadata.partition_store_byte_offset,
        })
    }
}

fn parent_object_path(path: &ObjectPath) -> ObjectPath {
    let mut parts: Vec<_> = path.parts().collect();
    parts.pop();
    ObjectPath::from_iter(parts)
}

fn parse_dir_lsn(segment: &str) -> Option<Lsn> {
    let rest = segment.strip_prefix("lsn_")?;
    let (digits, _) = rest.split_once('-')?;
    digits.parse::<u64>().ok().map(Lsn::from)
}

fn safe_relative_path(path: &str) -> bool {
    !path.is_empty()
        && !path.contains('\\')
        && !path.contains('\0')
        && path
            .split('/')
            .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
        && Path::new(path)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
}

fn sst_name(name: &str) -> anyhow::Result<&str> {
    // RocksDB checkpoints conventionally serialize names with one leading slash.
    let name = name.strip_prefix('/').unwrap_or(name);
    ensure!(
        safe_relative_path(name) && !name.contains('/') && name.ends_with(".sst"),
        "unsafe snapshot SST filename: {name}"
    );
    Ok(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_snapshot_directory_lsn() {
        assert_eq!(
            parse_dir_lsn("lsn_00000000000000000042-snap_abc"),
            Some(Lsn::from(42))
        );
        assert_eq!(parse_dir_lsn("invalid"), None);
        assert_eq!(parse_dir_lsn("lsn_notanumber-snap"), None);
    }

    #[test]
    fn preserves_decoded_parent_path() {
        let path = ObjectPath::from_iter(["snapshots prefix", "0", "lsn_1-id", "metadata.json"]);
        let parent = parent_object_path(&path);
        assert_eq!(
            parent.join("000001.sst"),
            ObjectPath::from_iter(["snapshots prefix", "0", "lsn_1-id", "000001.sst"])
        );
    }
}
