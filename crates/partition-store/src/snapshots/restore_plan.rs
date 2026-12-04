// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cmp::Ordering;

use anyhow::{Context, bail, ensure};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use url::Url;

use restate_object_store_util::create_object_store_client;
use restate_types::SemanticRestateVersion;
use restate_types::config::SnapshotsOptions;
use restate_types::identifiers::{PartitionId, RestoreId, SnapshotId};
use restate_types::logs::{LogId, Lsn};
use restate_types::partition_table::{PinnedSnapshot, RestorePoint, SnapshotSource};
use restate_types::partitions::Partition;
use restate_types::sharding::KeyRange;

use super::repository::{LatestSnapshot, parse_repository_url};
use super::{PartitionSnapshotMetadata, SnapshotFormatVersion};

/// How to restore a cluster from the partition snapshots in another cluster's snapshot
/// repository: the partitions that the repository holds, and for each the snapshot to start
/// from. See [`crate::restore`].
#[derive(Debug, Clone)]
pub struct RestorePlan {
    pub restore_id: RestoreId,
    pub source: SnapshotSource,
    /// Ordered by key range. The ranges cover the whole key space.
    pub partitions: Vec<PlannedPartition>,
}

#[derive(Debug, Clone)]
pub struct PlannedPartition {
    pub partition_id: PartitionId,
    pub key_range: KeyRange,
    /// The newest snapshot of the partition.
    pub snapshot: PinnedSnapshot,
    /// The LSN that the snapshot's metadata records. Its data can be newer.
    pub min_applied_lsn: Lsn,
    pub created_at: jiff::Timestamp,
}

impl RestorePlan {
    /// Reads the plan from the repository at `location`, without downloading snapshot data.
    /// The repository is accessed with the object store options of `options`, the options of
    /// the restored cluster's own repository.
    ///
    /// Fails if the repository can't be restored from: if it holds no snapshots, snapshots of
    /// more than one cluster, snapshots that this server can't use, or partitions that don't
    /// cover the key space. Also fails if the restored cluster has no snapshot destination of
    /// its own, or the same as the source.
    pub async fn read(location: &str, options: &SnapshotsOptions) -> anyhow::Result<Self> {
        let source = parse_repository_url(location)?;
        let own = options
            .destination
            .as_deref()
            .context(
                "a cluster that is restored from snapshots needs a snapshot repository of its own: \
                 set 'worker.snapshots.destination'",
            )
            .and_then(parse_repository_url)?;
        ensure!(
            !same_repository(&source, &own),
            "the snapshot repository to restore from is the same as 'worker.snapshots.destination'. \
             A restored cluster needs a snapshot repository of its own"
        );

        let object_store = create_object_store_client(
            source.clone(),
            &options.object_store,
            &options.object_store_retry_policy,
        )
        .await?;
        Self::read_from(
            object_store.as_ref(),
            &ObjectPath::from(source.path()),
            location,
        )
        .await
    }

    async fn read_from(
        object_store: &dyn ObjectStore,
        prefix: &ObjectPath,
        location: &str,
    ) -> anyhow::Result<Self> {
        let partition_ids = list_partitions(object_store, prefix).await?;
        ensure!(
            !partition_ids.is_empty(),
            "found no partitions in snapshot repository '{location}'"
        );

        let mut source: Option<SnapshotSource> = None;
        let mut partitions = Vec::with_capacity(partition_ids.len());
        for partition_id in partition_ids {
            let partition_prefix = prefix.clone().join(partition_id.to_string());
            let latest_path = partition_prefix.clone().join("latest.json");
            let latest: LatestSnapshot = read_json(object_store, &latest_path).await?;
            ensure!(
                latest.snapshot_id != SnapshotId::INVALID,
                "'{latest_path}' refers to no snapshot"
            );

            let metadata_path = partition_prefix
                .join(latest.path.as_str())
                .join("metadata.json");
            let metadata: PartitionSnapshotMetadata =
                read_json(object_store, &metadata_path).await?;
            ensure!(
                matches!(metadata.version, SnapshotFormatVersion::V1),
                "'{metadata_path}' has the unsupported format version {:?}",
                metadata.version
            );
            ensure!(
                metadata.partition_id == partition_id && metadata.snapshot_id == latest.snapshot_id,
                "'{metadata_path}' describes snapshot {} of partition {}, but '{latest_path}' refers to snapshot {} of partition {partition_id}",
                metadata.snapshot_id,
                metadata.partition_id,
                latest.snapshot_id,
            );
            ensure!(
                metadata.log_id == LogId::default_for_partition(partition_id),
                "partition {partition_id} uses log {}; only partitions that use their default log can be restored",
                metadata.log_id
            );
            if let Some(compatibility) = &metadata.compatibility
                && compatibility
                    .min_restate_version
                    .cmp_precedence(SemanticRestateVersion::current())
                    == Ordering::Greater
            {
                bail!(
                    "snapshot {} of partition {partition_id} needs Restate {} or newer",
                    metadata.snapshot_id,
                    compatibility.min_restate_version
                );
            }

            let identity = SnapshotSource {
                location: location.to_owned(),
                cluster_name: metadata.cluster_name,
                cluster_fingerprint: metadata.cluster_fingerprint,
            };
            ensure!(
                latest.cluster_name == identity.cluster_name
                    && latest.cluster_fingerprint == identity.cluster_fingerprint,
                "'{latest_path}' and '{metadata_path}' were written by different clusters"
            );
            match &source {
                None => source = Some(identity),
                Some(source) => ensure!(
                    *source == identity,
                    "the snapshot repository holds snapshots of more than one cluster: \
                     '{}' ({:?}) and '{}' ({:?})",
                    source.cluster_name,
                    source.cluster_fingerprint,
                    identity.cluster_name,
                    identity.cluster_fingerprint,
                ),
            }

            partitions.push(PlannedPartition {
                partition_id,
                key_range: metadata.key_range,
                snapshot: PinnedSnapshot {
                    snapshot_id: latest.snapshot_id,
                    path: latest.path,
                },
                min_applied_lsn: metadata.min_applied_lsn,
                created_at: metadata.created_at,
            });
        }

        partitions.sort_by_key(|partition| partition.key_range.start());
        let mut next_key = Some(KeyRange::FULL.start());
        for partition in &partitions {
            ensure!(
                next_key == Some(partition.key_range.start()),
                "the key ranges of the partitions in the snapshot repository overlap or leave a gap at partition {} ({:?})",
                partition.partition_id,
                partition.key_range,
            );
            next_key = partition.key_range.end().checked_add(1);
        }
        ensure!(
            next_key.is_none(),
            "the partitions in the snapshot repository don't cover the whole key space"
        );

        Ok(Self {
            restore_id: RestoreId::new(),
            source: source.expect("at least one partition"),
            partitions,
        })
    }

    /// The partitions of the restored cluster, each with its restore point.
    pub fn partitions(&self) -> impl Iterator<Item = Partition> + '_ {
        self.partitions.iter().map(|partition| {
            Partition::new(partition.partition_id, partition.key_range).with_restore_point(
                RestorePoint {
                    restore_id: self.restore_id,
                    source: self.source.clone(),
                    snapshot: partition.snapshot.clone(),
                },
            )
        })
    }
}

/// Whether two repository URLs name the same location.
fn same_repository(a: &Url, b: &Url) -> bool {
    a.scheme() == b.scheme()
        && a.host_str() == b.host_str()
        && a.path().trim_end_matches('/') == b.path().trim_end_matches('/')
}

/// The partitions that have a directory in the repository.
async fn list_partitions(
    object_store: &dyn ObjectStore,
    prefix: &ObjectPath,
) -> anyhow::Result<Vec<PartitionId>> {
    let listing = object_store
        .list_with_delimiter(Some(prefix))
        .await
        .context("failed to list the snapshot repository")?;
    let mut partitions: Vec<PartitionId> = listing
        .common_prefixes
        .iter()
        .filter_map(|path| path.parts().next_back()?.as_ref().parse::<u16>().ok())
        .map(PartitionId::from)
        .collect();
    partitions.sort();
    partitions.dedup();
    Ok(partitions)
}

async fn read_json<T: serde::de::DeserializeOwned>(
    object_store: &dyn ObjectStore,
    path: &ObjectPath,
) -> anyhow::Result<T> {
    let bytes = object_store
        .get(path)
        .await
        .with_context(|| format!("failed to read '{path}' from the snapshot repository"))?
        .bytes()
        .await?;
    serde_json::from_slice(&bytes).with_context(|| format!("failed to parse '{path}'"))
}
