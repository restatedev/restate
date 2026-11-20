// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod leases;
mod metadata;
mod repository;
mod snapshot_task;
pub(crate) mod sst_fingerprint;

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::future::BoxFuture;

use crate::partition_db::State;
use crate::{CommitFence, PartitionStore, SnapshotError, SnapshotErrorKind};

#[cfg(any(test, feature = "test-util"))]
pub use self::leases::NoOpLeaseManager;
pub use self::leases::{
    LEASE_DURATION, LEASE_RENEWAL_INTERVAL, LEASE_SAFETY_MARGIN, LeaseError, SnapshotLeaseGuard,
    SnapshotLeaseManager, SnapshotLeaseValue,
};
pub use self::metadata::*;
pub(crate) use self::repository::GetSnapshotError;
pub use self::repository::{
    LeaseProvider, PartitionSnapshotStatus, SnapshotReference, SnapshotRepository,
};
pub use self::snapshot_task::*;

use tokio::sync::{OwnedRwLockReadGuard, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, instrument, warn};

use restate_types::config::{Configuration, SnapshotsOptions};
use restate_types::identifiers::{PartitionId, SnapshotId};
use restate_types::logs::Lsn;
use restate_types::partitions::PartitionFeatureChange;

/// Asks a partition processor to hold back its commits during a snapshot export. It replies with
/// the fence, or `None` if another export already holds its commits back.
pub type CommitFenceRequest = oneshot::Sender<Option<CommitFence>>;

/// What a snapshot export holds until RocksDB has captured the partition, even if whoever asked
/// for the snapshot stops waiting: its export slot, so the export concurrency limit holds; the
/// partition's lock, so it can't be closed, reopened or deleted; and, for an open partition, its
/// processor's commit fence, so the data doesn't change.
pub(crate) struct CaptureGuard {
    _permit: OwnedSemaphorePermit,
    _cell: OwnedRwLockReadGuard<State>,
    _fence: Option<CommitFence>,
}

impl CaptureGuard {
    pub(crate) fn new(
        permit: OwnedSemaphorePermit,
        cell: OwnedRwLockReadGuard<State>,
        fence: Option<CommitFence>,
    ) -> Self {
        Self {
            _permit: permit,
            _cell: cell,
            _fence: fence,
        }
    }
}

/// How a snapshot export captures the partition store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotExportMode {
    /// Existing behaviour: flush the memtables and use the snapshot format that the configuration
    /// selects.
    Flush,
    /// Whole-database checkpoint without flushing. Used by the `new-files` trigger.
    NewFiles,
    /// Flush once, then take a whole-database checkpoint and publish it regardless of churn.
    NewFilesBackstop,
}

impl SnapshotExportMode {
    pub fn is_new_files(self) -> bool {
        matches!(self, Self::NewFiles | Self::NewFilesBackstop)
    }

    /// Whether the snapshot path itself flushes the partition's memtables.
    pub fn flushes(self) -> bool {
        !matches!(self, Self::NewFiles)
    }
}

/// The result of a snapshot export. The `new-files` trigger can decide not to publish a
/// checkpoint at all.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum ExportedSnapshot {
    Snapshot(LocalPartitionSnapshot),
    Skipped,
}

#[derive(Clone)]
pub struct Snapshots {
    repository: Option<SnapshotRepository>,
    concurrency_limit: Arc<Semaphore>,
    /// Number of flushes the snapshot path requested. Test hook for the no-flush trigger.
    flush_count: Arc<AtomicU64>,
}

impl Snapshots {
    pub async fn create(config: &Configuration) -> anyhow::Result<Self> {
        let repository = SnapshotRepository::new_read_only_from_config(
            &config.worker.snapshots,
            config.worker.storage.snapshots_staging_dir(),
        )
        .await?;

        let concurrency_limit = Arc::new(Semaphore::new(
            config.worker.snapshots.export_concurrency_limit() as usize,
        ));

        Ok(Self {
            repository,
            concurrency_limit,
            flush_count: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Number of flushes requested by snapshot exports on this manager.
    pub fn snapshot_triggered_flushes(&self) -> u64 {
        self.flush_count.load(Ordering::Relaxed)
    }

    pub fn is_repository_configured(&self) -> bool {
        self.repository.is_some()
    }

    /// Waits for a free export slot. Exports are limited to the configured number at a time.
    pub(crate) async fn export_slot(&self) -> OwnedSemaphorePermit {
        Arc::clone(&self.concurrency_limit)
            .acquire_owned()
            .await
            .expect("we never close the semaphore")
    }

    /// Exports the partition while nothing writes to it, so that the snapshot records exactly
    /// the applied LSN and compatibility of the exported data. `permit` is the export's slot.
    /// `cell` keeps the partition from being closed or reopened. `commit_fence_tx` reaches the
    /// processor of an open partition, which holds back its commits; it's `None` for a closed
    /// partition.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn create_local_snapshot(
        &self,
        mut partition_store: PartitionStore,
        permit: OwnedSemaphorePermit,
        cell: OwnedRwLockReadGuard<State>,
        commit_fence_tx: Option<&mpsc::Sender<CommitFenceRequest>>,
        min_target_lsn: Option<Lsn>,
        snapshot_id: SnapshotId,
        snapshot_base_path: &Path,
        mode: SnapshotExportMode,
    ) -> Result<Option<LocalPartitionSnapshot>, SnapshotError> {
        let partition_id = partition_store.partition_id();
        let error = |kind| SnapshotError { partition_id, kind };

        let flush_before_fence = match mode {
            SnapshotExportMode::Flush => commit_fence_tx.is_some(),
            SnapshotExportMode::NewFiles => false,
            SnapshotExportMode::NewFilesBackstop => true,
        };
        if mode == SnapshotExportMode::NewFilesBackstop {
            metrics::counter!(crate::metric_definitions::SNAPSHOT_BACKSTOP_FLUSHES).increment(1);
        }
        let fence = match commit_fence_tx {
            Some(commit_fence_tx) => {
                // NOTE: Possibly unnecessary optimization:
                // The export flushes the partition while its commits are held back. Flushing
                // first leaves the export only what was written since.
                if flush_before_fence {
                    self.flush_count.fetch_add(1, Ordering::Relaxed);
                    partition_store
                        .partition_db()
                        .flush_memtables(true)
                        .await
                        .map_err(|err| error(SnapshotErrorKind::Export(err.into())))?;
                }
                let (reply_tx, reply_rx) = oneshot::channel();
                commit_fence_tx
                    .send(reply_tx)
                    .await
                    .map_err(|_| error(SnapshotErrorKind::InvalidState))?;
                let fence = reply_rx
                    .await
                    .map_err(|_| error(SnapshotErrorKind::InvalidState))?
                    .ok_or_else(|| error(SnapshotErrorKind::SnapshotInProgress))?;
                Some(fence)
            }
            None => {
                if flush_before_fence {
                    self.flush_count.fetch_add(1, Ordering::Relaxed);
                    partition_store
                        .partition_db()
                        .flush_memtables(true)
                        .await
                        .map_err(|err| error(SnapshotErrorKind::Export(err.into())))?;
                }
                None
            }
        };
        partition_store
            .partition_db()
            .faults()
            .reach(crate::faults::FaultPoint::SnapshotCapture)
            .await;

        partition_store
            .create_local_snapshot_with_mode(
                CaptureGuard::new(permit, cell, fence),
                snapshot_base_path,
                min_target_lsn,
                snapshot_id,
                mode,
            )
            .await
            .map_err(|err| error(SnapshotErrorKind::Export(err.into())))
    }

    /// Asks the repository for the partition's latest snapshot status. Returns `None` if
    /// no repository is configured or it has no snapshot of the partition.
    pub async fn get_latest_snapshot_status(
        &self,
        partition_id: PartitionId,
    ) -> anyhow::Result<Option<PartitionSnapshotStatus>> {
        let Some(repository) = &self.repository else {
            return Ok(None);
        };
        repository
            .get_latest_partition_snapshot_status(partition_id)
            .await
    }

    /// Returns the partition's retained snapshot references, newest first, or an empty list if
    /// no repository is configured or it holds no snapshot for the partition.
    pub(crate) async fn get_snapshot_candidates(
        &self,
        partition_id: PartitionId,
    ) -> anyhow::Result<Vec<SnapshotReference>> {
        let Some(repository) = &self.repository else {
            return Ok(Vec::new());
        };
        repository.get_snapshot_candidates(partition_id).await
    }

    /// Fetches the metadata of the partition's latest published snapshot, if any.
    pub(crate) async fn get_latest_snapshot_metadata(
        &self,
        partition_id: PartitionId,
    ) -> anyhow::Result<Option<PartitionSnapshotMetadata>> {
        let Some(repository) = &self.repository else {
            return Ok(None);
        };
        let candidates = repository.get_snapshot_candidates(partition_id).await?;
        let Some(latest) = candidates.first() else {
            return Ok(None);
        };
        match repository.get_snapshot_metadata(partition_id, latest).await {
            Ok(metadata) => Ok(Some(metadata)),
            Err(GetSnapshotError::Defective(err) | GetSnapshotError::Unavailable(err)) => Err(err),
        }
    }

    /// Fetches a snapshot's metadata without downloading its data files.
    pub(crate) async fn get_snapshot_metadata(
        &self,
        partition_id: PartitionId,
        snapshot_ref: &SnapshotReference,
    ) -> Result<PartitionSnapshotMetadata, GetSnapshotError> {
        let repository = self.repository.as_ref().expect("repository is configured");
        repository
            .get_snapshot_metadata(partition_id, snapshot_ref)
            .await
    }

    /// Downloads a whole-database checkpoint's files into `destination`, which must not exist
    /// yet.
    pub(crate) async fn download_whole_db_snapshot(
        &self,
        partition_id: PartitionId,
        snapshot_ref: &SnapshotReference,
        metadata: &mut PartitionSnapshotMetadata,
        destination: &Path,
        cancellation: &CancellationToken,
    ) -> Result<(), GetSnapshotError> {
        let repository = self.repository.as_ref().expect("repository is configured");
        repository
            .download_whole_db_snapshot(
                partition_id,
                snapshot_ref,
                metadata,
                destination,
                cancellation,
            )
            .await
    }

    /// Downloads the newest usable retained snapshot of the partition, without restoring it. See
    /// `download_and_restore` for how unusable snapshots are skipped.
    pub async fn download_snapshot(
        &self,
        partition_id: PartitionId,
        target_lsn: Option<Lsn>,
        required_features: &[PartitionFeatureChange],
        cancellation: &CancellationToken,
    ) -> anyhow::Result<Option<LocalPartitionSnapshot>> {
        self.download_and_restore(
            partition_id,
            target_lsn,
            required_features,
            cancellation,
            &mut DownloadOnly,
        )
        .await
    }

    /// Downloads the newest usable retained snapshot of the partition and passes it to `restore`.
    ///
    /// `restore` returns [`GetSnapshotError::Defective`] when the snapshot's data itself was
    /// rejected, such as when RocksDB refuses to import its files; the next older retained snapshot
    /// is then tried instead. Any other error, and every download failure that says nothing about
    /// the snapshot, ends the restore, because an older snapshot would fail the same way.
    #[instrument(level = "error", skip_all, fields(partition_id = %partition_id))]
    pub(crate) async fn download_and_restore<R: RestoreSnapshot>(
        &self,
        partition_id: PartitionId,
        target_lsn: Option<Lsn>,
        required_features: &[PartitionFeatureChange],
        cancellation: &CancellationToken,
        restore: &mut R,
    ) -> anyhow::Result<Option<R::Output>> {
        use crate::metric_definitions::{SNAPSHOT_DOWNLOAD_DURATION, SNAPSHOT_DOWNLOAD_FAILED};

        let Some(repository) = &self.repository else {
            debug!("No snapshot repository configured");
            return Ok(None);
        };

        let start = std::time::Instant::now();
        let result = Self::download_and_restore_inner(
            repository,
            partition_id,
            target_lsn,
            required_features,
            cancellation,
            restore,
        )
        .await;
        metrics::histogram!(SNAPSHOT_DOWNLOAD_DURATION).record(start.elapsed().as_secs_f64());
        if result.is_err() && !cancellation.is_cancelled() {
            metrics::counter!(SNAPSHOT_DOWNLOAD_FAILED).increment(1);
        }
        result
    }

    async fn download_and_restore_inner<R: RestoreSnapshot>(
        repository: &SnapshotRepository,
        partition_id: PartitionId,
        target_lsn: Option<Lsn>,
        required_features: &[PartitionFeatureChange],
        cancellation: &CancellationToken,
        restore: &mut R,
    ) -> anyhow::Result<Option<R::Output>> {
        use crate::metric_definitions::SNAPSHOT_DOWNLOAD_FALLBACK;

        // A transient error reading the latest-snapshot pointer is propagated as `Err` so the
        // caller fails the open and retries, rather than mistaking it for "no snapshot exists".
        let retained = repository.get_snapshot_candidates(partition_id).await?;

        // When a target LSN is required, only snapshots at or above it can satisfy a fast-forward.
        let reaching_lsn: Vec<&SnapshotReference> = retained
            .iter()
            .filter(|c| target_lsn.is_none_or(|min_lsn| c.min_applied_lsn >= min_lsn))
            .collect();
        // When features are required, only snapshots known to have them qualify.
        let candidates: Vec<&SnapshotReference> = reaching_lsn
            .iter()
            .copied()
            .filter(|c| {
                required_features.is_empty()
                    || c.compatibility
                        .as_ref()
                        .is_some_and(|c| c.has_partition_features(required_features))
            })
            .collect();
        let candidate_count = candidates.len();

        if candidate_count == 0 {
            // No usable snapshot. With a target LSN this is a failure (the caller cannot
            // fast-forward); without one it simply means a fresh partition store is provisioned.
            match (target_lsn, retained.first()) {
                // Only the feature filter can have left these out.
                _ if !reaching_lsn.is_empty() => warn!(
                    ?required_features,
                    snapshot_count = reaching_lsn.len(),
                    "No retained snapshot has the required partition features"
                ),
                (Some(min_lsn), Some(newest)) => warn!(
                    target_lsn = %min_lsn,
                    newest_retained_lsn = %newest.min_applied_lsn,
                    retained_count = retained.len(),
                    "No retained snapshot reaches the required LSN; the log was trimmed past all available snapshots"
                ),
                (Some(min_lsn), None) => warn!(
                    target_lsn = %min_lsn,
                    "A snapshot is required but none is present in the repository for this partition"
                ),
                (None, _) => debug!("No snapshot present in the repository for this partition"),
            }
            return Ok(None);
        }

        let mut last_error: Option<anyhow::Error> = None;
        for (i, snapshot_ref) in candidates.iter().enumerate() {
            match repository
                .get_snapshot(partition_id, snapshot_ref, cancellation)
                .await
            {
                Ok(snapshot) => {
                    // Defense-in-depth: candidates were filtered using the LSN recorded in the
                    // `latest.json` index. Re-verify against the downloaded snapshot's own metadata
                    // in case the index disagrees (corruption / manual edit), and treat a mismatch
                    // as a failed candidate so we fall back to an older snapshot.
                    if let Some(min_lsn) = target_lsn
                        && snapshot.min_applied_lsn < min_lsn
                    {
                        warn!(
                            snapshot_id = %snapshot_ref.snapshot_id,
                            snapshot_lsn = %snapshot.min_applied_lsn,
                            target_lsn = %min_lsn,
                            "Downloaded snapshot LSN is below the required target; trying next candidate"
                        );
                        last_error = Some(anyhow::anyhow!(
                            "snapshot {} has min_applied_lsn {} below required target {}",
                            snapshot_ref.snapshot_id,
                            snapshot.min_applied_lsn,
                            min_lsn,
                        ));
                        continue;
                    }
                    let snapshot_id = snapshot_ref.snapshot_id;
                    match restore.restore(snapshot).await {
                        Ok(value) => {
                            if i > 0 {
                                metrics::counter!(SNAPSHOT_DOWNLOAD_FALLBACK).increment(1);
                                info!(
                                    snapshot_id = %snapshot_id,
                                    attempt = i + 1,
                                    previous_error = %last_error.as_ref().map(|err| format!("{err:#}")).unwrap_or_default(),
                                    "Restored from fallback snapshot"
                                );
                            }
                            return Ok(Some(value));
                        }
                        // An older snapshot would fail the same way, so fail the open; the
                        // processor retries it, starting again from the latest snapshot.
                        Err(GetSnapshotError::Unavailable(err)) => return Err(err),
                        Err(err @ GetSnapshotError::Defective(_)) => {
                            warn!(
                                snapshot_id = %snapshot_id,
                                %err,
                                remaining = candidate_count - i - 1,
                                "Snapshot is unusable, trying the next older one"
                            );
                            last_error = Some(err.into());
                        }
                    }
                }
                Err(GetSnapshotError::Unavailable(err)) => return Err(err),
                Err(err @ GetSnapshotError::Defective(_)) => {
                    warn!(
                        snapshot_id = %snapshot_ref.snapshot_id,
                        %err,
                        remaining = candidate_count - i - 1,
                        "Snapshot is unusable, trying the next older one"
                    );
                    last_error = Some(err.into());
                }
            }
        }

        let tried = candidates
            .iter()
            .map(|c| c.snapshot_id.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let final_err = last_error
            .unwrap_or_else(|| anyhow::anyhow!("No snapshot available"))
            .context(format!(
                "all {candidate_count} available snapshot(s) failed to restore (tried: [{tried}])"
            ));
        error!(%final_err, "Exhausted all snapshot candidates");
        Err(final_err)
    }
}

/// Turns a downloaded snapshot into the value that ends the restore.
///
/// It is a trait rather than an async closure so that the future a restorer returns is a concrete
/// [`BoxFuture`], which keeps the fallback loop's future `Send` without the compiler having to
/// prove that of a caller-supplied closure.
pub(crate) trait RestoreSnapshot {
    /// What a successful restore yields, such as an opened partition store.
    type Output;

    /// Restores `snapshot`. Returning [`GetSnapshotError::Defective`] means the snapshot's data is
    /// unusable, so the restore falls back to the next older retained snapshot.
    fn restore<'a>(
        &'a mut self,
        snapshot: LocalPartitionSnapshot,
    ) -> BoxFuture<'a, Result<Self::Output, GetSnapshotError>>;
}

/// The restorer of [`Snapshots::download_snapshot`], which only downloads.
struct DownloadOnly;

impl RestoreSnapshot for DownloadOnly {
    type Output = LocalPartitionSnapshot;

    fn restore<'a>(
        &'a mut self,
        snapshot: LocalPartitionSnapshot,
    ) -> BoxFuture<'a, Result<Self::Output, GetSnapshotError>> {
        Box::pin(async move { Ok(snapshot) })
    }
}

/// The directory that an export of `snapshot_id` is written to, inside `snapshot_base_path`.
pub(crate) fn export_dir(snapshot_base_path: &Path, snapshot_id: SnapshotId) -> PathBuf {
    snapshot_base_path.join(snapshot_id.to_string())
}

/// Removes snapshot exports left over from a previous run, e.g. one that crashed while
/// exporting. Only call it while no export can be in progress, such as at startup.
///
/// It removes only what exports create: the `<partition id>/<snapshot id>` directories
/// under [`SnapshotsOptions::snapshots_base_dir`], and the `<snapshot id>.tmp` directories
/// that RocksDB stages them in. Anything else, symbolic links included, is left alone.
/// Logs only if it removed something or failed to.
pub fn remove_leftover_exports(options: &SnapshotsOptions) {
    let base_dir = options.snapshots_base_dir();
    let mut removed = 0;
    for partition_dir in real_subdirs(&base_dir) {
        let Some(partition_id) = parse_dir_name::<PartitionId>(&partition_dir) else {
            continue;
        };
        // Compare full paths, so only names that exports would produce match.
        if partition_dir != options.snapshots_dir(partition_id) {
            continue;
        }
        for dir in real_subdirs(&partition_dir) {
            let Some(name) = dir.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let Ok(snapshot_id) = name.strip_suffix(".tmp").unwrap_or(name).parse() else {
                continue;
            };
            let export = export_dir(&partition_dir, snapshot_id);
            let mut staging = OsString::from(export.as_os_str());
            staging.push(".tmp");
            if dir != export && dir != staging {
                continue;
            }
            match std::fs::remove_dir_all(&dir) {
                Ok(()) => {
                    debug!(path = %dir.display(), "Removed leftover snapshot export");
                    removed += 1;
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => warn!(
                    %err,
                    path = %dir.display(),
                    "Failed to remove leftover snapshot export",
                ),
            }
        }
    }
    if removed > 0 {
        info!(
            removed,
            path = %base_dir.display(),
            "Removed snapshot exports left over from a previous run",
        );
    }
}

/// The directories directly inside `dir`, without following symbolic links.
fn real_subdirs(dir: &Path) -> Vec<PathBuf> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Vec::new(),
        Err(err) => {
            warn!(%err, path = %dir.display(), "Failed to list snapshot exports");
            return Vec::new();
        }
    };
    entries
        .filter_map(Result::ok)
        // `DirEntry::file_type` doesn't follow symbolic links, so they don't count as
        // directories here.
        .filter(|entry| entry.file_type().is_ok_and(|file_type| file_type.is_dir()))
        .map(|entry| entry.path())
        .collect()
}

fn parse_dir_name<T: std::str::FromStr>(dir: &Path) -> Option<T> {
    dir.file_name()?.to_str()?.parse().ok()
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::symlink;
    use std::path::PathBuf;

    use restate_types::config::SnapshotsOptions;
    use restate_types::identifiers::{PartitionId, SnapshotId};

    use super::{export_dir, remove_leftover_exports};

    #[test]
    fn remove_leftover_exports_removes_only_what_exports_create() -> anyhow::Result<()> {
        let options = SnapshotsOptions::default();
        let base_dir = options.snapshots_base_dir();
        // Nothing to do before any export created the directory.
        remove_leftover_exports(&options);
        assert!(!base_dir.exists());

        let partition_dir = options.snapshots_dir(PartitionId::from(7));
        let export = export_dir(&partition_dir, SnapshotId::new());
        let staging = PathBuf::from(format!("{}.tmp", export.display()));
        std::fs::create_dir_all(export.join("nested"))?;
        std::fs::write(export.join("000001.sst"), b"data")?;
        std::fs::create_dir_all(&staging)?;

        // Paths that exports don't create, including ones named like theirs.
        let non_canonical = base_dir.join("007").join(SnapshotId::new().to_string());
        let unknown_dir = partition_dir.join("not-a-snapshot");
        let file = partition_dir.join(SnapshotId::new().to_string());
        std::fs::create_dir_all(&non_canonical)?;
        std::fs::create_dir_all(&unknown_dir)?;
        std::fs::write(&file, b"data")?;

        // Symbolic links named like a snapshot and like a partition, both pointing outside
        // at a directory that holds an export-shaped directory. Following either one would
        // delete something there.
        let outside = restate_test_util::tempdir()?;
        let outside_export = export_dir(outside.path(), SnapshotId::new());
        std::fs::create_dir_all(&outside_export)?;
        let snapshot_link = partition_dir.join(SnapshotId::new().to_string());
        let partition_link = options.snapshots_dir(PartitionId::from(8));
        symlink(outside.path(), &snapshot_link)?;
        symlink(outside.path(), &partition_link)?;

        remove_leftover_exports(&options);

        assert!(!export.exists());
        assert!(!staging.exists());
        assert!(base_dir.is_dir() && partition_dir.is_dir());
        assert!(non_canonical.is_dir());
        assert!(unknown_dir.is_dir());
        assert!(file.is_file());
        assert!(snapshot_link.is_symlink() && partition_link.is_symlink());
        assert!(outside_export.is_dir());
        Ok(())
    }
}
