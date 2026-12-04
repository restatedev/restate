// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::path::Path;
use std::sync::{Arc, Weak};

use ahash::HashMap;
use parking_lot::{RwLock, RwLockUpgradableReadGuard};
use tokio::sync::Mutex as AsyncMutex;
use tracing::{debug, error, info, instrument, warn};

use restate_rocksdb::{CfPrefixPattern, DbSpecBuilder, RocksDb, RocksDbManager, RocksError};
use restate_storage_api::StorageError;
use restate_storage_api::fsm_table::ReadFsmTable;
use restate_types::config::Configuration;
use restate_types::identifiers::{PartitionId, SnapshotId};
use restate_types::logs::{Lsn, SequenceNumber};
use restate_types::partition_table::{RestorePoint, SnapshotSource};
use restate_types::partitions::Partition;
use restate_types::protobuf::common::DatabaseKind;

use crate::SnapshotError;
use crate::memory::MemoryController;
use crate::partition_db::{AllDataCf, PartitionCell, PartitionDb, RocksConfigurator};
use crate::restore::recover_restored_store;
use crate::snapshots::{
    LocalPartitionSnapshot, PartitionSnapshotStatus, SnapshotRepository, Snapshots,
};
use crate::{BuildError, OpenError, PartitionStore, SnapshotErrorKind};

const PARTITION_CF_PREFIX: &str = "data-";

#[derive(Default)]
pub(crate) struct SharedState {
    partitions: RwLock<HashMap<PartitionId, Arc<PartitionCell>>>,
}

impl SharedState {
    /// Gets the partition cell or creates a default (closed) one if it doesn't exist.
    pub fn get_or_default(&self, partition: &Partition) -> Arc<PartitionCell> {
        let guard = self.partitions.upgradable_read();
        if let Some(cell) = guard.get(&partition.partition_id) {
            return cell.clone();
        }

        let mut wguard = RwLockUpgradableReadGuard::upgrade(guard);
        // check to avoid double-insertion
        if let Some(cell) = wguard.get(&partition.partition_id) {
            return cell.clone();
        }

        let cell = Arc::new(PartitionCell::new(partition.clone()));
        // do we have the partition locally?
        wguard.insert(partition.partition_id, cell.clone());
        cell
    }

    /// Gets the partition cell if it exists
    pub fn get(&self, partition_id: PartitionId) -> Option<Arc<PartitionCell>> {
        let guard = self.partitions.read();
        guard.get(&partition_id).cloned()
    }

    /// Used internally to introspect the state of the currently open partitions.
    pub(crate) async fn get_maybe_open_dbs(&self) -> Vec<crate::partition_db::State> {
        let cells: Vec<Arc<PartitionCell>> = self.partitions.read().values().cloned().collect();
        let mut dbs = Vec::with_capacity(cells.len());

        for cell in cells {
            let state = cell.inner.read().await;
            if state.maybe_open() {
                dbs.push(state.clone());
            }
        }
        dbs
    }

    /// Gets the partition cell or creates a default (closed) one if it doesn't exist.
    ///
    /// Note that this doesn't _create_ the column family. If the column family is closed,
    /// the returned cell status will be `CfMissing`.
    pub async fn get_or_open(
        &self,
        partition: &Partition,
        rocksdb: &Arc<RocksDb>,
    ) -> Arc<PartitionCell> {
        let cell = self.get_or_default(partition);
        let mut state_guard = cell.inner.write().await;
        if !state_guard.is_unknown() {
            drop(state_guard);
            return cell;
        }

        cell.open_cf(&mut state_guard, rocksdb);

        drop(state_guard);
        cell
    }

    /// Note: we only modify entries, never insert, from the event listener. If we don't find
    /// an existing entry for the partition, that means that the PartitionStoreManager doesn't
    /// know about it.
    pub fn note_durable_lsn(&self, partition_id: PartitionId, durable_lsn: Lsn) {
        let guard = self.partitions.read();
        if let Some(cell) = guard.get(&partition_id) {
            cell.note_durable_lsn(durable_lsn);
        };
    }

    #[cfg(test)]
    pub async fn drop_partition(
        &self,
        partition_id: PartitionId,
    ) -> Result<(), restate_rocksdb::RocksError> {
        let Some(cell) = self.partitions.read().get(&partition_id).cloned() else {
            return Ok(());
        };
        let mut state_guard = cell.inner.write().await;
        cell.drop_cf(&mut state_guard).await
    }
}

pub struct PartitionStoreManager {
    state: Arc<SharedState>,
    snapshots: Snapshots,
    db_cache: AsyncMutex<HashMap<restate_rocksdb::DbName, Weak<RocksDb>>>,
    memory_controller: MemoryController,
    use_multi_db_layout: bool,
    /// The repository of the cluster that this one was restored from, opened when a partition
    /// first needs its pinned snapshot.
    restore_source: AsyncMutex<Option<(SnapshotSource, SnapshotRepository)>>,
}

impl PartitionStoreManager {
    pub async fn create(use_multi_db_layout: bool) -> Result<Arc<Self>, BuildError> {
        crate::metric_definitions::describe_metrics();

        // Start the memory controller, how do we know when db is dropped?
        let state = Arc::new(SharedState::default());
        let memory_controller = MemoryController::start(state.clone())?;

        let psm = Arc::new(Self {
            state: state.clone(),
            snapshots: Snapshots::create(&Configuration::pinned())
                .await
                .map_err(BuildError::Snapshots)?,
            db_cache: Default::default(),
            memory_controller,
            use_multi_db_layout,
            restore_source: Default::default(),
        });

        Ok(psm)
    }

    async fn open_rocksdb(&self, partition: &Partition) -> Result<Arc<RocksDb>, RocksError> {
        let mut db_cache_guard = self.db_cache.lock().await;
        let db_name = restate_rocksdb::DbName::from(partition.db_name(self.use_multi_db_layout));

        if let Some(db) = db_cache_guard.get(&db_name).and_then(|db| db.upgrade()) {
            return Ok(db);
        }

        // We need to create/open this database.
        let configurator = RocksConfigurator::<AllDataCf>::new(
            self.memory_controller.memory_budget.clone(),
            Arc::clone(&self.state),
            self.use_multi_db_layout,
        );

        let db_spec = DbSpecBuilder::new(
            db_name.clone(),
            DatabaseKind::PartitionStore,
            Configuration::pinned().worker.storage.data_dir(&db_name),
            configurator.clone(),
        )
        .add_cf_pattern(CfPrefixPattern::new(PARTITION_CF_PREFIX), configurator)
        // This is added as an experiment. We might make this configurable to let users decide
        // on the trade-off between shutdown time and startup catchup time.
        .add_to_flush_on_shutdown(CfPrefixPattern::ANY)
        .build()
        .expect("valid spec");

        let db = RocksDbManager::get().open_db(db_spec).await?;

        db_cache_guard.insert(db_name, Arc::downgrade(&db));

        Ok(db)
    }

    pub fn is_repository_configured(&self) -> bool {
        self.snapshots.is_repository_configured()
    }

    pub async fn refresh_latest_partition_snapshot_status(
        &self,
        partition_id: PartitionId,
    ) -> anyhow::Result<Option<PartitionSnapshotStatus>> {
        let Some(db) = self.get_partition_db(partition_id).await else {
            return Ok(None);
        };
        self.snapshots
            .refresh_latest_partition_snapshot_status(db)
            .await
    }

    /// Returns a partition db that's already open by a running partition processor
    pub async fn get_partition_db(&self, partition_id: PartitionId) -> Option<PartitionDb> {
        // note: we don't hold the map read lock while trying to acquire the partition cell's lock.
        // hence the `cloned()` call.
        let cell = self.state.partitions.read().get(&partition_id).cloned()?;
        cell.clone_db().await
    }

    /// Returns the partition metadata if the database is open locally
    pub async fn get_local_partition_if_open(
        &self,
        partition_id: PartitionId,
    ) -> Option<Arc<Partition>> {
        // note: we don't hold the map read lock while trying to acquire the partition cell's lock.
        // hence the `cloned()` call.
        let cell = self.state.partitions.read().get(&partition_id).cloned()?;
        cell.get_partition_if_open().await
    }

    /// Returns a partition store that's already open by a running partition processor
    pub async fn get_partition_store(&self, partition_id: PartitionId) -> Option<PartitionStore> {
        // note: we don't hold the map read lock while trying to acquire the partition cell's lock.
        // hence the `cloned()` call.
        let cell = self.state.partitions.read().get(&partition_id).cloned()?;
        cell.clone_db().await.map(PartitionStore::from)
    }

    /// Opens a partition store for the given partition, potentially re-creating it from a snapshot
    ///
    /// If `target_lsn` is `None`, then the store will be opened from the local database
    /// regardless of whether there is a snapshot available or not.
    ///
    /// A partition with a [`RestorePoint`] takes its initial state from the snapshot pinned
    /// there, see [`crate::restore`]. Its store always carries the marker of that restore: a
    /// local store without it is replaced, a snapshot of the cluster's own repository must have
    /// it, and without either the pinned snapshot is imported and prepared. Such a partition
    /// never gets an empty store.
    #[instrument(level = "error", skip_all, fields(partition_id = %partition.partition_id, cf_name = %partition.cf_name()))]
    pub async fn open(
        &self,
        partition: &Partition,
        target_lsn: Option<Lsn>,
    ) -> Result<PartitionStore, OpenError> {
        let rocksdb = self.open_rocksdb(partition).await?;

        // If we already have the partition locally and we don't have a fast-forward target, or the
        // store already meets the target LSN requirement, then we simply return it.
        let cell = self.state.get_or_open(partition, &rocksdb).await;

        let mut state_guard = cell.inner.write().await;

        let restore = partition.restore_point();
        // A local store that must make way for a snapshot whatever the target LSN is.
        let mut replace_local_store = false;
        if let Some(db) = state_guard.get_or_reopen() {
            // we have a database, but perhaps it doesn't meet the min_applied_lsn requirement?
            let mut partition_store = PartitionStore::from(db);
            // The pinned snapshot is prepared right after its import and before any processor
            // uses the store. A store without the marker was imported but not prepared, and
            // nothing has been applied to it since: it's replaced.
            match restore {
                Some(restore) if !descends_from(&mut partition_store, restore)? => {
                    warn!(
                        restore_id = %restore.restore_id,
                        "Local partition store was not completely restored, replacing it"
                    );
                    replace_local_store = true;
                }
                _ => match target_lsn {
                    None => return Ok(partition_store),
                    Some(min_applied_lsn) => {
                        let my_applied_lsn = partition_store.get_applied_lsn().await?;
                        if my_applied_lsn.unwrap_or(Lsn::INVALID) >= min_applied_lsn {
                            // We have an initialized partition store, and no fast-forward target - go on and open it.
                            return Ok(partition_store);
                        }
                    }
                },
            }
        }

        // **
        // We either don't have an existing local partition store initialized - or we have a
        // target-lsn target higher than our local state (probably due to seeing a log trim-gap).
        // **

        // Attempt to get the latest available snapshot from the snapshot repository:
        let snapshot = self
            .snapshots
            .download_latest_snapshot(partition.partition_id)
            .await
            .map_err(OpenError::Snapshot)?;

        match (snapshot, target_lsn) {
            (None, None) => {
                let Some(restore) = restore else {
                    debug!("No snapshot found for partition, creating new partition store");
                    let db = cell.provision(&mut state_guard, rocksdb.clone()).await?;
                    return Ok(PartitionStore::from(db));
                };

                info!(
                    restore_id = %restore.restore_id,
                    snapshot_id = %restore.snapshot.snapshot_id,
                    source = %restore.source.location,
                    "Restoring the partition from its pinned snapshot"
                );
                let snapshot = self
                    .download_pinned_snapshot(partition.partition_id, restore)
                    .await
                    .map_err(OpenError::Snapshot)?;
                if replace_local_store {
                    cell.drop_cf(&mut state_guard).await?;
                }
                let db = cell
                    .import_cf(&mut state_guard, snapshot, rocksdb.clone())
                    .await?;
                let mut partition_store = PartitionStore::from(db);
                let marker =
                    recover_restored_store(&mut partition_store, restore.restore_id).await?;
                // Persist the marker, so that a crash doesn't cost another download.
                partition_store.partition_db().flush_memtables(true).await?;
                info!(
                    restore_id = %marker.restore_id,
                    restore_lsn = %marker.restore_lsn,
                    "Restored the partition from its pinned snapshot"
                );
                Ok(partition_store)
            }

            (Some(snapshot), None) => {
                info!("Found partition snapshot, restoring it");
                if replace_local_store {
                    cell.drop_cf(&mut state_guard).await?;
                }
                let db = cell
                    .import_cf(&mut state_guard, snapshot, rocksdb.clone())
                    .await?;

                check_descends_from(PartitionStore::from(db), restore)
            }

            // Good snapshot
            (Some(snapshot), Some(fast_forward_lsn))
                if snapshot.min_applied_lsn >= fast_forward_lsn =>
            {
                info!(
                    latest_snapshot_lsn = %snapshot.min_applied_lsn,
                    %fast_forward_lsn,
                    "Found snapshot with LSN >= target LSN, dropping local partition store state",
                );
                cell.drop_cf(&mut state_guard).await?;
                let db = cell
                    .import_cf(&mut state_guard, snapshot, rocksdb.clone())
                    .await?;
                check_descends_from(PartitionStore::from(db), restore)
            }
            (maybe_snapshot, Some(fast_forward_lsn)) => {
                // Play it safe and keep the partition store intact; we can't do much else at this
                // point. We'll likely halt again as soon as the processor starts up.
                let recovery_guide_msg = "The partition's log is trimmed to a point from which this processor can not resume. \
                Visit https://docs.restate.dev/server/clusters#handling-missing-snapshots \
                to learn more about how to recover this processor.";

                if let Some(snapshot) = maybe_snapshot {
                    warn!(
                        latest_snapshot_lsn = %snapshot.min_applied_lsn,
                        %fast_forward_lsn,
                        "The latest available snapshot is from an LSN before the target LSN! {}",
                        recovery_guide_msg,
                    );
                    Err(OpenError::SnapshotUnsuitable)
                } else if !self.snapshots.is_repository_configured() {
                    error!(
                        %fast_forward_lsn,
                        "A log trim gap was encountered, but no snapshot repository is configured! {}",
                        recovery_guide_msg,
                    );
                    Err(OpenError::SnapshotRepositoryRequired)
                } else {
                    error!(
                        %fast_forward_lsn,
                        "A log trim gap was encountered, but no snapshot is available for this partition! {}",
                        recovery_guide_msg,
                    );
                    Err(OpenError::SnapshotRequired)
                }
            }
        }
    }

    /// Downloads the snapshot that `restore` pinned for the partition from the repository of
    /// the cluster that this one was restored from.
    async fn download_pinned_snapshot(
        &self,
        partition_id: PartitionId,
        restore: &RestorePoint,
    ) -> anyhow::Result<LocalPartitionSnapshot> {
        let repository = {
            let mut source = self.restore_source.lock().await;
            match &*source {
                Some((location, repository)) if *location == restore.source => repository.clone(),
                _ => {
                    let (options, staging_dir) = {
                        let config = Configuration::pinned();
                        (
                            config.worker.snapshots.clone(),
                            config.worker.storage.snapshots_staging_dir(),
                        )
                    };
                    let repository =
                        SnapshotRepository::new_for_source(&restore.source, &options, staging_dir)
                            .await?;
                    *source = Some((restore.source.clone(), repository.clone()));
                    repository
                }
            }
        };
        repository.get_pinned(partition_id, &restore.snapshot).await
    }

    /// Closes a partition store for the given partition
    pub async fn close(&self, partition_id: PartitionId) {
        let Some(cell) = self.state.get(partition_id) else {
            return;
        };

        cell.inner.write().await.close();
        debug!("Closed partition db for partition {}", partition_id);
    }

    pub async fn export_partition(
        &self,
        partition_id: PartitionId,
        min_target_lsn: Option<Lsn>,
        snapshot_id: SnapshotId,
        snapshot_base_path: &Path,
    ) -> Result<LocalPartitionSnapshot, SnapshotError> {
        // note: we don't hold the map read lock while trying to acquire the partition cell's lock.
        // hence the `cloned()` call.
        let cell = self
            .state
            .partitions
            .read()
            .get(&partition_id)
            .cloned()
            .ok_or(SnapshotError {
                partition_id,
                kind: SnapshotErrorKind::PartitionNotFound,
            })?;
        // Require a lock to prevent closing/reopening stores while a snapshot is ongoing. Failure
        // to do so can lead to exporting a partially-initialized store.
        let state_guard = cell.inner.read().await;
        let Some(db) = state_guard.db() else {
            return Err(SnapshotError {
                partition_id,
                kind: SnapshotErrorKind::PartitionNotFound,
            });
        };

        let partition_store = PartitionStore::from(db.clone());

        self.snapshots
            .create_local_snapshot(
                partition_store,
                min_target_lsn,
                snapshot_id,
                snapshot_base_path,
            )
            .await
    }

    #[cfg(test)]
    pub async fn drop_partition(
        &self,
        partition_id: PartitionId,
    ) -> Result<(), restate_rocksdb::RocksError> {
        self.state.drop_partition(partition_id).await
    }

    /// Opens a partition store by importing an already-downloaded snapshot, discarding any
    /// existing local state for the partition. Unlike [`Self::open`], this takes a snapshot the
    /// caller has fetched itself (e.g. via [`crate::snapshots::SnapshotRepository::get_latest`]),
    /// which lets the caller use the snapshot's own key range.
    pub async fn open_from_snapshot(
        &self,
        partition: &Partition,
        snapshot: LocalPartitionSnapshot,
    ) -> Result<PartitionStore, restate_rocksdb::RocksError> {
        let rocksdb = self.open_rocksdb(partition).await?;
        let cell = self.state.get_or_default(partition);
        let mut state_guard = cell.inner.write().await;
        let db = cell.import_cf(&mut state_guard, snapshot, rocksdb).await?;
        Ok(PartitionStore::from(db))
    }

    #[cfg(test)]
    pub async fn close_partition_store(&self, partition_id: PartitionId) {
        use crate::partition_db::State;
        let Some(cell) = self.state.partitions.read().get(&partition_id).cloned() else {
            return;
        };
        let mut state_guard = cell.inner.write().await;
        let db = match &*state_guard {
            State::Unknown | State::CfMissing | State::Closed { .. } => None,
            State::Open { db } => Some(db.clone()),
        };
        cell.reset_to_unknown(&mut state_guard).await;
        // making sure the rocksdb database is fully closed.
        if let Some(db) = db {
            db.into_rocksdb()
                .close()
                .await
                .expect("rocksdb cannot be closed if others are still holding references to it");
        }
    }
}

/// Whether the store carries the marker of `restore`.
fn descends_from(
    partition_store: &mut PartitionStore,
    restore: &RestorePoint,
) -> Result<bool, StorageError> {
    Ok(partition_store
        .get_restore_marker()?
        .is_some_and(|marker| marker.restore_id == restore.restore_id))
}

/// Passes on a store imported from the cluster's own repository, unless the partition has a
/// restore point and the store doesn't descend from it.
fn check_descends_from(
    mut partition_store: PartitionStore,
    restore: Option<&RestorePoint>,
) -> Result<PartitionStore, OpenError> {
    match restore {
        Some(restore) if !descends_from(&mut partition_store, restore)? => {
            Err(OpenError::SnapshotNotFromRestore {
                partition_id: partition_store.partition_id(),
                restore_id: restore.restore_id,
            })
        }
        _ => Ok(partition_store),
    }
}
