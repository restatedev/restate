// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Switches a node between the two partition-store layouts when it starts.
//!
//! A node keeps its partitions either in one shared database, with a column family per
//! partition, or in a database per partition. When the configured layout differs from the
//! one in the cluster marker, [`PartitionStoreLayout::prepare`] moves every partition's
//! column family over before any partition opens:
//!
//! ```text
//!   shared database                   a database per partition
//!   db/ ─┬─ data-1                    db-1/  ── data-1
//!        ├─ data-8          ◀──▶      db-8/  ── data-8
//!        └─ data-42                   db-42/ ── data-42
//! ```
//!
//! No data is copied. RocksDB exports a column family as hard links to its SST files,
//! and the import links the same files into the new database.
//!
//! # Surviving a crash
//!
//! A conversion can stop at any step and is picked up on the next start. The cluster
//! marker says which layout is live, so the switch happens at the moment it changes:
//!
//! ```text
//!   1. inventory   list the old databases and their partitions
//!   2. journal     save that list (`.partition-store-layout.json`)
//!   3. prepare     build the new databases in `.partition-store-layout/`
//!   4. publish     sync each new database and move it next to the old ones
//!   5. commit      record the new layout in the cluster marker  ◀── the switch
//!   6. clean up    delete the old databases, the staging directory, then the journal
//! ```
//!
//! A journal found on startup means a conversion was interrupted. If the marker still
//! names the old layout, recovery deletes everything new and the old databases stay in
//! use. Otherwise it finishes deleting the old ones.
//!
//! Nothing else writes to the databases meanwhile: partition processors haven't started,
//! the node directory is locked, and automatic compaction is off on both sides.

use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use rocksdb::checkpoint::Checkpoint;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use tracing::info;

use restate_core::ShutdownError;
use restate_memory::ByteCount;
use restate_rocksdb::configuration::{CfConfigurator, DbConfigurator};
use restate_rocksdb::{CfPrefixPattern, DbEnv, DbName, DbSpecBuilder, RocksAccess, RocksDbManager};
use restate_types::cluster_marker::{
    CLUSTER_MARKER_FILE_NAME, ClusterMarker, ClusterValidationError,
};
use restate_types::config::{Configuration, node_dir};
use restate_types::identifiers::PartitionId;
use restate_types::partitions::CfName;
use restate_types::protobuf::common::DatabaseKind;

use crate::BuildError;
use crate::durable_lsn_tracking::DurableLsnSenders;
use crate::faults::{self, FaultPoint, Faults};
use crate::fsm_table::{PartitionStateMachineKey, fsm_variable};
use crate::memory::MemoryBudget;
use crate::partition_db::{AllDataCf, RocksConfigurator};

/// What a running conversion moves, kept until it finishes; see [`Journal`].
const JOURNAL: &str = ".partition-store-layout.json";
/// The journal is written here first, then renamed into place.
const JOURNAL_TMP: &str = ".partition-store-layout.json.tmp";
/// Where the new databases are built before they are published.
const STAGING: &str = ".partition-store-layout";
/// Its lock lets only one process at a time use the node's partition stores.
const LOCK: &str = ".partition-store-layout.lock";

/// The node's partition-store layout, ready to use, and the lock that keeps other
/// processes out of the node directory.
///
/// Get one from [`Self::prepare`] before opening any partition store, then pass it to
/// [`crate::PartitionStoreManager::create_with_layout`]. The lock stays held until the
/// manager and every database it opened have closed.
pub struct PartitionStoreLayout {
    pub(crate) marker: ClusterMarker,
    pub(crate) lock: Arc<File>,
}

impl PartitionStoreLayout {
    /// Brings the partition stores on disk to the requested layout, converting if needed.
    ///
    /// `Some(true)` asks for a database per partition and `Some(false)` for one shared
    /// database. `None` keeps the layout the node already has; a new node starts with a
    /// shared database. An interrupted conversion is always finished or rolled back first.
    ///
    /// Dropping the future stops the conversion after its current step. Storage shutdown
    /// waits for that step, and the next start recovers.
    ///
    /// # Errors
    /// - [`BuildError::ClusterMarker`] if the cluster marker can't be read or written, or
    ///   belongs to another cluster or an incompatible Restate version.
    /// - [`BuildError::Layout`] if another process uses the directory, the databases on
    ///   disk don't match either layout, hard links aren't available, or a storage step
    ///   fails. Until the marker records the new layout, the old databases stay in use.
    pub async fn prepare(
        cluster_name: String,
        use_multi_db_layout: Option<bool>,
    ) -> Result<Self, BuildError> {
        Self::prepare_inner(cluster_name, use_multi_db_layout, Faults::default()).await
    }

    /// [`Self::prepare`], with faults armed at the conversion's `Layout*` points.
    ///
    /// A paused point stops the conversion while it still holds the lock and its open
    /// databases, so a test can look around, or end the process right there.
    ///
    /// # Errors
    /// As [`Self::prepare`], plus any failure armed in `faults`.
    #[cfg(any(test, feature = "faults"))]
    pub async fn prepare_with_faults(
        cluster_name: String,
        use_multi_db_layout: Option<bool>,
        faults: Faults,
    ) -> Result<Self, BuildError> {
        Self::prepare_inner(cluster_name, use_multi_db_layout, faults).await
    }

    async fn prepare_inner(
        cluster_name: String,
        use_multi_db_layout: Option<bool>,
        faults: Faults,
    ) -> Result<Self, BuildError> {
        let root = node_dir();
        let manager = RocksDbManager::get();
        let env = manager.db_env().clone();
        let cancellation = CancellationToken::new();
        let _cancel_on_drop = cancellation.clone().drop_guard();
        // The conversion blocks on file system and RocksDB calls, so it runs as one job on
        // the lifecycle pool. Open and close databases inline: waiting here for another
        // lifecycle job could deadlock once the pool's threads are busy. Dropping this
        // future cancels `cancellation`, and the job stops after its current step.
        let task = manager
            .spawn_lifecycle("partition-store-layout", move || {
                fs::create_dir_all(&root)?;
                let lock = Arc::new(
                    OpenOptions::new()
                        .create(true)
                        .truncate(false)
                        .read(true)
                        .write(true)
                        .open(root.join(LOCK))?,
                );
                lock.try_lock()
                    .context("node data directory is already in use")?;
                ensure!(
                    !root.join(JOURNAL).try_exists()?
                        || root.join(CLUSTER_MARKER_FILE_NAME).try_exists()?,
                    "layout recovery requires the existing cluster marker"
                );
                let mut marker = ClusterMarker::validate_or_create(
                    &cluster_name,
                    use_multi_db_layout.unwrap_or(false),
                )?;
                let mut conversion = Conversion::new(root, env);
                conversion.cancellation = cancellation;
                conversion.faults = faults;
                let started = Instant::now();
                let result = conversion.run(&mut marker, use_multi_db_layout);
                if let Err(error) = &result
                    && error.is::<ShutdownError>()
                {
                    info!(
                        elapsed_seconds = started.elapsed().as_secs_f64(),
                        "Partition-store layout conversion interrupted; recovery will run on next startup"
                    );
                }
                result?;
                Ok(Self { marker, lock })
            })
            .context("dispatching partition-store layout task")
            .map_err(BuildError::Layout)?;
        task.await
            .context("partition-store layout task failed")
            .and_then(|result| result)
            .map_err(|error| match error.downcast::<ClusterValidationError>() {
                Ok(error) => BuildError::ClusterMarker(error),
                Err(error) => BuildError::Layout(error),
            })
    }

    /// The cluster marker, validated and naming the layout now on disk.
    pub fn marker(&self) -> &ClusterMarker {
        &self.marker
    }
}

/// A partition-store database in the node directory: `db`, or `db-<partition id>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum Database {
    Shared,
    Partition(PartitionId),
}

impl Database {
    fn name(self) -> String {
        let base = DatabaseKind::PartitionStore.db_name();
        match self {
            Self::Shared => base.to_owned(),
            Self::Partition(id) => format!("{base}-{id}"),
        }
    }
}

/// One old database and the partitions in it, sorted.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Source {
    database: Database,
    partitions: Vec<PartitionId>,
}

/// What a conversion moves, saved before any new database exists.
///
/// The new databases follow from it, so recovery knows exactly what to delete on either
/// side of the commit, even if an older Restate version ran in between.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Journal {
    version: u32,
    /// The layout being left: `true` for a database per partition.
    source_multi: bool,
    sources: Vec<Source>,
}

impl Journal {
    fn partition_count(&self) -> usize {
        self.sources
            .iter()
            .map(|source| source.partitions.len())
            .sum()
    }

    /// The new databases: `db` when merging, one `db-<id>` per partition when splitting.
    fn destinations(&self) -> BTreeSet<Database> {
        self.sources
            .iter()
            .flat_map(|source| &source.partitions)
            .map(|id| {
                if self.source_multi {
                    Database::Shared
                } else {
                    Database::Partition(*id)
                }
            })
            .collect()
    }

    /// Rejects a journal that this version could not have written.
    fn validate(&self) -> Result<()> {
        ensure!(self.version == 1, "unsupported layout journal version");
        let mut databases = BTreeSet::new();
        let mut partitions = BTreeSet::new();
        for source in &self.sources {
            ensure!(
                databases.insert(source.database),
                "duplicate source database"
            );
            ensure!(
                matches!(source.database, Database::Partition(_)) == self.source_multi,
                "source layout disagrees with layout journal"
            );
            for &id in &source.partitions {
                ensure!(
                    partitions.insert(id),
                    "duplicate partition in layout journal"
                );
                if let Database::Partition(expected) = source.database {
                    ensure!(id == expected, "partition in wrong source database");
                }
            }
        }
        Ok(())
    }
}

/// The conversion's working state: its node directory, and the signals that interrupt it.
struct Conversion {
    root: PathBuf,
    env: DbEnv,
    cancellation: CancellationToken,
    faults: Faults,
}

impl Conversion {
    fn new(root: PathBuf, env: DbEnv) -> Self {
        Self {
            root,
            env,
            cancellation: CancellationToken::new(),
            faults: Faults::default(),
        }
    }

    /// Recovers an interrupted conversion, then converts if `requested_multi` asks for the
    /// other layout. The steps are those in the module docs.
    fn run(&mut self, marker: &mut ClusterMarker, requested_multi: Option<bool>) -> Result<()> {
        self.check_cancelled()?;
        let journal_path = self.root.join(JOURNAL);
        if journal_path.try_exists()? {
            let journal: Journal = serde_json::from_reader(File::open(&journal_path)?)
                .context("reading partition-store layout journal")?;
            journal.validate()?;
            let committed = marker.uses_multi_db_layout() != journal.source_multi;
            let started = Instant::now();
            info!(
                committed,
                partitions = journal.partition_count(),
                "Recovering interrupted partition-store layout conversion"
            );
            self.cleanup(&journal, committed)?;
            info!(
                committed,
                partitions = journal.partition_count(),
                elapsed_seconds = started.elapsed().as_secs_f64(),
                "Partition-store layout recovery completed"
            );
        }
        // Unset keeps the layout the marker records.
        let desired_multi = requested_multi.unwrap_or_else(|| marker.uses_multi_db_layout());
        if marker.uses_multi_db_layout() == desired_multi {
            return Ok(());
        }

        // Time the whole conversion, from inventory to cleanup.
        let started = Instant::now();
        let source_databases = self.database_names(marker.uses_multi_db_layout())?;
        info!(
            from_multi_db = marker.uses_multi_db_layout(),
            to_multi_db = desired_multi,
            source_databases = source_databases.len(),
            "Converting partition-store layout before startup"
        );

        // Without a journal, new-layout databases or staging aren't ours: leave them alone.
        ensure!(
            self.database_names(desired_multi)?.is_empty(),
            "destination layout already exists without a migration journal"
        );
        ensure!(
            !self.root.join(STAGING).try_exists()?,
            "layout staging directory exists without a migration journal"
        );

        let mut sources = Vec::new();
        for database in source_databases {
            self.check_cancelled()?;
            let path = self.root.join(database.name());
            ensure!(
                fs::symlink_metadata(&path)?.is_dir(),
                "database must be a directory"
            );
            let partitions = if path.join("CURRENT").try_exists()? {
                let db = self.open(&self.root, database, false)?;
                inspect(&db, database)?
            } else {
                // A crash while RocksDB was creating this database left it without
                // `CURRENT`, and opening it would start an empty one. Record it as holding
                // no partitions: it stays until the commit, then goes with the others.
                Vec::new()
            };
            sources.push(Source {
                database,
                partitions,
            });
        }
        let journal = Journal {
            version: 1,
            source_multi: marker.uses_multi_db_layout(),
            sources,
        };
        journal.validate()?;
        let inventory_seconds = started.elapsed().as_secs_f64();
        let preparation_started = Instant::now();
        let destinations = journal.destinations();
        let temp = self.root.join(JOURNAL_TMP);
        let file = File::create(&temp)?;
        serde_json::to_writer(&file, &journal)?;
        file.sync_all()?;
        fs::rename(temp, &journal_path)?;
        sync_dir(&self.root)?;
        self.checkpoint(FaultPoint::LayoutJournalSynced)?;

        let staging = self.root.join(STAGING);
        fs::create_dir(&staging)?;
        sync_dir(&self.root)?;
        // A merge keeps the shared database open throughout; a split opens each new
        // database only while its partition moves.
        let shared = if desired_multi || destinations.is_empty() {
            None
        } else {
            Some(self.open(&staging, Database::Shared, true)?)
        };
        let mut sst_files = 0;
        let mut sst_bytes = 0;
        for source in &journal.sources {
            self.check_cancelled()?;
            if source.partitions.is_empty() {
                continue;
            }
            let db = self.open(&self.root, source.database, false)?;
            ensure!(
                inspect(&db, source.database)? == source.partitions,
                "source partition inventory changed during conversion"
            );
            // RocksDB's export quietly copies when it can't hard-link. Try one link first,
            // so an unsupported file system fails fast instead of copying everything.
            let probe = staging.join("link-probe");
            fs::hard_link(db.path().join("CURRENT"), &probe)
                .context("layout conversion requires same-filesystem hard-link support")?;
            fs::remove_file(probe)?;
            for &id in &source.partitions {
                self.check_cancelled()?;
                let split = if desired_multi {
                    Some(self.open(&staging, Database::Partition(id), true)?)
                } else {
                    None
                };
                let destination = split
                    .as_ref()
                    .or(shared.as_ref())
                    .expect("destination exists");
                let stats = transfer(&db, destination, id, &staging.join("export"), |point| {
                    self.checkpoint(point)
                })
                .with_context(|| {
                    format!(
                        "converting partition {id} from {} to {}",
                        db.name(),
                        destination.name()
                    )
                })?;
                sst_files += stats.files;
                sst_bytes += stats.bytes;
                self.checkpoint(FaultPoint::LayoutPartitionPrepared)?;
                drop(split);
            }
        }
        drop(shared);
        let preparation_seconds = preparation_started.elapsed().as_secs_f64();
        let publication_started = Instant::now();

        for &database in &destinations {
            self.check_cancelled()?;
            let path = staging.join(database.name());
            // Reopen the new database and check it holds exactly the expected partitions
            // before publishing it.
            {
                let db = self.open(&staging, database, false)?;
                let expected: Vec<_> = match database {
                    Database::Shared => journal
                        .sources
                        .iter()
                        .flat_map(|s| s.partitions.iter().copied())
                        .collect(),
                    Database::Partition(id) => vec![id],
                };
                ensure!(
                    inspect(&db, database)? == expected,
                    "destination partition inventory mismatch"
                );
            }
            self.sync_database(&path)?;
            self.checkpoint(FaultPoint::LayoutDestinationSynced)?;
            fs::rename(&path, self.root.join(database.name()))?;
            self.checkpoint(FaultPoint::LayoutDestinationRenamed)?;
            sync_dir(&staging)?;
            sync_dir(&self.root)?;
        }
        self.check_cancelled()?;
        marker.commit_partition_store_layout(desired_multi)?;
        self.checkpoint(FaultPoint::LayoutCommitted)?;
        let publication_seconds = publication_started.elapsed().as_secs_f64();
        let cleanup_started = Instant::now();
        self.cleanup(&journal, true)?;
        info!(
            from_multi_db = journal.source_multi,
            to_multi_db = desired_multi,
            partitions = journal.partition_count(),
            source_databases = journal.sources.len(),
            destination_databases = destinations.len(),
            sst_files,
            // Size of the reused SST files: hard-linked, so no data was copied.
            sst_data_size = %ByteCount::from(sst_bytes),
            inventory_seconds,
            preparation_seconds,
            publication_seconds,
            cleanup_seconds = cleanup_started.elapsed().as_secs_f64(),
            elapsed_seconds = started.elapsed().as_secs_f64(),
            "Partition-store layout conversion completed"
        );
        Ok(())
    }

    /// Deletes the side the conversion left behind, then the staging directory and journal.
    ///
    /// After the commit the old databases go; before it, the new ones do. Every step can
    /// run again if cleanup itself is interrupted.
    fn cleanup(&mut self, journal: &Journal, committed: bool) -> Result<()> {
        self.check_cancelled()?;
        if committed {
            // Stop if a new database is missing: its old database still holds the data.
            for database in journal.destinations() {
                ensure!(
                    self.root
                        .join(database.name())
                        .join("CURRENT")
                        .try_exists()?,
                    "committed destination {} is missing",
                    database.name()
                );
            }
            for source in &journal.sources {
                remove_dir(&self.root.join(source.database.name()))?;
                self.checkpoint(FaultPoint::LayoutDatabaseRemoved)?;
            }
        } else {
            // The old databases are still live, and may have changed since: an older
            // Restate version could have run in between. Delete the new ones rather than
            // trust them; the next conversion rebuilds them.
            for source in &journal.sources {
                ensure!(
                    source.partitions.is_empty()
                        || self
                            .root
                            .join(source.database.name())
                            .join("CURRENT")
                            .try_exists()?,
                    "source database {} is missing",
                    source.database.name()
                );
            }
            for database in journal.destinations() {
                remove_dir(&self.root.join(database.name()))?;
                self.checkpoint(FaultPoint::LayoutDatabaseRemoved)?;
            }
        }
        remove_dir(&self.root.join(STAGING))?;
        sync_dir(&self.root)?;
        self.checkpoint(FaultPoint::LayoutStagingRemoved)?;
        fs::remove_file(self.root.join(JOURNAL))?;
        sync_dir(&self.root)?;
        self.checkpoint(FaultPoint::LayoutJournalRemoved)?;
        Ok(())
    }

    /// The databases of one layout in the node directory, sorted.
    fn database_names(&self, multi: bool) -> Result<Vec<Database>> {
        if !multi {
            return Ok(if self.root.join(Database::Shared.name()).try_exists()? {
                vec![Database::Shared]
            } else {
                Vec::new()
            });
        }
        let prefix = format!("{}-", DatabaseKind::PartitionStore.db_name());
        let mut databases = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(suffix) = name.to_str().and_then(|name| name.strip_prefix(&prefix)) else {
                continue;
            };
            // Only `db-<number>` is a partition database; skip other `db-*` entries.
            if suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let id: PartitionId = suffix.parse().context("invalid partition database name")?;
            let database = Database::Partition(id);
            ensure!(
                name == database.name().as_str(),
                "noncanonical partition database name"
            );
            ensure!(
                entry.file_type()?.is_dir(),
                "partition database must be a directory"
            );
            databases.push(database);
        }
        databases.sort();
        Ok(databases)
    }

    /// Opens `database` under `base` with conversion settings. Without `create`, it must
    /// already exist and be complete.
    fn open(&self, base: &Path, database: Database, create: bool) -> Result<RocksAccess> {
        let name = database.name();
        let path = base.join(&name);
        if !create {
            ensure!(
                fs::symlink_metadata(&path)?.is_dir(),
                "database must be a directory"
            );
            ensure!(
                path.join("CURRENT").try_exists()?,
                "database {} is incomplete",
                path.display()
            );
        }
        let configurator = MigrationConfigurator {
            inner: RocksConfigurator::new(
                MemoryBudget::new(),
                &Arc::new(DurableLsnSenders::default()),
                matches!(database, Database::Partition(_)),
                Configuration::pinned().worker.storage.rocksdb_compaction(),
            ),
            create,
        };
        let spec = DbSpecBuilder::new(
            DbName::new(&name),
            DatabaseKind::PartitionStore,
            path.clone(),
            configurator.clone(),
        )
        .add_cf_pattern(CfPrefixPattern::new("data-"), configurator)
        .build()?;
        RocksAccess::open_db(spec, self.env.clone())
            .with_context(|| format!("opening layout conversion database {}", path.display()))
    }

    /// Makes a new database durable: every file, then its directory.
    fn sync_database(&self, path: &Path) -> Result<()> {
        for entry in fs::read_dir(path)? {
            self.check_cancelled()?;
            let entry = entry?;
            ensure!(
                entry.file_type()?.is_file(),
                "unexpected entry in prepared database"
            );
            File::open(entry.path())?.sync_all()?;
        }
        sync_dir(path)
    }

    /// Ends a step: applies any fault armed at `point`, then stops if startup was cancelled.
    fn checkpoint(&self, point: FaultPoint) -> Result<()> {
        faults::inject_blocking(self.faults.take(point))?;
        self.check_cancelled()
    }

    fn check_cancelled(&self) -> Result<()> {
        if self.cancellation.is_cancelled() {
            return Err(ShutdownError.into());
        }
        Ok(())
    }
}

/// Partition-store options adjusted for conversion: create a database only when asked and
/// never a missing column family, keep few files open, and leave compaction off so the SST
/// files stay put.
#[derive(Clone)]
struct MigrationConfigurator {
    inner: RocksConfigurator<AllDataCf>,
    create: bool,
}

impl DbConfigurator for MigrationConfigurator {
    fn get_db_options(&self, name: &DbName, env: &DbEnv) -> rocksdb::Options {
        let mut options = self.inner.get_db_options(name, env);
        options.create_if_missing(self.create);
        options.create_missing_column_families(false);
        options.set_max_open_files(64);
        options
    }
}

impl CfConfigurator for MigrationConfigurator {
    fn get_cf_options(&self, name: &DbName, cf: &str, env: &DbEnv) -> rocksdb::Options {
        let mut options = self.inner.get_cf_options(name, cf, env);
        options.set_disable_auto_compactions(true);
        options
    }
}

/// The partitions in `db`, sorted. Fails if it holds anything else: data in the default
/// column family, or a column family that isn't `data-<id>` for one of its partitions.
fn inspect(db: &RocksAccess, database: Database) -> Result<Vec<PartitionId>> {
    let mut partitions = Vec::new();
    for cf in db.cfs() {
        if cf.as_str() == "default" {
            let handle = db.cf_handle("default").expect("listed column family");
            let mut it = db.as_raw_db().raw_iterator_cf(&handle);
            it.seek_to_first();
            it.status()?;
            ensure!(
                !it.valid(),
                "partition database has data in its default column family"
            );
            continue;
        }
        let id: PartitionId = cf
            .as_str()
            .strip_prefix("data-")
            .context("unexpected column family in partition database")?
            .parse()?;
        ensure!(
            CfName::for_partition(id).as_ref() == cf.as_str(),
            "noncanonical partition column family"
        );
        if let Database::Partition(expected) = database {
            ensure!(
                id == expected,
                "partition column family is in the wrong database"
            );
        }
        partitions.push(id);
    }
    partitions.sort();
    Ok(partitions)
}

/// The SST files one transfer reused.
struct TransferStats {
    files: usize,
    bytes: u64,
}

/// Moves partition `id`'s column family from `source` to `target` without copying data.
///
/// Exports it as hard links into `export`, imports those into `target`, then checks that
/// `target` uses the very same files and has the source's applied LSN, position and
/// storage version.
fn transfer(
    source: &RocksAccess,
    target: &RocksAccess,
    id: PartitionId,
    export: &Path,
    mut at_checkpoint: impl FnMut(FaultPoint) -> Result<()>,
) -> Result<TransferStats> {
    let name = CfName::for_partition(id);
    let cf = source
        .cf_handle(name.as_ref())
        .context("source column family missing")?;
    let checkpoint = Checkpoint::new(source.as_raw_db())?;
    let metadata = checkpoint.export_column_family(&cf, export)?;
    at_checkpoint(FaultPoint::LayoutExported)?;
    let files = metadata.get_files();
    for file in &files {
        let name = Path::new(&file.name)
            .file_name()
            .context("exported SST has no file name")?;
        ensure_same_file(&source.path().join(name), &export.join(name))?;
    }
    if files.is_empty() {
        // Empty CFs are legitimate, but RocksDB's import rejects an empty file list.
        target.open_cf(name.into())?;
    } else {
        target.import_cf(name.into(), metadata)?;
    }
    at_checkpoint(FaultPoint::LayoutImported)?;
    // Import renames the files, so compare inodes rather than names.
    let cf = target
        .cf_handle(CfName::for_partition(id).as_ref())
        .expect("imported column family");
    let target_levels = target
        .as_raw_db()
        .get_column_family_metadata_cf_with_options(
            &cf,
            &rocksdb::ColumnFamilyMetaDataOptions::default(),
        );
    ensure!(
        target_levels
            .iter()
            .map(|level| level.file_count())
            .sum::<usize>()
            == files.len(),
        "imported SST count differs from export"
    );
    let source_files: BTreeSet<_> = files
        .iter()
        .map(|file| {
            let name = Path::new(&file.name)
                .file_name()
                .context("exported SST has no file name")?;
            file_identity(&source.path().join(name))
        })
        .collect::<Result<_>>()?;
    for file in target_levels.iter().flat_map(|level| level.sst_files()) {
        ensure!(
            source_files.contains(&file_identity(
                &target.path().join(file.relative_filename())
            )?),
            "import copied an SST instead of hard-linking it"
        );
    }
    let source_cf = source
        .cf_handle(CfName::for_partition(id).as_ref())
        .expect("source column family");
    for state_id in [
        fsm_variable::APPLIED_LSN,
        fsm_variable::FSM_POSITION,
        fsm_variable::STORAGE_VERSION,
    ] {
        let key = PartitionStateMachineKey {
            partition_id: id.into(),
            state_id,
        }
        .to_bytes();
        ensure!(
            source.as_raw_db().get_cf(&source_cf, key)? == target.as_raw_db().get_cf(&cf, key)?,
            "imported partition state-machine position or storage version differs from source"
        );
    }
    remove_dir(export)?;
    Ok(TransferStats {
        files: files.len(),
        bytes: files.iter().map(|file| file.size as u64).sum(),
    })
}

/// The device and inode of `path`, which all hard links to one file share.
#[cfg(unix)]
fn file_identity(path: &Path) -> Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let metadata = fs::metadata(path)?;
    Ok((metadata.dev(), metadata.ino()))
}

#[cfg(not(unix))]
fn file_identity(_path: &Path) -> Result<(u64, u64)> {
    anyhow::bail!("partition-store layout conversion requires Unix hard-link identity checks")
}

fn ensure_same_file(source: &Path, target: &Path) -> Result<()> {
    ensure!(
        file_identity(source)? == file_identity(target)?,
        "export copied an SST instead of hard-linking it"
    );
    Ok(())
}

/// Syncs a directory, so that entries created, renamed or removed in it survive a crash.
fn sync_dir(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

/// Deletes a directory tree. A missing one is fine; a file in its place is an error.
fn remove_dir(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            ensure!(metadata.is_dir(), "layout cleanup path must be a directory");
            fs::remove_dir_all(path)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

#[cfg(test)]
mod tests;
