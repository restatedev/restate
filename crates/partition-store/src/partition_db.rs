// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fs::File;
use std::io::Write;
use std::marker::PhantomData;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rocksdb::table_properties::TablePropertiesExt;
use rocksdb::{
    AsColumnFamilyRef, BoundColumnFamily, DBRawIteratorWithThreadMode, ExportImportFilesMetaData,
    Range, ReadOptions, SizeApproximationOptions,
};
use tokio::sync::{RwLock as AsyncRwLock, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, instrument, warn};

use restate_core::ShutdownError;
use restate_core::io::{AdmissionClosed, Cancelled, Gate, IdleTracker, IoExecutor, IoOp};
use restate_rocksdb::configuration::{CfConfigurator, DbConfigurator};
use restate_rocksdb::reads::ColumnFamilies;
use restate_rocksdb::{
    CfHandles, DbName, RocksAccess, RocksDb, RocksDbManager, RocksError, SinglePoolExecutor,
    StorageOp, StorageTaskKind,
};
#[cfg(test)]
use restate_rocksdb::{Gated, Guarded, RawRocksDb, RocksDbReadPerfGuard};
use restate_storage_api::StorageError;
use restate_types::config::{Configuration, RocksDbCompaction};
use restate_types::logs::{Lsn, SequenceNumber};
use restate_types::partitions::{CfName, Partition};
use restate_util_bytecount::ByteCount;
use restate_util_lifecycle::{KeepAlive, Scope, ScopePayload};
use restate_util_string::ToReString;
use restate_util_time::DurationExt;

use crate::compaction_filter::PartitionCompactionFactory;
use crate::durable_lsn_tracking::{
    AppliedLsnCollectorFactory, DurableLsnEventListener, DurableLsnSenders,
};
use crate::faults::{self, FaultPoint, Faults};
use crate::keys::KeyKind;
use crate::memory::{MemoryBudget, PartitionDbMemoryConfig};
use crate::registry::SharedRegistry;
use crate::scan::PhysicalScan;
use crate::snapshots::{LocalPartitionSnapshot, SnapshotDir};
use crate::{PartitionReadSnapshot, TableKind};

// Blob GC settings, mirroring the log-server's blob configuration.
const BLOB_GC_AGE_CUTOFF: f64 = 0.25;
const BLOB_GC_FORCE_THRESHOLD: f64 = 0.5;

/// A physical database and the notification registry installed in its listener.
/// Keep these together when reusing a database from the manager's weak cache.
#[derive(Clone)]
pub(crate) struct PartitionStoreDb {
    pub rocksdb: Arc<RocksDb>,
    pub notifications: Arc<DurableLsnSenders>,
}

/// An open partition, through which its data is read and written.
///
/// A partition's storage has two parts, which live for different lengths of
/// time:
///
/// ```text
/// database              the RocksDB database the partition lives in
///  └─ physical partition    the partition's column families
///      └─ session               one opening of the partition: a PartitionDb
/// ```
///
/// - The **physical partition** holds the partition's column families, and the
///   state that lives as long as they do, such as the partition's durable LSN.
///   It is created when the column families are opened, and stays the same
///   while the partition is closed and opened again. Once nothing holds it
///   anymore, it is released. Deleting the column families waits for that.
/// - A **session** is one opening of the partition. It has its own gate, which
///   lets work in while the partition is open. Closing the partition seals that
///   gate and waits for the work that was let in.
///
/// A sealed gate can't be opened again, so opening the partition again starts
/// a new session on the same physical partition. That's why the two are
/// separate: closing ends a session for good, but the column families have to
/// survive it, so that the partition can be opened again, flushed, exported, or
/// deleted.
///
/// Each session keeps its physical partition alive, and the physical partition
/// keeps the database alive. Shutting down the database seals every session
/// inside it.
///
/// Clones are cheap and share the same session. A clone kept from before the
/// partition was closed stays closed, even after the partition is opened again.
#[derive(Clone)]
pub struct PartitionDb(Session);

/// One opening of a partition: a scope whose payload is the scope of its
/// physical partition. See [`PartitionDb`].
type Session = Scope<Scope<PhysicalPartition>>;

/// A read of a partition prepared with [`PartitionDb::prepare_read`]: an
/// operation on the partition's physical scope, `F`, measured by the perf guard
/// that `G` creates.
#[cfg(test)]
pub(crate) type PreparedRead<'a, F, G> =
    StorageOp<&'a Scope<PhysicalPartition>, Guarded<F, G>, Gated<'a>>;

/// A partition's column families, and the state that lives as long as they do.
/// See [`PartitionDb`] for how it relates to the partition's sessions.
///
/// Public only because it appears in the types of a snapshot's readers and
/// scans (see [`crate::PartitionSnapshotReader`]). It can't be named outside
/// this crate.
pub struct PhysicalPartition {
    meta: Arc<Partition>,
    durable_lsn: watch::Sender<Lsn>,
    archived_lsn: watch::Sender<Option<Lsn>>,
    notifications: Arc<DurableLsnSenders>,
    /// The published registry and the walk drivers' state. Shared by every
    /// session and clone, so no handle keeps a stale registry.
    registry: SharedRegistry,
    /// The faults armed for the partition, shared with its cell.
    faults: Faults,
    // Looked up once, when the partition is first opened, and shared by every
    // session. Last, because it holds the keep-alive of the database.
    cfs: CfHandles<KeyKind>,
}

impl PhysicalPartition {
    pub(crate) fn partition(&self) -> &Arc<Partition> {
        &self.meta
    }

    /// RocksDB's estimate of the bytes each of `ranges` takes in the column
    /// family of `key_kind`, in its memtables and in its files, apart. It
    /// estimates the data as it is now, not as of any snapshot.
    pub(crate) fn approximate_sizes(
        &self,
        key_kind: KeyKind,
        ranges: &[Range<'_>],
    ) -> Result<Vec<ApproximateBytes>, rocksdb::Error> {
        let rocksdb = self.cfs.database().inner().as_raw_db();
        let cf = self.cfs.get(key_kind);
        let estimate = |memtables: bool| {
            let mut options = SizeApproximationOptions::new();
            options.set_include_memtables(memtables);
            options.set_include_files(!memtables);
            rocksdb.get_approximate_sizes_cf_with_options(cf, &options, ranges)
        };
        Ok(estimate(true)?
            .into_iter()
            .zip(estimate(false)?)
            .map(|(memtables, files)| ApproximateBytes { memtables, files })
            .collect())
    }
}

/// RocksDB's estimate of the bytes a range of keys takes, in the memtables and
/// in the files. Coarse: a file's share is known to about a data block, and the
/// memtables' as a count of entries times their average size, over all the keys
/// they hold.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ApproximateBytes {
    /// In the memtables: RocksDB's count of their entries in the range times
    /// the average size of all their entries.
    pub memtables: u64,
    /// In the files, to about a data block per file.
    pub files: u64,
}

impl ApproximateBytes {
    /// Both together.
    pub fn total(&self) -> u64 {
        self.memtables.saturating_add(self.files)
    }
}

/// RocksDB's estimate of the keys a read spans, and of all the keys of its
/// table or index in the partition.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RangeEstimate {
    /// The keys from the read's first key to the end of its scan.
    pub range: ApproximateBytes,
    /// Every key of the table or index in the partition.
    pub whole: ApproximateBytes,
}

impl RangeEstimate {
    /// Whether the range takes more than `share` of the whole.
    pub fn exceeds(&self, share: Share) -> bool {
        u128::from(self.range.total()) * u128::from(Share::ALL.0)
            > u128::from(self.whole.total()) * u128::from(share.0)
    }
}

/// A share of a table's or an index's bytes, in millionths: `Share::of(0.125)`
/// is an eighth.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Share(u32);

impl Share {
    /// Everything: no range exceeds it.
    pub const ALL: Self = Self(1_000_000);

    /// `fraction` of the whole, clamped to none and all; NaN is none.
    pub fn of(fraction: f32) -> Self {
        Self::from_millionths((f64::from(fraction) * f64::from(Self::ALL.0)) as u32)
    }

    /// `millionths` of the whole, at most all.
    pub fn from_millionths(millionths: u32) -> Self {
        Self(millionths.min(Self::ALL.0))
    }

    pub fn millionths(self) -> u32 {
        self.0
    }
}

impl ScopePayload for PhysicalPartition {
    type Parent = RocksDb;

    fn parent(&self) -> &KeepAlive<RocksDb> {
        self.cfs.database()
    }
}

// SAFETY: `cfs` is a field that is never replaced.
unsafe impl ColumnFamilies for PhysicalPartition {
    type Cf = KeyKind;

    fn handles(&self) -> &CfHandles<KeyKind> {
        &self.cfs
    }
}

impl PartitionDb {
    pub(crate) fn new(
        meta: Arc<Partition>,
        archived_lsn: watch::Sender<Option<Lsn>>,
        database: PartitionStoreDb,
        faults: Faults,
    ) -> Option<Self> {
        // For now, every key kind lives in the partition's only column family.
        let cfs = CfHandles::new(&database.rocksdb, [meta.cf_name()], |_| 0).ok()?;
        let physical = Scope::new(
            meta.cf_name().into_inner(),
            PhysicalPartition {
                meta,
                durable_lsn: watch::Sender::new(Lsn::INVALID),
                archived_lsn,
                notifications: database.notifications,
                registry: Default::default(),
                faults,
                cfs,
            },
        );
        Some(Self::open(physical))
    }

    // Starts a new session on the partition's column families.
    fn open(physical: Scope<PhysicalPartition>) -> Self {
        let name = format!("partition {}", physical.payload().meta.partition_id);
        Self(Scope::new(name, physical))
    }

    pub(crate) fn physical_scope(&self) -> &Scope<PhysicalPartition> {
        self.0.payload()
    }

    fn physical(&self) -> &PhysicalPartition {
        self.physical_scope().payload()
    }

    pub fn partition(&self) -> &Arc<Partition> {
        &self.physical().meta
    }

    /// The published registry and the walk drivers' state, shared by every
    /// session and handle of this partition.
    pub(crate) fn shared_registry(&self) -> &SharedRegistry {
        &self.physical().registry
    }

    /// The faults armed for the partition.
    pub(crate) fn faults(&self) -> &Faults {
        &self.physical().faults
    }

    /// Asks for the indexes over the vqueue entries, once the partition has fully
    /// migrated to vqueues: the walk driver registers them when it next runs,
    /// between the processor's command batches, so after the batch that applied
    /// the migration is committed (see
    /// [`crate::PartitionStore::register_vqueue_indexes`]). Wakes the driver.
    pub fn request_vqueue_indexes(&self) {
        self.shared_registry().request_vqueue_indexes();
    }

    pub fn rocksdb(&self) -> &Arc<RocksDb> {
        self.physical().cfs.database()
    }

    /// The gate of this session. Closing the partition seals and drains it.
    pub(crate) fn gate(&self) -> &Arc<Gate> {
        self.0.gate()
    }

    /// Takes a read snapshot of this partition, on the calling thread. Reads through
    /// it see all of the partition's data as it was at this moment.
    ///
    /// The snapshot keeps the partition's column families alive and holds a lease
    /// from the partition's session. Closing the partition or deleting its column
    /// family therefore waits until the snapshot, and everything created from it,
    /// has been dropped.
    ///
    /// Fails once the partition is closing or closed. That includes a handle kept
    /// from before the partition was reopened, which stays closed.
    pub fn read_snapshot(&self) -> Result<PartitionReadSnapshot, AdmissionClosed> {
        PartitionReadSnapshot::new(self)
    }

    #[cfg(test)]
    pub fn into_rocksdb(self) -> Arc<RocksDb> {
        self.rocksdb().clone()
    }

    pub fn cf_handle(&self) -> &Arc<BoundColumnFamily<'_>> {
        self.cf_handle_for_key_kind(KeyKind::Fsm)
    }

    pub(crate) fn table_cf_handle(&self, _table_kind: TableKind) -> &Arc<BoundColumnFamily<'_>> {
        self.cf_handle()
    }

    pub(crate) fn cf_handle_for_key_kind(&self, key_kind: KeyKind) -> &Arc<BoundColumnFamily<'_>> {
        self.cf_handles().get(key_kind)
    }

    /// The partition's column families.
    pub(crate) fn cf_handles(&self) -> &CfHandles<KeyKind> {
        &self.physical().cfs
    }

    pub async fn flush_memtables(&self, wait: bool) -> Result<(), RocksError> {
        debug!(
            "Flushing. db: {}, memtables: {}",
            self.rocksdb().name(),
            self.partition().cf_name()
        );
        self.run_background_op(|scope, gate| RocksDb::prepare_flush(scope, gate, wait))
            .await?
    }

    /// How much disk space the partition's data takes up, in bytes.
    ///
    /// This is the total size of the SST files of all the partition's column families. It is
    /// exact, not an estimate, and counts each file once, including files that only older
    /// versions of the data still use, such as the inputs of a running compaction. Data that is
    /// only in memtables or in the write-ahead log isn't counted. In the single-database layout,
    /// partitions share the write-ahead log.
    ///
    /// Runs on the lifecycle pool, like opening and deleting partitions, so it doesn't wait for
    /// the regular I/O pools. It isn't part of the partition's session, so it also works on a
    /// closed partition, and it keeps the column families alive until it's done.
    pub async fn disk_usage(&self) -> Result<u64, RocksError> {
        let op = StorageOp::with_context(
            self.physical_scope(),
            self.rocksdb().gate(),
            StorageTaskKind::ReadProperties,
            |scope: &Scope<PhysicalPartition>| {
                let cfs = &scope.payload().cfs;
                let db = cfs.database().inner().as_raw_db();
                cfs.all()
                    .iter()
                    .try_fold(0, |total, cf| -> Result<u64, RocksError> {
                        // RocksDB always provides this property, so it is never `None`.
                        let size = db
                            .property_int_value_cf(cf, rocksdb::properties::TOTAL_SST_FILES_SIZE)?;
                        Ok(total + size.unwrap_or_default())
                    })
            },
        );
        RocksDbManager::get()
            .lifecycle_executor()
            .spawn(op)?
            .await
            .map_err(|_| RocksError::from(ShutdownError))?
    }

    /// Returns a future that completes once nothing holds this partition's column
    /// family handle anymore: all PartitionDb clones, and the background work that kept
    /// one, are gone. It doesn't mean the column family was deleted; that result is in
    /// [`State::Retiring`]. The future itself keeps nothing alive.
    pub(crate) fn released(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        self.physical_scope().released()
    }

    /// Prepares an export of the column family into `export_dir`, which RocksDB creates, to
    /// submit to a pool of your choice. Its result is a guard that deletes the directory when
    /// dropped, along with the export's metadata.
    ///
    /// `make_guard` runs on the worker right before the export, and the export holds the guard
    /// it returns until it's done, even if nobody waits for its result anymore. If the export
    /// is discarded before it runs, whatever `make_guard` captured is dropped with it.
    ///
    /// Like the work of [`Self::run_background_op`], the export isn't part of the partition's
    /// session, so it can also export a closed partition. It keeps the column families alive
    /// until it's done.
    pub(crate) fn prepare_export_cf<G>(
        &self,
        export_dir: std::path::PathBuf,
        make_guard: impl FnOnce() -> G + Send + 'static,
    ) -> impl IoOp<Output = Result<(SnapshotDir, ExportImportFilesMetaData), RocksError>> {
        // Every key kind lives in the same column family for now, so this exports all of the
        // partition's data.
        RocksDb::prepare_export_cf(
            self.physical_scope(),
            self.rocksdb().gate(),
            KeyKind::Fsm,
            export_dir.clone(),
        )
        .with_guard(make_guard)
        // Take ownership of the files here, on the worker. If the caller went away while the
        // export was running, nobody claims this result, and dropping it deletes the files
        // instead of leaving them behind.
        .map_ok(|metadata| (SnapshotDir::new(export_dir), metadata))
    }

    /// Runs work that isn't a read, such as flushing, on a background thread, at low
    /// priority. `prepare` gets the partition's physical scope and the gate the work counts
    /// in, and prepares the operation.
    ///
    /// The work isn't part of the partition's session. Closing the partition ends
    /// the session, but this work may keep running afterwards, and it may also
    /// start after the session has ended. So it counts against the database's gate instead
    /// of the session's: closing the partition doesn't wait for it, but shutting down the
    /// database does.
    ///
    /// The prepared operation keeps the partition's column families alive until
    /// it is done, so deleting them waits for it.
    async fn run_background_op<'a, O: IoOp>(
        &'a self,
        prepare: impl FnOnce(&'a Scope<PhysicalPartition>, &'a Arc<Gate>) -> O,
    ) -> Result<O::Output, RocksError> {
        let op = prepare(self.physical_scope(), self.rocksdb().gate());
        self.rocksdb()
            .executor()
            .low_pri()
            .spawn(op)?
            .await
            .map_err(|_| ShutdownError.into())
    }

    /// Prepares a read of the partition's column families, as part of the
    /// partition's session, to submit to a pool of your choice. `op` gets the
    /// database and the column families.
    ///
    /// The read counts in the session's gate, so closing the partition waits
    /// for it once it has been submitted. The partition's physical scope is the
    /// read's context: it is cloned only if the read moves to a background
    /// thread, and the clone keeps the column families alive until the read is
    /// done. `name` labels the read's perf metrics.
    #[cfg(test)]
    pub(crate) fn prepare_read<R, OP>(
        &self,
        name: &'static str,
        kind: StorageTaskKind,
        op: OP,
    ) -> PreparedRead<
        '_,
        impl FnOnce(&Scope<PhysicalPartition>) -> R + Send + 'static + use<R, OP>,
        impl FnOnce() -> RocksDbReadPerfGuard + Send + 'static + use<R, OP>,
    >
    where
        OP: FnOnce(&RawRocksDb, &CfHandles<KeyKind>) -> R + Send + 'static,
        R: Send + 'static,
    {
        StorageOp::with_context(
            self.physical_scope(),
            self.gate(),
            kind,
            move |physical: &Scope<PhysicalPartition>| {
                let cfs = &physical.payload().cfs;
                op(cfs.database().inner().as_raw_db(), cfs)
            },
        )
        .with_guard(move || RocksDbReadPerfGuard::new(name))
    }

    /// The last (locally) known archived LSN for this partition
    pub fn get_archived_lsn(&self) -> Option<Lsn> {
        *self.physical().archived_lsn.borrow()
    }

    pub fn watch_archived_lsn(&self) -> watch::Receiver<Option<Lsn>> {
        self.physical().archived_lsn.subscribe()
    }

    pub(crate) fn durable_lsn_sender(&self) -> &watch::Sender<Lsn> {
        &self.physical().durable_lsn
    }

    pub(crate) fn note_durable_lsn(&self, lsn: Lsn) {
        self.physical().notifications.note_durable_lsn(
            self.partition().partition_id,
            self.cf_handle_for_key_kind(KeyKind::Fsm).id(),
            lsn,
        );
    }

    fn unregister_durable_lsn(&self) {
        self.physical().notifications.unregister(
            self.partition().partition_id,
            self.cf_handle_for_key_kind(KeyKind::Fsm).id(),
        );
    }

    fn register_durable_lsn(&self) {
        self.physical().notifications.register(
            self.partition().partition_id,
            self.cf_handle_for_key_kind(KeyKind::Fsm).id(),
            self.durable_lsn_sender().clone(),
        );
    }

    /// `compaction` is the one the partition store was opened with.
    pub(crate) async fn update_memory_budget(
        &self,
        memory_budget: usize,
        compaction: RocksDbCompaction,
    ) {
        // impacts only this partition's column-families
        let physical = self.physical_scope().clone();

        // NOTE: Updating rocksdb's options is a blocking operations and may take a few
        // tens of milliseconds on each column family. We need to perform this operation
        // on non-blocking threads to avoid stalling the tokio runtime (starving failure
        // detector, etc.).
        let _ = tokio::task::spawn_blocking(move || {
            let partition = physical.payload();
            let rocksdb = partition.cfs.database();
            let opts = &Configuration::pinned().worker.storage;
            let mem_config = PartitionDbMemoryConfig::calculate(memory_budget, opts, &compaction);
            let max_bytes_for_level_base_str = mem_config.max_bytes_for_level_base().to_restring();
            let write_buffer_size_str = mem_config.write_buffer_size().to_restring();
            let max_write_buffer_number_str = mem_config.num_write_buffers().to_restring();
            let target_file_size_base_str = mem_config.target_file_size_base().to_restring();
            let max_compaction_bytes = mem_config.max_compaction_bytes().to_restring();
            let level_zero_file_num_compaction_trigger = mem_config
                .level_zero_file_num_compaction_trigger()
                .to_restring();

            debug!(
                "Updating memory budget for {}/{} to {}",
                rocksdb.name(),
                partition.meta.cf_name(),
                ByteCount::from(memory_budget)
            );

            for cf in partition.cfs.all() {
                if let Err(err) = rocksdb.inner().as_raw_db().set_options_cf(
                    cf,
                    &[
                        ("write_buffer_size", &write_buffer_size_str),
                        ("target_file_size_base", &target_file_size_base_str),
                        ("max_write_buffer_number", &max_write_buffer_number_str),
                        ("max_bytes_for_level_base", &max_bytes_for_level_base_str),
                        ("max_compaction_bytes", &max_compaction_bytes),
                        (
                            "level0_file_num_compaction_trigger",
                            &level_zero_file_num_compaction_trigger,
                        ),
                    ],
                ) {
                    warn!(
                        "Failed to update memory budget for {}/{}: {err}",
                        rocksdb.name(),
                        partition.meta.cf_name(),
                    );
                }
            }
        })
        .await;
    }

    #[track_caller]
    pub(super) fn scan<B>(
        &self,
        scan: PhysicalScan<B>,
        mut opts: ReadOptions,
    ) -> Result<DBRawIteratorWithThreadMode<'_, rocksdb::DB>, StorageError>
    where
        B: AsRef<[u8]>,
    {
        scan.configure(&mut opts);
        let mut it = self
            .rocksdb()
            .inner()
            .as_raw_db()
            .raw_iterator_cf_opt(self.cf_handle_for_key_kind(scan.key_kind()), opts);
        it.seek(scan.start());
        Ok(it)
    }
}

/// A partition's local store that [`crate::PartitionStoreManager::drop_partition_store`]
/// deleted, or that [`crate::PartitionStoreManager::preview_drop_partition_store`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DroppedPartitionStore {
    /// How much disk space the store used right before the deletion, see
    /// [`PartitionDb::disk_usage`]. `None` if it couldn't be measured, such as for a column
    /// family that the store didn't know about, or a deletion that had already started.
    pub disk_usage: Option<u64>,
}

/// Path of the durable marker that records an import whose column family has not been verified
/// yet. It lives in the database directory and is named after the column family, so a crash or a
/// cancelled restore leaves a marker that the next open finds.
pub(crate) fn import_marker_path(rocksdb: &Arc<RocksDb>, cf_name: &CfName) -> PathBuf {
    rocksdb
        .inner()
        .path()
        .join(format!(".snapshot-import-{cf_name}"))
}

fn import_marker_exists(path: &Path) -> bool {
    match std::fs::metadata(path) {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            warn!(%error, marker = %path.display(), "Could not check snapshot import marker");
            // Be conservative: an unreadable marker may still mean an unverified import.
            true
        }
    }
}

fn create_import_marker(path: &Path) -> std::io::Result<()> {
    let mut marker = File::create(path)?;
    marker.write_all(b"snapshot import in progress")?;
    marker.sync_all()?;
    sync_parent_dir(path)
}

fn remove_import_marker(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => sync_parent_dir(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "snapshot import marker has no parent directory",
        )
    })?;
    File::open(parent)?.sync_all()
}

/// Retires an imported column family that is dropped before its verification finished.
struct UnverifiedImport<'a, 'g> {
    cell: &'a PartitionCell,
    guard: Option<&'a mut tokio::sync::RwLockWriteGuard<'g, State>>,
}

impl<'a, 'g> UnverifiedImport<'a, 'g> {
    fn defuse(&mut self) -> &'a mut tokio::sync::RwLockWriteGuard<'g, State> {
        self.guard.take().expect("defused once")
    }
}

impl Drop for UnverifiedImport<'_, '_> {
    fn drop(&mut self) {
        if let Some(guard) = self.guard.take() {
            warn!(
                cf_name = %self.cell.cf_name(),
                "Snapshot import abandoned before verification; retiring its column family"
            );
            self.cell.start_drop_cf(guard);
        }
    }
}

pub(crate) struct PartitionCell {
    meta: Arc<Partition>,
    executor: IdleTracker<SinglePoolExecutor>,
    archived_lsn: watch::Sender<Option<Lsn>>,
    /// Shared so that a snapshot capture can hold the read lock until its export finishes.
    pub(crate) inner: Arc<AsyncRwLock<State>>,
    pub(crate) faults: Faults,
}

impl PartitionCell {
    pub fn new(partition: Partition, executor: IdleTracker<SinglePoolExecutor>) -> Self {
        Self {
            meta: Arc::new(partition),
            executor,
            archived_lsn: Default::default(),
            inner: Arc::new(AsyncRwLock::new(State::Unknown)),
            faults: Default::default(),
        }
    }

    pub fn cf_name(&self) -> CfName {
        self.meta.cf_name()
    }

    /// Moves the partition's archived LSN forward, as reported by the snapshot
    /// repository, and never back. The value belongs to the partition, not to its
    /// store, so this works whatever state the store is in and doesn't lock the cell's
    /// state.
    pub(crate) fn note_archived_lsn(&self, archived_lsn: Lsn) {
        self.archived_lsn.send_if_modified(|current| {
            if current.as_mut().is_none_or(|c| &archived_lsn > c) {
                *current = Some(archived_lsn);
                true
            } else {
                false
            }
        });
    }

    fn open_local_cf(&self, guard: &mut State, db: PartitionDb) {
        debug_assert!(
            guard.db().is_none(),
            "retire the previous admission lifetime first"
        );
        db.register_durable_lsn();
        *guard = State::Open { db };
    }

    async fn set_cf_missing(&self, guard: &mut State) {
        guard.close().await;
        if let Some(db) = guard.db() {
            db.unregister_durable_lsn();
        }
        // Release the notification lock before dropping any storage resources.
        *guard = State::CfMissing;
    }

    pub async fn open_cf(&self, guard: &mut State, database: &PartitionStoreDb) {
        debug_assert!(guard.is_unknown());

        // A marker means an import may have committed a column family that was never verified.
        // Drop it and report the store as missing, so a restore runs again instead of using it.
        let marker = import_marker_path(&database.rocksdb, &self.meta.cf_name());
        if import_marker_exists(&marker) {
            warn!(
                partition_id = %self.meta.partition_id,
                cf_name = %self.meta.cf_name(),
                marker = %marker.display(),
                "Found an unverified snapshot import; discarding the local column family"
            );
            if let Err(error) = self.drop_stale_cf(guard, &database.rocksdb).await {
                error!(
                    partition_id = %self.meta.partition_id,
                    cf_name = %self.meta.cf_name(),
                    %error,
                    "Could not drop the unverified column family; the restore drops it again \
                     before importing"
                );
            }
            self.set_cf_missing(guard).await;
            return;
        }

        match PartitionDb::new(
            self.meta.clone(),
            self.archived_lsn.clone(),
            database.clone(),
            self.faults.clone(),
        ) {
            Some(db) => {
                self.open_local_cf(guard, db);
            }
            None => {
                self.set_cf_missing(guard).await;
            }
        }
    }

    // low-level opening of a column famili(es) for the partition.
    #[instrument(level = "error", skip_all, fields(partition_id = %self.meta.partition_id, cf_name = %self.meta.cf_name()))]
    pub async fn provision(
        &self,
        guard: &mut State,
        database: PartitionStoreDb,
    ) -> Result<PartitionDb, RocksError> {
        self.drop_cf(guard).await?;
        let rocksdb = &database.rocksdb;
        // Defensive: drop any stale CF that might exist in RocksDB despite the
        // PartitionCell state being CfMissing. The exact sequence of events that leads
        // to this inconsistency hasn't been fully established yet, but we suspect that it
        // might happen if a previous provision/import created the CF and then failed
        // before the cell state was updated. See https://github.com/restatedev/restate/issues/4534
        self.drop_stale_cf(guard, rocksdb).await?;
        // A marker left by a failed import refers to a column family that no longer exists.
        let marker = import_marker_path(rocksdb, &self.meta.cf_name());
        if let Err(error) = remove_import_marker(&marker) {
            warn!(
                partition_id = %self.meta.partition_id,
                marker = %marker.display(),
                %error,
                "Could not remove a stale snapshot import marker"
            );
        }
        let cf_name = self.meta.cf_name();
        debug!("Creating new column family {}", cf_name);
        self.start_open(
            guard,
            database,
            StorageTaskKind::OpenColumnFamily,
            move |native| native.open_cf(cf_name.into()),
        );
        guard.finish_open().await??;
        Ok(guard.db().expect("adopted column family").clone())
    }

    // low-level importing a column family from a locally downloaded a snapshot
    #[instrument(level = "error", skip_all, fields(partition_id = %self.meta.partition_id, cf_name = %self.meta.cf_name(), path = %snapshot.base_dir.path().display()))]
    pub async fn import_cf(
        &self,
        guard: &mut State,
        snapshot: LocalPartitionSnapshot,
        database: PartitionStoreDb,
        cancellation: Option<&CancellationToken>,
    ) -> Result<PartitionDb, RocksError> {
        // Sanity check
        if snapshot.key_range.start() > self.meta.key_range.start()
            || snapshot.key_range.end() < self.meta.key_range.end()
        {
            warn!(
                snapshot_range = ?snapshot.key_range,
                partition_range = ?self.meta.key_range,
                "The snapshot key range does fully cover the partition key range"
            );
            return Err(RocksError::SnapshotKeyRangeMismatch);
        }

        let mut import_metadata = ExportImportFilesMetaData::default();
        import_metadata.set_db_comparator_name(snapshot.db_comparator_name.as_str());
        import_metadata.set_files(&snapshot.files)?;

        let rocksdb = &database.rocksdb;

        // The import commits the column family to RocksDB's MANIFEST before verification scans
        // it. Record that durably first, so a crash or a dropped restore leaves a marker that
        // makes the next open restore from the snapshot again.
        let marker = import_marker_path(rocksdb, &self.meta.cf_name());
        create_import_marker(&marker)?;

        // Validation failures leave the current store intact. Once replacement
        // starts, reset its watch even if dropping or importing the CF fails.
        self.drop_cf(guard).await?;

        info!(
            snapshot_applied_lsn = %snapshot.min_applied_lsn,
            path = ?snapshot.base_dir.path(),
            "Importing partition store snapshot"
        );

        // Defensive: see the comment in provision() and
        // https://github.com/restatedev/restate/issues/4534
        self.drop_stale_cf(guard, rocksdb).await?;

        let rocksdb = Arc::clone(&database.rocksdb);
        let cf_name = self.cf_name();
        self.start_open(
            guard,
            database,
            StorageTaskKind::ImportColumnFamily,
            move |native| {
                let result = native.import_cf(cf_name.into(), import_metadata);
                // Remove the snapshot's files only after the import has finished. This
                // runs on the lifecycle thread, so it happens even if the caller or its
                // runtime goes away.
                drop(snapshot);
                result
            },
        );
        guard.finish_open().await??;
        // The cell is open now, but its data is not verified yet. If this future is dropped before
        // verification finishes, retire the column family, so that a later open in this process
        // restores again instead of finding the unverified store open.
        let mut unverified = UnverifiedImport {
            cell: self,
            guard: Some(guard),
        };

        // The import only opens each SST's footer and metadata blocks, and reads the first and last
        // data block to compute the file's bounds, so corruption in the middle of a file would go
        // unnoticed until the partition reads it. Verify every block now, before the partition goes
        // live; a snapshot that fails verification is dropped and treated like a failed import.
        if let Err(error) =
            Self::verify_cf_checksums(rocksdb, &self.executor, self.cf_name(), cancellation, false)
                .await
        {
            if matches!(error, RocksError::Shutdown(_)) {
                info!(
                    cf_name = %self.cf_name(),
                    "Verification of the imported snapshot was stopped; dropping its column family"
                );
            } else {
                error!(
                    cf_name = %self.cf_name(),
                    %error,
                    "The imported snapshot failed checksum verification; dropping its column family"
                );
            }
            let guard = unverified.defuse();
            self.drop_cf(guard).await?;
            return Err(error);
        }
        let guard = unverified.defuse();
        if let Err(error) = remove_import_marker(&marker) {
            // The column family is verified, so using it is safe. Leaving the marker makes the
            // next open restore again, which is wasteful but never exposes unverified data.
            warn!(
                cf_name = %self.cf_name(),
                marker = %marker.display(),
                %error,
                "Could not remove snapshot import marker"
            );
        }
        Ok(guard.db().expect("adopted column family").clone())
    }

    /// Verifies a database restored from a whole-database checkpoint, including the blob files
    /// whose values are read. The database may be at a staging path.
    pub(crate) async fn verify_restored_database(
        &self,
        rocksdb: Arc<RocksDb>,
        cancellation: &CancellationToken,
    ) -> Result<(), RocksError> {
        Self::verify_cf_checksums(
            rocksdb,
            &self.executor,
            self.cf_name(),
            Some(cancellation),
            true,
        )
        .await
    }

    /// Releases the in-memory database handle, leaving the cell `Unknown` so a replaced database
    /// can be opened. The caller closes the database separately after this returns.
    pub(crate) async fn release_database_for_swap(&self, guard: &mut State) {
        guard.close().await;
        *guard = State::Unknown;
    }

    /// Verifies the block checksums of `cf_name` by scanning it on `executor`, the pool the import
    /// runs on: the scan is blocking I/O and must not run on an async worker. It reads only this
    /// partition's column family, unlike [`rocksdb::DB::verify_checksum`], which reads every column
    /// family of the database (a partition store may share its database with other partitions).
    async fn verify_cf_checksums(
        rocksdb: Arc<RocksDb>,
        executor: &impl IoExecutor,
        cf_name: CfName,
        cancellation: Option<&CancellationToken>,
        read_values: bool,
    ) -> Result<(), RocksError> {
        // The operation's gate observes the database shutting down. The restore's own
        // cancellation is checked as well, so a caller that gave up stops the scan early.
        let restore_cancellation = cancellation.cloned();
        let task = StorageOp::with_context_cancellable_async(
            &rocksdb,
            rocksdb.gate(),
            StorageTaskKind::VerifyColumnFamily,
            async move |rocksdb: &Arc<RocksDb>, cancelled: Cancelled| -> Result<(), RocksError> {
                let started = std::time::Instant::now();
                Self::verify_cf_blocks(
                    rocksdb.inner(),
                    &cf_name,
                    &cancelled,
                    restore_cancellation.as_ref(),
                    read_values,
                )?;
                debug!(
                    cf_name = %cf_name,
                    elapsed = ?started.elapsed(),
                    "Verified the imported column family's block checksums"
                );
                Ok(())
            },
        );
        executor
            .spawn_detached(task)?
            .await
            .map_err(|_| ShutdownError)??;
        Ok(())
    }

    /// Reads every key of `cf_name`, which makes RocksDB verify each block it reads against its
    /// checksum. [Checksums] are verified on read, so the first corrupt block fails the scan.
    ///
    /// Stops at a key boundary when the database shuts down or the restore is cancelled. That is
    /// reported as a shutdown, not as corruption, so the snapshot is not discarded as defective.
    ///
    /// [Checksums]: rocksdb::ReadOptions::set_verify_checksums
    fn verify_cf_blocks(
        rocksdb: &RocksAccess,
        cf_name: &CfName,
        cancelled: &Cancelled,
        restore_cancellation: Option<&CancellationToken>,
        read_values: bool,
    ) -> Result<(), RocksError> {
        /// Check often enough to stop promptly, rarely enough not to dominate the scan.
        const CANCEL_CHECK_INTERVAL: u32 = 4096;

        let cf = rocksdb
            .cf_handle(cf_name.as_ref())
            .ok_or_else(|| RocksError::UnknownColumnFamily(cf_name.clone().into()))?;
        let mut opts = ReadOptions::default();
        opts.set_verify_checksums(true);
        // The snapshot's data is unlikely to be read again soon; don't displace the block cache.
        opts.fill_cache(false);
        let mut iterator = rocksdb.as_raw_db().raw_iterator_cf_opt(&cf, opts);
        iterator.seek_to_first();
        let mut keys_until_check = CANCEL_CHECK_INTERVAL;
        while iterator.valid() {
            keys_until_check -= 1;
            if keys_until_check == 0 {
                keys_until_check = CANCEL_CHECK_INTERVAL;
                if cancelled.is_cancelled()
                    || restore_cancellation.is_some_and(CancellationToken::is_cancelled)
                {
                    return Err(RocksError::Shutdown(ShutdownError));
                }
            }
            if read_values {
                // Reading the value makes RocksDB verify the blob file's checksum too. Without
                // this, an iterator only reads keys from the SST files.
                let _ = iterator.value();
            }
            iterator.next();
        }
        iterator.status()?;
        // Compaction was disabled for the import so that it cannot read these files before they
        // are verified; restore the configured setting now that they are.
        drop(iterator);
        let disable_auto_compactions = Configuration::pinned()
            .worker
            .storage
            .rocksdb
            .rocksdb_disable_auto_compactions();
        rocksdb.as_raw_db().set_options_cf(
            &cf,
            &[(
                "disable_auto_compactions",
                if disable_auto_compactions {
                    "true"
                } else {
                    "false"
                },
            )],
        )?;
        Ok(())
    }

    fn start_open(
        &self,
        guard: &mut State,
        database: PartitionStoreDb,
        kind: StorageTaskKind,
        op: impl FnOnce(&RocksAccess) -> Result<(), RocksError> + Send + 'static,
    ) {
        debug_assert!(matches!(*guard, State::CfMissing));
        let meta = self.meta.clone();
        let partition_id = meta.partition_id;
        let archived_lsn = self.archived_lsn.clone();
        let faults = self.faults.clone();
        let (completion, result) = watch::channel(None);
        *guard = State::Opening {
            result,
            unverified_import: matches!(kind, StorageTaskKind::ImportColumnFamily),
        };
        let worker_completion = completion.clone();
        let PartitionStoreDb {
            rocksdb,
            notifications,
        } = database;
        let executor = self.executor.clone();
        // Hands the work to the lifecycle pool. `injected` is the outcome of a fault a
        // test armed; if it's an error, the work reports it instead of running.
        let submit = move |injected: Result<(), RocksError>| {
            let task = rocksdb.prepare(kind, move |rocksdb| {
                let result = injected.and_then(|()| op(rocksdb.inner())).and_then(|()| {
                    let cf_name = meta.cf_name();
                    let database = PartitionStoreDb {
                        // The partition keeps the database open, so it needs its own `Arc`.
                        rocksdb: Arc::clone(rocksdb),
                        notifications,
                    };
                    let db = PartitionDb::new(meta, archived_lsn, database, faults)
                        .ok_or_else(|| RocksError::UnknownColumnFamily(cf_name.into()))?;
                    // Load the durable LSN before anyone can see the partition or subscribe
                    // to its durability updates. If the read fails, keep the partition anyway
                    // (the column family itself is fine) with an unknown LSN;
                    // get_durable_lsn() reads it again later.
                    match crate::fsm_table::get_locally_durable_lsn(
                        &mut crate::PartitionStore::from(db.clone()),
                    ) {
                        Ok(Some(lsn)) => {
                            db.durable_lsn_sender().send_replace(lsn);
                        }
                        Ok(None) => {}
                        Err(error) => {
                            warn!(partition_id = %db.partition().partition_id, %error,
                                    "Could not initialize durable LSN; recovery will retry on access");
                        }
                    }
                    Ok(db)
                });
                // Log the failure here: if the caller that started this work went away, the
                // next operation on the cell picks up the outcome but doesn't report it.
                if let Err(error) = &result {
                    warn!(
                        %partition_id,
                        %error,
                        "Could not create or import the partition's column family"
                    );
                }
                worker_completion.send_replace(Some(result));
            });
            let dispatch = executor.dispatch(task);
            if let Err(error) = dispatch {
                // The executor rejected the task and already dropped it, with everything it
                // captured, so it's safe to report the failure now.
                completion.send_replace(Some(Err(error.into())));
            }
        };
        // Submits right away unless a test armed a fault.
        faults::run_after(self.faults.take(FaultPoint::Open), submit);
        // If the task panics or is dropped without running, the result channel closes
        // without a result. The cell then stays `Opening`, and later operations on it
        // (close, reopen, replace) give up instead of assuming the work finished.
    }

    /// Drops the column family from RocksDB if it exists. This is a no-op if the CF
    /// is not present.
    async fn drop_cf_from_rocksdb(
        meta: &Partition,
        rocksdb: &Arc<RocksDb>,
        executor: &impl IoExecutor,
    ) -> Result<(), RocksError> {
        let cf_name = meta.cf_name();
        if rocksdb.inner().cf_handle(cf_name.as_ref()).is_some() {
            let task = rocksdb.clone().prepare_drop_cf(cf_name.into());
            // spawn_detached(), not spawn(): once submitted, the deletion runs even if
            // the task awaiting it here is cancelled or its runtime shuts down.
            executor
                .spawn_detached(task)?
                .await
                .map_err(|_| ShutdownError)??;
            debug!("Column family {} dropped", meta.cf_name());
        }
        Ok(())
    }

    /// Deletes a column family that exists in `rocksdb` although the cell has none.
    /// Returns whether there was one.
    async fn drop_stale_cf(
        &self,
        guard: &mut State,
        rocksdb: &Arc<RocksDb>,
    ) -> Result<bool, RocksError> {
        if rocksdb.inner().cf_handle(self.cf_name().as_ref()).is_none() {
            return Ok(false);
        }
        self.start_retirement(guard, rocksdb.clone(), std::future::ready(()));
        guard.finish_retirement().await?;
        Ok(true)
    }

    fn start_retirement(
        &self,
        guard: &mut State,
        rocksdb: Arc<RocksDb>,
        released: impl Future<Output = ()> + Send + 'static,
    ) {
        let meta = self.meta.clone();
        let (completion, result) = watch::channel(None);
        // Switch the cell to `Retiring` before dropping its PartitionDb. If the caller
        // is cancelled from here on, the cell stays `Retiring` instead of becoming
        // `Unknown`, so nothing reopens the partition while it's being deleted.
        *guard = State::Retiring { result };
        // This task waits until nothing uses the column family, deletes it, and
        // publishes the result. It runs on its own, so cancelled callers don't stop
        // it. If the runtime shuts down first, the result channel closes without a
        // result and the cell stays `Retiring`, since we can't tell whether the
        // deletion happened. The deletion itself runs on the lifecycle executor.
        let executor = self.executor.clone();
        let fault = self.faults.take(FaultPoint::Delete);
        tokio::spawn(async move {
            released.await;
            let result = match faults::inject(fault).await {
                Ok(()) => Self::drop_cf_from_rocksdb(&meta, &rocksdb, &executor).await,
                Err(error) => Err(error),
            };
            if let Err(error) = &result {
                error!(
                    partition_id = %meta.partition_id,
                    cf_name = %meta.cf_name(),
                    db = %rocksdb.name(),
                    %error,
                    "Could not delete the partition's column family. The partition stays \
                    closed until a later drop of its store retries the deletion"
                );
            }
            drop(rocksdb);
            completion.send_replace(Some(result));
        });
    }

    /// Deletes the underlying column famil(ies) and closes the [`PartitionDb`].
    ///
    /// The partition stops accepting work right away. Waiting for work it already
    /// accepted, and for its last handle to be dropped, happens in the retirement
    /// task, so the deletion goes ahead even if this caller is cancelled.
    pub async fn drop_cf(&self, guard: &mut State) -> Result<(), RocksError> {
        guard.finish_abandoned_open().await?;
        self.start_drop_cf(guard);
        guard.finish_retirement().await?;
        self.set_cf_missing(guard).await;
        Ok(())
    }

    /// The part of [`Self::drop_cf`] that doesn't wait: the partition stops accepting work, and
    /// its column family is deleted in the background once nothing uses it anymore.
    fn start_drop_cf(&self, guard: &mut State) {
        if let Some(db) = guard.db() {
            db.gate().seal();
            db.unregister_durable_lsn();
            let gate = db.gate().clone();
            let released = db.released();
            let rocksdb = db.rocksdb().clone();
            self.start_retirement(guard, rocksdb, async move {
                gate.drain().await;
                released.await;
            });
        }
    }

    /// Deletes the partition's column family, whatever state the cell is in, and
    /// leaves the cell `CfMissing`. Returns what was deleted, or `None` if there was no
    /// column family to delete.
    ///
    /// Unlike [`Self::drop_cf`], this also finds a column family the cell doesn't know
    /// about: one that is on disk but wasn't opened by this process yet (`Unknown`),
    /// or a leftover one while the cell is `CfMissing` (see [`Self::provision`]).
    pub async fn drop_partition_store(
        &self,
        guard: &mut State,
        database: &PartitionStoreDb,
    ) -> Result<Option<DroppedPartitionStore>, RocksError> {
        if guard.is_unknown() {
            self.open_cf(guard, database).await;
        }
        // Pick up a finished creation or import, so that its column family counts.
        guard.finish_abandoned_open().await?;
        // Retry a deletion that failed. It had already waited for the partition's
        // work and handles before trying, so only the deletion itself runs again.
        let failed = matches!(
            &*guard,
            State::Retiring { result } if result.borrow().as_ref().is_some_and(Result::is_err)
        );
        if failed {
            info!("Retrying the deletion of the partition's column family");
            self.start_retirement(guard, database.rocksdb.clone(), std::future::ready(()));
        }
        let existed = guard.db().is_some() || matches!(*guard, State::Retiring { .. });
        // Stop accepting work right away, then measure what is about to be deleted. The
        // deletion waits for the measurement, since `db` keeps the column families alive.
        let db = guard.db().cloned();
        self.start_drop_cf(guard);
        let disk_usage = match db {
            Some(db) => db
                .disk_usage()
                .await
                .inspect_err(|error| {
                    warn!(%error, "Could not measure the partition store before dropping it");
                })
                .ok(),
            None => None,
        };
        self.drop_cf(guard).await?;
        let dropped = self.drop_stale_cf(guard, &database.rocksdb).await? || existed;
        Ok(dropped.then_some(DroppedPartitionStore { disk_usage }))
    }

    /// Clone the underlying [`PartitionDb`], if it is open.
    pub async fn clone_db(&self) -> Option<PartitionDb> {
        let guard = self.inner.read().await;
        match &*guard {
            State::Unknown
            | State::CfMissing
            | State::Opening { .. }
            | State::Closing { .. }
            | State::Closed { .. }
            | State::Retiring { .. } => None,
            State::Open { db } => Some(db.clone()),
        }
    }

    /// Returns the underlying Partition information if the database is open.
    pub async fn get_partition_if_open(&self) -> Option<Arc<Partition>> {
        let guard = self.inner.read().await;
        match &*guard {
            State::Unknown
            | State::CfMissing
            | State::Opening { .. }
            | State::Closing { .. }
            | State::Closed { .. }
            | State::Retiring { .. } => None,
            State::Open { db } => Some(Arc::clone(db.partition())),
        }
    }

    /// Returns the cell's state without waiting, or `None` if the cell is in the
    /// middle of a transition (opening, closing or deleting the partition).
    pub fn try_state(&self) -> Option<tokio::sync::RwLockReadGuard<'_, State>> {
        self.inner.try_read().ok()
    }

    #[cfg(test)]
    pub async fn reset_to_unknown(&self, guard: &mut tokio::sync::RwLockWriteGuard<'_, State>) {
        guard
            .finish_abandoned_open()
            .await
            .expect("initialization completes");
        guard
            .finish_retirement()
            .await
            .expect("retirement completes");
        self.set_cf_missing(guard).await;
        **guard = State::Unknown;
    }
}

#[derive(Default, Clone)]
pub(crate) enum State {
    /// The state of local column family is still unknown.
    ///
    /// The column family may or may not exist locally and we will only know
    /// this after an attempt to opening it.
    #[default]
    Unknown,
    /// The column famil(ies) for this partition does not exist locally
    CfMissing,
    /// The column family is being created or imported on the lifecycle pool. Holds
    /// the outcome once it's ready, until an operation on the cell picks it up and
    /// moves the cell to `Open` or `CfMissing`. If the work panicked or was dropped
    /// without running, the cell stays here and later operations give up.
    Opening {
        result: watch::Receiver<Option<Result<PartitionDb, RocksError>>>,
        /// An import, whose column family must pass verification before the partition uses it.
        unverified_import: bool,
    },
    Open {
        db: PartitionDb,
    },
    /// The partition no longer accepts new reads or writes, but work it already
    /// accepted may still be running. The cell stays in this state even if the
    /// caller waiting for the close is cancelled.
    Closing {
        db: PartitionDb,
        closing_at: Instant,
    },
    /// The partition no longer accepts reads or writes, and all accepted work has
    /// finished. Its column families still exist, so it can be reopened or deleted.
    Closed {
        db: PartitionDb,
        closed_at: Instant,
    },
    /// The column family is being deleted, or its deletion failed or was interrupted.
    /// Holds only the deletion's result, which every waiter can read, including ones
    /// that start after earlier waiters were cancelled. On success the cell becomes
    /// `CfMissing`. After a failure or interruption it stays here, so the partition
    /// isn't reopened over a half-deleted column family. A later
    /// [`PartitionCell::drop_partition_store`] retries a deletion that failed.
    Retiring {
        result: watch::Receiver<Option<Result<(), RocksError>>>,
    },
}

impl State {
    /// The state of local column family is still unknown.
    ///
    /// The column family may or may not exist locally and we will only know
    /// this after an attempt to opening it.
    pub fn is_unknown(&self) -> bool {
        matches!(self, State::Unknown)
    }

    pub fn closed_since(&self) -> Option<Duration> {
        match self {
            State::Unknown | State::CfMissing | State::Opening { .. } | State::Retiring { .. } => {
                None
            }
            State::Open { .. } | State::Closing { .. } => None,
            State::Closed { closed_at, .. } => Some(closed_at.elapsed()),
        }
    }

    pub fn maybe_open(&self) -> bool {
        matches!(
            self,
            State::Open { .. } | State::Closing { .. } | State::Closed { .. }
        )
    }

    pub async fn get_or_reopen(&mut self) -> Result<Option<PartitionDb>, RocksError> {
        self.finish_abandoned_open().await?;
        self.finish_retirement().await?;
        let db = match &*self {
            State::Unknown | State::CfMissing => return Ok(None),
            State::Opening { .. } | State::Retiring { .. } => {
                unreachable!("completed transitions remove their records")
            }
            State::Open { db } => return Ok(Some(db.clone())),
            State::Closing { db, closing_at } => {
                // A cancelled close may have left admitted work in flight.
                Self::drain_for_close(db, *closing_at).await;
                db
            }
            State::Closed { db, .. } => db,
        };
        let db = PartitionDb::open(db.physical_scope().clone());
        *self = State::Open { db: db.clone() };
        Ok(Some(db))
    }

    async fn finish_retirement(&mut self) -> Result<(), RocksError> {
        if let State::Retiring { result } = self {
            result
                .wait_for(Option::is_some)
                .await
                .map_err(|_| ShutdownError)?
                .as_ref()
                .expect("completed retirement")
                .clone()?;
            *self = State::CfMissing;
        }
        Ok(())
    }

    /// Waits for a creation or import to finish and moves the cell to `Open`, or to
    /// `CfMissing` if it failed.
    ///
    /// The two layers of the result mean different things:
    /// - The outer `Err(ShutdownError)` means the work ended without an outcome: its
    ///   task panicked or was dropped without running. We can't tell whether the
    ///   column family was created, so the cell stays `Opening` and every caller
    ///   must fail.
    /// - The inner `Err(RocksError)` means the work finished and the creation or
    ///   import itself failed. The cell is back to `CfMissing` and can be used
    ///   again. Only the caller that started the work returns this error; any other
    ///   caller uses [`Self::finish_abandoned_open`], which drops it.
    async fn finish_open(&mut self) -> Result<Result<(), RocksError>, ShutdownError> {
        if let State::Opening { result, .. } = self {
            let result = result
                .wait_for(Option::is_some)
                .await
                .map_err(|_| ShutdownError)?
                .as_ref()
                .expect("completed initialization")
                .clone();
            // We have an outcome. A failed creation or import has fully finished, so
            // the cell can go back to `CfMissing` and be retried. A channel that closed
            // without an outcome returned early above and left the cell `Opening`.
            *self = State::CfMissing;
            let db = match result {
                Ok(db) => db,
                Err(error) => return Ok(Err(error)),
            };
            db.register_durable_lsn();
            *self = State::Open { db };
        }
        Ok(Ok(()))
    }

    /// Like [`Self::finish_open`], for a creation or import started by a caller that
    /// went away. If it failed, the cell becomes `CfMissing` and the error is dropped:
    /// it belonged to that caller, and the work already logged it. This way the next
    /// operation on the cell goes ahead instead of failing with someone else's error.
    ///
    /// An import whose caller went away was never verified, so it isn't adopted. The cell goes
    /// back to `Unknown`, and the next open finds the import marker, drops the column family and
    /// restores again.
    async fn finish_abandoned_open(&mut self) -> Result<(), ShutdownError> {
        let unverified_import = matches!(
            self,
            State::Opening {
                unverified_import: true,
                ..
            }
        );
        let _ = self.finish_open().await?;
        if unverified_import && let State::Open { db } = self {
            warn!(
                partition_id = %db.partition().partition_id,
                "Snapshot import abandoned before verification; discarding its column family"
            );
            db.unregister_durable_lsn();
            *self = State::Unknown;
        }
        Ok(())
    }

    pub fn db(&self) -> Option<&PartitionDb> {
        match self {
            State::Unknown | State::CfMissing | State::Opening { .. } | State::Retiring { .. } => {
                None
            }
            State::Open { db } | State::Closing { db, .. } | State::Closed { db, .. } => Some(db),
        }
    }

    pub async fn close(&mut self) {
        if let Err(error) = self.finish_abandoned_open().await {
            warn!(%error, "Could not finish partition initialization while closing");
            return;
        }
        match &mut *self {
            State::Unknown
            | State::CfMissing
            | State::Opening { .. }
            | State::Closing { .. }
            | State::Closed { .. }
            | State::Retiring { .. } => {}
            State::Open { db } => {
                db.gate().seal();
                *self = State::Closing {
                    db: db.clone(),
                    closing_at: Instant::now(),
                };
            }
        }
        if let State::Closing { db, closing_at } = self {
            let closed_at = Self::drain_for_close(db, *closing_at).await;
            *self = State::Closed {
                db: db.clone(),
                closed_at,
            };
        }
    }

    async fn drain_for_close(db: &PartitionDb, closing_at: Instant) -> Instant {
        db.gate().drain().await;
        let closed_at = Instant::now();
        debug!(
            partition_id = %db.partition().partition_id,
            elapsed = %(closed_at - closing_at).friendly(),
            "Closed partition db"
        );
        closed_at
    }
}

// -- How to configure partition-db column families? --

pub struct RocksConfigurator<T> {
    memory_budget: Arc<MemoryBudget>,
    durable_lsn_notifications: Arc<DurableLsnSenders>,
    use_multi_db_layout: bool,
    /// Read when the node started, not from the current configuration.
    compaction: RocksDbCompaction,
    _marker: PhantomData<T>,
}

impl<T> Clone for RocksConfigurator<T> {
    fn clone(&self) -> Self {
        Self {
            memory_budget: self.memory_budget.clone(),
            durable_lsn_notifications: self.durable_lsn_notifications.clone(),
            use_multi_db_layout: self.use_multi_db_layout,
            compaction: self.compaction,
            _marker: PhantomData,
        }
    }
}

impl<T> RocksConfigurator<T> {
    pub fn new(
        memory_budget: Arc<MemoryBudget>,
        notifications: &Arc<DurableLsnSenders>,
        use_multi_db_layout: bool,
        compaction: RocksDbCompaction,
    ) -> Self {
        Self {
            memory_budget,
            durable_lsn_notifications: notifications.clone(),
            use_multi_db_layout,
            compaction,
            _marker: PhantomData,
        }
    }
}

// Configuration of column families that hold all partition data.
pub struct AllDataCf;

impl DbConfigurator for RocksConfigurator<AllDataCf> {
    fn get_db_options(&self, db_name: &DbName, env: &restate_rocksdb::DbEnv) -> rocksdb::Options {
        let mut db_options =
            restate_rocksdb::configuration::create_default_db_options(env, db_name);

        let storage_config = &Configuration::pinned().worker.storage;
        self.apply_db_opts_from_config(&mut db_options, &storage_config.rocksdb);

        db_options.set_max_subcompactions(storage_config.rocksdb_max_sub_compactions());
        // Avoid pushing back on compaction delays, sacrifice storage and do not hinder
        // writes and flushes.
        db_options.set_soft_pending_compaction_bytes_limit(512 * 1024 * 1024 * 1024);
        // Do not push back on compaction delays, sacrifice storage and do not hinder
        // writes and flushes.
        db_options.set_hard_pending_compaction_bytes_limit(2 * 1024 * 1024 * 1024 * 1024);

        // Sets the available buffer for writing to SST files.
        db_options.set_writable_file_max_buffer_size(
            storage_config
                .rocksdb_writable_file_max_buffer_size
                .as_u64(),
        );

        if let Some(max_open_files) = storage_config.rocksdb_max_open_files {
            db_options.set_max_open_files(max_open_files.get().min(i32::MAX as u32) as i32);
        } else {
            db_options.set_max_open_files(-1);
        }

        if self.use_multi_db_layout {
            // In multi-db layout we don't want every database to grown the thread pool
            restate_rocksdb::configuration::set_background_work_budget(
                &mut db_options,
                NonZeroU32::MIN,
                NonZeroU32::MIN,
            );
        } else {
            restate_rocksdb::configuration::set_background_work_budget(
                &mut db_options,
                storage_config.rocksdb_max_background_flushes(),
                storage_config.rocksdb_max_background_compactions(),
            );
        }

        let event_listener = DurableLsnEventListener::new(self.durable_lsn_notifications.clone());
        db_options.add_event_listener(event_listener);

        db_options
    }
}

impl CfConfigurator for RocksConfigurator<AllDataCf> {
    fn get_cf_options(
        &self,
        db_name: &DbName,
        cf_name: &str,
        env: &restate_rocksdb::DbEnv,
    ) -> rocksdb::Options {
        let mut cf_options = restate_rocksdb::configuration::create_default_cf_options(
            env.write_buffer_manager.as_ref(),
        );

        let config = &Configuration::pinned().worker.storage;
        let mut block_options = restate_rocksdb::configuration::create_default_block_options(
            &config.rocksdb,
            env.cache.as_ref(),
        );
        if config.rocksdb_enable_l6_filters {
            // By default, optimize_filters_for_hits skips L6 filters to save memory. Enable
            // them to avoid unnecessary block reads when looking up missing invocation IDs.
            cf_options.set_optimize_filters_for_hits(false);
            // Use Ribbon filters to reduce L6 filter memory, keeping Bloom on other levels.
            // In internal write-heavy workloads, Ribbon filter size was 28.9% smaller:
            // for L6 240.4M entries, Ribbon=237.8MiB vs. Bloom=334.3MiB.
            block_options.set_hybrid_ribbon_filter(10.0, 6);
        }
        // Without whole keys, point lookups check the prefix filter (see the prefix extractor
        // below), which already tells apart the invocations and vqueues sharing a partition key.
        // On an 18.7M-invocation partition store (330.7M keys), the filters in the SST files added
        // up to 39.4 MiB with whole keys and no L6 filters, 320.2 MiB with whole keys and L6
        // filters, and 74.8 MiB with L6 filters and no whole keys. These are sizes on disk and an
        // upper bound for the block cache, which only holds the filters of L0 files (pinned) and
        // the ones that reads, flushes and compactions loaded. L6 filters without whole keys make
        // cold lookups of missing invocations 100x faster than the v1.7 layout (2.7 vs 268 µs),
        // but only once files written with the fixed 10-byte extractor are gone: they give point
        // lookups no filter at all without whole keys (512 vs 268 µs).
        // TODO(v1.9): always disable whole-key filtering and enable L6 filters by default.
        let whole_key_filtering = !config.rocksdb_disable_whole_key_filtering;
        block_options.set_whole_key_filtering(whole_key_filtering);

        cf_options.set_block_based_table_factory(&block_options);
        cf_options.set_merge_operator(
            "PartitionMerge",
            KeyKind::full_merge,
            KeyKind::partial_merge,
        );
        cf_options.set_max_successive_merges(config.rocksdb_max_successive_merges as usize);

        cf_options.set_disable_auto_compactions(config.rocksdb.rocksdb_disable_auto_compactions());
        if let Some(compaction_period) = config.rocksdb.rocksdb_periodic_compaction_seconds() {
            cf_options.set_periodic_compaction_seconds(compaction_period);
        }

        if !config.rocksdb_disable_compact_on_deletion {
            cf_options.add_compact_on_deletion_collector_factory_min_file_size(
                config.rocksdb_compact_on_deletions_window.get(),
                config.rocksdb_compact_on_deletions_count.get(),
                config.rocksdb_compact_on_deletions_ratio,
                config
                    .rocksdb_compact_on_deletions_min_sst_file_size
                    .as_u64(),
            );
        }

        // Keys shorter than the cap are their own prefix, so every key is in the extractor's domain.
        cf_options.set_capped_prefix_extractor(crate::PREFIX_EXTRACTOR_LENGTH);
        cf_options.set_compaction_filter_factory(PartitionCompactionFactory);
        cf_options.set_memtable_prefix_bloom_ratio(0.2);
        cf_options.set_memtable_whole_key_filtering(whole_key_filtering);

        cf_options.set_num_levels(7);
        restate_rocksdb::configuration::set_compaction(&mut cf_options, &self.compaction);
        restate_rocksdb::configuration::set_compression(&mut cf_options, &config.rocksdb);

        if config.experimental_rocksdb_enable_blob_files {
            cf_options.set_enable_blob_files(true);
            cf_options.set_min_blob_size(config.experimental_rocksdb_blob_min_size().as_u64());
            cf_options.set_blob_compression_type(rocksdb::DBCompressionType::Zstd);
            // Relocate live blobs during compaction to reclaim space after deletes.
            cf_options.set_enable_blob_gc(true);
            cf_options.set_blob_gc_age_cutoff(BLOB_GC_AGE_CUTOFF);
            cf_options.set_blob_gc_force_threshold(BLOB_GC_FORCE_THRESHOLD);
            cf_options.set_blob_compaction_readahead_size(
                config.rocksdb.rocksdb_compaction_readahead_size().get() as u64,
            );
        }

        // Always collect applied LSN table properties in partition store CFs
        cf_options.add_table_properties_collector_factory(AppliedLsnCollectorFactory);

        // -- Initial Memory Configuration --
        let mem_config = PartitionDbMemoryConfig::calculate(
            self.memory_budget.current_per_partition_budget(),
            config,
            &self.compaction,
        );
        tracing::debug!(
            "Configured {db_name}/{cf_name} with memtable budget={}",
            ByteCount::from(mem_config.memory_budget())
        );
        cf_options.set_write_buffer_size(mem_config.write_buffer_size());

        // Do not slow down on l0 number of files writes even if it hurts read
        // amplification.
        cf_options.set_level_zero_slowdown_writes_trigger(1 << 30);
        cf_options.set_level_zero_stop_writes_trigger(1 << 30);

        cf_options.set_min_write_buffer_number_to_merge(
            mem_config.min_write_buffer_number_to_merge() as i32,
        );
        cf_options.set_max_write_buffer_number(mem_config.num_write_buffers() as i32);
        cf_options.set_level_zero_file_num_compaction_trigger(
            mem_config.level_zero_file_num_compaction_trigger() as i32,
        );
        cf_options.set_target_file_size_base(mem_config.target_file_size_base() as u64);
        cf_options.set_max_bytes_for_level_base(mem_config.max_bytes_for_level_base() as u64);
        cf_options.set_max_compaction_bytes(mem_config.max_compaction_bytes() as u64);

        // Avoid pushing back on compaction delays, sacrifice storage and do not hinder
        // writes and flushes.
        cf_options.set_soft_pending_compaction_bytes_limit(512 * 1024 * 1024 * 1024);
        // Do not push back on compaction delays, sacrifice storage and do not hinder
        // writes and flushes.
        cf_options.set_hard_pending_compaction_bytes_limit(2 * 1024 * 1024 * 1024 * 1024);

        cf_options
    }
}
