// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use bytes::BytesMut;
use tokio::time::timeout;
use zerocopy::IntoBytes;

use restate_rocksdb::RocksError;
use restate_storage_api::fsm_table::SequenceNumber;
use restate_storage_api::protobuf_types::{PartitionStoreProtobufValue, ProtobufStorageWrapper};
use restate_types::config::set_base_temp_dir;
use restate_types::partitions::Partition;
use restate_types::sharding::KeyRange;
use restate_types::storage::StorageCodec;

use super::*;
use crate::PartitionStoreManager;
use crate::stats::{AggregateKeyPrefix, StatKind};

/// The partitions every test store holds.
const IDS: [u16; 3] = [1, 8, 42];
/// The partition whose column family exists but holds no data.
const EMPTY: u16 = 8;
const DEADLINE: Duration = Duration::from_secs(10);

/// A statistics key, which holds merge operands.
fn gauge_key(id: PartitionId) -> Vec<u8> {
    let mut key = AggregateKeyPrefix::new(id, 7).as_bytes().to_vec();
    key.push(StatKind::AggregatedGauge as u8);
    key
}

/// The applied-LSN row of partition `id`, which `transfer` compares after each import.
fn applied_lsn(id: PartitionId) -> (Vec<u8>, Vec<u8>) {
    let key = PartitionStateMachineKey {
        partition_id: id.into(),
        state_id: fsm_variable::APPLIED_LSN,
    }
    .to_bytes()
    .to_vec();
    let value: ProtobufStorageWrapper<
        <SequenceNumber as PartitionStoreProtobufValue>::ProtobufType,
    > = ProtobufStorageWrapper(SequenceNumber::from(u64::from(id) + 100).into());
    let mut bytes = BytesMut::new();
    StorageCodec::encode(&value, &mut bytes).unwrap();
    (key, bytes.to_vec())
}

/// Creates a node directory at `root` in the given layout, holding the [`IDS`] partitions.
fn seed(root: &Path, multi: bool) -> Result<(Conversion, ClusterMarker)> {
    set_base_temp_dir(root.to_owned());
    let marker = ClusterMarker::validate_or_create("layout-test", multi)?;
    let conversion = Conversion::new(root.to_owned(), DbEnv::default());
    for id in IDS.map(PartitionId::from) {
        let database = if multi {
            Database::Partition(id)
        } else {
            Database::Shared
        };
        let db = conversion.open(root, database, true)?;
        let cf_name = CfName::for_partition(id);
        db.open_cf(cf_name.clone().into())?;
        let raw = db.as_raw_db();
        let cf = db.cf_handle(cf_name.as_ref()).unwrap();
        if *id == EMPTY {
            continue;
        }
        // Several files with overlapping keys, a point deletion, a range deletion and
        // unmerged operands. Moving them must not bring a deleted row back or change
        // how the operands add up.
        raw.put_cf(&cf, b"st/a", b"old")?;
        raw.put_cf(&cf, b"st/b", b"deleted by range")?;
        raw.put_cf(&cf, b"st/c", b"deleted by range")?;
        raw.put_cf(&cf, b"st/e", b"deleted by point")?;
        raw.put_cf(&cf, b"st/z", id.to_string())?;
        raw.put_cf(&cf, gauge_key(id), 10_u64.to_be_bytes())?;
        let (lsn_key, lsn_value) = applied_lsn(id);
        raw.put_cf(&cf, lsn_key, lsn_value)?;
        raw.flush_cf(&cf)?;
        raw.put_cf(&cf, b"st/a", b"new")?;
        raw.delete_range_cf(&cf, b"st/b", b"st/d")?;
        raw.delete_cf(&cf, b"st/e")?;
        raw.merge_cf(&cf, gauge_key(id), 7_i64.to_be_bytes())?;
        raw.flush_cf(&cf)?;
        raw.merge_cf(&cf, gauge_key(id), (-3_i64).to_be_bytes())?;
        raw.flush_cf(&cf)?;
    }
    if multi {
        // A database whose partition was dropped: it must be cleaned up, not turned
        // into a new partition.
        drop(conversion.open(root, Database::Partition(99.into()), true)?);
        // A database whose creation crashed before `CURRENT` was written.
        fs::create_dir(root.join(Database::Partition(100.into()).name()))?;
    }
    Ok((conversion, marker))
}

/// Checks that the store [`seed`] wrote reads back unchanged in the given layout.
fn verify(conversion: &Conversion, multi: bool) -> Result<()> {
    for id in IDS.map(PartitionId::from) {
        let database = if multi {
            Database::Partition(id)
        } else {
            Database::Shared
        };
        let db = conversion.open(&conversion.root, database, false)?;
        let cf = db.cf_handle(CfName::for_partition(id).as_ref()).unwrap();
        let raw = db.as_raw_db();
        if *id == EMPTY {
            let mut it = raw.raw_iterator_cf(&cf);
            it.seek_to_first();
            assert!(!it.valid());
            it.status()?;
        } else {
            assert_eq!(
                raw.get_cf(&cf, b"st/a")?.as_deref(),
                Some(b"new".as_slice())
            );
            for key in [b"st/b", b"st/c", b"st/e"] {
                assert!(raw.get_cf(&cf, key)?.is_none());
            }
            assert_eq!(raw.get_cf(&cf, b"st/z")?, Some(id.to_string().into_bytes()));
            assert_eq!(
                raw.get_cf(&cf, gauge_key(id))?,
                Some(14_u64.to_be_bytes().to_vec())
            );
            let (key, value) = applied_lsn(id);
            assert_eq!(raw.get_cf(&cf, key)?, Some(value));
        }
    }
    Ok(())
}

/// The identities of all SST files under `path`. Equal sets mean nothing was copied.
fn sst_inodes(path: &Path) -> Result<BTreeSet<(u64, u64)>> {
    let mut inodes = BTreeSet::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            inodes.extend(sst_inodes(&entry.path())?);
        } else if entry.path().extension().is_some_and(|ext| ext == "sst") {
            inodes.insert(file_identity(&entry.path())?);
        }
    }
    Ok(inodes)
}

#[restate_core::test]
async fn round_trips_preserve_data_and_share_sst_blocks() -> Result<()> {
    tokio::task::spawn_blocking(|| {
        for initial in [false, true] {
            let dir = restate_test_util::tempdir()?;
            let (mut conversion, mut marker) = seed(dir.path(), initial)?;
            let inodes = sst_inodes(dir.path())?;
            assert!(!inodes.is_empty());
            conversion.run(&mut marker, None)?;
            assert_eq!(marker.uses_multi_db_layout(), initial);
            for desired in [!initial, initial, !initial] {
                conversion.run(&mut marker, Some(desired))?;
                assert_eq!(marker.uses_multi_db_layout(), desired);
                verify(&conversion, desired)?;
                assert_eq!(
                    sst_inodes(dir.path())?,
                    inodes,
                    "SST contents must not be copied"
                );
                assert!(!dir.path().join(JOURNAL).exists());
                assert!(!dir.path().join(STAGING).exists());
                assert!(conversion.database_names(!desired)?.is_empty());
                // Asking for the current layout, or for nothing, changes nothing.
                conversion.run(&mut marker, Some(desired))?;
                conversion.run(&mut marker, None)?;
                assert_eq!(marker.uses_multi_db_layout(), desired);
            }
            // A new write must win over imported rows, even after merging databases
            // that numbered their writes independently.
            let db = conversion.open(
                dir.path(),
                if marker.uses_multi_db_layout() {
                    Database::Partition(1.into())
                } else {
                    Database::Shared
                },
                false,
            )?;
            let cf = db.cf_handle("data-1").unwrap();
            db.as_raw_db().put_cf(&cf, b"st/a", b"after conversion")?;
            assert_eq!(
                db.as_raw_db().get_cf(&cf, b"st/a")?.as_deref(),
                Some(b"after conversion".as_slice())
            );
        }
        Ok(())
    })
    .await?
}

/// Starts over from disk and checks both the recovered data and removal of the unused layout.
fn recover(
    root: &Path,
    requested: Option<bool>,
    expected: bool,
    inodes: &BTreeSet<(u64, u64)>,
) -> Result<()> {
    let mut marker = ClusterMarker::validate_or_create("layout-test", requested.unwrap_or(false))?;
    let mut recovery = Conversion::new(root.to_owned(), DbEnv::default());
    recovery.run(&mut marker, requested)?;
    assert_eq!(marker.uses_multi_db_layout(), expected);
    verify(&recovery, expected)?;
    assert_eq!(&sst_inodes(root)?, inodes);
    assert!(!root.join(JOURNAL).exists());
    assert!(!root.join(STAGING).exists());
    assert!(recovery.database_names(!expected)?.is_empty());
    Ok(())
}

/// Two process deaths cover the commit decision: an import with open native databases,
/// and cleanup after removing an old database. Keep request combinations in-process.
#[restate_core::test]
async fn crashed_conversion_recovers_on_either_side_of_commit() -> Result<()> {
    tokio::task::spawn_blocking(|| {
        for (initial, after_commit) in [(true, false), (false, true)] {
            let dir = restate_test_util::tempdir()?;
            seed(dir.path(), initial)?;
            let inodes = sst_inodes(dir.path())?;
            let output = Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "partition_store_layout::tests::layout_crash_child",
                    "--ignored",
                    "--nocapture",
                ])
                .env("RESTATE_LAYOUT_CRASH_ROOT", dir.path())
                .env(
                    "RESTATE_LAYOUT_CRASH_AFTER_COMMIT",
                    after_commit.to_string(),
                )
                .env("RESTATE_LAYOUT_CRASH_DESIRED", (!initial).to_string())
                .output()?;
            assert_eq!(
                output.status.code(),
                Some(86),
                "after_commit={after_commit}: {}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(sst_inodes(dir.path())?, inodes);

            let expected = if after_commit { !initial } else { initial };
            let mut marker = ClusterMarker::validate_or_create("layout-test", false)?;
            assert_eq!(marker.uses_multi_db_layout(), expected);
            assert!(dir.path().join(JOURNAL).exists());
            // Interrupt recovery after removing staging but before deleting the journal.
            // The next attempt must tolerate missing directories and retain the layout.
            let mut recovery = Conversion::new(dir.path().to_owned(), DbEnv::default());
            recovery
                .faults
                .fail(FaultPoint::LayoutStagingRemoved, RocksError::ReadOnly);
            let error = recovery.run(&mut marker, None).unwrap_err();
            assert!(
                matches!(
                    error.downcast_ref::<RocksError>(),
                    Some(RocksError::ReadOnly)
                ),
                "{error:#}"
            );
            assert!(!dir.path().join(STAGING).exists());
            assert!(dir.path().join(JOURNAL).exists());
            recover(dir.path(), None, expected, &inodes)?;
        }
        Ok(())
    })
    .await?
}

/// An explicit multi-db restart keeps a split request and reverses a merge request.
/// Exercise both before commit (including partial publication) and during committed cleanup.
#[restate_core::test]
async fn recovery_honors_unchanged_and_reversed_requests() -> Result<()> {
    tokio::task::spawn_blocking(|| {
        for initial in [false, true] {
            for point in [
                FaultPoint::LayoutDestinationRenamed,
                FaultPoint::LayoutDatabaseRemoved,
            ] {
                let dir = restate_test_util::tempdir()?;
                let (mut conversion, mut marker) = seed(dir.path(), initial)?;
                let inodes = sst_inodes(dir.path())?;
                conversion.faults.fail(point, RocksError::ReadOnly);
                let error = conversion.run(&mut marker, Some(!initial)).unwrap_err();
                assert!(
                    matches!(
                        error.downcast_ref::<RocksError>(),
                        Some(RocksError::ReadOnly)
                    ),
                    "{point:?}: {error:#}"
                );
                recover(dir.path(), Some(true), true, &inodes)?;
            }
        }
        Ok(())
    })
    .await?
}

/// Runs startup to the selected side of the commit, then exits without closing its databases.
#[restate_core::test]
#[ignore = "subprocess helper for the two crash-recovery cases"]
async fn layout_crash_child() -> Result<()> {
    let Some(root) = std::env::var_os("RESTATE_LAYOUT_CRASH_ROOT") else {
        // Run on its own, e.g. with `--run-ignored`: nothing to do.
        return Ok(());
    };
    set_base_temp_dir(PathBuf::from(root));
    RocksDbManager::init();
    let desired: bool = std::env::var("RESTATE_LAYOUT_CRASH_DESIRED")?.parse()?;
    let after_commit: bool = std::env::var("RESTATE_LAYOUT_CRASH_AFTER_COMMIT")?.parse()?;
    let point = if after_commit {
        FaultPoint::LayoutDatabaseRemoved
    } else {
        FaultPoint::LayoutImported
    };
    let faults = Faults::default();
    let (reached, _resume) = faults.pause(point);
    let mut startup = Box::pin(PartitionStoreLayout::prepare_with_faults(
        "layout-test".into(),
        Some(desired),
        faults,
    ));
    tokio::select! {
        result = timeout(DEADLINE, reached) => result??,
        result = startup.as_mut() => anyhow::bail!(
            "startup finished before {point:?}: {:?}", result.map(|_| ())
        ),
    }
    // Exit on the spot, like a crash: the paused conversion still holds the lock
    // and any databases open at this point.
    std::process::exit(86);
}

#[restate_core::test]
async fn cancelled_startup_drains_native_work_and_recovers_with_its_lock_held() -> Result<()> {
    let rocksdb = RocksDbManager::init();
    for initial in [false, true] {
        for point in [
            FaultPoint::LayoutImported,
            FaultPoint::LayoutDestinationRenamed,
            FaultPoint::LayoutCommitted,
            FaultPoint::LayoutDatabaseRemoved,
        ] {
            let dir = restate_test_util::tempdir()?;
            let root = dir.path().to_owned();
            let (conversion, _) =
                tokio::task::spawn_blocking(move || seed(&root, initial)).await??;
            let inodes = sst_inodes(dir.path())?;
            let faults = Faults::default();
            let (reached, resume) = faults.pause(point);
            let mut startup = Box::pin(PartitionStoreLayout::prepare_with_faults(
                "layout-test".into(),
                Some(!initial),
                faults,
            ));
            tokio::select! {
                result = timeout(DEADLINE, reached) => result??,
                result = startup.as_mut() => anyhow::bail!(
                    "startup finished before {point:?}: {:?}", result.map(|_| ())
                ),
            }
            // Dropping startup cancels the conversion, but the paused step still holds the
            // lock, and shutdown waits for it.
            drop(startup);
            let mut shutdown = Box::pin(rocksdb.reset());
            assert!(futures::poll!(shutdown.as_mut()).is_pending());
            let lock = File::open(dir.path().join(LOCK))?;
            assert!(lock.try_lock().is_err());
            drop(resume);
            timeout(DEADLINE, shutdown).await??;
            lock.try_lock()?;
            drop(lock);
            assert!(dir.path().join(JOURNAL).exists());

            let layout =
                PartitionStoreLayout::prepare("layout-test".into(), Some(!initial)).await?;
            assert_eq!(layout.marker().uses_multi_db_layout(), !initial);
            drop(layout);
            tokio::task::spawn_blocking(move || verify(&conversion, !initial)).await??;
            assert_eq!(sst_inodes(dir.path())?, inodes);
            assert!(!dir.path().join(JOURNAL).exists());
        }
    }
    rocksdb.shutdown().await;
    Ok(())
}

#[restate_core::test]
async fn refuses_ambiguous_layouts_and_preserves_sources() -> Result<()> {
    tokio::task::spawn_blocking(|| {
        let dir = restate_test_util::tempdir()?;
        let (mut conversion, mut marker) = seed(dir.path(), false)?;
        let conflicting = dir.path().join("db-1");
        fs::create_dir(&conflicting)?;
        fs::write(conflicting.join("user-file"), b"retain me")?;
        assert!(conversion.run(&mut marker, Some(true)).is_err());
        assert_eq!(fs::read(conflicting.join("user-file"))?, b"retain me");
        assert!(!dir.path().join(JOURNAL).exists());
        fs::remove_dir_all(conflicting)?;
        {
            let db = conversion.open(dir.path(), Database::Shared, false)?;
            db.as_raw_db().put(b"default-key", b"default-value")?;
            db.as_raw_db().flush()?;
        }
        assert!(conversion.run(&mut marker, Some(true)).is_err());
        assert!(!marker.uses_multi_db_layout());
        assert!(!dir.path().join(JOURNAL).exists());
        verify(&conversion, false)?;
        Ok(())
    })
    .await?
}

#[restate_core::test]
async fn incomplete_sources_are_retained_until_commit() -> Result<()> {
    tokio::task::spawn_blocking(|| {
        for initial in [false, true] {
            let dir = restate_test_util::tempdir()?;
            set_base_temp_dir(dir.path().to_owned());
            let mut marker = ClusterMarker::validate_or_create("layout-test", initial)?;
            let database = if initial {
                Database::Partition(1.into())
            } else {
                Database::Shared
            };
            let source = dir.path().join(database.name());
            fs::create_dir(&source)?;
            fs::write(source.join("MANIFEST-000001"), b"unfinished creation")?;
            let mut conversion = Conversion::new(dir.path().to_owned(), DbEnv::default());
            conversion
                .faults
                .fail(FaultPoint::LayoutJournalSynced, RocksError::ReadOnly);
            let error = conversion.run(&mut marker, Some(!initial)).unwrap_err();
            assert!(matches!(
                error.downcast_ref::<RocksError>(),
                Some(RocksError::ReadOnly)
            ));
            let journal: Journal = serde_json::from_reader(File::open(dir.path().join(JOURNAL))?)?;
            assert_eq!(journal.sources.len(), 1);
            assert_eq!(journal.sources[0].database, database);
            assert!(journal.sources[0].partitions.is_empty());

            // With nothing requested, recovery rolls back and keeps the old database.
            conversion.run(&mut marker, None)?;
            assert_eq!(marker.uses_multi_db_layout(), initial);
            assert!(source.exists());
            assert!(!source.join("CURRENT").exists());
            assert!(!dir.path().join(JOURNAL).exists());

            conversion
                .faults
                .fail(FaultPoint::LayoutCommitted, RocksError::ReadOnly);
            let error = conversion.run(&mut marker, Some(!initial)).unwrap_err();
            assert!(matches!(
                error.downcast_ref::<RocksError>(),
                Some(RocksError::ReadOnly)
            ));
            assert_eq!(marker.uses_multi_db_layout(), !initial);
            assert!(source.exists());
            conversion.run(&mut marker, None)?;
            assert!(!source.exists());
            assert!(conversion.database_names(initial)?.is_empty());
            assert!(conversion.database_names(!initial)?.is_empty());
            assert!(!dir.path().join(JOURNAL).exists());
            assert!(!dir.path().join(STAGING).exists());
        }
        Ok(())
    })
    .await?
}

#[restate_core::test]
async fn startup_lock_survives_the_manager_until_database_close() -> Result<()> {
    let dir = restate_test_util::tempdir()?;
    set_base_temp_dir(dir.path().to_owned());
    let rocksdb = RocksDbManager::init();
    // Conversion must not wait behind regular storage I/O: keep those pools busy.
    let high = rocksdb
        .pause_background(restate_rocksdb::Priority::High)
        .await;
    let low = rocksdb
        .pause_background(restate_rocksdb::Priority::Low)
        .await;
    // An empty node switches layout too, without creating any partition store.
    for (requested, expected) in [
        (None, false),
        (Some(true), true),
        (None, true),
        (Some(false), false),
        (None, false),
    ] {
        let layout = tokio::time::timeout(
            Duration::from_secs(10),
            PartitionStoreLayout::prepare("layout-test".into(), requested),
        )
        .await??;
        assert_eq!(layout.marker().uses_multi_db_layout(), expected);
        drop(layout);
    }
    drop((high, low));
    assert!(matches!(
        PartitionStoreLayout::prepare("wrong-cluster".into(), None).await,
        Err(BuildError::ClusterMarker(ClusterValidationError::IncorrectClusterName {
            configured_cluster_name,
            persisted_cluster_name,
        })) if configured_cluster_name == "wrong-cluster" && persisted_cluster_name == "layout-test"
    ));
    let layout = PartitionStoreLayout::prepare("layout-test".into(), Some(false)).await?;
    let manager = PartitionStoreManager::create_with_layout(layout).await?;
    let store = manager
        .open(&Partition::new(1.into(), KeyRange::FULL), None)
        .await?;
    drop(manager);
    assert!(matches!(
        PartitionStoreLayout::prepare("layout-test".into(), Some(true)).await,
        Err(BuildError::Layout(_))
    ));
    drop(store);
    rocksdb.reset().await?;
    let layout = PartitionStoreLayout::prepare("layout-test".into(), Some(true)).await?;
    assert!(layout.marker().uses_multi_db_layout());
    drop(layout);
    // A journal without its marker can't be resolved: refuse instead of creating a marker.
    fs::remove_file(dir.path().join(CLUSTER_MARKER_FILE_NAME))?;
    fs::write(dir.path().join(JOURNAL), b"{}")?;
    assert!(
        PartitionStoreLayout::prepare("layout-test".into(), None)
            .await
            .is_err()
    );
    assert!(!dir.path().join(CLUSTER_MARKER_FILE_NAME).exists());
    Ok(())
}
