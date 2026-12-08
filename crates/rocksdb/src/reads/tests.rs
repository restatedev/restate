// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::future::Future;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::pin::pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Waker};
use std::time::Duration;

use futures::FutureExt;
use rocksdb::{ErrorKind, ReadOptions, ReadTier};
use tokio::time::timeout;

use restate_core::TaskCenterBuilder;
use restate_core::io::{AdmissionClosed, Gate, IoExecutor, IoOp, IoTask, IoTaskError};
use restate_platform::sync::Mutex;
use restate_types::protobuf::common::DatabaseKind;
use restate_util_lifecycle::{KeepAlive, Scope, ScopePayload};

use super::{ColumnFamilies, PinnedBatch, ReadIterator, ReadSnapshot, ScopedReads};
use crate::configuration::{
    CfConfigurator, DbConfigurator, create_default_cf_options, create_default_db_options,
};
use crate::reads::{InlineVisitor, IterationError, IterationOutcome, IteratorVisitor};
use crate::{
    CfHandles, CfName, CfPrefixPattern, DbEnv, DbName, DbSpec, DbSpecBuilder, GlobalExecutor,
    Inline, IterAction, RocksAccess, RocksDb, RocksDbManager, RocksError, StorageTaskKind,
};

const DEADLINE: Duration = Duration::from_secs(10);

// Turns off the block cache, so that reads restricted to the cache can't find
// data that was flushed to disk and fail with `Incomplete` instead.
struct Configurator;

impl DbConfigurator for Configurator {
    fn get_db_options(&self, name: &DbName, env: &DbEnv) -> rocksdb::Options {
        create_default_db_options(env, name)
    }
}

impl CfConfigurator for Configurator {
    fn get_cf_options(&self, _: &DbName, _: &str, env: &DbEnv) -> rocksdb::Options {
        let mut opts = create_default_cf_options(env.write_buffer_manager.as_ref());
        let mut blocks = rocksdb::BlockBasedOptions::default();
        blocks.disable_cache();
        opts.set_block_based_table_factory(&blocks);
        opts
    }
}

// Unlike `Configurator`, keeps a block cache, and stores every row in a block
// of its own, so that a test can choose which rows of a flushed file are in
// memory.
struct OneRowBlocks(rocksdb::Cache);

impl CfConfigurator for OneRowBlocks {
    fn get_cf_options(&self, _: &DbName, _: &str, env: &DbEnv) -> rocksdb::Options {
        let mut opts = create_default_cf_options(env.write_buffer_manager.as_ref());
        let mut blocks = rocksdb::BlockBasedOptions::default();
        blocks.set_block_cache(&self.0);
        blocks.set_block_size(1);
        opts.set_block_based_table_factory(&blocks);
        opts
    }
}

fn spec(path: &Path) -> DbSpec {
    spec_with(path, Configurator)
}

fn spec_with(path: &Path, cfs: impl CfConfigurator + Send + Sync + 'static) -> DbSpec {
    DbSpecBuilder::new(
        DbName::new("read-snapshot"),
        DatabaseKind::PartitionStore,
        path.to_owned(),
        Configurator,
    )
    .add_cf_pattern(CfPrefixPattern::ANY, cfs)
    .ensure_column_families(vec![CfName::new("data"), CfName::new("other")])
    .build()
    .unwrap()
}

/// Opens a database without a manager. Dropping its last handle closes it right
/// away, on the dropping thread.
fn standalone(path: &Path) -> anyhow::Result<Arc<RocksDb>> {
    standalone_with(spec(path))
}

fn standalone_with(spec: DbSpec) -> anyhow::Result<Arc<RocksDb>> {
    let executor = GlobalExecutor::new(
        crate::SinglePoolExecutor::new("test-high", NonZeroUsize::MIN),
        crate::SinglePoolExecutor::new("test-low", NonZeroUsize::MIN),
    );
    let native = RocksAccess::open_db(spec, DbEnv::default())?;
    Ok(Arc::new(RocksDb::new(native, executor)))
}

#[derive(Clone, Copy, enum_map::Enum)]
enum Cf {
    Data,
    Other,
}

/// What a test scope saw when its payload was dropped.
#[derive(Debug, PartialEq)]
struct PayloadDrop {
    /// How many native snapshots were still open in the database.
    native_snapshots: Option<u64>,
    /// Whether the watched gate had no leases out, i.e. whether the snapshot's
    /// lease had already been released. `None` if no gate was watched.
    gate_idle: Option<bool>,
}

/// The payload of a test scope. Like a partition, it looks up its column
/// families once, when it is created. It also records what it sees when it is
/// dropped.
struct TestCfs {
    // The gate whose leases to check when the payload is dropped, if a test
    // chose one with `watch`.
    watched_gate: OnceLock<Arc<Gate>>,
    dropped: Arc<Mutex<Option<PayloadDrop>>>,
    // If set, `handles()` panics. Taking a snapshot calls it once, after it has
    // taken the lease, so this simulates a panic halfway through.
    fail_capture: bool,
    handles: CfHandles<Cf>,
}

impl Drop for TestCfs {
    fn drop(&mut self) {
        let native_snapshots = self
            .handles
            .database()
            .inner()
            .as_raw_db()
            .property_int_value(rocksdb::properties::NUM_SNAPSHOTS)
            .ok()
            .flatten();
        *self.dropped.lock() = Some(PayloadDrop {
            native_snapshots,
            gate_idle: self.watched_gate.get().map(|gate| gate.is_idle()),
        });
    }
}

// SAFETY: `handles` is a field that is never replaced.
unsafe impl ColumnFamilies for TestCfs {
    type Cf = Cf;

    fn handles(&self) -> &CfHandles<Cf> {
        assert!(!self.fail_capture, "injected capture failure");
        &self.handles
    }
}

impl ScopePayload for TestCfs {
    type Parent = RocksDb;

    fn parent(&self) -> &KeepAlive<RocksDb> {
        self.handles.database()
    }
}

/// Creates a scope inside `db` with the "data" and "other" column families.
fn test_scope(db: &Arc<RocksDb>, fail_capture: bool) -> Scope<TestCfs> {
    let handles = CfHandles::new(db, ["data", "other"], |cf: Cf| cf as usize).unwrap();
    Scope::new(
        "test",
        TestCfs {
            watched_gate: OnceLock::new(),
            dropped: Arc::default(),
            fail_capture,
            handles,
        },
    )
}

/// Makes `scope` record whether `gate` had leases out when its payload is dropped.
fn watch(scope: &Scope<TestCfs>, gate: &Arc<Gate>) {
    scope.payload().watched_gate.set(gate.clone()).unwrap();
}

fn some(value: &str) -> Option<Vec<u8>> {
    Some(value.into())
}

type Entry = (Vec<u8>, Vec<u8>);

fn kv(key: &str, value: &str) -> Entry {
    (key.into(), value.into())
}

fn values<R>(batch: &PinnedBatch<'_, R>) -> Result<Vec<Option<Vec<u8>>>, RocksError> {
    (0..batch.len())
        .map(|index| Ok(batch.get(index)?.map(<[u8]>::to_vec)))
        .collect()
}

/// Moves the iterator to the first key and collects every entry from there.
fn entries<R>(iterator: &mut ReadIterator<'_, R>) -> Result<Vec<Entry>, RocksError> {
    let mut entries = Vec::new();
    iterator.seek(b"");
    while let Some((key, value)) = iterator.item()? {
        entries.push((key.to_vec(), value.to_vec()));
        iterator.next();
    }
    Ok(entries)
}

fn is_error<T>(result: &Result<T, RocksError>, kind: ErrorKind) -> bool {
    matches!(result, Err(RocksError::Other(error)) if error.kind() == kind)
}

fn is_pending(future: impl Future) -> bool {
    pin!(future)
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
}

#[test]
fn reads_see_the_database_as_it_was_when_the_snapshot_was_taken() -> anyhow::Result<()> {
    let tempdir = restate_test_util::tempdir()?;
    let db = standalone(&tempdir.path().join("db"))?;
    let raw = db.inner().as_raw_db();
    let data = db.inner().cf_handle("data").unwrap();
    let other = db.inner().cf_handle("other").unwrap();
    raw.put_cf(&data, b"a", b"1")?;
    raw.put_cf(&data, b"b", b"")?;
    raw.put_cf(&data, b"c", b"3")?;
    raw.put_cf(&other, b"a", b"other")?;

    let scope = test_scope(&db, false);
    let gate = scope.gate().clone();
    watch(&scope, &gate);
    let dropped = Arc::clone(&scope.payload().dropped);
    let snapshot = ReadSnapshot::new(&scope, &gate)?;
    drop(scope);
    let clone = snapshot.clone();
    raw.put_cf(&data, b"a", b"changed")?;
    raw.delete_cf(&data, b"c")?;
    raw.put_cf(&data, b"d", b"4")?;
    raw.put_cf(&other, b"a", b"changed")?;

    // Reads through a clone don't see the later writes, in either column family.
    // A key with an empty value exists, unlike a key that was never written.
    let reader = clone.reader();
    assert_eq!(reader.get(Cf::Data, b"a")?, some("1"));
    assert_eq!(
        reader.get_pinned(Cf::Data, b"b")?.as_deref(),
        Some(&b""[..])
    );
    assert_eq!(reader.get(Cf::Data, b"d")?, None);
    let other_reader = snapshot.reader();
    assert_eq!(other_reader.get(Cf::Other, b"a")?, some("other"));

    // Multi-get returns results in the same order as the keys: for unsorted keys
    // with duplicates, for sorted keys, and for no keys at all.
    let unsorted = reader.multi_get_pinned(Cf::Data, [b"c", b"d", b"a", b"b", b"a"], false)?;
    assert_eq!(
        values(&unsorted)?,
        [some("3"), None, some("1"), some(""), some("1")]
    );
    let sorted = reader.multi_get_pinned(Cf::Data, [b"a", b"b", b"c", b"d"], true)?;
    assert_eq!(values(&sorted)?, [some("1"), some(""), some("3"), None]);
    let empty = reader.multi_get_pinned(Cf::Data, std::iter::empty::<&[u8]>(), false)?;
    assert!(empty.is_empty());

    // Iterators ignore a request for tailing. They don't see a write made after
    // they were created, neither when moving forward nor when seeking again.
    let tailing = || {
        let mut options = ReadOptions::default();
        options.set_tailing(true);
        options
    };
    let mut borrowed = snapshot.iterator(Cf::Data, tailing());
    let mut owned = snapshot.owned_iterator(Cf::Data, tailing());
    borrowed.seek(b"");
    owned.seek(b"");
    raw.put_cf(&data, b"aa", b"later")?;
    borrowed.next();
    owned.next();
    assert_eq!(borrowed.item()?, Some((&b"b"[..], &b""[..])));
    assert_eq!(owned.item()?, Some((&b"b"[..], &b""[..])));
    assert!(borrowed.valid());
    assert!(owned.valid());
    borrowed.status()?;
    owned.status()?;
    let captured = [kv("a", "1"), kv("b", ""), kv("c", "3")];
    assert_eq!(entries(&mut borrowed)?, captured);
    assert!(!borrowed.valid());
    borrowed.status()?;

    // A prepared operation can go on reading with an iterator. On this thread it
    // reads with the borrowed iterator. Moved to another thread, it reads with an
    // owned one, from the same position.
    let read_rest = |iterator: &mut ReadIterator<'_, ReadSnapshot<TestCfs>>| {
        let mut rest = Vec::new();
        while let Some((key, value)) = iterator.item()? {
            rest.push((key.to_vec(), value.to_vec()));
            iterator.next();
        }
        Ok::<_, RocksError>(rest)
    };
    let mut here = snapshot.iterator(Cf::Data, ReadOptions::default());
    here.seek(b"b");
    let rest = here
        .prepare(&gate, StorageTaskKind::BackgroundIterator, read_rest)
        .call()??;
    assert_eq!(rest, [kv("b", ""), kv("c", "3")]);
    let mut moved = snapshot.iterator(Cf::Data, ReadOptions::default());
    moved.seek(b"b");
    let task = moved
        .prepare(&gate, StorageTaskKind::BackgroundIterator, read_rest)
        .into_task()?;
    let on_other_thread = move || futures::executor::block_on(task.run());
    let rest = std::thread::spawn(on_other_thread).join().unwrap()?;
    assert_eq!(rest, [kv("b", ""), kv("c", "3")]);

    // After sealing the scope, no new snapshot of it can be taken, but reads
    // through the existing one keep working.
    gate.seal();
    assert!(ReadSnapshot::new(snapshot.scope(), &gate).is_err());
    assert_eq!(reader.get(Cf::Data, b"a")?, some("1"));

    // Owned values keep the database open by themselves. Drop every other handle,
    // including the test's own database and column family handles, and watch for
    // the database to close without keeping it open.
    let owned_reader = snapshot.owned_reader();
    let first = owned_reader
        .multi_get_pinned(Cf::Data, [b"a", b"d"], true)?
        .into_owned();
    let second = owned_reader
        .multi_get_pinned(Cf::Data, [b"c"], false)?
        .into_owned();
    // A borrowed iterator and reader become owned with `into_owned`. The iterator
    // keeps its position.
    let mut resumed = clone.iterator(Cf::Data, ReadOptions::default());
    resumed.seek(b"b");
    let mut resumed = resumed.into_owned();
    let promoted = clone.reader().into_owned();
    let mut closed = pin!(db.closed());
    drop(unsorted);
    drop(sorted);
    drop(empty);
    drop(reader);
    drop(other_reader);
    drop(borrowed);
    drop(clone);
    drop(snapshot);
    drop(data);
    drop(other);
    drop(db);
    assert!(is_pending(closed.as_mut()));

    // The owned values still work on another thread. The reader has looked up two
    // batches, and the batches are read after the reader itself is dropped.
    let read = std::thread::spawn(move || -> Result<_, RocksError> {
        let value = owned_reader.get(Cf::Data, b"a")?;
        drop(owned_reader);
        // Continues from `b`, where it was before it became owned.
        let mut rest = Vec::new();
        while let Some((key, value)) = resumed.item()? {
            rest.push((key.to_vec(), value.to_vec()));
            resumed.next();
        }
        Ok((
            value,
            values(&first)?,
            values(&second)?,
            entries(&mut owned)?,
            rest,
            promoted.get(Cf::Other, b"a")?,
        ))
    });
    let (value, first, second, owned_entries, rest, promoted) = read.join().unwrap()?;
    assert_eq!(value, some("1"));
    assert_eq!(rest, [kv("b", ""), kv("c", "3")]);
    assert_eq!(promoted, some("other"));
    assert_eq!(first, [some("1"), None]);
    assert_eq!(second, [some("3")]);
    assert_eq!(owned_entries, captured);

    // Dropping the last owned value closed the database. The native snapshot was
    // released before the scope, and the lease after it, so the gate now has no
    // leases out.
    assert!(!is_pending(closed.as_mut()));
    let released = dropped.lock().take();
    assert_eq!(
        released,
        Some(PayloadDrop {
            native_snapshots: Some(0),
            gate_idle: Some(false),
        })
    );
    assert!(!is_pending(gate.drain()));
    Ok(())
}

#[test]
fn latest_reads_see_new_writes_and_keep_the_database_open_without_a_lease() -> anyhow::Result<()> {
    let tempdir = restate_test_util::tempdir()?;
    let db = standalone(&tempdir.path().join("db"))?;
    let raw = db.inner().as_raw_db();
    let data = db.inner().cf_handle("data").unwrap();
    raw.put_cf(&data, b"a", b"1")?;
    raw.put_cf(&data, b"b", b"2")?;

    // Reads without a snapshot take no lease, so the gate has nothing out, and
    // they keep working after the gate is sealed.
    let scope = test_scope(&db, false);
    watch(&scope, scope.gate());
    let dropped = Arc::clone(&scope.payload().dropped);
    assert!(scope.gate().is_idle());
    scope.gate().seal();

    // Point lookups and multi-gets see the latest data.
    let reader = scope.reader();
    assert_eq!(reader.get(Cf::Data, b"a")?, some("1"));
    raw.put_cf(&data, b"a", b"changed")?;
    assert_eq!(reader.get(Cf::Data, b"a")?, some("changed"));
    let batch = reader.multi_get_pinned(Cf::Data, [b"a", b"b", b"c"], true)?;
    assert_eq!(values(&batch)?, [some("changed"), some("2"), None]);

    // An iterator sees the data as it was when the iterator was created, even when
    // asked to tail, both when moving forward and when seeking again. A new
    // iterator sees the later write.
    let tailing = || {
        let mut options = ReadOptions::default();
        options.set_tailing(true);
        options
    };
    let mut borrowed = scope.iterator(Cf::Data, tailing());
    let mut owned = scope.owned_iterator(Cf::Data, tailing());
    borrowed.seek(b"");
    owned.seek(b"");
    raw.put_cf(&data, b"aa", b"later")?;
    borrowed.next();
    owned.next();
    assert_eq!(borrowed.item()?, Some((&b"b"[..], &b"2"[..])));
    assert_eq!(owned.item()?, Some((&b"b"[..], &b"2"[..])));
    let created = [kv("a", "changed"), kv("b", "2")];
    assert_eq!(entries(&mut borrowed)?, created);
    let mut fresh = scope.iterator(Cf::Data, ReadOptions::default());
    assert_eq!(
        entries(&mut fresh)?,
        [kv("a", "changed"), kv("aa", "later"), kv("b", "2")]
    );

    // Owned values keep the database open by themselves. Drop every other handle,
    // including the test's own, and use them on another thread.
    let owned_reader = scope.owned_reader();
    let owned_batch = owned_reader
        .multi_get_pinned(Cf::Data, [b"b"], false)?
        .into_owned();
    let mut closed = pin!(db.closed());
    drop(fresh);
    drop(batch);
    drop(reader);
    drop(borrowed);
    drop(scope);
    drop(data);
    drop(db);
    assert!(is_pending(closed.as_mut()));
    let read = std::thread::spawn(move || -> Result<_, RocksError> {
        let value = owned_reader.get(Cf::Data, b"aa")?;
        drop(owned_reader);
        Ok((value, values(&owned_batch)?, entries(&mut owned)?))
    });
    let (value, batch_values, owned_entries) = read.join().unwrap()?;
    assert_eq!(value, some("later"));
    assert_eq!(batch_values, [some("2")]);
    assert_eq!(owned_entries, created);

    // Dropping the last owned value closed the database. No lease was held at any
    // point, and there was no native snapshot to release.
    assert!(!is_pending(closed.as_mut()));
    let released = dropped.lock().take();
    assert_eq!(
        released,
        Some(PayloadDrop {
            native_snapshots: Some(0),
            gate_idle: Some(true),
        })
    );
    Ok(())
}

#[test]
fn read_errors_are_reported_per_key_and_by_iterators() -> anyhow::Result<()> {
    let tempdir = restate_test_util::tempdir()?;
    let db = standalone(&tempdir.path().join("db"))?;
    {
        let raw = db.inner().as_raw_db();
        let data = db.inner().cf_handle("data").unwrap();
        raw.put_cf(&data, b"flushed", b"1")?;
        raw.flush_cf(&data)?;
        raw.put_cf(&data, b"memtable-1", b"1")?;
        raw.put_cf(&data, b"memtable-2", b"2")?;
    }
    let scope = test_scope(&db, false);
    let snapshot = ReadSnapshot::new(&scope, scope.gate())?;
    let cache_only = || {
        let mut options = ReadOptions::default();
        options.set_read_tier(ReadTier::BlockCache);
        options
    };

    // A multi-get can succeed as a whole while one of its keys fails. With a
    // value size limit of 0, RocksDB reads the first key and aborts the rest.
    // Both keys are still in memory (not flushed), so RocksDB reads them in key
    // order and we know which one is aborted.
    let reader = snapshot
        .reader()
        .with_options(|options| options.set_value_size_soft_limit(0));
    let batch = reader.multi_get_pinned(Cf::Data, [b"memtable-1", b"memtable-2"], true)?;
    assert_eq!(batch.len(), 2);
    assert_eq!(batch.get(0)?, Some(&b"1"[..]));
    assert!(
        is_error(&batch.get(1), ErrorKind::Aborted),
        "{:?}",
        batch.get(1)
    );
    assert!(catch_unwind(AssertUnwindSafe(|| batch.get(2))).is_err());

    // A reader restricted to the cache can't find the flushed key, because there
    // is no block cache.
    let reader = snapshot.reader().with_read_tier(ReadTier::BlockCache);
    let flushed = reader.get(Cf::Data, b"flushed");
    assert!(is_error(&flushed, ErrorKind::Incomplete), "{flushed:?}");
    // Neither can a multi-get, which reports it for that key alone.
    let batch = reader.multi_get_pinned(Cf::Data, [&b"flushed"[..], b"memtable-1"], true)?;
    assert!(
        is_error(&batch.get(0), ErrorKind::Incomplete),
        "{:?}",
        batch.get(0)
    );
    assert_eq!(batch.get(1)?, Some(&b"1"[..]));
    drop(batch);
    // An owned reader keeps its settings.
    let flushed = reader.into_owned().get(Cf::Data, b"flushed");
    assert!(is_error(&flushed, ErrorKind::Incomplete), "{flushed:?}");

    // An iterator that hits the same problem returns the error, rather than
    // looking as if it had reached the end.
    let mut iterator = snapshot.iterator(Cf::Data, cache_only());
    iterator.seek(b"");
    assert!(!iterator.valid());
    assert!(is_error(&iterator.status(), ErrorKind::Incomplete));
    let item = iterator.item();
    assert!(is_error(&item, ErrorKind::Incomplete), "{item:?}");
    Ok(())
}

#[tokio::test]
async fn drains_wait_until_snapshots_have_released_everything() -> anyhow::Result<()> {
    let task_center = TaskCenterBuilder::default()
        .default_runtime_handle(tokio::runtime::Handle::current())
        .build()?
        .into_handle();
    let manager = task_center.run_sync(RocksDbManager::init);
    let tempdir = restate_test_util::tempdir()?;
    let (_, opening) = manager.open_db(spec(&tempdir.path().join("db")))?;
    let db = opening.await?;

    // If taking a snapshot panics after the lease was taken, the lease is still
    // released.
    let failing = test_scope(&db, true);
    watch(&failing, failing.gate());
    let dropped = Arc::clone(&failing.payload().dropped);
    assert!(
        catch_unwind(AssertUnwindSafe(|| ReadSnapshot::new(
            &failing,
            failing.gate()
        )))
        .is_err()
    );
    assert!(failing.gate().is_idle());
    drop(failing);
    assert_eq!(
        dropped.lock().take(),
        Some(PayloadDrop {
            native_snapshots: Some(0),
            gate_idle: Some(true),
        })
    );

    // A snapshot can be counted in a gate below its scope's gate, like a
    // partition's session, but not in a gate outside of it.
    let scope = test_scope(&db, false);
    let gate = scope.gate().child();
    watch(&scope, &gate);
    let dropped = Arc::clone(&scope.payload().dropped);
    let sibling = test_scope(&db, false);
    if cfg!(debug_assertions) {
        assert!(
            catch_unwind(AssertUnwindSafe(|| ReadSnapshot::new(
                &scope,
                sibling.gate()
            )))
            .is_err()
        );
    }

    // An owned iterator keeps the snapshot (and its lease) alive after the
    // snapshot handle itself is dropped.
    let snapshot = ReadSnapshot::new(&scope, &gate)?;
    drop(scope);
    let mut iterator = snapshot.owned_iterator(Cf::Data, ReadOptions::default());
    drop(snapshot);

    // Once sealed, the gate refuses new snapshots, and draining it waits for the
    // iterator. Another scope of the same database drains independently.
    gate.seal();
    assert!(ReadSnapshot::new(iterator.source().scope(), &gate).is_err());
    assert!(is_pending(gate.drain()));
    sibling.gate().seal();
    timeout(DEADLINE, sibling.gate().drain()).await?;

    // Draining the whole database also waits for the iterator. The iterator
    // holds the last handle to its scope.
    let mut drained = Box::pin(db.drain());
    assert!(is_pending(drained.as_mut()));
    iterator.seek(b"");
    assert_eq!(iterator.item()?, None);
    assert!(dropped.lock().is_none());

    // Dropping the iterator releases things in order: first the native snapshot,
    // then the scope, and only then the lease, which lets the drain finish.
    drop(iterator);
    let released = dropped.lock().take();
    assert_eq!(
        released,
        Some(PayloadDrop {
            native_snapshots: Some(0),
            gate_idle: Some(false),
        })
    );
    timeout(DEADLINE, drained).await?;
    let late = test_scope(&db, false);
    assert!(ReadSnapshot::new(&late, late.gate()).is_err());

    drop((late, sibling, db));
    task_center.shutdown_for_test().await;
    Ok(())
}

#[tokio::test]
async fn prepared_iteration() -> anyhow::Result<()> {
    let task_center = TaskCenterBuilder::default()
        .default_runtime_handle(tokio::runtime::Handle::current())
        .build()?
        .into_handle();
    let manager = task_center.run_sync(RocksDbManager::init);
    let tempdir = restate_test_util::tempdir()?;
    let (_, opening) = manager.open_db(spec(&tempdir.path().join("db")))?;
    let db = opening.await?;

    let raw = db.inner().as_raw_db();
    let data = db.inner().cf_handle("data").unwrap();

    // Write 100 vals
    for b in 0..100 {
        raw.put_cf(&data, [b], [b])?;
    }

    // Single threaded executor
    let executor = crate::SinglePoolExecutor::new("test", NonZeroUsize::MIN);

    let scope = test_scope(&db, false);

    // The output channel
    let (tx, mut rx) = tokio::sync::mpsc::channel(50);

    let gate = scope.gate().child();
    let iteration = scope
        .prepare_iteration(
            &gate,
            Cf::Data,
            ReadOptions::default,
            IterAction::Seek(bytes::Bytes::from_static(&[0])),
            async move |key: &[u8], value: &[u8]| -> Result<IterAction, RocksError> {
                match tx
                    .send(Ok::<_, RocksError>((key.to_vec(), value.to_vec())))
                    .await
                {
                    Ok(()) => Ok(IterAction::Next),
                    Err(_) => Ok(IterAction::Stop),
                }
            },
        )
        .with_read_perf("test");
    let driver = executor.spawn(iteration)?;

    // The iteration fills the channel without being polled. Once it's full, the
    // iteration waits without holding the executor's only thread, so other work
    // still runs on it.
    wait_until_full(&rx).await;
    timeout(DEADLINE, executor.spawn_fn("test", || ())?).await??;
    assert_eq!(rx.len(), 50);

    // Sealing refuses new work but lets the admitted scan finish normally.
    gate.seal();
    assert!(is_pending(gate.drain()));

    // Once we start consuming, the iterator should be able to complete
    for b in 0..100 {
        assert_eq!(
            timeout(DEADLINE, rx.recv()).await?.transpose()?,
            Some((vec![b], vec![b]))
        );
    }

    // Once the iterator is exhausted, the iteration completes.
    assert_matches!(
        timeout(DEADLINE, driver)
            .await?
            .map(|r| r.map(|outcome| matches!(outcome, IterationOutcome::Exhausted(_)))),
        Ok(Ok(true))
    );

    // No more items, and the sender is gone with the iteration.
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    ));
    timeout(DEADLINE, gate.drain()).await?;

    drop(data);
    drop((scope, db));
    task_center.shutdown_for_test().await;
    Ok(())
}

/// A visitor that sends each key to `tx`.
fn send_keys(tx: tokio::sync::mpsc::Sender<Vec<u8>>) -> SendKeys {
    SendKeys(tx)
}

struct SendKeys(tokio::sync::mpsc::Sender<Vec<u8>>);

impl IteratorVisitor for SendKeys {
    type Error = RocksError;

    async fn visit(&mut self, key: &[u8], _value: &[u8]) -> Result<IterAction, RocksError> {
        Ok(match self.0.send(key.to_vec()).await {
            Ok(()) => IterAction::Next,
            Err(_) => IterAction::Stop,
        })
    }
}

impl InlineVisitor for SendKeys {
    fn try_visit(&mut self, key: &[u8], _value: &[u8]) -> Option<Result<IterAction, RocksError>> {
        use tokio::sync::mpsc::error::TrySendError;
        match self.0.try_send(key.to_vec()) {
            Ok(()) => Some(Ok(IterAction::Next)),
            Err(TrySendError::Full(_)) => None,
            Err(TrySendError::Closed(_)) => Some(Ok(IterAction::Stop)),
        }
    }
}

/// Waits until the iteration has filled `rx`, so it's waiting for room.
async fn wait_until_full<T>(rx: &tokio::sync::mpsc::Receiver<T>) {
    timeout(DEADLINE, async {
        while rx.capacity() > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

/// Everything sent to `rx` so far.
fn sent<T>(rx: &mut tokio::sync::mpsc::Receiver<T>) -> Vec<T> {
    std::iter::from_fn(|| rx.try_recv().ok()).collect()
}

#[tokio::test]
async fn prepared_iteration_runs_while_cached_then_on_a_worker() -> anyhow::Result<()> {
    let tempdir = restate_test_util::tempdir()?;
    let cache = rocksdb::Cache::new_lru_cache(1 << 20);
    let db = standalone_with(spec_with(&tempdir.path().join("db"), OneRowBlocks(cache)))?;
    let keys: Vec<Vec<u8>> = (0..5).map(|b| vec![b]).collect();
    {
        // "other" stays in the memtable. "data" is flushed, into a block per row.
        let raw = db.inner().as_raw_db();
        let data = db.inner().cf_handle("data").unwrap();
        let other = db.inner().cf_handle("other").unwrap();
        for key in &keys {
            raw.put_cf(&data, key, key)?;
            raw.put_cf(&other, key, key)?;
        }
        raw.flush_cf(&data)?;
    }
    let scope = test_scope(&db, false);
    let snapshot = ReadSnapshot::new(&scope, scope.gate())?;
    let executor = crate::SinglePoolExecutor::new("test", NonZeroUsize::MIN);
    let gate = scope.gate().child();
    // A scan of `cf` that sends its keys to a channel with room for `room`.
    let scan = |cf, room| {
        let (tx, rx) = tokio::sync::mpsc::channel(room);
        let scan = snapshot.prepare_iteration(
            &gate,
            cf,
            ReadOptions::default,
            IterAction::SeekToFirst,
            send_keys(tx),
        );
        (scan, rx)
    };
    // Runs the rest of a scan on a worker, and returns the keys it sent.
    macro_rules! finish {
        ($rest:expr, $rx:expr) => {{
            // The visitor is dropped on the worker, which closes the channel.
            let rest = $rest
                .map_ok(|outcome| matches!(outcome, IterationOutcome::Exhausted(_)))
                .with_read_perf("test");
            let driver = executor.spawn_cancellable(rest)?;
            let mut keys = Vec::new();
            while let Some(key) = timeout(DEADLINE, $rx.recv()).await? {
                keys.push(key);
            }
            assert_matches!(timeout(DEADLINE, driver).await?, Ok(Ok(true)));
            keys
        }};
    }

    // Rows in memory, with room for all of them: the scan finishes on this
    // thread, and hands its visitor back.
    let (inline, mut rx) = scan(Cf::Other, 5);
    let Inline::Done(Ok(IterationOutcome::Exhausted(visitor))) = inline.call_cached()? else {
        panic!("the scan should have finished inline");
    };
    drop(visitor);
    assert_eq!(sent(&mut rx), keys);
    assert!(gate.is_idle());

    // After `max_cached_rows`, the rest goes on at the next row.
    let (inline, mut rx) = scan(Cf::Other, 5);
    let Inline::WouldBlock(rest) = inline.max_cached_rows(2).call_cached()? else {
        panic!("the scan should have stopped after two rows");
    };
    assert_eq!(sent(&mut rx), keys[..2]);
    assert_eq!(finish!(rest, rx), keys[2..]);

    // A row the visitor can't take without waiting is left to the worker: it's
    // sent once.
    let (inline, mut rx) = scan(Cf::Other, 2);
    let Inline::WouldBlock(rest) = inline.call_cached()? else {
        panic!("the scan should have stopped at the first row the visitor can't take");
    };
    assert_eq!(rx.len(), 2);
    assert_eq!(finish!(rest, rx), keys);

    // Flushed rows that aren't in the block cache: nothing is visited here.
    // The rest isn't run, as that would load the rows.
    let (inline, mut rx) = scan(Cf::Data, 5);
    assert!(matches!(inline.call_cached()?, Inline::WouldBlock(_)));
    assert_eq!(sent(&mut rx), Vec::<Vec<u8>>::new());

    // With only the first row's block loaded, the scan stops at the move to
    // the second row, which the worker repeats.
    let mut warm = snapshot.iterator(Cf::Data, ReadOptions::default());
    warm.seek_to_first();
    assert!(warm.item()?.is_some());
    drop(warm);
    let (inline, mut rx) = scan(Cf::Data, 5);
    let Inline::WouldBlock(rest) = inline.call_cached()? else {
        panic!("the scan should have stopped at the first row that isn't in memory");
    };
    assert_eq!(sent(&mut rx), keys[..1]);
    assert_eq!(finish!(rest, rx), keys[1..]);

    // The worker loaded the other rows, so now the scan finishes inline.
    let (inline, mut rx) = scan(Cf::Data, 5);
    assert!(matches!(
        inline.call_cached()?,
        Inline::Done(Ok(IterationOutcome::Exhausted(_)))
    ));
    assert_eq!(sent(&mut rx), keys);

    // Once the gate is sealed, the scan isn't admitted.
    let (inline, _rx) = scan(Cf::Other, 5);
    gate.seal();
    assert_matches!(inline.call_cached().map(drop), Err(AdmissionClosed));
    timeout(DEADLINE, gate.drain()).await?;

    drop((snapshot, scope, db));
    Ok(())
}

#[tokio::test]
async fn prepared_get_reads_from_memory_or_on_a_worker() -> anyhow::Result<()> {
    let tempdir = restate_test_util::tempdir()?;
    let cache = rocksdb::Cache::new_lru_cache(1 << 20);
    let db = standalone_with(spec_with(&tempdir.path().join("db"), OneRowBlocks(cache)))?;
    let raw = db.inner().as_raw_db();
    let other = db.inner().cf_handle("other").unwrap();
    {
        // "other" stays in the memtable. "data" is flushed, and not cached yet.
        let data = db.inner().cf_handle("data").unwrap();
        raw.put_cf(&data, [1], [10])?;
        raw.put_cf(&other, [1], [20])?;
        raw.flush_cf(&data)?;
    }
    let scope = test_scope(&db, false);
    let snapshot = ReadSnapshot::new(&scope, scope.gate())?;
    let executor = crate::SinglePoolExecutor::new("test", NonZeroUsize::MIN);
    let gate = scope.gate().child();

    // In memory: the lookup is answered on this thread, also for a missing key.
    let Inline::Done(Ok(Some(value))) =
        snapshot.prepare_get(&gate, Cf::Other, &[1]).call_cached()?
    else {
        panic!("the lookup should have been answered from memory");
    };
    assert_eq!(&*value, [20]);
    assert!(matches!(
        snapshot.prepare_get(&gate, Cf::Other, &[9]).call_cached()?,
        Inline::Done(Ok(None))
    ));
    assert!(gate.is_idle());

    // Flushed and not in the block cache: the lookup is handed back, and a
    // worker answers it.
    let Inline::WouldBlock(rest) = snapshot.prepare_get(&gate, Cf::Data, &[1]).call_cached()?
    else {
        panic!("the lookup should have needed the disk");
    };
    let read = executor.spawn_cancellable(rest.with_read_perf("test"))?;
    assert_eq!(timeout(DEADLINE, read).await???.as_deref(), Some(&[10][..]));

    // The worker's read left the value in the block cache, so the lookup is now
    // answered before `call_cached_or_spawn` returns.
    let read = snapshot
        .prepare_get(&gate, Cf::Data, &[1])
        .with_read_perf("test")
        .call_cached_or_spawn(&executor)?;
    let cached = read.now_or_never().expect("answered from memory")??;
    assert_eq!(cached.as_deref(), Some(&[10][..]));

    // A scope's lookup sees the latest data, and a snapshot's doesn't.
    raw.put_cf(&other, [2], [30])?;
    let latest = scope
        .prepare_get(&gate, Cf::Other, &[2])
        .call_cached_or_spawn(&executor)?;
    assert_eq!(
        timeout(DEADLINE, latest).await???.as_deref(),
        Some(&[30][..])
    );
    let old = snapshot
        .prepare_get(&gate, Cf::Other, &[2])
        .call_cached_or_spawn(&executor)?;
    assert!(timeout(DEADLINE, old).await???.is_none());

    // A value holds its own clone of the snapshot it was read through.
    drop((snapshot, cached));
    assert_eq!(&*value, [20]);
    drop(value);

    // Once the gate is sealed, a lookup isn't admitted.
    gate.seal();
    assert_matches!(
        scope
            .prepare_get(&gate, Cf::Other, &[1])
            .call_cached()
            .map(drop),
        Err(AdmissionClosed)
    );
    timeout(DEADLINE, gate.drain()).await?;

    drop(other);
    drop((scope, db));
    Ok(())
}

#[tokio::test]
async fn prepared_iteration_cancellation_cleans_up_before_drain() -> anyhow::Result<()> {
    let tempdir = restate_test_util::tempdir()?;
    let db = standalone(&tempdir.path().join("db"))?;
    let data = db.inner().cf_handle("data").unwrap();
    // More than one slice, including when the visitor never suspends.
    for b in 0..=u8::MAX {
        db.inner().as_raw_db().put_cf(&data, [b], [b])?;
    }
    let scope = test_scope(&db, false);
    let executor = crate::SinglePoolExecutor::new("test", NonZeroUsize::MIN);
    let gate = scope.gate().child();

    // An iteration that panics fails, and the pool keeps working.
    let iteration = scope.prepare_iteration(
        &gate,
        Cf::Data,
        ReadOptions::default,
        IterAction::SeekToFirst,
        async |key: &[u8], _value: &[u8]| -> Result<IterAction, RocksError> {
            assert_ne!(key, [5], "callback panic");
            Ok(IterAction::Next)
        },
    );
    let driver = executor.spawn(iteration)?;
    assert_matches!(
        timeout(DEADLINE, driver).await?.map(|r| r.map(drop)),
        Err(IoTaskError)
    );
    timeout(DEADLINE, executor.spawn_fn("test", || ())?).await??;

    // Dropping a cancellable iteration's result future while the callback waits for
    // room cancels it: no more items arrive, and the iterator and the callback
    // are dropped.
    let (tx, mut rx) = tokio::sync::mpsc::channel(10);
    let iteration_gate = scope.gate().child();
    let iteration = scope.prepare_iteration(
        &iteration_gate,
        Cf::Data,
        ReadOptions::default,
        IterAction::SeekToFirst,
        send_keys(tx),
    );
    let driver = executor.spawn_cancellable(iteration)?;
    wait_until_full(&rx).await;
    drop(driver);
    timeout(DEADLINE, iteration_gate.wait_idle()).await?;
    let mut received = 0;
    while rx.recv().await.is_some() {
        received += 1;
    }
    assert_eq!(received, 10);

    // A cancelled task that has not started still holds admission until cleanup.
    // Its visitor must not run, and cancellation is distinct from rejection.
    let queued_gate = scope.gate().child();
    let task = scope
        .prepare_iteration(
            &queued_gate,
            Cf::Data,
            ReadOptions::default,
            IterAction::SeekToFirst,
            async |_: &[u8], _: &[u8]| -> Result<IterAction, RocksError> {
                panic!("cancelled before starting")
            },
        )
        .map_ok(drop)
        .with_read_perf("test")
        .into_task()?;
    queued_gate.cancel();
    assert!(is_pending(queued_gate.drain()));
    assert_matches!(task.run().await, Err(IterationError::Cancelled));
    timeout(DEADLINE, queued_gate.drain()).await?;
    assert!(matches!(
        scope
            .prepare_iteration(
                &queued_gate,
                Cf::Data,
                ReadOptions::default,
                IterAction::Stop,
                send_keys(tokio::sync::mpsc::channel(1).0),
            )
            .into_task(),
        Err(AdmissionClosed)
    ));

    // A ready visitor cancels on its first row. The slice yield must observe
    // cancellation before the scan exhausts, without relying on backpressure.
    let slice_gate = scope.gate().child();
    let cancel = Arc::clone(&slice_gate);
    let iteration = scope.prepare_iteration(
        &slice_gate,
        Cf::Data,
        ReadOptions::default,
        IterAction::SeekToFirst,
        async move |key: &[u8], _: &[u8]| -> Result<IterAction, RocksError> {
            if key == [0] {
                cancel.cancel();
            }
            Ok(IterAction::Next)
        },
    );
    assert_matches!(
        timeout(DEADLINE, executor.spawn(iteration)?)
            .await?
            .map(|r| r.map(drop)),
        Ok(Err(IterationError::Cancelled))
    );
    timeout(DEADLINE, slice_gate.drain()).await?;

    // Escalation wakes a visitor blocked on capacity. The native snapshot and
    // scope are released before the operation's lease allows draining to finish.
    watch(&scope, &gate);
    let dropped = Arc::clone(&scope.payload().dropped);
    let snapshot = ReadSnapshot::new(&scope, &gate)?;
    let (tx, mut rx) = tokio::sync::mpsc::channel(10);
    let iteration = snapshot.prepare_iteration(
        &gate,
        Cf::Data,
        ReadOptions::default,
        IterAction::SeekToFirst,
        send_keys(tx),
    );
    let driver = executor.spawn(iteration)?;
    drop((snapshot, scope));
    wait_until_full(&rx).await;
    // With one worker, this runs only after the scan suspends on the full channel.
    timeout(DEADLINE, executor.spawn_fn("test", || ())?).await??;
    gate.seal();
    assert!(is_pending(gate.drain()));
    assert!(dropped.lock().is_none());
    gate.cancel();
    timeout(DEADLINE, gate.drain()).await?;
    assert_eq!(
        dropped.lock().take(),
        Some(PayloadDrop {
            native_snapshots: Some(0),
            gate_idle: Some(false),
        })
    );
    assert_eq!(rx.recv().await, Some(vec![0]));
    assert_matches!(
        timeout(DEADLINE, driver).await?.map(|r| r.map(drop)),
        Ok(Err(IterationError::Cancelled))
    );

    // The callback's pending send was dropped: only the items sent before
    // cancellation arrive.
    let mut received = 1;
    while rx.recv().await.is_some() {
        received += 1;
    }
    assert_eq!(received, 10);

    Ok(())
}
