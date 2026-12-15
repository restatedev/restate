// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::ops::RangeBounds;
use std::sync::Arc;

use restate_clock::UniqueTimestamp;
use restate_limiter::LimitKey;
use restate_partition_store::PartitionStoreManager;
use restate_rocksdb::RocksDbManager;
use restate_storage_api::Transaction;
use restate_storage_api::vqueue_table::metadata::{
    Action, MoveMetrics, Update, VQueueLink, VQueueMeta,
};
use restate_storage_api::vqueue_table::stats::EntryStatistics;
use restate_storage_api::vqueue_table::{
    EntryContext, EntryId, EntryKey, EntryKind, EntryMetadata, EntryStateRef, EntryValue, Stage,
    Status, WriteVQueueTable,
};
use restate_storage_query_api::QuerySession;
use restate_types::config::Configuration;
use restate_types::identifiers::partitioner::HashPartitioner;
use restate_types::identifiers::{PartitionId, PartitionKey};
use restate_types::partition_table::Partition;
use restate_types::sharding::KeyRange;
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::{EntryTargetRef, HandlerRef, VQueueId};
use restate_types::{LockName, Scope};

use crate::mocks::{differential_sessions, read_metric, read_rows, rows, v2_session};

#[restate_core::test]
async fn vqueue_metadata_matches_v1() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    let scope = Scope::try_non_interned("tenant").unwrap();
    let at = |offset: u64| {
        UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_010_000_000 + offset))
            .unwrap()
    };
    let metas = [
        (
            VQueueId::custom(HashPartitioner::compute_partition_key("alice"), "lock"),
            VQueueMeta::new(
                at(0),
                None,
                LimitKey::None,
                VQueueLink::Lock(LockName::parse("Cart/alice").unwrap()),
            ),
        ),
        (
            VQueueId::custom(HashPartitioner::compute_partition_key("tenant"), "service"),
            VQueueMeta::new(
                at(1),
                Some(scope),
                LimitKey::None,
                VQueueLink::Service("Checkout".into()),
            ),
        ),
        (
            VQueueId::custom(7, "unlinked"),
            VQueueMeta::new(at(2), None, LimitKey::None, VQueueLink::None),
        ),
    ];
    let mut tx = store.transaction();
    for (id, meta) in &metas {
        tx.create_vqueue(id, meta);
    }
    tx.commit().await.unwrap();
    drop(tx);

    let [old, new] = differential_sessions(&manager).await;
    let id = &metas[0].0;
    for sql in [
        "SELECT * FROM sys_vqueue_meta ORDER BY id".to_owned(),
        format!("SELECT lock_name, is_active FROM sys_vqueue_meta WHERE id = '{id}'"),
        "SELECT id, service_name FROM sys_vqueue_meta WHERE scope = 'tenant'".into(),
        "SELECT id FROM sys_vqueue_meta WHERE scope IS NULL ORDER BY id LIMIT 1 OFFSET 1".into(),
        "SELECT COUNT(*) FROM sys_vqueue_meta".into(),
    ] {
        assert_eq!(
            rows(new.as_ref(), &sql).await,
            rows(old.as_ref(), &sql).await,
            "{sql}"
        );
    }
    assert_eq!(
        rows(new.as_ref(), "SELECT COUNT(*) FROM sys_vqueue_meta").await,
        [["3"]]
    );

    // A finite set of IDs is looked up by key. The predicate still applies to
    // the fetched rows, before LIMIT, and a JOIN keeps its multiplicity.
    let [lock, service, unlinked] = metas.map(|(id, _)| id);
    let missing = VQueueId::custom(9, "missing");
    let looked_up = [
        format!(
            "SELECT id, service_name FROM sys_vqueue_meta \
             WHERE id IN ('{lock}', '{service}', '{missing}', '{service}') ORDER BY id"
        ),
        format!(
            "SELECT id FROM sys_vqueue_meta \
             WHERE id IN ('{lock}', '{service}', '{unlinked}') AND service_name = 'Checkout' LIMIT 1"
        ),
        format!(
            "SELECT id FROM sys_vqueue_meta WHERE id = '{lock}' OR id = '{unlinked}' ORDER BY id"
        ),
        format!(
            "SELECT m.id FROM sys_vqueue_meta m \
             JOIN (VALUES ('{lock}'), ('{lock}'), ('{service}')) AS v(x) ON m.id = v.x \
             WHERE m.id IN ('{lock}', '{service}') ORDER BY m.id"
        ),
    ];
    // Scanned, or with LIMIT 0 not read at all.
    let scanned = [
        format!("SELECT id FROM sys_vqueue_meta WHERE id NOT IN ('{lock}') ORDER BY id"),
        "SELECT id FROM sys_vqueue_meta WHERE scope = 'tenant'".to_owned(),
        format!("SELECT id FROM sys_vqueue_meta WHERE id IN ('{lock}') LIMIT 0"),
    ];
    for (sql, lookup) in looked_up
        .iter()
        .map(|sql| (sql, true))
        .chain(scanned.iter().map(|sql| (sql, false)))
    {
        assert_eq!(
            rows(new.as_ref(), sql).await,
            rows(old.as_ref(), sql).await,
            "{sql}"
        );
        let plan = rows(new.as_ref(), &format!("EXPLAIN {sql}"))
            .await
            .concat()
            .join("\n");
        assert_eq!(plan.contains("MultiGetExec"), lookup, "{sql}\n{plan}");
    }
    let mut counts = Vec::new();
    for sql in [&looked_up[0], &looked_up[1], &looked_up[3]] {
        counts.push(rows(new.as_ref(), sql).await.len());
    }
    assert_eq!(
        counts,
        [2, 1, 3],
        "duplicates_and_missing_ids_residual_before_limit_join_multiplicity"
    );
}

/// A virtual object's queues are found from its lock name, as its invocations
/// are from its key: with a NULL scope, under the hash of the lock name's key;
/// with a scope, under the scope's hash. The object page's two queries plan one
/// partition, and the meta read covers only that partition key, not its other
/// queues; V2 over four partitions, V2 over one, and V1 return the same rows.
/// An unrestricted scope, a NULL lock name, or one that isn't `service/key`
/// plans every partition, without error.
#[restate_core::test]
async fn lock_names_find_their_partition() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let hash = HashPartitioner::compute_partition_key;
    let at = |n: u64| {
        UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_010_000_000 + n * 1_000))
            .unwrap()
    };
    // The same queues in one store of every key, which V1 and V2 read, and
    // split over four partitions, which a second V2 session reads.
    let quarter = PartitionKey::MAX / 4 + 1;
    let split: Vec<_> = (0..4u16)
        .map(|n| {
            let start = u64::from(n) * quarter;
            let end = start.saturating_add(quarter - 1);
            let id = PartitionId::from(n + 1);
            (id, Partition::new(id, KeyRange::new(start, end)))
        })
        .collect();
    // The partitions of `keys`, as EXPLAIN lists them.
    let partitions = |keys: &[PartitionKey]| {
        let ids: Vec<_> = split
            .iter()
            .filter(|(_, partition)| keys.iter().any(|key| partition.key_range.contains(key)))
            .map(|(id, _)| *id)
            .collect();
        format!("{ids:?}")
    };
    // (scope, object key, exclusive): Counter's unscoped objects, one of them
    // with a `/` in its key, the shared handlers' queue under `k`'s partition
    // key, and two objects of the scope `tenant-a`. Each exclusive queue has
    // one inboxed entry.
    let queues: Vec<(Option<&str>, String, bool)> = ["k", "a/b"]
        .into_iter()
        .map(str::to_owned)
        .chain((0..10).map(|n| format!("o{n}")))
        .map(|key| (None, key, true))
        .chain([
            (None, "k".to_owned(), false),
            (Some("tenant-a"), "k".to_owned(), true),
            (Some("tenant-a"), "m".to_owned(), true),
        ])
        .collect();
    let mut stores = vec![
        manager
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap(),
    ];
    for (_, partition) in &split {
        stores.push(manager.open(partition, None).await.unwrap());
    }
    for store in &mut stores {
        let range = store.partition_key_range();
        let mut tx = store.transaction();
        for (n, (scope, key, exclusive)) in queues.iter().enumerate() {
            let partition_key = hash(scope.unwrap_or(key));
            if !range.contains(&partition_key) {
                continue;
            }
            let n = n as u64;
            let qid = VQueueId::custom(partition_key, format!("{scope:?}/{key}/{exclusive}"));
            let link = if *exclusive {
                VQueueLink::Lock(LockName::parse(&format!("Counter/{key}")).unwrap())
            } else {
                VQueueLink::Service("Counter".into())
            };
            let scope_name = scope.map(|scope| Scope::try_non_interned(scope).unwrap());
            let mut meta = VQueueMeta::new(at(0), scope_name, LimitKey::None, link);
            if *exclusive {
                let entry_key = EntryKey::new(
                    false,
                    at(n).to_unix_millis(),
                    n + 1,
                    EntryId::new(EntryKind::Invocation, [n as u8 + 1; 16]),
                );
                let mut stats = EntryStatistics::new(at(n), entry_key.run_at());
                stats.transitioned_at = at(20 + n);
                let metadata = EntryMetadata::default();
                tx.create_vqueue_entry_status(
                    &EntryContext {
                        qid: &qid,
                        target: &EntryTargetRef::VirtualObject {
                            scope: *scope,
                            service: "Counter",
                            key,
                            handler: HandlerRef::UserHandler("add"),
                        },
                        origin: Default::default(),
                    },
                    EntryStateRef {
                        stage: Stage::Inbox,
                        status: Status::New,
                        entry_key: &entry_key,
                        metadata: &metadata,
                        stats: &stats,
                    },
                );
                tx.put_vqueue_inbox(
                    &qid,
                    Stage::Inbox,
                    &entry_key,
                    &EntryValue {
                        status: Status::New,
                        metadata,
                        stats,
                    },
                );
                meta.apply_update(&Update::new(
                    at(n),
                    Action::Move {
                        prev_stage: None,
                        next_stage: Stage::Inbox,
                        metrics: MoveMetrics {
                            last_transition_at: at(n),
                            has_started: false,
                            first_runnable_at: at(n).to_unix_millis(),
                            scheduler_wait_stats: None,
                        },
                    },
                ));
            }
            tx.create_vqueue(&qid, &meta);
        }
        tx.commit().await.unwrap();
    }
    drop(stores);

    let [old, new] = differential_sessions(&manager).await;
    let split_session = v2_session(&manager, split.clone(), 2).await;
    // The object page's queries, of `Counter/k` unscoped or in `tenant-a`.
    let page = |scope: &str| {
        [
            format!(
                "SELECT COUNT(last_attempt_at) AS attempted_vqueue_count, \
                 MIN(CASE WHEN last_attempt_at IS NOT NULL THEN avg_inbox_duration END), \
                 MAX(CASE WHEN last_attempt_at IS NOT NULL THEN avg_inbox_duration END), \
                 SUM(num_inbox), MAX(last_enqueued_at) FROM sys_vqueue_meta \
                 WHERE service_name = 'Counter' AND lock_name = 'Counter/k' AND {scope}"
            ),
            format!(
                "SELECT MIN(v.transitioned_at) AS oldest_inboxed_at FROM sys_vqueues v \
                 WHERE v.id IN (SELECT vm.id FROM sys_vqueue_meta vm \
                 WHERE vm.service_name = 'Counter' AND vm.lock_name = 'Counter/k' \
                 AND vm.{scope} AND vm.num_inbox > 0) AND v.stage = 'inbox'"
            ),
        ]
    };
    let [unscoped_stats, unscoped_oldest] = page("scope IS NULL");
    let [scoped_stats, scoped_oldest] = page("scope = 'tenant-a'");
    let ids =
        |condition: &str| format!("SELECT id FROM sys_vqueue_meta WHERE {condition} ORDER BY id");
    let all = "[1, 2, 3, 4]".to_owned();
    let (k, tenant) = (partitions(&[hash("k")]), partitions(&[hash("tenant-a")]));
    // The oldest inboxed entry's queries, with their queues' partition key.
    let oldest = [
        (unscoped_oldest.clone(), hash("k")),
        (scoped_oldest.clone(), hash("tenant-a")),
    ];
    // (query, meta partitions planned over four, meta rows read from one, rows).
    // The oldest inboxed entry's semi-join builds on the inboxed entries' queues
    // and narrows the meta scan to them: the unscoped object's one of its two.
    let cases = [
        (unscoped_stats, k.clone(), 2, 1),
        (unscoped_oldest, k, 1, 1),
        (scoped_stats, tenant.clone(), 2, 1),
        (scoped_oldest, tenant, 2, 1),
        (ids("lock_name = 'Counter/k'"), all.clone(), 15, 2),
        (
            ids("lock_name = 'Counter' AND scope IS NULL"),
            all.clone(),
            15,
            0,
        ),
        (
            ids("lock_name IS NULL AND scope IS NULL"),
            all.clone(),
            15,
            1,
        ),
        (ids("scope IS NULL"), all, 15, 13),
        (
            ids("lock_name = 'Counter/a/b' AND scope IS NULL"),
            partitions(&[hash("a/b")]),
            1,
            1,
        ),
        (
            ids("lock_name IN ('Counter/k', 'Counter/o1') AND scope IS NULL"),
            partitions(&[hash("k"), hash("o1")]),
            3,
            2,
        ),
    ];
    for (sql, partitions, read, count) in cases {
        // Every row found its queues: no aggregate is of no rows.
        let expected = rows(old.as_ref(), &sql).await;
        assert!(
            expected.len() == count && expected.iter().all(|row| !row[row.len() - 1].is_empty()),
            "{sql}: {expected:?}"
        );
        assert_eq!(rows(new.as_ref(), &sql).await, expected, "{sql}");
        assert_eq!(rows(split_session.as_ref(), &sql).await, expected, "{sql}");
        let plan = rows(split_session.as_ref(), &format!("EXPLAIN {sql}"))
            .await
            .concat()
            .join("\n");
        let meta = plan
            .lines()
            .find(|line| line.contains("table=sys_vqueue_meta"))
            .unwrap_or_else(|| panic!("{plan}"));
        assert!(
            meta.contains(&format!("partitions={partitions},")),
            "{sql}\n{plan}"
        );
        let analyzed = rows(new.as_ref(), &format!("EXPLAIN ANALYZE {sql}"))
            .await
            .concat()
            .join("\n");
        assert_eq!(
            read_rows(&analyzed, "sys_vqueue_meta"),
            Some(read),
            "{sql}\n{analyzed}"
        );
    }
    // The inboxed entries of the queues whose partition key `keys` admits,
    // one per exclusive queue.
    let inboxed = |keys: &dyn Fn(PartitionKey) -> bool| {
        queues
            .iter()
            .filter(|(scope, object, exclusive)| *exclusive && keys(hash(scope.unwrap_or(object))))
            .count() as u64
    };
    let same_partition = |key: PartitionKey| {
        let (_, partition) = split
            .iter()
            .find(|(_, partition)| partition.key_range.contains(&key))
            .unwrap();
        move |other: PartitionKey| partition.key_range.contains(&other)
    };
    // Whether the plan of `sql` narrows `table`'s read to `key` (`join_keys`),
    // and whether it narrows any read.
    let narrowed = async |session: &Arc<dyn QuerySession>, sql: &str, table: &str, key| {
        let plan = rows(session.as_ref(), &format!("EXPLAIN {sql}"))
            .await
            .concat()
            .join("\n");
        let keys = format!("join_keys=[{key}]");
        let narrowed = plan
            .lines()
            .any(|line| line.contains(&format!("table={table}")) && line.contains(&keys));
        (narrowed, plan.contains("join_keys=["))
    };
    // The semi-join of the oldest inboxed entry reads entries only where its
    // queues are: in their partition, the inboxed entries of their partition
    // key, one per object's queue, rather than every partition's, or every
    // inboxed entry of the partition.
    for (sql, key) in oldest {
        let plan = rows(split_session.as_ref(), &format!("EXPLAIN {sql}"))
            .await
            .concat()
            .join("\n");
        let entries = plan
            .lines()
            .find(|line| line.contains("table=sys_vqueue_entry_status"))
            .unwrap_or_else(|| panic!("{plan}"));
        assert!(
            entries.contains(&format!("partitions={},", partitions(&[key])))
                && entries.contains(&format!("join_keys=[{key}]")),
            "{sql}\n{plan}"
        );
        let read = inboxed(&|other| other == key);
        assert!(read < inboxed(&same_partition(key)), "{sql}");
        let analyzed = rows(split_session.as_ref(), &format!("EXPLAIN ANALYZE {sql}"))
            .await
            .concat()
            .join("\n");
        for metric in ["read_rows", "stage_keys_visited"] {
            assert_eq!(
                read_metric(&analyzed, "sys_vqueue_entry_status", metric),
                Some(read),
                "{sql}\n{analyzed}"
            );
        }
    }

    // A JOIN's input reads only the partition keys its other input's scans
    // allow, with dynamic filters off or on, over one partition or four, at
    // parallelism 1 or 2: the object page's entries, of its queues' metadata
    // under their own LIMIT, read only the scope's key, fewer than its
    // partition's. A scan whose predicate allows every key narrows nothing,
    // nor is an input beneath a limit narrowed: which rows the limit keeps
    // would change. Dynamic filters only ever read fewer rows: how many
    // depends on when the JOIN publishes them.
    let tenant = hash("tenant-a");
    let page = |condition: &str| {
        format!(
            "SELECT v.vqueue_id, v.entry_id, v.next_at FROM sys_vqueue_entry_status v \
             WHERE v.vqueue_id IN (SELECT vm.id FROM sys_vqueue_meta vm \
             WHERE {condition} vm.num_inbox > 0 LIMIT 250) AND v.stage = 'inbox' \
             ORDER BY v.next_at ASC NULLS LAST LIMIT 26"
        )
    };
    let bound = "SELECT m.id FROM sys_vqueue_meta m WHERE m.scope = 'tenant-a' AND m.id IN \
        (SELECT v.vqueue_id FROM sys_vqueue_entry_status v WHERE v.stage = 'inbox' \
        ORDER BY v.partition_key, v.vqueue_id LIMIT 1)";
    let lookup = "SELECT m.id FROM sys_vqueue_meta m WHERE m.id IN (SELECT vqueue_id \
        FROM sys_vqueue_entry_status WHERE scope = 'tenant-a' AND stage = 'inbox' \
        ORDER BY vqueue_id LIMIT 1)";
    let scoped = inboxed(&|key| key == tenant);
    assert!(scoped < inboxed(&same_partition(tenant)));
    // (query, rows, the narrowed table and its reads without dynamic filters:
    // rows, and stage keys of an index read)
    let cases = [
        (
            page("vm.scope = 'tenant-a' AND"),
            scoped,
            Some(("sys_vqueue_entry_status", scoped, Some(scoped))),
        ),
        (page(""), inboxed(&|_| true), None),
        (bound.to_owned(), 0, None),
        (lookup.to_owned(), 1, Some(("sys_vqueue_meta", 2, None))),
    ];
    let serial = v2_session(&manager, split.clone(), 1).await;
    let mut config = Configuration::pinned().as_ref().clone();
    for disabled in [true, false] {
        config.admin.query_engine.disable_dynamic_filters = disabled;
        Configuration::set(config.clone());
        for (sql, count, expected_reads) in &cases {
            let expected = rows(old.as_ref(), sql).await;
            assert_eq!(expected.len() as u64, *count, "{sql}: {expected:?}");
            for session in [&new, &split_session, &serial] {
                assert_eq!(rows(session.as_ref(), sql).await, expected, "{sql}");
                let Some((table, read, stage_keys)) = expected_reads else {
                    assert!(!narrowed(session, sql, "", tenant).await.1, "{sql}");
                    continue;
                };
                assert_eq!(
                    narrowed(session, sql, table, tenant).await,
                    (true, true),
                    "{sql}"
                );
                let analyzed = rows(session.as_ref(), &format!("EXPLAIN ANALYZE {sql}"))
                    .await
                    .concat()
                    .join("\n");
                for (metric, expected) in [
                    ("read_rows", Some(*read)),
                    ("stage_keys_visited", *stage_keys),
                ] {
                    let actual = read_metric(&analyzed, table, metric);
                    assert!(
                        actual == expected
                            || !disabled && actual.zip(expected).is_some_and(|(a, e)| a < e),
                        "{sql}: {metric}\n{analyzed}"
                    );
                }
            }
        }
    }
}
