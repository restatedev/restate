// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::str::FromStr;

use rocksdb::ReadOptions;
use tokio_util::sync::CancellationToken;

use restate_clock::UniqueTimestamp;
use restate_clock::time::MillisSinceEpoch;
use restate_rocksdb::RocksDbManager;
use restate_storage_api::Transaction;
use restate_storage_api::vqueue_table::stats::EntryStatistics;
use restate_storage_api::vqueue_table::{
    EntryDeployment, EntryKey, EntryMetadata, EntryOrigin, EntryValue, ReadVQueueTable, Stage,
    Status, StoredEntryRef, WriteVQueueTable,
};
use restate_storage_query_api::selection::ValuePredicate;
use restate_types::config::Configuration;
use restate_types::identifiers::PartitionId;
use restate_types::partitions::Partition;
use restate_types::sharding::KeyRange;
use restate_types::vqueues::{
    EffectiveStatus, EntryId, EntryKind, EntryTargetRef, HandlerRef, VQueueId,
};
use restate_util_string::ReString;

use crate::index::SecondaryIndexKey;
use crate::keys::header::IndexScope;
use crate::keys::{IndexKeyPrefix, KeyKind};
use crate::registry::records::get_registry;
use crate::registry::{IndexDefinition, IndexStatus};
use crate::stats::aggregated::backfill::tests::seed;
use crate::walk::engine;
use crate::{PartitionStore, PartitionStoreManager};

use super::*;

/// Opens as a partition does, then runs the walks the open started to their
/// ends, as the background driver does in time.
async fn open(store: &mut PartitionStore, config: &Configuration) {
    store.mark_fully_migrated_to_vqueues().await;
    store
        .verify_and_run_migrations(CancellationToken::new(), config)
        .await
        .unwrap();
    engine::run_all(store, 3).await.unwrap();
}

/// The maintained index of `entry_by_created/1`, which holds every entry: its
/// ID and status.
fn index(store: &PartitionStore) -> Option<(u32, IndexStatus)> {
    get_registry(store.partition_db())
        .unwrap()
        .unwrap_or_default()
        .maintained(ENTRY_BY_CREATED.name)
        .map(|index| (index.id, index.state))
}

/// The keys of every secondary index in this partition's store.
fn index_keys(store: &PartitionStore) -> Vec<Vec<u8>> {
    index_entries(store)
        .into_iter()
        .map(|(key, _)| key)
        .collect()
}

/// An index key and its value.
type Entry = (Vec<u8>, Vec<u8>);

/// The keys and values of every secondary index in this partition's store.
fn index_entries(store: &PartitionStore) -> Vec<Entry> {
    entries_of_kind(store, KeyKind::SecondaryIndex)
}

/// The keys and values of `kind` in this partition's store, in storage order.
fn entries_of_kind(store: &PartitionStore, kind: KeyKind) -> Vec<Entry> {
    let db = store.partition_db();
    let mut options = ReadOptions::default();
    options.set_total_order_seek(true);
    options.set_iterate_range(rocksdb::PrefixRange(kind.as_bytes()));
    let mut it = db
        .rocksdb()
        .inner()
        .as_raw_db()
        .raw_iterator_cf_opt(db.cf_handle(), options);
    it.seek_to_first();
    let mut entries = Vec::new();
    while let Some(key) = it.key() {
        entries.push((key.to_vec(), it.value().unwrap().to_vec()));
        it.next();
    }
    it.status().unwrap();
    entries
}

/// The entry indexes' keys without their index header, with their values, by
/// definition: comparable across replicas whatever partition and index IDs they
/// have.
fn payloads(store: &PartitionStore) -> Vec<(&'static str, Vec<Entry>)> {
    let registry = get_registry(store.partition_db())
        .unwrap()
        .unwrap_or_default();
    ENTRY_INDEXES
        .definitions
        .iter()
        .map(|definition| {
            let keys = registry
                .maintained(definition.name)
                .map_or_else(Vec::new, |index| {
                    entries_of(store, index.id)
                        .into_iter()
                        .map(|(key, value)| {
                            (key[IndexKeyPrefix::SERIALIZED_LENGTH..].to_vec(), value)
                        })
                        .collect()
                });
            (definition.name, keys)
        })
        .collect()
}

/// How many keys each entry index holds, by definition.
fn counts(store: &PartitionStore) -> Vec<(&'static str, usize)> {
    payloads(store)
        .into_iter()
        .map(|(name, keys)| (name, keys.len()))
        .collect()
}

fn tracking() -> Configuration {
    let mut config = Configuration::default();
    config.common.experimental.set_indexes(true);
    config
}

/// `entry_by_created/1` keys every entry by creation hour, newest first, then
/// service and newest created first, each with its fixed fields as the value:
/// handler, scope, service key, caller service and limit key, as the write
/// passed them. Stage and status changes don't write the index; deleting the
/// entry removes its key.
#[restate_core::test]
async fn keys_order_entries_and_change_only_on_create_and_delete() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    // An empty partition has nothing to backfill: the index is Complete at once.
    open(&mut store, &tracking()).await;
    let (id, status) = index(&store).unwrap();
    assert_eq!(status, IndexStatus::Complete);

    let qid = VQueueId::custom(7, "q");
    let call = EntryTargetRef::Service {
        scope: None,
        service: "Utils",
        handler: "call",
    };
    let run = EntryTargetRef::Service {
        scope: Some("tenant-a"),
        service: "Utils",
        handler: "run",
    };
    let mutation = EntryTargetRef::VirtualObject {
        scope: None,
        service: "Utils",
        key: "k",
        handler: HandlerRef::StateMutation,
    };
    let other = EntryTargetRef::Service {
        scope: None,
        service: "Other",
        handler: "call",
    };
    // (target, kind, id byte, created at)
    let entries = [
        (&call, EntryKind::Invocation, 1, 1_000),
        (&call, EntryKind::Invocation, 2, 3_000),
        (&run, EntryKind::Invocation, 3, 2_000),
        (&mutation, EntryKind::StateMutation, 4, 500),
        // Two hours later than the others.
        (&other, EntryKind::Invocation, 5, 7_209_000),
    ]
    .map(|(target, kind, byte, created)| {
        let created = UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(
            1_744_010_000_000 + created,
        ))
        .unwrap();
        let key = EntryKey::new(
            false,
            created.to_unix_millis(),
            u64::from(byte),
            EntryId::new(kind, [byte; 16]),
        );
        (target, key, EntryStatistics::new(created, key.run_at()))
    });
    // How each was invoked: `run` by the service `Edge` with a two-level limit
    // key, `other` from outside with a one-level one; the others, and the
    // state mutation, without either.
    let (two_levels, one_level) = (
        LimitKey::<ReString>::from_str("tenant-a/eu").unwrap(),
        LimitKey::<ReString>::from_str("tenant-b").unwrap(),
    );
    let origins = [
        EntryOrigin::default(),
        EntryOrigin::default(),
        EntryOrigin {
            invoked_by_service: Some("Edge"),
            limit_key: &two_levels,
        },
        EntryOrigin::default(),
        EntryOrigin {
            invoked_by_service: None,
            limit_key: &one_level,
        },
    ];
    let mut tx = store.transaction();
    for ((target, key, stats), origin) in entries.iter().zip(origins) {
        tx.create_vqueue_entry_status(
            &EntryContext {
                qid: &qid,
                target,
                origin,
            },
            EntryStateRef {
                stage: Stage::Inbox,
                status: Status::New,
                entry_key: key,
                metadata: &EntryMetadata::default(),
                stats,
            },
        );
    }
    tx.commit().await.unwrap();

    let created_id = id;
    let expected_created = |order: &[usize]| {
        order
            .iter()
            .map(|&i| {
                let (target, key, stats) = &entries[i];
                let mut bytes = Vec::new();
                EntryByCreatedKey::borrowed(
                    Reverse(hour_bucket(stats.created_at)),
                    target.service(),
                    Reverse(stats.created_at),
                    key.to_canonical_entry_id(qid.partition_key()),
                )
                .encode_key(
                    IndexScope {
                        partition: PartitionId::MIN,
                        index: created_id,
                    },
                    &mut bytes,
                );
                let origin = origins[i];
                let value = [
                    target.handler(),
                    target.scope(),
                    service_key(target),
                    origin.invoked_by_service,
                    limit_key_text(origin.limit_key).as_deref(),
                ]
                .map(|field| field.map(str::to_owned));
                (bytes, value)
            })
            .collect::<Vec<_>>()
    };
    let created_entries = |store: &PartitionStore| {
        entries_of(store, created_id)
            .into_iter()
            .map(|(key, value)| {
                let value = EntryByCreatedValueRef::decode(&value).unwrap();
                let value = [
                    value.handler,
                    value.scope,
                    value.service_key,
                    value.invoked_by_service,
                    value.limit_key,
                ]
                .map(|field| field.map(str::to_owned));
                (key, value)
            })
            .collect::<Vec<_>>()
    };
    // The entry two hours later leads; the others share an hour and one
    // service, newest first, with the state mutation's handler NULL and its
    // object's key, and the scoped target's scope and origin in the value.
    assert_eq!(created_entries(&store), expected_created(&[4, 1, 2, 0, 3]));
    assert_eq!(
        created_entries(&store)[2].1,
        [
            Some("run"),
            Some("tenant-a"),
            None,
            Some("Edge"),
            Some("tenant-a/eu")
        ]
        .map(|field| field.map(str::to_owned))
    );
    assert_eq!(
        (
            created_entries(&store)[0].1[4].as_deref(),
            created_entries(&store)[4].1[2].as_deref()
        ),
        (Some("tenant-b"), Some("k"))
    );

    // Running an entry changes its stage, status and transition time, not its key.
    let mut tx = store.transaction();
    let (target, key, stats) = &entries[0];
    let mut moved = stats.clone();
    moved.transitioned_at =
        UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_020_000_000)).unwrap();
    let header = tx
        .get_vqueue_entry_status(&key.entry_id().to_base_id(qid.partition_key()))
        .await
        .unwrap()
        .unwrap();
    tx.update_vqueue_entry_status(
        &EntryContext {
            qid: &qid,
            target,
            origin: Default::default(),
        },
        StoredEntryRef::from_header(&header),
        EntryStateRef {
            stage: Stage::Running,
            status: Status::Started,
            entry_key: key,
            metadata: &EntryMetadata::default(),
            stats: &moved,
        },
    );
    tx.commit().await.unwrap();
    assert_eq!(created_entries(&store), expected_created(&[4, 1, 2, 0, 3]));

    // Deleting an entry removes exactly its key.
    let mut tx = store.transaction();
    let (target, key, _) = &entries[1];
    let header = tx
        .get_vqueue_entry_status(&key.entry_id().to_base_id(qid.partition_key()))
        .await
        .unwrap()
        .unwrap();
    tx.delete_vqueue_entry_status(
        &EntryContext {
            qid: &qid,
            target,
            origin: Default::default(),
        },
        StoredEntryRef::from_header(&header),
    );
    tx.commit().await.unwrap();
    assert_eq!(created_entries(&store), expected_created(&[4, 2, 0, 3]));
}

/// Backfilling existing entries gives the same keys as maintaining the indexes
/// from the start: invocations through their invocation status, state
/// mutations through their input. A reset deletes the keys; tracking again
/// rebuilds them under new IDs. Values are compared too, the origins the write
/// path was given against those the backfill reads from the statuses.
#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfill_matches_live_maintenance_and_rebuilds_after_reset() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    let mut reference = manager
        .open(&Partition::new(PartitionId::from(2), KeyRange::FULL), None)
        .await
        .unwrap();

    // The reference indexes from the start; the store only after the entries exist.
    open(&mut store, &Configuration::default()).await;
    open(&mut reference, &tracking()).await;
    seed(&mut store).await;
    seed(&mut reference).await;
    unusual(&mut store).await;
    unusual(&mut reference).await;
    assert_eq!(index(&store), None);
    assert!(index_keys(&store).is_empty());

    let mut config = tracking();
    open(&mut store, &config).await;
    let (built, status) = index(&store).unwrap();
    assert_eq!(status, IndexStatus::Complete);
    // 48 invocations and a state mutation on each of three partition keys, and
    // the two unusual entries: every one in the creation index, all but the one
    // in an unknown stage in the two status indexes.
    let [created, status_created, status_transitioned] = <[_; 3]>::try_from(counts(&reference))
        .unwrap()
        .map(|(_, count)| count);
    assert_eq!(
        (created, status_created, status_transitioned),
        (149, 148, 148)
    );
    assert_eq!(payloads(&store), payloads(&reference));
    // The values compared hold every field: the backfill read each origin from
    // its invocation's status as the write path was given it, and each state
    // mutation's key from its input.
    let (_, created) = &payloads(&reference)[0];
    let values: Vec<_> = created
        .iter()
        .map(|(_, value)| EntryByCreatedValueRef::decode(value).unwrap())
        .collect();
    let count = |field: for<'a> fn(&'a EntryByCreatedValueRef<'a>) -> Option<&'a str>,
                 expected: &str| {
        values
            .iter()
            .filter(|value| field(value) == Some(expected))
            .count()
    };
    assert_eq!(
        [
            count(|value| value.invoked_by_service, "Edge"),
            count(|value| value.limit_key, "tenant/eu"),
            count(|value| value.limit_key, "tenant"),
            count(|value| value.service_key, "shared"),
            count(|value| value.service_key, "key"),
        ],
        // Of 48 invocations per partition key, those `i % 3 == 0`, `i % 5 == 0`
        // and `i % 5 == 1`; the objects `shared`, with the state mutation, and
        // the workflows `key`.
        [16 * 3, 9 * 3, 10 * 3, 13 * 3, 12 * 3]
    );

    // Turning indexes off deletes the keys and the maintained index.
    config.common.experimental.set_indexes(false);
    open(&mut store, &config).await;
    assert_eq!(index(&store), None);
    assert!(index_keys(&store).is_empty());

    // Turning them on again rebuilds the same keys under a new ID.
    config.common.experimental.set_indexes(true);
    open(&mut store, &config).await;
    let (rebuilt, status) = index(&store).unwrap();
    assert_eq!(status, IndexStatus::Complete);
    assert!(rebuilt > built);
    assert_eq!(payloads(&store), payloads(&reference));
}

/// Two entries the shared seed lacks, with resolvable invocations: one Finished
/// with a status that isn't an outcome, and one in a stage this binary doesn't
/// know.
async fn unusual(store: &mut PartitionStore) {
    use restate_storage_api::invocation_status_table::{
        InFlightInvocationMetadata, InvocationStatus, WriteInvocationStatusTable,
    };
    use restate_types::identifiers::{InvocationId, InvocationUuid};
    use restate_types::invocation::InvocationTarget;
    use restate_types::vqueues::EntryTargetExt;

    let qid = VQueueId::custom(13, "unusual");
    let mut tx = store.transaction();
    for (byte, stage, status) in [
        (1u8, Stage::Finished, Status::Started),
        (2, Stage::Unknown, Status::New),
    ] {
        let id = InvocationId::from_parts(13, InvocationUuid::from_bytes([byte; 16]));
        let target = InvocationTarget::service("unusual", "run");
        let mut metadata = InFlightInvocationMetadata::mock_with_vqueue(13);
        metadata.vqueue_id = Some(qid.clone());
        metadata.invocation_target = target.clone();
        tx.put_invocation_status(&id, &InvocationStatus::Invoked(metadata))
            .unwrap();
        let created = UniqueTimestamp::try_from_parts(200, u16::from(byte).into()).unwrap();
        let key = EntryKey::new(
            false,
            created.to_unix_millis(),
            u64::from(byte),
            EntryId::from(id),
        );
        tx.create_vqueue_entry_status(
            &EntryContext {
                qid: &qid,
                target: &target.entry_target_ref(),
                origin: Default::default(),
            },
            EntryStateRef {
                stage,
                status,
                entry_key: &key,
                metadata: &EntryMetadata::default(),
                stats: &EntryStatistics::new(created, key.run_at()),
            },
        );
    }
    tx.commit().await.unwrap();
}

/// The ID of the maintained index of `definition`.
fn maintained(store: &PartitionStore, definition: &IndexDefinition) -> u32 {
    get_registry(store.partition_db())
        .unwrap()
        .unwrap()
        .maintained(definition.name)
        .unwrap()
        .id
}

/// The keys of index `id`, in storage order.
fn keys_of(store: &PartitionStore, id: u32) -> Vec<Vec<u8>> {
    entries_of(store, id)
        .into_iter()
        .map(|(key, _)| key)
        .collect()
}

/// The keys of index `id` with their values, in storage order.
fn entries_of(store: &PartitionStore, id: u32) -> Vec<Entry> {
    index_entries(store)
        .into_iter()
        .filter(|(key, _)| IndexKeyPrefix::decode_prefix(key).unwrap().0.index_id_raw() == id)
        .collect()
}

/// The indexes keyed by stage and status key each entry as its stored state
/// says: entries in every known stage by stage, status, hour and service,
/// newest first, once by creation and once by transition, with the handler and
/// scope as the value. A move between
/// stages, or a new status, moves or removes the key once; an entry in an
/// unknown stage has no key in any of them, and leaving or entering an unknown
/// stage adds or removes its keys once.
#[restate_core::test]
async fn stage_and_status_keys_follow_each_entry() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    open(&mut store, &tracking()).await;
    let [all, status_created, status_transitioned] = [
        &ENTRY_BY_CREATED,
        &ENTRY_BY_STATUS_CREATED,
        &ENTRY_BY_STATUS_TRANSITIONED,
    ]
    .map(|definition| maintained(&store, definition));

    let qid = VQueueId::custom(7, "q");
    let call = EntryTargetRef::Service {
        scope: None,
        service: "Utils",
        handler: "call",
    };
    let run = EntryTargetRef::Service {
        scope: Some("tenant-a"),
        service: "Utils",
        handler: "run",
    };
    let mutation = EntryTargetRef::VirtualObject {
        scope: None,
        service: "Utils",
        key: "k",
        handler: HandlerRef::StateMutation,
    };
    let other = EntryTargetRef::Service {
        scope: None,
        service: "Other",
        handler: "call",
    };
    let at = |millis: u64| {
        UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_010_000_000 + millis))
            .unwrap()
    };
    // (target, kind, id byte, created at, stage, status, transitioned at)
    let entries = [
        (
            &call,
            EntryKind::Invocation,
            1,
            1_000,
            Stage::Inbox,
            Status::New,
            1_000,
        ),
        (
            &call,
            EntryKind::Invocation,
            2,
            3_000,
            Stage::Running,
            Status::Started,
            3_500,
        ),
        (
            &run,
            EntryKind::Invocation,
            3,
            2_000,
            Stage::Suspended,
            Status::Started,
            2_500,
        ),
        (
            &mutation,
            EntryKind::StateMutation,
            4,
            500,
            Stage::Paused,
            Status::New,
            600,
        ),
        // Finished two hours after it was created.
        (
            &other,
            EntryKind::Invocation,
            5,
            9_000,
            Stage::Finished,
            Status::Succeeded,
            7_300_000,
        ),
        // A Finished entry with a status that isn't an outcome still belongs.
        (
            &call,
            EntryKind::Invocation,
            6,
            4_000,
            Stage::Finished,
            Status::Started,
            8_000,
        ),
        (
            &run,
            EntryKind::Invocation,
            7,
            5_000,
            Stage::Unknown,
            Status::New,
            5_000,
        ),
        // Created and finished two hours later than the others.
        (
            &call,
            EntryKind::Invocation,
            8,
            7_209_000,
            Stage::Finished,
            Status::Succeeded,
            7_210_000,
        ),
    ]
    .map(
        |(target, kind, byte, created, stage, status, transitioned)| {
            let key = EntryKey::new(
                false,
                at(created).to_unix_millis(),
                u64::from(byte),
                EntryId::new(kind, [byte; 16]),
            );
            let mut stats = EntryStatistics::new(at(created), key.run_at());
            stats.transitioned_at = at(transitioned);
            (target, key, stats, stage, status)
        },
    );
    let mut tx = store.transaction();
    for (target, key, stats, stage, status) in &entries {
        tx.create_vqueue_entry_status(
            &EntryContext {
                qid: &qid,
                target,
                origin: Default::default(),
            },
            EntryStateRef {
                stage: *stage,
                status: *status,
                entry_key: key,
                metadata: &EntryMetadata::default(),
                stats,
            },
        );
    }
    tx.commit().await.unwrap();

    let canonical = |i: usize| entries[i].1.to_canonical_entry_id(qid.partition_key());
    // The status indexes' entries: the key, then the target's handler and scope,
    // and in the transition index the creation time.
    let status_entry = |index: u32, key: &dyn Fn(&mut Vec<u8>, IndexScope), i: usize| {
        let target = entries[i].0;
        let (mut bytes, mut value) = (Vec::new(), Vec::new());
        key(
            &mut bytes,
            IndexScope {
                partition: PartitionId::MIN,
                index,
            },
        );
        if index == status_created {
            EntryTargetValueRef {
                handler: target.handler(),
                scope: target.scope(),
            }
            .encode(&mut value);
        } else {
            EntryByStatusTransitionedValueRef {
                handler: target.handler(),
                scope: target.scope(),
                created_at: entries[i].2.created_at,
            }
            .encode(&mut value);
        }
        (bytes, value)
    };
    let by_created = |stage: Stage, status: Status, i: usize| {
        let created_at = entries[i].2.created_at;
        let key = |bytes: &mut Vec<u8>, scope| {
            EntryByStatusCreatedKey::borrowed(
                stage,
                status,
                Reverse(hour_bucket(created_at)),
                entries[i].0.service(),
                Reverse(created_at),
                canonical(i),
            )
            .encode_key(scope, bytes)
        };
        status_entry(status_created, &key, i)
    };
    let by_transitioned = |stage: Stage, status: Status, i: usize, transitioned: u64| {
        let key = |bytes: &mut Vec<u8>, scope| {
            EntryByStatusTransitionedKey::borrowed(
                stage,
                status,
                Reverse(hour_bucket(at(transitioned))),
                entries[i].0.service(),
                Reverse(at(transitioned)),
                canonical(i),
            )
            .encode_key(scope, bytes)
        };
        status_entry(status_transitioned, &key, i)
    };
    assert_eq!(
        keys_of(&store, all).len(),
        8,
        "every entry is in the creation index"
    );
    // Stages in rank order, then statuses in codec order, then hours newest
    // first, then services. Among the succeeded: by creation, the entry created
    // two hours later leads; by transition both finished in that hour, so
    // "Other" sorts first. No key for the entry in an unknown stage.
    assert_eq!(
        entries_of(&store, status_created),
        [
            by_created(Stage::Finished, Status::Started, 5),
            by_created(Stage::Finished, Status::Succeeded, 7),
            by_created(Stage::Finished, Status::Succeeded, 4),
            by_created(Stage::Inbox, Status::New, 0),
            by_created(Stage::Paused, Status::New, 3),
            by_created(Stage::Running, Status::Started, 1),
            by_created(Stage::Suspended, Status::Started, 2),
        ]
    );
    assert_eq!(
        entries_of(&store, status_transitioned),
        [
            by_transitioned(Stage::Finished, Status::Started, 5, 8_000),
            by_transitioned(Stage::Finished, Status::Succeeded, 4, 7_300_000),
            by_transitioned(Stage::Finished, Status::Succeeded, 7, 7_210_000),
            by_transitioned(Stage::Inbox, Status::New, 0, 1_000),
            by_transitioned(Stage::Paused, Status::New, 3, 600),
            by_transitioned(Stage::Running, Status::Started, 1, 3_500),
            by_transitioned(Stage::Suspended, Status::Started, 2, 2_500),
        ]
    );

    // Moves: Inbox → Running, Running → Finished (killed), Unknown → Inbox,
    // Suspended → Unknown, and a new status in the same stage, Paused. Then the
    // Finished "other" entry is deleted.
    let moves = [
        (0, Stage::Running, Status::Started, 1_100),
        (1, Stage::Finished, Status::Killed, 7_000),
        (6, Stage::Inbox, Status::New, 5_100),
        (2, Stage::Unknown, Status::New, 2_600),
        (3, Stage::Paused, Status::BackingOff, 600),
    ];
    let mut tx = store.transaction();
    for (i, stage, status, transitioned) in moves {
        let (target, key, stats, ..) = &entries[i];
        let header = tx
            .get_vqueue_entry_status(&key.entry_id().to_base_id(qid.partition_key()))
            .await
            .unwrap()
            .unwrap();
        let mut moved = stats.clone();
        moved.transitioned_at = at(transitioned);
        tx.update_vqueue_entry_status(
            &EntryContext {
                qid: &qid,
                target,
                origin: Default::default(),
            },
            StoredEntryRef::from_header(&header),
            EntryStateRef {
                stage,
                status,
                entry_key: key,
                metadata: &EntryMetadata::default(),
                stats: &moved,
            },
        );
    }
    let (target, key, ..) = &entries[4];
    let header = tx
        .get_vqueue_entry_status(&key.entry_id().to_base_id(qid.partition_key()))
        .await
        .unwrap()
        .unwrap();
    tx.delete_vqueue_entry_status(
        &EntryContext {
            qid: &qid,
            target,
            origin: Default::default(),
        },
        StoredEntryRef::from_header(&header),
    );
    tx.commit().await.unwrap();

    assert_eq!(keys_of(&store, all).len(), 7);
    assert_eq!(
        entries_of(&store, status_created),
        [
            by_created(Stage::Finished, Status::Killed, 1),
            by_created(Stage::Finished, Status::Started, 5),
            by_created(Stage::Finished, Status::Succeeded, 7),
            by_created(Stage::Inbox, Status::New, 6),
            by_created(Stage::Paused, Status::BackingOff, 3),
            by_created(Stage::Running, Status::Started, 0),
        ]
    );
    assert_eq!(
        entries_of(&store, status_transitioned),
        [
            by_transitioned(Stage::Finished, Status::Killed, 1, 7_000),
            by_transitioned(Stage::Finished, Status::Started, 5, 8_000),
            by_transitioned(Stage::Finished, Status::Succeeded, 7, 7_210_000),
            by_transitioned(Stage::Inbox, Status::New, 6, 5_100),
            by_transitioned(Stage::Paused, Status::BackingOff, 3, 600),
            by_transitioned(Stage::Running, Status::Started, 0, 1_100),
        ]
    );

    // A lane's selection holds only its own stage and status, whatever the
    // query selects, nothing included: read as one run per stage and status,
    // each lane is one run of its own keys.
    use crate::ordered_runs::{OrderedRunsDiscovery, OrderedRunsLimits};
    use restate_storage_query_api::scan::{CursorStep, ReadDirection};

    let (snapshot, _closed) = store.query_read(CancellationToken::new()).unwrap();
    for (stage, status, expected) in [
        (Stage::Running, Status::Started, 1),
        (Stage::Finished, Status::Killed, 1),
        (Stage::Suspended, Status::Started, 0),
    ] {
        let lane =
            EntryByStatusCreatedKey::prepare_lanes(&Selection::All, &[stage], &[status]).unwrap();
        let OrderedRunsDiscovery::Ready(mut runs) = snapshot
            .ordered_runs::<EntryByStatusCreated>(
                std::sync::Arc::new(lane),
                2,
                ReadDirection::Forward,
                OrderedRunsLimits {
                    max_runs: 8,
                    max_discovery_keys: 1_000,
                    buffer: std::num::NonZeroUsize::new(4).unwrap(),
                    step_budget: std::num::NonZeroUsize::new(64).unwrap(),
                    bucket_fields: 0,
                },
                Box::new(()),
            )
            .unwrap()
        else {
            panic!("one lane is one run");
        };
        let mut read = Vec::new();
        while runs.advance().unwrap() != CursorStep::Done {
            if let Ok((key, _)) = runs.current() {
                let key = key.decode_all().unwrap();
                read.push((key.stage, key.status));
            }
        }
        assert_eq!(
            read,
            vec![(stage, status); expected],
            "{stage:?} {status:?}"
        );
    }
}

/// The status indexes' stages and statuses are listed in their codecs' byte
/// order, every stage they hold and every status. An invocation query reads
/// the lanes its entries can be in: each public status the pairs whose
/// effective status tells it, plus the pairs no code path writes that may show
/// it as their stored status; failed ones Finished in any stored status but
/// Succeeded. Its entry's stage and effective status select the lanes they
/// select for an entry. Conditions intersect, alternatives unite, ranges and
/// unknown values don't widen past what they can match.
#[test]
fn invocation_conditions_select_the_lanes_their_entries_can_be_in() {
    use restate_storage_query_api::tables::index::EntryByStatusCreatedClause::{
        CompletionResult, Status as Public,
    };
    use strum::VariantArray;

    use crate::keys::FieldCodec;

    let encoded = |encode: &dyn Fn(&mut Vec<u8>)| {
        let mut bytes = Vec::new();
        encode(&mut bytes);
        bytes
    };
    let stages = KEYED_STAGES.map(|stage| encoded(&|b| StageRankCodec::encode_ref(&stage, b)));
    assert!(stages.is_sorted_by(|a, b| a < b));
    assert_eq!(
        KEYED_STAGES.len(),
        Stage::VARIANTS
            .iter()
            .filter(|stage| status_indexes_hold(**stage))
            .count()
    );
    let statuses = KEYED_STATUSES.map(|status| encoded(&|b| StatusCodec::encode_ref(&status, b)));
    assert!(statuses.is_sorted_by(|a, b| a < b));
    assert_eq!(KEYED_STATUSES.len(), Status::VARIANTS.len());

    let lanes = |selection: Selection<InvocationsByStatus>| {
        EntryByStatusCreatedKey::lanes(&[selection]).collect::<Vec<_>>()
    };
    let public = |values: &[&str]| {
        Public(ValuePredicate::In(
            values.iter().copied().map(ReString::from).collect(),
        ))
    };
    let result =
        |value: Option<&str>| CompletionResult(ValuePredicate::Equal(value.map(ReString::from)));
    let finished = |except: &[Status]| {
        KEYED_STATUSES
            .into_iter()
            .filter(|status| !except.contains(status))
            .map(|status| (Stage::Finished, status))
            .collect::<Vec<_>>()
    };

    assert_eq!(lanes(Selection::All).len(), 50);
    assert!(lanes(Selection::Empty).is_empty());
    assert_eq!(
        lanes(Selection::All.and(public(&["completed"]))),
        finished(&[])
    );
    let failed = finished(&[Status::Succeeded]);
    assert_eq!(lanes(Selection::All.and(result(Some("failure")))), failed);
    assert_eq!(
        lanes(
            Selection::All
                .and(public(&["completed"]))
                .and(result(Some("failure")))
        ),
        failed
    );
    // Each status's lanes, written out: what its effective statuses come from,
    // and the inbox pairs no code path writes, which show their stored status.
    let every = |stage| KEYED_STATUSES.map(|status| (stage, status)).to_vec();
    let inbox = |statuses: &[Status]| {
        let unwritten = [
            Status::Cancelled,
            Status::Failed,
            Status::Killed,
            Status::Succeeded,
            Status::Unknown,
        ];
        let mut pairs: Vec<_> = statuses
            .iter()
            .chain(&unwritten)
            .map(|status| (Stage::Inbox, *status))
            .collect();
        pairs.sort_by_key(|&(_, status)| status_bit(status));
        pairs
    };
    let expected = [
        ("inboxed", inbox(&[Status::New])),
        ("scheduled", inbox(&[Status::Scheduled])),
        (
            "invoked",
            [
                inbox(&[Status::BackingOff, Status::Started, Status::Yielded]),
                every(Stage::Running),
            ]
            .concat(),
        ),
        ("suspended", [inbox(&[]), every(Stage::Suspended)].concat()),
        ("paused", [inbox(&[]), every(Stage::Paused)].concat()),
        ("completed", finished(&[])),
    ];
    for (status, pairs) in &expected {
        assert_eq!(
            &lanes(Selection::All.and(public(&[status]))),
            pairs,
            "{status}"
        );
    }
    // Each result's lanes: a success is only a succeeded entry, a failure a
    // failed, killed or cancelled one, and an invocation without a result any
    // that hasn't finished; Finished pairs no code path writes may show either
    // stored result.
    let results = [
        (
            Some("success"),
            finished(&[Status::Cancelled, Status::Failed, Status::Killed]),
        ),
        (Some("failure"), finished(&[Status::Succeeded])),
        (
            None,
            [
                inbox(&[
                    Status::BackingOff,
                    Status::New,
                    Status::Scheduled,
                    Status::Started,
                    Status::Yielded,
                ]),
                every(Stage::Paused),
                every(Stage::Running),
                every(Stage::Suspended),
            ]
            .concat(),
        ),
    ];
    for (value, pairs) in &results {
        assert_eq!(
            &lanes(Selection::All.and(result(*value))),
            pairs,
            "{value:?}"
        );
    }
    // The same as the shared mapping: a written pair is in the lanes of the
    // status and the result its effective status tells, and of no other.
    for (stage, stored) in lanes(Selection::All) {
        let effective = EffectiveStatus::new(stage, stored);
        let Some(shown) = effective.invocation_status() else {
            continue;
        };
        for (status, pairs) in &expected {
            assert_eq!(
                pairs.contains(&(stage, stored)),
                *status == shown,
                "{stage:?} {stored:?} in {status}"
            );
        }
        for (value, pairs) in &results {
            assert_eq!(
                pairs.contains(&(stage, stored)),
                *value == effective.completion_result(),
                "{stage:?} {stored:?} in {value:?}"
            );
        }
    }
    let active = lanes(Selection::All.and(public(&["invoked", "suspended"])));
    assert_eq!(active.len(), 28);
    assert_eq!(active[0], (Stage::Inbox, Status::BackingOff));
    assert!(active.iter().all(|(stage, _)| *stage != Stage::Finished));
    assert_eq!(lanes(Selection::All.and(result(None))).len(), 40);
    // Either: every lane of either.
    assert_eq!(
        lanes(Selection::All.and(public(&["completed", "paused"]))).len(),
        25
    );
    // Contradictions and values no invocation has select nothing.
    assert!(lanes(Selection::All.and(public(&["completed"])).and(result(None))).is_empty());
    assert!(lanes(Selection::All.and(public(&["running"]))).is_empty());
    assert!(lanes(Selection::All.and(result(Some("partial")))).is_empty());
    // A range on the public status doesn't restrict it.
    assert_eq!(
        lanes(Selection::All.and(Public(ValuePredicate::Range {
            lower: Bound::Included(ReString::from("a")),
            upper: Bound::Unbounded,
        })))
        .len(),
        50
    );

    // An invocation shows its entry's stage and effective status: conditions
    // on them select exactly the lanes the same conditions select for an entry.
    use restate_storage_query_api::tables::index::{
        EntryByStatusCreatedClause as Invocation, EntryStatusByStatusCreatedClause as Entry,
    };
    let entry_alike = |stage: Option<Stage>, names: &[&str]| {
        let (mut invocation, mut entry) = (Selection::All, Selection::All);
        if let Some(stage) = stage {
            invocation = invocation.and(Invocation::Stage(ValuePredicate::Equal(stage)));
            entry = entry.and(Entry::Stage(ValuePredicate::Equal(stage)));
        }
        if !names.is_empty() {
            let values =
                ValuePredicate::In(names.iter().map(|name| name.parse().unwrap()).collect());
            invocation = invocation.and(Invocation::EffectiveStatus(values.clone()));
            entry = entry.and(Entry::Status(values));
        }
        let read = lanes(invocation);
        let expected: Vec<_> = EntryByStatusCreatedKey::entry_lanes(&[entry]).collect();
        assert_eq!(read, expected, "{stage:?} {names:?}");
        read
    };
    assert_eq!(
        entry_alike(None, &["failed"]),
        [(Stage::Finished, Status::Failed)]
    );
    assert_eq!(
        entry_alike(None, &["running", "suspended"]),
        [every(Stage::Running), every(Stage::Suspended)].concat()
    );
    assert_eq!(
        entry_alike(Some(Stage::Inbox), &["scheduled"]),
        [(Stage::Inbox, Status::Scheduled)]
    );
    assert!(entry_alike(Some(Stage::Finished), &["running"]).is_empty());
    // `<> 'succeeded'` names every other value: the sentinel's pairs, which
    // show NULL, aren't among them.
    let others: Vec<_> = EffectiveStatus::VALUES
        .iter()
        .filter_map(|value| value.name())
        .filter(|name| *name != "succeeded")
        .collect();
    let not_succeeded = entry_alike(None, &others);
    assert_eq!(not_succeeded.len(), 38);
    assert!(not_succeeded.iter().all(|&(stage, stored)| {
        let effective = EffectiveStatus::new(stage, stored);
        effective.name().is_some_and(|name| name != "succeeded")
    }));
    // A stage is every pair of it, `running` included; each value its pairs.
    for stage in KEYED_STAGES {
        assert_eq!(entry_alike(Some(stage), &[]), every(stage), "{stage:?}");
    }
    for value in EffectiveStatus::VALUES {
        assert!(!entry_alike(None, &[value.as_str()]).is_empty(), "{value}");
    }
    // They hold together with the public status: an inbox stage keeps the
    // pairs no code path writes, which show their stored status.
    let stage = |stage| Invocation::Stage(ValuePredicate::Equal(stage));
    assert_eq!(
        lanes(
            Selection::All
                .and(public(&["invoked"]))
                .and(stage(Stage::Inbox))
        ),
        inbox(&[Status::BackingOff, Status::Started, Status::Yielded])
    );
    assert_eq!(
        lanes(
            Selection::All
                .and(public(&["completed"]))
                .and(Invocation::EffectiveStatus(ValuePredicate::Equal(
                    "killed".parse().unwrap()
                )))
        ),
        [(Stage::Finished, Status::Killed)]
    );
    assert!(
        lanes(
            Selection::All
                .and(public(&["completed"]))
                .and(stage(Stage::Running))
        )
        .is_empty()
    );
}

/// A query on entries reads exactly the lanes whose entries have the effective
/// statuses it asks for, as an effective status is a function of its stored
/// stage and status: one lane for `ready`, every stored status of Paused for
/// `paused`. Stage and status conditions intersect. The pairs no code path
/// writes make the `unknown` sentinel, which no status condition names: only a
/// stage condition reads their lanes.
#[test]
fn entry_conditions_select_exactly_their_effective_lanes() {
    use restate_storage_query_api::tables::index::EntryStatusByStatusCreatedClause as Clause;

    let lanes = |selection: Selection<EntriesByStatusCreated>| {
        EntryByStatusCreatedKey::entry_lanes(&[selection]).collect::<Vec<_>>()
    };
    let named = |names: &[&str]| {
        Clause::Status(ValuePredicate::In(
            names.iter().map(|name| name.parse().unwrap()).collect(),
        ))
    };
    let inbox = || Clause::Stage(ValuePredicate::Equal(Stage::Inbox));

    assert_eq!(lanes(Selection::All).len(), 50);
    assert_eq!(
        lanes(Selection::All.and(named(&["ready"]))),
        [(Stage::Inbox, Status::Started)]
    );
    assert_eq!(
        lanes(Selection::All.and(named(&["paused"]))),
        KEYED_STATUSES.map(|status| (Stage::Paused, status))
    );
    assert!(lanes(Selection::All.and(inbox())).contains(&(Stage::Inbox, Status::Unknown)));
    // A condition every value satisfies, as a column without one comes,
    // restricts nothing: the sentinel's lanes stay for the caller to check.
    assert_eq!(
        lanes(Selection::All.and(Clause::Status(ValuePredicate::In(
            EffectiveStatus::VALUES.to_vec()
        ))))
        .len(),
        50
    );
    assert_eq!(
        lanes(Selection::All.and(inbox()).and(named(&["new", "running"]))),
        [(Stage::Inbox, Status::New)]
    );
    assert!(lanes(Selection::All.and(inbox()).and(named(&["failed"]))).is_empty());
    // A name no value has, such as `started`, converts to no value at all.
    assert!(lanes(Selection::All.and(Clause::Status(ValuePredicate::In(Vec::new())))).is_empty());
    // Every value reads exactly the lanes whose pairs make it.
    for wanted in EffectiveStatus::VALUES {
        let read = lanes(Selection::All.and(Clause::Status(ValuePredicate::Equal(wanted))));
        let expected: Vec<_> = KEYED_STAGES
            .into_iter()
            .flat_map(|stage| KEYED_STATUSES.map(|status| (stage, status)))
            .filter(|&(stage, status)| EffectiveStatus::new(stage, status) == wanted)
            .collect();
        assert!(!expected.is_empty(), "{wanted}");
        assert_eq!(read, expected, "{wanted}");
    }
}

/// The entry indexes and status gauges register only once the partition has
/// fully migrated to vqueues. Before that, an open with indexes enabled fences
/// the store and keeps a registry, but registers nothing and starts no walk; a
/// migration that skipped completed invocations isn't enough. The processor's
/// request after the full migration wakes the walk driver, whose next step
/// registers them: the walk covers the entries that exist, and the processor's
/// transaction maintains them.
/// While commits are held back, the registration waits and keeps the request.
#[restate_core::test]
async fn entry_indexes_register_only_after_the_full_vqueues_migration() {
    use restate_storage_api::fsm_table::WriteFsmTable;
    use restate_types::partitions::features::PersistedFeatures;

    use crate::registry::FAMILIES;
    use crate::stats::aggregated::{ServiceStats, complete_index_scope};

    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    let config = tracking();
    Configuration::set(config.clone());
    store
        .verify_and_run_migrations(CancellationToken::new(), &config)
        .await
        .unwrap();
    seed(&mut store).await;
    assert!(store.storage_features().is_registry, "fenced");
    let registered = |store: &PartitionStore| {
        get_registry(store.partition_db())
            .unwrap()
            .expect("a fenced store has a registry")
            .indexes()
            .len()
    };
    assert_eq!(registered(&store), 0);
    assert!(store.published_registry().walks().entries().is_empty());

    let mut writer = store.clone();
    let mut tx = writer.transaction();
    let mut driver = store.walk_driver(&config.worker.storage);
    assert!(
        driver.awaiting_vqueues,
        "an unmigrated partition's driver awaits"
    );
    // A request is taken by the next step, which registers only after the full
    // migration: a skip-completed one isn't enough.
    let mut skipped = store.clone();
    let mut features_tx = skipped.transaction();
    features_tx
        .put_state_machine_features(&PersistedFeatures {
            vqueues_skip_completed: true,
            ..PersistedFeatures::default()
        })
        .unwrap();
    features_tx.commit().await.unwrap();
    for (case, migrated, indexes) in [
        ("skip-completed migration", false, 0),
        (
            "full migration",
            true,
            FAMILIES.iter().map(|family| family.definitions.len()).sum(),
        ),
    ] {
        if migrated {
            store.mark_fully_migrated_to_vqueues().await;
        }
        store.partition_db().request_vqueue_indexes();
        driver.ready().await;
        if migrated {
            // While commits are held back, as for a snapshot export, the
            // registration waits and keeps the request.
            let fence = tx.fence_commits().unwrap();
            driver.step(&mut tx, usize::MAX).await.unwrap();
            assert_eq!(registered(&store), 0, "{case}: fenced");
            assert!(
                store
                    .partition_db()
                    .shared_registry()
                    .vqueue_indexes_requested(),
                "{case}: fenced"
            );
            drop(fence);
        }
        driver.step(&mut tx, usize::MAX).await.unwrap();
        assert!(
            !store
                .partition_db()
                .shared_registry()
                .vqueue_indexes_requested(),
            "{case}"
        );
        assert_eq!(registered(&store), indexes, "{case}");
        assert_eq!(driver.awaiting_vqueues, !migrated, "{case}");
    }
    // A driver for a migrated partition never arms the wake-up.
    assert!(!store.walk_driver(&config.worker.storage).awaiting_vqueues);
    assert!(
        tx.published_registry()
            .registry()
            .maintained(ENTRY_BY_CREATED.name)
            .is_some(),
        "the processor's transaction maintains the registered indexes"
    );
    engine::run_all(&mut store, 3).await.unwrap();
    let registry = get_registry(store.partition_db()).unwrap().unwrap();
    for definition in FAMILIES.iter().flat_map(|family| family.definitions) {
        assert_eq!(
            registry
                .maintained(definition.name)
                .map(|index| index.state),
            Some(IndexStatus::Complete),
            "{}",
            definition.name
        );
    }
    complete_index_scope::<ServiceStats>(&store);
    assert!(counts(&store).iter().all(|(_, keys)| *keys > 0));
}

/// With background migrations disabled, a registration delayed by held-back
/// commits still registers once they're released, and then leaves nothing due:
/// the fence's retry deadline doesn't start the backfill the configuration
/// keeps off.
#[restate_core::test(start_paused = true)]
async fn disabled_background_migrations_stay_off_after_a_fenced_registration() {
    use futures::FutureExt;

    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    let mut config = tracking();
    config.worker.storage.disable_background_migrations = true;
    Configuration::set(config.clone());
    store
        .verify_and_run_migrations(CancellationToken::new(), &config)
        .await
        .unwrap();
    seed(&mut store).await;
    let mut writer = store.clone();
    let mut tx = writer.transaction();
    let mut driver = store.walk_driver(&config.worker.storage);

    store.mark_fully_migrated_to_vqueues().await;
    store.partition_db().request_vqueue_indexes();
    let fence = tx.fence_commits().unwrap();
    driver.step(&mut tx, usize::MAX).await.unwrap();
    drop(fence);
    driver.step(&mut tx, usize::MAX).await.unwrap();
    assert!(index(&store).is_some(), "registered once the fence lifted");

    tokio::time::advance(std::time::Duration::from_secs(60)).await;
    assert!(driver.ready().now_or_never().is_none(), "nothing is due");
    driver.step(&mut tx, usize::MAX).await.unwrap();
    assert_eq!(store.walk_stats().examined, 0, "no backfill slice ran");
    assert_eq!(
        index(&store).map(|(_, status)| status),
        Some(IndexStatus::Backfilling)
    );
}

/// The bytes each entry index and the scheduler's stage tables store for two
/// entries, an invocation and a state mutation, as they are created, change
/// stage and status, change only their metadata, finish and are deleted,
/// pinned as hex: changing a byte under an unchanged definition name fails
/// here, since a new layout needs a new name (README rule 1), and the stage
/// tables' records are persisted formats too (rule 8). Index keys are pinned
/// without their header, whose index ID the registry assigns; the stage
/// tables' keys whole. A pinned line separates its fields with spaces, which
/// the comparison ignores.
#[restate_core::test]
async fn stored_bytes_are_pinned() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    open(&mut store, &tracking()).await;

    let hex = |bytes: &[u8]| {
        bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    // The definitions pinned here. A later definition pins its own bytes
    // without touching these lines.
    let definitions = [
        "entry_by_created/1",
        "entry_by_status_created/1",
        "entry_by_status_transitioned/1",
    ];
    // `<definition><key>=<value>`: a pinned line without its spaces.
    let stored = |store: &PartitionStore| {
        let mut lines: Vec<String> = payloads(store)
            .into_iter()
            .filter(|(name, _)| definitions.contains(name))
            .flat_map(|(name, entries)| {
                entries
                    .into_iter()
                    .map(move |(key, value)| format!("{name}{}={}", hex(&key), hex(&value)))
            })
            .collect();
        for kind in [
            KeyKind::VQueueInboxStage,
            KeyKind::VQueueRunningStage,
            KeyKind::VQueueSuspendedStage,
            KeyKind::VQueuePausedStage,
            KeyKind::VQueueFinishedStage,
        ] {
            lines.extend(
                entries_of_kind(store, kind)
                    .into_iter()
                    .map(|(key, value)| format!("stage{}={}", hex(&key), hex(&value))),
            );
        }
        lines
    };
    let pinned = |lines: &[&str]| {
        lines
            .iter()
            .map(|line| line.split_whitespace().collect::<String>())
            .collect::<Vec<_>>()
    };

    let qid = VQueueId::custom(7, "q");
    let invocation = EntryTargetRef::Service {
        scope: Some("tenant-a"),
        service: "Utils",
        handler: "run",
    };
    let mutation = EntryTargetRef::VirtualObject {
        scope: None,
        service: "Counter",
        key: "k",
        handler: HandlerRef::StateMutation,
    };
    let at = |millis: u64| {
        UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_010_000_000 + millis))
            .unwrap()
    };
    // (target, kind, ID byte, created at): a second apart, in one hour.
    let entries = [
        (&invocation, EntryKind::Invocation, 0x11, 1_000),
        (&mutation, EntryKind::StateMutation, 0x22, 2_000),
    ]
    .map(|(target, kind, byte, created)| {
        let key = EntryKey::new(
            false,
            at(created).to_unix_millis(),
            u64::from(byte),
            EntryId::new(kind, [byte; 16]),
        );
        (target, key, EntryStatistics::new(at(created), key.run_at()))
    });
    let value = |status, stats: &EntryStatistics, metadata: &EntryMetadata| EntryValue {
        status,
        metadata: metadata.clone(),
        stats: stats.clone(),
    };
    let none = EntryMetadata::default();
    // The invocation was called by the service `Edge`, with a limit key; a
    // state mutation has no origin.
    let limit_key = LimitKey::<ReString>::from_str("tenant-a/eu").unwrap();
    let origins = [
        EntryOrigin {
            invoked_by_service: Some("Edge"),
            limit_key: &limit_key,
        },
        EntryOrigin::default(),
    ];

    // Both enter the inbox, as new.
    let mut tx = store.transaction();
    for ((target, key, stats), origin) in entries.iter().zip(origins) {
        let value = value(Status::New, stats, &none);
        tx.put_vqueue_inbox(&qid, Stage::Inbox, key, &value);
        tx.create_vqueue_entry_status(
            &EntryContext {
                qid: &qid,
                target,
                origin,
            },
            EntryStateRef::from_value(Stage::Inbox, key, &value),
        );
    }
    tx.commit().await.unwrap();
    // An index line: its definition, then the key's fields, `[stage rank,
    // status rank,] hour, service, time, canonical entry ID` (partition key,
    // kind, ID bytes, sequence), hours and times reversed so that the newest
    // sort first; after `=`, the value: a byte of flags saying which of its
    // strings it holds, then each, its length first (the handler and the
    // scope; in `entry_by_created/1` also the service key, the caller's
    // service and the limit key), and in `entry_by_status_transitioned/1` the
    // creation time, a varint. A stage line: `q` and the stage's letter, the
    // queue's partition key and ID, `00` if the entry holds its queue's lock
    // and `01` if not, run time, sequence, kind and ID bytes; after `=`, the
    // stored entry value: status, metadata and statistics.
    let created = [
        "entry_by_created/1 f9dc218f 436f756e7465720007 fa00f5b76bffffff 0000000000000007 73 22222222222222222222222222222222 0000000000000022 = 84 016b",
        "entry_by_created/1 f9dc218f 5574696c7300000005 fa00f5b865ffffff 0000000000000007 69 11111111111111111111111111111111 0000000000000011 = 9b 0372756e 0874656e616e742d61 0445646765 0b74656e616e742d612f6575",
        "entry_by_status_created/1 14 32 f9dc218f 436f756e7465720007 fa00f5b76bffffff 0000000000000007 73 22222222222222222222222222222222 0000000000000022 = 00",
        "entry_by_status_created/1 14 32 f9dc218f 5574696c7300000005 fa00f5b865ffffff 0000000000000007 69 11111111111111111111111111111111 0000000000000011 = 03 0372756e 0874656e616e742d61",
        "entry_by_status_transitioned/1 14 32 f9dc218f 436f756e7465720007 fa00f5b76bffffff 0000000000000007 73 22222222222222222222222222222222 0000000000000022 = 80 808080a089c9c2ff05",
        "entry_by_status_transitioned/1 14 32 f9dc218f 5574696c7300000005 fa00f5b865ffffff 0000000000000007 69 11111111111111111111111111111111 0000000000000011 = 83 0372756e 0874656e616e742d61 808080d0f9c8c2ff05",
        "stage 7149 0000000000000007 108e35c2cd3bf6641bdb0e2050b76932cb 01 00000017fc291e68 0000000000000011 69 11111111111111111111111111111111 = 0601000000091b070000009a470aff05070000009a470aff052368ba180f96010000",
        "stage 7149 0000000000000007 108e35c2cd3bf6641bdb0e2050b76932cb 01 00000017fc292250 0000000000000022 73 22222222222222222222222222222222 = 0601000000091b0700000094480aff050700000094480aff052350be180f96010000",
    ];
    assert_eq!(stored(&store), pinned(&created), "create");

    // The invocation runs an hour later, holding its queue's lock: a new stage,
    // status and transition time. The state mutation backs off in the inbox:
    // a new status only.
    let (target, key, stats) = &entries[0];
    let mut running = stats.clone();
    running.transitioned_at = at(3_605_000);
    let running_key = key.acquire_lock();
    let mut tx = store.transaction();
    let header = tx
        .get_vqueue_entry_status(&key.entry_id().to_base_id(qid.partition_key()))
        .await
        .unwrap()
        .unwrap();
    let value_running = value(Status::Started, &running, &none);
    tx.delete_vqueue_inbox(&qid, Stage::Inbox, key);
    tx.put_vqueue_inbox(&qid, Stage::Running, &running_key, &value_running);
    tx.update_vqueue_entry_status(
        &EntryContext {
            qid: &qid,
            target,
            origin: origins[0],
        },
        StoredEntryRef::from_header(&header),
        EntryStateRef::from_value(Stage::Running, &running_key, &value_running),
    );
    let (target, key, stats) = &entries[1];
    let header = tx
        .get_vqueue_entry_status(&key.entry_id().to_base_id(qid.partition_key()))
        .await
        .unwrap()
        .unwrap();
    let backing_off = value(Status::BackingOff, stats, &none);
    tx.put_vqueue_inbox(&qid, Stage::Inbox, key, &backing_off);
    tx.update_vqueue_entry_status(
        &EntryContext {
            qid: &qid,
            target,
            origin: origins[1],
        },
        StoredEntryRef::from_header(&header),
        EntryStateRef::from_value(Stage::Inbox, key, &backing_off),
    );
    tx.commit().await.unwrap();
    let changed = [
        "entry_by_created/1 f9dc218f 436f756e7465720007 fa00f5b76bffffff 0000000000000007 73 22222222222222222222222222222222 0000000000000022 = 84 016b",
        "entry_by_created/1 f9dc218f 5574696c7300000005 fa00f5b865ffffff 0000000000000007 69 11111111111111111111111111111111 0000000000000011 = 9b 0372756e 0874656e616e742d61 0445646765 0b74656e616e742d612f6575",
        "entry_by_status_created/1 14 0a f9dc218f 436f756e7465720007 fa00f5b76bffffff 0000000000000007 73 22222222222222222222222222222222 0000000000000022 = 00",
        "entry_by_status_created/1 28 46 f9dc218f 5574696c7300000005 fa00f5b865ffffff 0000000000000007 69 11111111111111111111111111111111 0000000000000011 = 03 0372756e 0874656e616e742d61",
        "entry_by_status_transitioned/1 14 0a f9dc218f 436f756e7465720007 fa00f5b76bffffff 0000000000000007 73 22222222222222222222222222222222 0000000000000022 = 80 808080a089c9c2ff05",
        "entry_by_status_transitioned/1 28 46 f9dc137f 5574696c7300000005 fa00e7f8ddffffff 0000000000000007 69 11111111111111111111111111111111 0000000000000011 = 83 0372756e 0874656e616e742d61 808080d0f9c8c2ff05",
        "stage 7149 0000000000000007 108e35c2cd3bf6641bdb0e2050b76932cb 01 00000017fc292250 0000000000000022 73 22222222222222222222222222222222 = 0604000000091b0700000094480aff050700000094480aff052350be180f96010000",
        "stage 7152 0000000000000007 108e35c2cd3bf6641bdb0e2050b76932cb 00 00000017fc291e68 0000000000000011 69 11111111111111111111111111111111 = 0603000000091b070000009a470aff0507000000220718ff052368ba180f96010000",
    ];
    assert_eq!(stored(&store), pinned(&changed), "stage and status change");

    // The running invocation's metadata changes alone, as the scheduler
    // writes it: only the entry status. No byte changes.
    let (target, key, _) = &entries[0];
    let mut tx = store.transaction();
    let header = tx
        .get_vqueue_entry_status(&key.entry_id().to_base_id(qid.partition_key()))
        .await
        .unwrap()
        .unwrap();
    let deployed = EntryMetadata {
        deployment: Some(EntryDeployment::Pinned(ReString::from_static("dp_pinned"))),
        retry_attempts: 2,
        ..EntryMetadata::default()
    };
    tx.update_vqueue_entry_status(
        &EntryContext {
            qid: &qid,
            target,
            origin: origins[0],
        },
        StoredEntryRef::from_header(&header),
        EntryStateRef {
            metadata: &deployed,
            ..EntryStateRef::from_header(&header)
        },
    );
    tx.commit().await.unwrap();
    assert_eq!(stored(&store), pinned(&changed), "metadata-only change");

    // The invocation succeeds two hours after it was created, releasing the
    // lock, kept until its retention ends; the state mutation is deleted.
    let mut finished = running.clone();
    finished.transitioned_at = at(7_201_000);
    let retained = at(7_201_000 + 86_400_000).to_unix_millis();
    let finished_key = running_key.release_lock().set_run_at(Some(retained.into()));
    let mut tx = store.transaction();
    let header = tx
        .get_vqueue_entry_status(&key.entry_id().to_base_id(qid.partition_key()))
        .await
        .unwrap()
        .unwrap();
    let value_finished = value(Status::Succeeded, &finished, &deployed);
    tx.delete_vqueue_inbox(&qid, Stage::Running, &running_key);
    tx.put_vqueue_inbox(&qid, Stage::Finished, &finished_key, &value_finished);
    tx.update_vqueue_entry_status(
        &EntryContext {
            qid: &qid,
            target,
            origin: origins[0],
        },
        StoredEntryRef::from_header(&header),
        EntryStateRef::from_value(Stage::Finished, &finished_key, &value_finished),
    );
    let (target, key, _) = &entries[1];
    let header = tx
        .get_vqueue_entry_status(&key.entry_id().to_base_id(qid.partition_key()))
        .await
        .unwrap()
        .unwrap();
    tx.delete_vqueue_inbox(&qid, Stage::Inbox, key);
    tx.delete_vqueue_entry_status(
        &EntryContext {
            qid: &qid,
            target,
            origin: origins[1],
        },
        StoredEntryRef::from_header(&header),
    );
    tx.commit().await.unwrap();
    let ended = [
        "entry_by_created/1 f9dc218f 5574696c7300000005 fa00f5b865ffffff 0000000000000007 69 11111111111111111111111111111111 0000000000000011 = 9b 0372756e 0874656e616e742d61 0445646765 0b74656e616e742d612f6575",
        "entry_by_status_created/1 0a 50 f9dc218f 5574696c7300000005 fa00f5b865ffffff 0000000000000007 69 11111111111111111111111111111111 0000000000000011 = 03 0372756e 0874656e616e742d61",
        "entry_by_status_transitioned/1 0a 50 f9dc056f 5574696c7300000005 fa00da4125ffffff 0000000000000007 69 11111111111111111111111111111111 0000000000000011 = 83 0372756e 0874656e616e742d61 808080d0f9c8c2ff05",
        "stage 7146 0000000000000007 108e35c2cd3bf6641bdb0e2050b76932cb 01 0000001801bd5768 0000000000000011 69 11111111111111111111111111111111 = 06090000000510050964705f70696e6e65640a02000000051b070000009a470aff0507000000dabe25ff052368ba180f96010000",
    ];
    assert_eq!(stored(&store), pinned(&ended), "finish and delete");
}

/// The values encode their strings as a byte of flags, one per field in field
/// order, then each present one, its length first; the transition index's
/// value ends with the creation time. The creation and transition indexes' set
/// the flags' top bit too, the layout marker. Each decodes exactly what it
/// encodes: every combination of present fields round-trips, and a flag of a
/// field the value doesn't have, a missing or unexpected marker, a length past
/// the end, a missing creation time or bytes left over are corrupt data. So a
/// value written by a development build before the marker fails to decode
/// instead of reading as an entry without an origin.
#[test]
fn values_round_trip_and_reject_what_they_did_not_write() {
    let encoded = |value: &dyn Fn(&mut Vec<u8>)| {
        let mut bytes = Vec::new();
        value(&mut bytes);
        bytes
    };
    let corrupt = |result: crate::Result<()>| {
        assert!(
            matches!(result, Err(StorageError::DataIntegrityError)),
            "{result:?}"
        );
    };

    // Every combination of `entry_by_created/1`'s five fields.
    let strings = ["run", "tenant-a", "c-7", "Edge", "tenant-a/eu"];
    for mask in 0u8..32 {
        let field = |bit: usize| (mask & (1 << bit) != 0).then_some(strings[bit]);
        let value = EntryByCreatedValueRef {
            handler: field(0),
            scope: field(1),
            service_key: field(2),
            invoked_by_service: field(3),
            limit_key: field(4),
        };
        let mut bytes = encoded(&|bytes| value.encode(bytes));
        assert_eq!(bytes.len(), value.encoded_len(), "{mask:05b}");
        assert_eq!(
            bytes[0],
            0x80 | mask,
            "the marker, then one flag per field, in field order"
        );
        assert_eq!(EntryByCreatedValueRef::decode(&bytes).unwrap(), value);
        bytes.push(0);
        corrupt(EntryByCreatedValueRef::decode(&bytes).map(drop));
    }
    // The fields in their order: handler, scope, service key, caller, limit key.
    let value = EntryByCreatedValueRef {
        handler: Some("h"),
        scope: Some("s"),
        service_key: Some("k"),
        invoked_by_service: Some("c"),
        limit_key: Some("l"),
    };
    assert_eq!(
        encoded(&|bytes| value.encode(bytes)),
        [0b1001_1111, 1, b'h', 1, b's', 1, b'k', 1, b'c', 1, b'l']
    );
    corrupt(EntryByCreatedValueRef::decode(&[0b1010_0000]).map(drop));
    corrupt(EntryByCreatedValueRef::decode(&[0b1000_0001, 5, b'h']).map(drop));
    corrupt(EntryByCreatedValueRef::decode(&[]).map(drop));
    // A handler without the marker, as development builds wrote it.
    corrupt(EntryByCreatedValueRef::decode(&[0b1, 1, b'h']).map(drop));
    // `entry_by_status_created/1`'s value has two fields: the origin's flags
    // are unknown to it.
    let target = EntryTargetValueRef {
        handler: Some("run"),
        scope: None,
    };
    assert_eq!(
        EntryTargetValueRef::decode(&encoded(&|bytes| target.encode(bytes))).unwrap(),
        target
    );
    corrupt(EntryTargetValueRef::decode(&[0b100, 1, b'k']).map(drop));
    // Nor does it have the marker: its layout never changed.
    corrupt(EntryTargetValueRef::decode(&[0b1000_0001, 3, b'r', b'u', b'n']).map(drop));

    // The transition index's value keeps the full creation time, its logical
    // clock included.
    let millis =
        UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_010_000_123)).unwrap();
    let created_at = UniqueTimestamp::try_from(millis.as_u64() + 5).unwrap();
    assert_ne!(created_at, millis);
    for (handler, scope) in [(None, None), (Some("run"), Some("tenant-a"))] {
        let value = EntryByStatusTransitionedValueRef {
            handler,
            scope,
            created_at,
        };
        let mut bytes = encoded(&|bytes| value.encode(bytes));
        assert_eq!(bytes.len(), value.encoded_len());
        assert_eq!(
            EntryByStatusTransitionedValueRef::decode(&bytes).unwrap(),
            value
        );
        let mut unmarked = bytes.clone();
        unmarked[0] &= !0x80;
        corrupt(EntryByStatusTransitionedValueRef::decode(&unmarked).map(drop));
        bytes.push(0);
        corrupt(EntryByStatusTransitionedValueRef::decode(&bytes).map(drop));
        bytes.truncate(bytes.len() - 2);
        corrupt(EntryByStatusTransitionedValueRef::decode(&bytes).map(drop));
    }
    corrupt(EntryByStatusTransitionedValueRef::decode(&[0b1000_0100, 1, b'k', 1]).map(drop));
}

/// A read through a status index that shows the origin looks it up in
/// `entry_by_created/1`; where that index doesn't hold the entry, an
/// invocation's origin comes from its status, and a state mutation's key from
/// the lock its queue links to, the queue its status names. A read that
/// doesn't show the origin looks nothing up. Each source is written only for
/// the read that must use it, so a read that takes the origin from another
/// shows none.
#[restate_core::test]
async fn status_index_reads_find_origins_without_the_creation_index() {
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use restate_storage_api::invocation_status_table::{
        InFlightInvocationMetadata, InvocationStatus, WriteInvocationStatusTable,
    };
    use restate_storage_api::vqueue_table::filters::ScanEntryIdFilter;
    use restate_storage_api::vqueue_table::metadata::{VQueueLink, VQueueMeta};
    use restate_storage_query_api::scan::{CursorScan, CursorStep, ReadCursor, ReadDirection};
    use restate_storage_query_api::selection::domain::Domain;
    use restate_types::LockName;
    use restate_types::identifiers::{InvocationId, InvocationUuid};
    use restate_types::invocation::{InvocationTarget, Source, VirtualObjectHandlerType};
    use restate_types::vqueues::EntryTargetExt;

    use crate::ReadSnapshot;
    use crate::invocation_status_table::EntryIndexExecution;
    use crate::vqueue_table::{
        EntryKeyRecords, EntryKeyScan, EntryStatusKeys, EntryStatusScan, StatusCreatedRead,
        TargetFields,
    };

    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    open(&mut store, &tracking()).await;

    // An object's exclusive invocation, called by `Edge` with a limit key, and
    // a state mutation of the same object, in the object's queue.
    let qid = VQueueId::custom(7, "counter");
    let invocation_id = InvocationId::from_parts(7, InvocationUuid::from_bytes([1; 16]));
    let target = InvocationTarget::virtual_object(
        "Counter",
        "k",
        "add",
        VirtualObjectHandlerType::Exclusive,
    );
    let status = InvocationStatus::Invoked(InFlightInvocationMetadata {
        invocation_target: target.clone(),
        source: Source::Service(
            InvocationId::from_parts(1, InvocationUuid::from_bytes([9; 16])),
            InvocationTarget::service("Edge", "route"),
        ),
        limit_key: LimitKey::from_str("tenant").unwrap(),
        ..InFlightInvocationMetadata::mock()
    });
    let mutation = EntryTargetRef::VirtualObject {
        scope: None,
        service: "Counter",
        key: "k",
        handler: HandlerRef::StateMutation,
    };
    let created =
        UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_010_000_000)).unwrap();
    let mut tx = store.transaction();
    for (byte, entry_id, target, origin) in [
        (
            1,
            EntryId::from(invocation_id),
            target.entry_target_ref(),
            status.entry_origin(),
        ),
        (
            2,
            EntryId::new(EntryKind::StateMutation, [2; 16]),
            mutation,
            EntryOrigin::default(),
        ),
    ] {
        let key = EntryKey::new(false, created.to_unix_millis(), byte, entry_id);
        tx.create_vqueue_entry_status(
            &EntryContext {
                qid: &qid,
                target: &target,
                origin,
            },
            EntryStateRef {
                stage: Stage::Inbox,
                status: Status::New,
                entry_key: &key,
                metadata: &EntryMetadata::default(),
                stats: &EntryStatistics::new(created, key.run_at()),
            },
        );
    }
    tx.commit().await.unwrap();

    // The origins each read shows, by entry, in key order.
    let read = |store: &PartitionStore, fields| {
        let (snapshot, _closed) = store.query_read(CancellationToken::new()).unwrap();
        let fallback = Arc::new(EntryStatusKeys::prepare(&Selection::All, &Domain::all()).unwrap());
        let execution = EntryIndexExecution::new(Box::new(()), |_| {}, |_, _| {});
        let mut cursor = <ReadSnapshot as CursorScan<EntryKeyRecords>>::scan_cursor(
            &snapshot,
            Arc::new(EntryKeyScan::StatusCreated {
                read: Arc::new(
                    StatusCreatedRead::prepare(&Selection::All.into(), ReadDirection::Forward)
                        .unwrap(),
                ),
                fallback,
                execution: Arc::new(execution),
                targets: fields,
            }),
        )
        .unwrap();
        let mut origins = Vec::new();
        loop {
            match cursor.advance().unwrap() {
                CursorStep::Done => break,
                CursorStep::Skipped => {}
                CursorStep::Record => {
                    let target = cursor.current().unwrap().target.unwrap();
                    origins.push(
                        [
                            target.handler,
                            target.service_key,
                            target.invoked_by_service,
                            target.limit_key,
                        ]
                        .map(|field| field.map(|field| field.to_string())),
                    );
                }
            }
        }
        origins
    };
    let shown = |fields: [Option<&str>; 4]| fields.map(|field| field.map(str::to_owned));
    let expected = [
        shown([Some("add"), Some("k"), Some("Edge"), Some("tenant")]),
        shown([None, Some("k"), None, None]),
    ];
    assert_eq!(read(&store, TargetFields::WithOrigin), expected);

    // Without the creation index's keys, the same, from the status and the
    // queue, written only now.
    let created_index = maintained(&store, &ENTRY_BY_CREATED);
    let db = store.partition_db();
    for (key, _) in entries_of(&store, created_index) {
        db.rocksdb()
            .inner()
            .as_raw_db()
            .delete_cf(db.cf_handle(), key)
            .unwrap();
    }
    assert!(keys_of(&store, created_index).is_empty());
    let mut tx = store.transaction();
    tx.create_vqueue(
        &qid,
        &VQueueMeta::new(
            created,
            None,
            LimitKey::None,
            VQueueLink::Lock(LockName::parse("Counter/k").unwrap()),
        ),
    );
    tx.put_invocation_status(&invocation_id, &status).unwrap();
    tx.commit().await.unwrap();
    assert_eq!(read(&store, TargetFields::WithOrigin), expected);

    // A read of the handler shows no origin.
    assert_eq!(
        read(&store, TargetFields::Handler),
        [
            shown([Some("add"), None, None, None]),
            shown([None, None, None, None])
        ]
    );

    // A scan finds the service and the scope in the queue: one that shows only
    // them looks nothing up for an entry, not even an invocation's handler.
    let scanned = |fields| {
        let (snapshot, _closed) = store.query_read(CancellationToken::new()).unwrap();
        let mut cursor = snapshot
            .entry_status_cursor_with_targets(
                EntryStatusScan::Filter(ScanEntryIdFilter::PartitionKey(KeyRange::FULL)),
                NonZeroUsize::new(16).unwrap(),
                fields,
            )
            .unwrap();
        let mut targets = Vec::new();
        while cursor.advance().unwrap() != CursorStep::Done {
            let target = cursor.target().unwrap();
            targets.push([target.service.clone(), target.handler.clone()]);
        }
        targets
    };
    let counter = Some(ReString::from("Counter"));
    assert_eq!(
        scanned(TargetFields::Handler),
        [
            [counter.clone(), Some(ReString::from("add"))],
            [counter.clone(), None]
        ]
    );
    assert_eq!(
        scanned(TargetFields::Queue),
        [[counter.clone(), None], [counter, None]]
    );
}
