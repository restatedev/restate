// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use rocksdb::ReadOptions;
use tokio_util::sync::CancellationToken;

use restate_clock::{RoughTimestamp, UniqueTimestamp};
use restate_rocksdb::RocksDbManager;
use restate_storage_api::fsm_table::WriteFsmTable;
use restate_storage_api::invocation_status_table::{
    InFlightInvocationMetadata, InvocationStatus, WriteInvocationStatusTable,
};
use restate_storage_api::vqueue_table::stats::EntryStatistics;
use restate_storage_api::vqueue_table::{
    EntryContext, EntryDeployment, EntryKey, EntryMetadata, EntryStateRef, ReadVQueueTable, Stage,
    Status, StoredEntryRef, WriteVQueueTable,
};
use restate_storage_api::{StorageError, Transaction};
use restate_storage_query_api::SchemaBinding;
use restate_storage_query_api::scan::BlockingScan;
use restate_storage_query_api::selection::Selection;
use restate_types::Scope;
use restate_types::config::Configuration;
use restate_types::identifiers::{BaseEntryId, InvocationId, InvocationUuid, PartitionId};
use restate_types::invocation::{
    InvocationTarget, Source, VirtualObjectHandlerType, WorkflowHandlerType,
};
use restate_types::logs::Lsn;
use restate_types::partition_table::Partition;
use restate_types::sharding::KeyRange;
use restate_types::state_mut::StateMutationInput;
use restate_types::vqueues::{EntryId, EntryTargetExt};

use crate::keys::KeyKind;
use crate::registry::records::get_registry;
use crate::registry::{DropReason, IndexNotComplete, IndexStatus};
use crate::stats::aggregated::{
    DeploymentStatsBinding, ScopeStatsBinding, ServiceStatsBinding, StageStatusCounts,
    VirtualObjectStatsBinding,
};
use crate::stats::{AggregateKeyPrefix, StatKind, StatValueCodec};
use crate::walk::engine;
use crate::{PartitionStore, PartitionStoreManager};

use super::*;

/// 147 entries over three partition keys, with invocation statuses and a state
/// mutation input as their targets; the 49 of the first partition key are
/// unscoped, the others in scope `tenant`. A third of the invocations were called by
/// the service `Edge`, the others from outside; two fifths have a limit key, of
/// one or two levels. Each entry is written with its status's origin, as the
/// write path writes it.
pub(crate) async fn seed(store: &mut PartitionStore) -> (InvocationId, InvocationStatus) {
    let mut tx = store.transaction();
    let mut last = None;
    for partition_key in [10, 11, 12] {
        let qid = VQueueId::custom(partition_key, "backfill");
        // The entries of the first partition key are unscoped.
        let scope = (partition_key != 10).then(|| Scope::try_non_interned("tenant").unwrap());
        // These rows sort before and after the live entries and must not be counted.
        for byte in [0, 255] {
            tx.put_invocation_status(
                &InvocationId::from_parts(partition_key, InvocationUuid::from_bytes([byte; 16])),
                &InvocationStatus::Invoked(InFlightInvocationMetadata::mock()),
            )
            .unwrap();
        }
        for i in 1..=48u8 {
            let id = InvocationId::from_parts(partition_key, InvocationUuid::from_bytes([i; 16]));
            let target = match i % 4 {
                0 => InvocationTarget::service("service", "run"),
                1 => InvocationTarget::workflow(
                    "workflow",
                    "key",
                    "run",
                    WorkflowHandlerType::Workflow,
                ),
                // A large object group and many different objects sharing a partition key.
                2 => InvocationTarget::virtual_object(
                    "object",
                    "shared",
                    "run",
                    VirtualObjectHandlerType::Exclusive,
                ),
                _ => InvocationTarget::virtual_object(
                    "object",
                    format!("key-{i}"),
                    "run",
                    VirtualObjectHandlerType::Exclusive,
                ),
            }
            .with_scope(scope.clone());
            let mut metadata = InFlightInvocationMetadata::mock_with_vqueue(partition_key);
            metadata.vqueue_id = Some(qid.clone());
            metadata.invocation_target = target.clone();
            if i % 3 == 0 {
                metadata.source = Source::Service(
                    InvocationId::from_parts(partition_key, InvocationUuid::from_bytes([99; 16])),
                    InvocationTarget::service("Edge", "route"),
                );
            }
            metadata.limit_key = match i % 5 {
                0 => "tenant/eu".parse().unwrap(),
                1 => "tenant".parse().unwrap(),
                _ => LimitKey::None,
            };
            let invocation = InvocationStatus::Invoked(metadata);
            tx.put_invocation_status(&id, &invocation).unwrap();
            let key = EntryKey::new(
                false,
                RoughTimestamp::new(10),
                u64::from(i),
                EntryId::from(id),
            );
            let (stage, status) = match i % 6 {
                0 => (Stage::Finished, Status::Succeeded),
                1 => (Stage::Inbox, Status::New),
                2 => (Stage::Inbox, Status::Scheduled),
                3 => (Stage::Running, Status::Started),
                4 => (Stage::Suspended, Status::Started),
                _ => (Stage::Paused, Status::Started),
            };
            let entry_metadata = EntryMetadata {
                deployment: if i % 3 != 0 {
                    Some(EntryDeployment::Pinned(format!("dp_{}", i % 5).into()))
                } else if i % 2 == 0 {
                    Some(EntryDeployment::Affinity("dp_affinity".into()))
                } else {
                    None
                },
                ..EntryMetadata::default()
            };
            let stats = EntryStatistics::new(
                UniqueTimestamp::try_from_parts(100, 1).unwrap(),
                key.run_at(),
            );
            tx.create_vqueue_entry_status(
                &EntryContext {
                    qid: &qid,
                    target: &target.entry_target_ref(),
                    origin: invocation.entry_origin(),
                },
                EntryStateRef {
                    stage,
                    status,
                    entry_key: &key,
                    metadata: &entry_metadata,
                    stats: &stats,
                },
            );
            last = Some((id, invocation));
        }

        let input = StateMutationInput {
            service_id: ServiceId::new(scope, "object", "shared"),
            version: None,
            state: [(
                bytes::Bytes::from_static(b"state"),
                bytes::Bytes::from(vec![42; 65536]),
            )]
            .into(),
        };
        let key = EntryKey::new(
            false,
            RoughTimestamp::new(10),
            49u64,
            EntryId::new(EntryKind::StateMutation, [49; 16]),
        );
        let stats = EntryStatistics::new(
            UniqueTimestamp::try_from_parts(100, 1).unwrap(),
            key.run_at(),
        );
        tx.create_vqueue_entry_status(
            &EntryContext {
                qid: &qid,
                target: &input.entry_target_ref(),
                origin: Default::default(),
            },
            EntryStateRef {
                stage: Stage::Inbox,
                status: Status::New,
                entry_key: &key,
                metadata: &EntryMetadata::default(),
                stats: &stats,
            },
        );
        tx.put_vqueue_input_payload(&qid, key.seq(), key.entry_id(), input);
    }
    tx.put_applied_lsn(Lsn::from(100u64)).unwrap();
    tx.commit().await.unwrap();
    last.unwrap()
}

/// The keys of `kind` in this partition's store.
fn keys(store: &PartitionStore, kind: KeyKind) -> Vec<(Vec<u8>, Vec<u8>)> {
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
    let mut result = Vec::new();
    while let Some((key, value)) = it.item() {
        result.push((key.to_vec(), value.to_vec()));
        it.next();
    }
    it.status().unwrap();
    result
}

/// Every non-empty gauge, by definition and key payload: comparable across
/// replicas whatever index IDs their registries issued.
fn read_all(store: &PartitionStore) -> BTreeMap<(String, Vec<u8>), StageStatusCounts> {
    let registry = get_registry(store.partition_db())
        .unwrap()
        .unwrap_or_default();
    keys(store, KeyKind::Stats)
        .into_iter()
        .filter_map(|(key, value)| {
            let (prefix, kind, payload) = AggregateKeyPrefix::decode(&key).unwrap();
            assert_eq!(prefix.partition_id(), store.partition_id());
            assert_eq!(kind, StatKind::StageStatusBucketedGauge);
            let counts = StageStatusCounts::deserialize_from(&value).unwrap();
            let definition = registry.get(prefix.id()).unwrap().definition.to_string();
            (!counts.is_empty()).then(|| ((definition, payload.to_vec()), counts))
        })
        .collect()
}

fn ids(store: &PartitionStore) -> Vec<(u32, IndexStatus)> {
    let registry = get_registry(store.partition_db())
        .unwrap()
        .unwrap_or_default();
    [
        "service_stats/1",
        "deployment_stats/2",
        "virtual_object_stats/1",
        "scope_stats/2",
    ]
    .map(|name| {
        let index = registry.maintained(name).unwrap();
        (index.id, index.state)
    })
    .to_vec()
}

fn is_not_complete(err: &StorageError) -> bool {
    matches!(err, StorageError::Generic(err) if err.downcast_ref::<IndexNotComplete>().is_some())
}

/// The totals of the four statistics tables, as a snapshot read sees them.
/// `None` when they fail because the gauges are not Complete.
async fn totals(store: &PartitionStore) -> Option<[u64; 4]> {
    let (snapshot, _) = store.query_read(CancellationToken::new()).unwrap();
    macro_rules! total {
        ($binding:ty) => {{
            let prepared = <$binding>::prepare(&Selection::All).unwrap();
            let mut count = 0;
            let scanned = <crate::ReadSnapshot as BlockingScan<
                <$binding as SchemaBinding>::Table,
            >>::scan_blocking(
                &snapshot,
                Arc::clone(prepared.request()),
                |record| {
                    <$binding>::materialize(record, &mut |row| {
                        count += row.num_entries;
                        ControlFlow::Continue(())
                    })
                },
            );
            match scanned {
                Ok(()) => count,
                Err(err) => {
                    assert!(is_not_complete(&err), "{err:?}");
                    return None;
                }
            }
        }};
    }
    Some([
        total!(ServiceStatsBinding),
        total!(DeploymentStatsBinding),
        total!(VirtualObjectStatsBinding),
        total!(ScopeStatsBinding),
    ])
}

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

#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn backfilled_gauges_match_live_maintenance_and_rebuild_after_reset() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let partition = Partition::new(PartitionId::MIN, KeyRange::FULL);
    let mut store = manager.open(&partition, None).await.unwrap();
    let mut reference = manager
        .open(&Partition::new(PartitionId::from(2), KeyRange::FULL), None)
        .await
        .unwrap();

    // The reference maintains its gauges before any entry exists; the store
    // backfills its gauges over existing entries.
    let mut config = Configuration::default();
    open(&mut store, &config).await;
    config.common.experimental.set_indexes(true);
    open(&mut reference, &config).await;
    let (last_id, last_status) = seed(&mut store).await;
    seed(&mut reference).await;
    assert!(read_all(&store).is_empty());
    assert!(!read_all(&reference).is_empty());
    assert_eq!(totals(&store).await, None, "absent_gauges_are_not_complete");
    // Registered before any entry existed, the reference's gauges had nothing
    // to backfill and were Complete at once.
    assert_eq!(
        totals(&reference).await,
        Some([147, 120, 75, 98]),
        "gauges_of_an_empty_partition_are_complete_at_once"
    );

    config.common.experimental.set_indexes(true);
    for store in [&mut store, &mut reference] {
        open(store, &config).await;
        assert!(
            ids(store)
                .iter()
                .all(|(_, state)| *state == IndexStatus::Complete)
        );
    }
    let expected = read_all(&reference);
    assert_eq!(read_all(&store), expected, "backfill_matches_maintenance");
    // Per partition key: 48 invocations and one mutation, 32 pinned invocations and
    // 8 with an affinity, and 24 virtual-object invocations and one mutation (workflows excluded);
    // the scoped entries of two partition keys.
    assert_eq!(totals(&store).await, Some([147, 120, 75, 98]));
    assert_eq!(totals(&reference).await, Some([147, 120, 75, 98]));

    // Live changes apply to the completed counts. The last entry is an unpinned
    // service invocation with an affinity.
    for store in [&mut store, &mut reference] {
        let mut tx = store.transaction();
        let header = tx
            .get_vqueue_entry_status(&BaseEntryId::from(last_id))
            .await
            .unwrap()
            .unwrap();
        let qid = VQueueId::custom(last_id.partition_key(), "backfill");
        tx.delete_vqueue_entry_status(
            &EntryContext {
                qid: &qid,
                target: &last_status.invocation_target().unwrap().entry_target_ref(),
                origin: last_status.entry_origin(),
            },
            StoredEntryRef::from_header(&header),
        );
        tx.delete_invocation_status(&last_id).unwrap();
        tx.commit().await.unwrap();
    }
    assert_eq!(read_all(&store), read_all(&reference));
    assert_eq!(totals(&store).await, Some([146, 119, 75, 97]));

    // Reopening keeps the Complete gauges.
    let completed = ids(&store);
    store.partition_db().flush_memtables(true).await.unwrap();
    drop(store);
    manager.close_partition_store(partition.id()).await;
    let mut store = manager.open(&partition, None).await.unwrap();
    open(&mut store, &config).await;
    assert_eq!(ids(&store), completed);
    assert_eq!(read_all(&store), read_all(&reference));

    // Turning indexes off deletes the gauges, and queries fail instead of
    // reading nothing.
    config.common.experimental.set_indexes(false);
    open(&mut store, &config).await;
    assert!(keys(&store, KeyKind::Stats).is_empty());
    assert_eq!(
        totals(&store).await,
        None,
        "dropped_gauges_are_not_complete"
    );
    let registry = get_registry(store.partition_db()).unwrap().unwrap();
    for (id, _) in &completed {
        let index = registry.get(*id).unwrap();
        assert_eq!(index.state, IndexStatus::Dropped);
        assert_eq!(
            index.timeline.drop_reason,
            DropReason::NotEnabled as u32,
            "dropped_because_indexes_are_off"
        );
    }

    // Turned on again, the gauges are rebuilt under fresh IDs, which differ
    // from the reference replica's without changing what queries read.
    config.common.experimental.set_indexes(true);
    open(&mut store, &config).await;
    let rebuilt = ids(&store);
    assert!(
        rebuilt
            .iter()
            .zip(&completed)
            .all(|(new, old)| new.0 > old.0)
    );
    assert_ne!(rebuilt, ids(&reference));
    assert_eq!(read_all(&store), read_all(&reference));
    assert_eq!(totals(&store).await, Some([146, 119, 75, 97]));
}
