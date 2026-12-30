// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_partition_store::PartitionStoreManager;
use restate_rocksdb::RocksDbManager;
use restate_storage_api::Transaction;
use restate_storage_api::vqueue_table::{
    EntryContext, EntryKind, EntryOrigin, ScopeCounter, WriteVQueueTable,
};
use restate_types::LimitKey;
use restate_types::identifiers::PartitionId;
use restate_types::identifiers::partitioner::HashPartitioner;
use restate_types::partition_table::Partition;
use restate_types::sharding::KeyRange;
use restate_types::vqueues::{EntryTargetRef, HandlerRef, VQueueId};
use restate_util_string::{ReString, RestrictedValue};

use crate::mocks::{differential_sessions, rows};

/// Both engines read the counters with the same rows: by scope, limit key, handler and kind,
/// with unscoped entries left out and filters on the key columns.
#[restate_core::test]
async fn scope_counters_match_v1() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    let limit_key = LimitKey::L2(
        RestrictedValue::new(ReString::from_static("acme")).unwrap(),
        RestrictedValue::new(ReString::from_static("eu")).unwrap(),
    );
    let mut tx = store.transaction();
    for (scope, handler, limited, kind, counters) in [
        (
            Some("tenant-1"),
            HandlerRef::UserHandler("greet"),
            false,
            EntryKind::Invocation,
            &[
                ScopeCounter::Admitted,
                ScopeCounter::Admitted,
                ScopeCounter::Succeeded,
            ][..],
        ),
        (
            Some("tenant-1"),
            HandlerRef::UserHandler("greet"),
            true,
            EntryKind::Invocation,
            &[ScopeCounter::Admitted, ScopeCounter::Killed],
        ),
        (
            Some("tenant-2"),
            HandlerRef::StateMutation,
            false,
            EntryKind::StateMutation,
            &[ScopeCounter::Admitted, ScopeCounter::Failed],
        ),
        (
            None,
            HandlerRef::UserHandler("greet"),
            false,
            EntryKind::Invocation,
            &[ScopeCounter::Admitted],
        ),
    ] {
        let qid = VQueueId::custom(
            HashPartitioner::compute_partition_key(scope.unwrap_or("unscoped")),
            "counters",
        );
        let context = EntryContext {
            qid: &qid,
            target: &EntryTargetRef::VirtualObject {
                scope,
                service: "Greeter",
                key: "k",
                handler,
            },
            origin: if limited {
                EntryOrigin {
                    invoked_by_service: None,
                    limit_key: &limit_key,
                }
            } else {
                EntryOrigin::default()
            },
        };
        for counter in counters {
            tx.count_scope_entry(&context, kind, *counter);
        }
    }
    for bytes in [100, 4096] {
        tx.count_scope_journal_entry(
            HashPartitioner::compute_partition_key("tenant-1"),
            &EntryTargetRef::VirtualObject {
                scope: Some("tenant-1"),
                service: "Greeter",
                key: "k",
                handler: HandlerRef::UserHandler("greet"),
            },
            EntryOrigin::default(),
            bytes,
        );
    }
    tx.commit().await.unwrap();
    drop(tx);

    let [old, new] = differential_sessions(&manager).await;
    let columns = "scope, l1, l2, service_name, handler, kind, num_admitted_total, \
                   num_succeeded_total, num_failed_total, num_killed_total, num_cancelled_total, \
                   num_journal_entries_total, journal_entry_bytes_total";
    for sql in [
        format!("SELECT {columns} FROM sys_scope_counters ORDER BY scope, l1, kind"),
        format!("SELECT {columns} FROM sys_scope_counters WHERE scope = 'tenant-1' ORDER BY l1"),
        "SELECT scope, SUM(num_admitted_total) FROM sys_scope_counters GROUP BY scope ORDER BY scope"
            .into(),
        "SELECT scope FROM sys_scope_counters WHERE service_name = 'Greeter' AND l1 IS NULL \
         ORDER BY scope"
            .into(),
        "SELECT COUNT(*) FROM sys_scope_counters WHERE scope = 'missing'".into(),
    ] {
        assert_eq!(
            rows(new.as_ref(), &sql).await,
            rows(old.as_ref(), &sql).await,
            "{sql}"
        );
    }
    assert_eq!(
        rows(
            new.as_ref(),
            &format!("SELECT {columns} FROM sys_scope_counters ORDER BY scope, l1, kind")
        )
        .await,
        [
            [
                "tenant-1",
                "acme",
                "eu",
                "Greeter",
                "greet",
                "invocation",
                "1",
                "0",
                "0",
                "1",
                "0",
                "0",
                "0"
            ],
            [
                "tenant-1",
                "",
                "",
                "Greeter",
                "greet",
                "invocation",
                "2",
                "1",
                "0",
                "0",
                "0",
                "2",
                "4196"
            ],
            [
                "tenant-2",
                "",
                "",
                "Greeter",
                "",
                "state-mutation",
                "1",
                "0",
                "1",
                "0",
                "0",
                "0",
                "0"
            ],
        ]
    );
}
