// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::prelude::{SessionContext, col, lit};
use futures::TryStreamExt;
use tokio_util::sync::CancellationToken;

use restate_clock::UniqueTimestamp;
use restate_partition_store::PartitionStoreManager;
use restate_rocksdb::RocksDbManager;
use restate_storage_api::Transaction;
use restate_storage_api::fsm_table::WriteFsmTable;
use restate_storage_api::invocation_status_table::{
    CompletedInvocation, CompletedResult, CompletionStatus, InFlightInvocationMetadata,
    InboxedInvocation, InvocationStatus, PreFlightInvocationMetadata, ResponseResultRef,
    ScheduledInvocation, StatusTimestamps, WriteInvocationStatusTable,
};
use restate_storage_api::vqueue_table::stats::EntryStatistics;
use restate_storage_api::vqueue_table::{
    EntryContext, EntryKey, EntryMetadata, EntryStateRef, Stage, Status, WriteVQueueTable,
};
use restate_storage_query_api::QuerySession;
use restate_storage_query_api::tables::invocation_status::InvocationStatus as InvocationStatusSchema;
use restate_types::LimitKey;
use restate_types::blob::BlobId;
use restate_types::config::{Configuration, QueryEngineOptions};
use restate_types::errors::{KILLED_INVOCATION_ERROR, codes};
use restate_types::identifiers::{
    BaseEntryId, InvocationId, InvocationUuid, PartitionId, ServiceId, WithPartitionKey,
};
use restate_types::invocation::{
    InvocationTarget, Source, VirtualObjectHandlerType, WorkflowHandlerType,
};
use restate_types::logs::Lsn;
use restate_types::partition_table::Partition;
use restate_types::partitions::features::PersistedFeatures;
use restate_types::sharding::KeyRange;
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::{EntryId, EntryTargetExt, EntryTargetRef, HandlerRef, Seq, VQueueId};
use restate_util_string::ReString;
use restate_worker_api::CapturedPartitionRead;

use crate::access::PrimaryRead;
use crate::mocks::{differential_sessions, rows, v2_session};
use crate::table_providers::{PartitionReadContext, ScanPartition};

use super::StatusScanner;

#[restate_core::test]
async fn persisted_invocations_match_v1_for_scans_lookups_and_projections() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    let mut tx = store.transaction();
    let ids: Vec<_> = (0..32)
        .map(|index| InvocationId::from_parts(index, InvocationUuid::from_u128(index.into())))
        .collect();
    // Every invocation was sent with a delay, so each status has a start time.
    let due = MillisSinceEpoch::new(1_800_000_000_000);
    let in_flight = || {
        let mut metadata = InFlightInvocationMetadata::mock();
        metadata.execution_time = Some(due);
        metadata
    };
    let pre_flight = || {
        let mut metadata = PreFlightInvocationMetadata::mock();
        metadata.execution_time = Some(due);
        metadata
    };
    for (index, id) in ids.iter().enumerate() {
        // Completed with the result stored in the output blob, or a kill
        let completed = |response_result| {
            InvocationStatus::Completed(CompletedInvocation {
                response_result,
                execution_time: Some(due),
                ..CompletedInvocation::mock_neo()
            })
        };
        let blob_id = BlobId::for_journal_entry(
            &BaseEntryId::from(id).canonicalize(Seq::new(1)),
            1,
            MillisSinceEpoch::new(0),
            Lsn::new(2),
        );
        let status = match index % 9 {
            0 => InvocationStatus::Invoked(in_flight()),
            1 => {
                let mut completed = CompletedInvocation::mock_neo();
                completed.execution_time = Some(due);
                InvocationStatus::Completed(completed)
            }
            6 => completed(ResponseResultRef::Failure(KILLED_INVOCATION_ERROR)),
            7 => completed(ResponseResultRef::Completed(CompletedResult {
                blob_id,
                status: CompletionStatus::Failure {
                    code: codes::INTERNAL,
                    message: "boom".into(),
                },
            })),
            8 => completed(ResponseResultRef::Completed(CompletedResult {
                blob_id,
                status: CompletionStatus::Success,
            })),
            2 => InvocationStatus::Paused(in_flight()),
            3 => InvocationStatus::Suspended {
                metadata: in_flight(),
                awaiting_on: restate_types::journal_v2::UnresolvedFuture::unknown_from_iter([
                    restate_types::journal_v2::NotificationId::for_completion(1),
                    restate_types::journal_v2::NotificationId::SignalIndex(10),
                ]),
            },
            4 => InvocationStatus::Scheduled(ScheduledInvocation {
                metadata: pre_flight(),
            }),
            _ => InvocationStatus::Inboxed(InboxedInvocation {
                inbox_sequence_number: 1,
                metadata: pre_flight(),
            }),
        };
        tx.put_invocation_status(id, &status).unwrap();
    }
    tx.commit().await.unwrap();
    drop(tx);
    let [old, new] = differential_sessions(&manager).await;
    let mut keys = ids.iter().map(|id| format!("'{id}'")).collect::<Vec<_>>();
    keys.push(format!(
        "'{}'",
        InvocationId::from_parts(100, InvocationUuid::from_u128(100))
    ));
    for sql in [
        "SELECT * FROM sys_invocation_status ORDER BY id".to_owned(),
        "SELECT COUNT(*) FROM sys_invocation_status".into(),
        "SELECT * FROM sys_invocation ORDER BY id".into(),
        "SELECT status, COUNT(*) FROM sys_invocation GROUP BY status ORDER BY status".into(),
        format!("SELECT * FROM sys_invocation_status WHERE id IN ({}) ORDER BY id", keys.join(",")),
        format!("SELECT id, status FROM sys_invocation_status WHERE id = '{}'", ids[5]),
        "SELECT id, status FROM sys_invocation_status WHERE partition_key >= 3 ORDER BY id LIMIT 3 OFFSET 2".into(),
        "SELECT scheduled_start_at FROM sys_invocation_status ORDER BY id".into(),
    ] {
        assert_eq!(rows(new.as_ref(), &sql).await, rows(old.as_ref(), &sql).await, "{sql}");
    }
    assert_eq!(
        rows(new.as_ref(), "SELECT COUNT(*) FROM sys_invocation_status").await,
        [["32"]]
    );
    // `scheduled_start_at` shows whenever it is selected, without `scheduled_at`
    // beside it: alone, in a filter, and through `sys_invocation`.
    for engine in [new.as_ref(), old.as_ref()] {
        for sql in [
            "SELECT COUNT(scheduled_start_at) FROM sys_invocation_status",
            "SELECT COUNT(scheduled_start_at) FROM sys_invocation",
            "SELECT COUNT(*) FROM sys_invocation_status \
             WHERE scheduled_start_at = to_timestamp_millis(1800000000000)",
        ] {
            assert_eq!(rows(engine, sql).await, [["32"]], "{sql}");
        }
    }
    // Without entries, no invocation has a stage or effective status, and
    // whether it `completed` comes from its status: 13 of the 32 did. V1 agrees.
    for engine in [new.as_ref(), old.as_ref()] {
        assert_eq!(
            rows(
                engine,
                "SELECT stage, effective_status, completed, COUNT(*) FROM sys_invocation \
                 GROUP BY stage, effective_status, completed ORDER BY completed"
            )
            .await,
            [["", "", "false", "19"], ["", "", "true", "13"]]
        );
    }
    // `sys_invocation` shows each invocation's `canonical_id` as its status does.
    assert_eq!(
        rows(
            new.as_ref(),
            "SELECT COUNT(*) FROM sys_invocation i JOIN sys_invocation_status s ON i.id = s.id \
             WHERE i.canonical_id IS NOT DISTINCT FROM s.canonical_id"
        )
        .await,
        [["32"]]
    );
    assert_eq!(
        rows(
            new.as_ref(),
            "SELECT COUNT(*) FROM sys_invocation_status WHERE id = 'invalid'"
        )
        .await,
        [["0"]]
    );

    // SQL routes literal IDs to multi-get; the scan path navigates the same
    // restriction by key. Missing IDs and limits hold on that path too, and a
    // JOIN's partition keys, single or a range, leave out the other IDs.
    let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
    let context = PartitionReadContext::from_capture(CapturedPartitionRead {
        partition: PartitionId::MIN,
        storage: Some(snapshot),
        live: Default::default(),
        timing: restate_worker_api::CaptureTiming::admitted_at(tokio::time::Instant::now()),
    })
    .with_query_io(crate::mocks::query_io());
    let schema = InvocationStatusSchema::arrow_schema();
    let df_schema = DFSchema::try_from(schema.as_ref().clone()).unwrap();
    let missing = InvocationId::from_parts(4, InvocationUuid::from_u128(100));
    let filter = col("id").in_list(
        [ids[3], ids[5], missing]
            .iter()
            .map(|id| lit(ScalarValue::Utf8(Some(id.to_string()))))
            .collect(),
        false,
    );
    let predicate = SessionContext::new()
        .create_physical_expr(filter, &df_schema)
        .unwrap();
    for (limit, keys, expected) in [
        (None, vec![], vec![ids[3], ids[5]]),
        (Some(1), vec![], vec![ids[3]]),
        (None, vec![KeyRange::new(5, 5)], vec![ids[5]]),
        (None, vec![KeyRange::new(4, 9)], vec![ids[5]]),
    ] {
        let batches = Arc::new(StatusScanner)
            .prepare_read_within(
                PrimaryRead::Scan,
                schema.clone(),
                Some(Arc::clone(&predicate)),
                limit,
                &keys,
            )
            .unwrap()
            .execute(context.clone(), 8, Default::default())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let found: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                let column = batch.column_by_name("id").unwrap();
                (0..batch.num_rows()).map(|row| array_value_to_string(column, row).unwrap())
            })
            .collect();
        let expected: Vec<_> = expected.iter().map(ToString::to_string).collect();
        assert_eq!(
            found, expected,
            "scan_path_ids_with_limit_{limit:?}_keys_{keys:?}"
        );
    }
}

/// The workflow page and its variants, read through the entry index, match V1:
/// newest created first, the query's other conditions applied before LIMIT,
/// completed invocations included, state mutations and other services skipped.
/// Until the partition has fully migrated to vqueues, the read scans instead.
/// An invocation the index lacks (impossible once migrated) shows which path
/// a read took.
///
/// The planner reads the index for the newest or oldest rows of named
/// services, whatever the other conditions; each returned row is checked
/// against all of them. The UI's other queries scan, and match V1 too. A
/// service's newest scheduled invocations come none at first, then two behind
/// 300 others.
#[restate_core::test]
async fn invocations_read_through_the_entry_index_match_v1() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    let mut config = Configuration::default();
    config.common.experimental.set_indexes(true);
    // The indexes register on a migrated partition; the read checks the
    // migration again in its own snapshot, which the test then takes back to
    // show the scan.
    store.mark_fully_migrated_to_vqueues().await;
    store
        .verify_and_run_migrations(CancellationToken::new(), &config)
        .await
        .unwrap();
    let mut tx = store.transaction();
    tx.put_state_machine_features(&PersistedFeatures::default())
        .unwrap();
    tx.commit().await.unwrap();
    drop(tx);
    // The planner reads the index only where it's maintained.
    Configuration::set(config.clone());

    const BASE: u64 = 1_744_010_000_000;
    let targets = [
        InvocationTarget::workflow("Promises", "w", "promise", WorkflowHandlerType::Shared),
        InvocationTarget::workflow("Promises", "w", "run", WorkflowHandlerType::Workflow),
        InvocationTarget::virtual_object(
            "Promises",
            "o",
            "promise",
            VirtualObjectHandlerType::Shared,
        ),
        InvocationTarget::service("Utils", "call"),
    ];
    let qid = VQueueId::custom(7, "q");
    let mut tx = store.transaction();
    // In the index's Promises runs, but no invocation.
    let mutation = UniqueTimestamp::from_unix_millis_unchecked(MillisSinceEpoch::new(BASE + 70));
    let mutation_key = EntryKey::new(
        false,
        mutation.to_unix_millis(),
        1,
        EntryId::new(restate_types::vqueues::EntryKind::StateMutation, [9; 16]),
    );
    tx.create_vqueue_entry_status(
        &EntryContext {
            qid: &qid,
            target: &EntryTargetRef::VirtualObject {
                scope: None,
                service: "Promises",
                key: "o",
                handler: HandlerRef::StateMutation,
            },
            origin: Default::default(),
        },
        EntryStateRef {
            stage: Stage::Inbox,
            status: Status::New,
            entry_key: &mutation_key,
            metadata: &EntryMetadata::default(),
            stats: &EntryStatistics::new(mutation, mutation_key.run_at()),
        },
    );
    // Every third invocation completed, every ninth killed; the others are
    // running. Their entries are in the stage and status that goes with that.
    let mut put = |index: u64, created: u64, target: &InvocationTarget, entry: bool| {
        let id = InvocationId::from_parts(index * 997, InvocationUuid::from_u128(index.into()));
        let created = MillisSinceEpoch::new(created);
        let (status, stage, entry_status) = if index.is_multiple_of(3) {
            let mut completed = CompletedInvocation::mock_neo();
            completed.invocation_target = target.clone();
            completed.timestamps = StatusTimestamps::init(created);
            completed.creation_seq = Some(Seq::new(index));
            let outcome = if index.is_multiple_of(9) {
                completed.response_result = ResponseResultRef::Failure(KILLED_INVOCATION_ERROR);
                Status::Killed
            } else {
                Status::Succeeded
            };
            (
                InvocationStatus::Completed(completed),
                Stage::Finished,
                outcome,
            )
        } else {
            let mut invoked = InFlightInvocationMetadata::mock();
            invoked.invocation_target = target.clone();
            invoked.timestamps = StatusTimestamps::init(created);
            invoked.creation_seq = Some(Seq::new(index));
            (
                InvocationStatus::Invoked(invoked),
                Stage::Running,
                Status::Started,
            )
        };
        tx.put_invocation_status(&id, &status).unwrap();
        if entry {
            // A queue shares its invocations' partition key.
            let qid = VQueueId::custom(id.partition_key(), "q");
            let created = UniqueTimestamp::from_unix_millis_unchecked(created);
            let key = EntryKey::new(false, created.to_unix_millis(), index, EntryId::from(id));
            tx.create_vqueue_entry_status(
                &EntryContext {
                    qid: &qid,
                    target: &target.entry_target_ref(),
                    origin: Default::default(),
                },
                EntryStateRef {
                    stage,
                    status: entry_status,
                    entry_key: &key,
                    metadata: &EntryMetadata::default(),
                    stats: &EntryStatistics::new(created, key.run_at()),
                },
            );
        }
        id
    };
    // Pairs share a creation time; the workflow page's invocations don't.
    for index in 0..240 {
        let target = &targets[index as usize % targets.len()];
        put(index, BASE + (index / 2) * 7, target, true);
    }
    // More services in one hour than one read merges, stored oldest first: a
    // read of that hour scans.
    for service in 0..257 {
        let target = InvocationTarget::service(format!("Many{service}"), "h");
        put(2000 + service, BASE + 10_000 + service * 7, &target, true);
    }
    let many = |order: &str| {
        format!(
            "SELECT id, created_at FROM sys_invocation_status \
             WHERE created_at >= to_timestamp_millis({}) \
             AND created_at < to_timestamp_millis({}) \
             ORDER BY created_at {order} LIMIT 3",
            BASE + 10_000,
            BASE + 12_000
        )
    };
    // A service with many invocations, none of them scheduled yet, created in
    // pairs at the same time.
    let counter = |key: String| {
        InvocationTarget::virtual_object("Counter", key, "add", VirtualObjectHandlerType::Exclusive)
    };
    let mut created_of = HashMap::new();
    for n in 0..300u64 {
        let created = BASE + 50_000 + n.div_ceil(2) * 3;
        let id = put(3000 + n, created, &counter(format!("c{n}")), true);
        created_of.insert(id.to_string(), created);
    }
    // Stored later: two scheduled invocations, older than the others.
    let scheduled_id = |n: u64| {
        InvocationId::from_parts(
            (4000 + n) * 997,
            InvocationUuid::from_u128((4000 + n).into()),
        )
    };
    let scheduled_at = |n: u64| BASE + 49_000 + n;
    for n in 0..2 {
        created_of.insert(scheduled_id(n).to_string(), scheduled_at(n));
    }
    // The oldest of the workflow page's invocations, so that it isn't on the page.
    let orphan = put(1000, BASE - 1000, &targets[0], false);
    tx.commit().await.unwrap();
    drop(tx);

    let [old, new] = differential_sessions(&manager).await;
    // Queries the UI sends, byte for byte.
    let page = include_str!("../../ui_queries/workflow_page.sql");
    let oldest = include_str!("../../ui_queries/service_oldest.sql");
    let scheduled = include_str!("../../ui_queries/service_scheduled_newest.sql");
    // Every completed invocation of a service, by outcome: Utils' succeeded and
    // killed ones, through the Finished lanes.
    let outcomes =
        include_str!("../../ui_queries/service_outcomes_newest.sql").replace("'State'", "'Utils'");
    // Diagnostic: the same service, newest first, through the index.
    let newest_counter = oldest.replace("ASC", "DESC");
    // Every invocation of a service, newest first: the orphan is the oldest.
    let promises = "SELECT id FROM sys_invocation_status WHERE target_service_name = 'Promises' \
        ORDER BY created_at DESC NULLS LAST LIMIT 1000";
    // The newest rows of named services, or the oldest, under conditions on
    // what the read navigates, the service type and the key's presence: read
    // through the index, forward or backward, wherever NULLs go, as
    // `created_at` is never NULL. Rows that share a creation time differ only
    // in it.
    let window = |order: &str| {
        format!(
            "SELECT created_at FROM sys_invocation_status WHERE target_service_name = 'Promises' \
             AND target_handler_name IN ('promise', 'run') \
             AND created_at >= to_timestamp_millis({}) \
             AND created_at < to_timestamp_millis({}) \
             ORDER BY created_at {order} NULLS LAST LIMIT 7",
            BASE + 10,
            BASE + 400
        )
    };
    // A page of invocations of some statuses. Rows that share a creation time
    // and a status are equal.
    let status_page = |condition: &str, order: &str, limit: u32| {
        format!(
            "SELECT created_at, status, completion_result FROM sys_invocation_status \
             WHERE {condition} ORDER BY created_at {order} NULLS LAST LIMIT {limit}"
        )
    };
    // The queries the assertions below name.
    let offset_page = page.replace("LIMIT 51", "LIMIT 9 OFFSET 40");
    let many_newest = many("DESC NULLS LAST");
    let window_oldest = window("ASC");
    let many_oldest = many("ASC");
    let failed_page = status_page("completion_result = 'failure'", "DESC", 10);
    let not_completed = status_page("status != 'completed'", "DESC", 20);
    let not_completed_or_paused = status_page("status NOT IN ('completed', 'paused')", "DESC", 10);
    // Statuses whose entries can be in every lane: the creation index,
    // checking them. Only the creation times: rows of several statuses share
    // them.
    let every_lane = "SELECT created_at FROM sys_invocation_status \
        WHERE status IN ('inboxed', 'scheduled', 'invoked', 'suspended', 'paused', 'completed') \
        ORDER BY created_at DESC NULLS LAST LIMIT 20";
    // A range of handlers, checked on the index's values.
    let handler_range = page.replace(
        "target_handler_name = 'promise'",
        "target_handler_name >= 'p' AND target_handler_name < 'q'",
    );
    let view_status_page = "SELECT id, status, target FROM sys_invocation \
        WHERE target_service_name = 'Promises' AND target_handler_name = 'promise' \
        ORDER BY created_at DESC NULLS LAST LIMIT 9";
    // The view passes the entry's stage and effective status through to the
    // table's read as they are: conditions the status index's lanes narrow by.
    let view_page = "SELECT id, stage, effective_status FROM sys_invocation \
        WHERE stage = 'finished' AND effective_status = 'killed' \
        AND target_service_name = 'Promises' ORDER BY created_at DESC NULLS LAST LIMIT 9";
    let indexed = [
        page.to_owned(),
        offset_page.clone(),
        many_newest.clone(),
        window("DESC"),
        newest_counter.clone(),
        page.replace("DESC NULLS LAST", "DESC NULLS FIRST"),
        page.replace("DESC NULLS LAST", "DESC"),
        // Backwards: Counter's one run, past many windows of statuses; two
        // runs of a time window, each read back from the window's end; and
        // too many runs, which scan and sort oldest first.
        oldest.to_owned(),
        oldest.replace("LIMIT 250", "LIMIT 9 OFFSET 240"),
        window_oldest.clone(),
        many_oldest.clone(),
        // Through the status index: the service's scheduled invocations, the
        // running ones, the failed ones and the completed ones, newest or
        // oldest first.
        scheduled.to_owned(),
        status_page("status = 'invoked'", "DESC", 20),
        failed_page.clone(),
        status_page(
            "status = 'completed' AND completion_result = 'failure' \
             AND target_service_name = 'Promises'",
            "ASC",
            10,
        ),
        status_page("status = 'completed'", "DESC", 20),
        // The status's values are complete: excluding some selects the others'
        // lanes, here those of invocations that haven't completed.
        not_completed.clone(),
        not_completed_or_paused.clone(),
        // 40 of the workflow page's invocations are running: the newest 20
        // leave out the oldest, which has no entry.
        page.replace("target_service_key IS NOT NULL", "status = 'invoked'")
            .replace("LIMIT 51", "LIMIT 20"),
        // Any other condition is checked on each candidate: a column the
        // index doesn't hold, a function, the UI's outcome alternatives.
        page.replace("target_service_key IS NOT NULL", "idempotency_key IS NULL"),
        page.replace(
            "target_service_key IS NOT NULL",
            "LOWER(target_handler_name) = 'promise'",
        ),
        outcomes.clone(),
        every_lane.into(),
        handler_range.clone(),
        // Pages of the view: its sort and LIMIT reach the table through the
        // view's outer join to the invoker's state.
        view_status_page.to_owned(),
        view_page.to_owned(),
    ];
    // Scanned: another order, or a tie-breaker.
    let scans = [page.replace("NULLS LAST", "NULLS LAST, id")];
    // No LIMIT, and only what the status index's keys hold: its keys alone,
    // instead of a scan (G6). Not `Promises`, whose impossible orphan no index
    // finds.
    let walked = "SELECT target_service_name, COUNT(*) FROM sys_invocation_status \
         WHERE target_service_name IN ('Utils', 'Missing') \
         GROUP BY target_service_name ORDER BY target_service_name";
    let sorted = |mut rows: Vec<Vec<String>>| {
        rows.sort();
        rows
    };
    // Each query's rows match V1's. Counter's pages have no tie-breaker, and
    // its invocations come in pairs created together, which a LIMIT or OFFSET
    // may split: there, both return the same creation times, each invocation
    // once, and the full pages the 250 oldest (or newest) stored.
    let matches_v1 = async |sql: &str, scheduled_stored: bool| {
        let (actual, expected) = (rows(new.as_ref(), sql).await, rows(old.as_ref(), sql).await);
        if !sql.contains("'Counter'") || sql == scheduled {
            assert_eq!(actual, expected, "{sql}");
            return;
        }
        let times = |rows: &[Vec<String>]| -> Vec<u64> {
            rows.iter().map(|row| created_of[&row[0]]).collect()
        };
        assert_eq!(times(&actual), times(&expected), "{sql}");
        for rows in [&actual, &expected] {
            assert_eq!(
                rows.iter().collect::<HashSet<_>>().len(),
                rows.len(),
                "{sql}"
            );
        }
        let newest_first = sql == newest_counter;
        if sql != oldest && !newest_first {
            return;
        }
        let mut stored: Vec<u64> = created_of.values().copied().collect();
        stored.sort_unstable();
        let stored = &stored[if scheduled_stored { 0 } else { 2 }..];
        let page: Vec<u64> = if newest_first {
            stored.iter().rev().take(250).copied().collect()
        } else {
            assert_eq!(stored[249], stored[250], "the LIMIT splits a pair");
            stored[..250].to_vec()
        };
        for rows in [&actual, &expected] {
            let times: Vec<_> = rows.iter().map(|row| created_of[&row[0]]).collect();
            assert_eq!(times, page, "{sql}");
            assert_eq!(rows.iter().collect::<HashSet<_>>().len(), 250, "{sql}");
        }
    };
    let explained = async |sql: &str| {
        rows(new.as_ref(), &format!("EXPLAIN {sql}"))
            .await
            .concat()
            .join("\n")
    };
    // EXPLAIN ANALYZE shows which path the partition's read took.
    let analyzed = async |sql: &str| {
        rows(new.as_ref(), &format!("EXPLAIN ANALYZE {sql}"))
            .await
            .concat()
            .join("\n")
    };
    let orphaned = async || {
        rows(new.as_ref(), promises)
            .await
            .concat()
            .contains(&orphan.to_string())
    };
    // The planner's choice holds whatever the partition's state.
    for sql in &indexed {
        let plan = explained(sql).await;
        assert!(plan.contains("IndexScanExec"), "{sql}: {plan}");
    }
    // The outcome alternatives all fix the status to `completed`: the Finished
    // lanes of the status index. Exclusions select the other statuses' lanes.
    for sql in [&outcomes, &not_completed, &not_completed_or_paused] {
        let plan = explained(sql).await;
        assert!(
            plan.contains("index=entry_by_status_created/1"),
            "{sql}: {plan}"
        );
    }
    let plan = explained(every_lane).await;
    assert!(
        plan.contains("index=entry_by_created/1"),
        "{every_lane}: {plan}"
    );
    let plan = explained(walked).await;
    assert!(
        plan.contains("index=entry_by_status_created/1"),
        "{walked}: {plan}"
    );
    for sql in &scans {
        let plan = explained(sql).await;
        assert!(
            plan.contains("TableScanExec") && !plan.contains("IndexScanExec"),
            "{sql}: {plan}"
        );
        assert!(!rows(new.as_ref(), sql).await.is_empty(), "{sql}");
    }
    let plan = explained(view_page).await;
    let read = plan
        .lines()
        .find(|line| line.contains("IndexScanExec: table=sys_invocation_status"))
        .unwrap();
    assert!(
        read.contains("index=entry_by_status_created/1")
            && read.contains("stage@")
            && read.contains("effective_status@"),
        "{plan}"
    );
    // A partition that can't keep the index's order keeps the newest rows that
    // meet the query's conditions, OFFSET included.
    assert!(explained(page).await.contains("fallback_fetch=51"));
    assert!(explained(&offset_page).await.contains("fallback_fetch=49"));

    // Not migrated: the index path scans, and finds the invocation without an entry.
    for sql in indexed.iter().chain(&scans) {
        matches_v1(sql, false).await;
    }
    matches_v1(walked, false).await;
    let plan = analyzed(page).await;
    assert!(
        plan.contains("entry_index_scans=1") && !plan.contains("entry_index_reads=1"),
        "{plan}"
    );
    assert_eq!(
        metric(&plan, "entry_index_scans_not_migrated"),
        Some(1),
        "{plan}"
    );
    // The scanning partition emits only the newest 51 of its 61 matches.
    let source = plan
        .lines()
        .find(|line| line.contains("IndexScanExec"))
        .unwrap();
    assert_eq!(metric(source, "output_rows"), Some(51), "{source}");
    assert!(orphaned().await);

    // Fully migrated: the index is read. Only the impossible orphan differs.
    let mut tx = store.transaction();
    tx.put_state_machine_features(&PersistedFeatures {
        vqueues: true,
        ..Default::default()
    })
    .unwrap();
    tx.commit().await.unwrap();
    drop(tx);
    for sql in indexed.iter().chain(&scans) {
        matches_v1(sql, false).await;
    }
    matches_v1(walked, false).await;
    assert!(!orphaned().await);

    // Each invocation shows its entry's stage and effective status, whether a
    // scan reads the entries in step, lookups fetch them, an index window
    // fetches them, or a status lane's keys tell them. The orphan has none, so
    // neither, and whether it `completed` comes from its status.
    let columns = "SELECT id, stage, effective_status, completed FROM sys_invocation_status";
    let promises_by = |condition: &str, order: &str| {
        format!(
            "{columns} WHERE target_service_name = 'Promises' {condition} \
             ORDER BY created_at DESC NULLS LAST{order} LIMIT 1000"
        )
    };
    let scanned = sorted(rows(new.as_ref(), &promises_by("", ", id")).await);
    let orphan_row = vec![
        orphan.to_string(),
        String::new(),
        String::new(),
        "false".into(),
    ];
    assert!(scanned.contains(&orphan_row), "{scanned:?}");
    // V1 reads the entries through the same cursor.
    assert_eq!(
        sorted(rows(old.as_ref(), &promises_by("", ", id")).await),
        scanned,
        "v1 scan"
    );
    // The entry's stage and effective status narrow the status index's lanes
    // as the public status does, and `completed` either way. Promises has no
    // failed or scheduled invocations: those pages are empty.
    for (condition, index, found) in [
        ("", "entry_by_created/1", true),
        (
            "AND status = 'completed'",
            "entry_by_status_created/1",
            true,
        ),
        ("AND completed", "entry_by_status_created/1", true),
        ("AND NOT completed", "entry_by_status_created/1", true),
        (
            "AND effective_status = 'killed'",
            "entry_by_status_created/1",
            true,
        ),
        (
            "AND effective_status = 'failed'",
            "entry_by_status_created/1",
            false,
        ),
        (
            "AND effective_status IN ('running', 'suspended')",
            "entry_by_status_created/1",
            true,
        ),
        (
            "AND effective_status <> 'succeeded'",
            "entry_by_status_created/1",
            true,
        ),
        ("AND stage = 'finished'", "entry_by_status_created/1", true),
        (
            "AND stage = 'inbox' AND effective_status = 'scheduled'",
            "entry_by_status_created/1",
            false,
        ),
    ] {
        let sql = promises_by(condition, "");
        let plan = explained(&sql).await;
        assert!(plan.contains(&format!("index={index}")), "{sql}: {plan}");
        let mut expected = sorted(rows(new.as_ref(), &promises_by(condition, ", id")).await);
        expected.retain(|row| *row != orphan_row);
        assert_eq!(!expected.is_empty(), found, "{sql}");
        assert_eq!(sorted(rows(new.as_ref(), &sql).await), expected, "{sql}");
    }
    let some: Vec<_> = scanned.iter().step_by(7).collect();
    let listed = some
        .iter()
        .map(|row| format!("'{}'", row[0]))
        .collect::<Vec<_>>();
    let lookups = format!("{columns} WHERE id IN ({})", listed.join(","));
    let some: Vec<_> = some.into_iter().cloned().collect();
    for engine in [new.as_ref(), old.as_ref()] {
        assert_eq!(sorted(rows(engine, &lookups).await), some, "lookups");
    }
    // Entries agree with statuses: completed invocations are finished, killed
    // ones failed and running ones invoked, apart from the orphan. The same
    // conditions select the same invocations through the view, in both engines.
    let count = async |engine: &dyn QuerySession, table: &str, condition: &str| -> u64 {
        rows(
            engine,
            &format!("SELECT COUNT(*) FROM {table} WHERE {condition}"),
        )
        .await[0][0]
            .parse()
            .unwrap()
    };
    let killed = count(
        old.as_ref(),
        "sys_invocation_status",
        "completion_result = 'failure'",
    )
    .await;
    let running = count(old.as_ref(), "sys_invocation_status", "status = 'invoked'").await - 1;
    assert!(killed > 0 && running > 0);
    for (engine, v1, table) in [(new.as_ref(), false), (old.as_ref(), true)]
        .into_iter()
        .flat_map(|(engine, v1)| {
            ["sys_invocation_status", "sys_invocation"].map(|table| (engine, v1, table))
        })
    {
        assert_eq!(
            count(engine, table, "effective_status = 'killed'").await,
            killed,
            "{table}"
        );
        assert_eq!(
            count(engine, table, "effective_status = 'running'").await,
            running,
            "{table}"
        );
        assert_eq!(
            count(engine, table, "completed <> (status = 'completed')").await,
            0,
            "{table}"
        );
        // The orphan shows NULLs. In V2, as for a stage this version doesn't
        // know, the logical columns are never NULL, so `IS NULL` selects nothing;
        // V1 evaluates it on the rows and selects the orphan.
        assert_eq!(
            rows(
                engine,
                &format!(
                    "SELECT stage, effective_status, completed FROM {table} WHERE id = '{orphan}'"
                )
            )
            .await,
            [["", "", "false"]],
            "{table}"
        );
        assert_eq!(
            count(engine, table, "stage IS NULL OR effective_status IS NULL").await,
            u64::from(v1),
            "{table}"
        );
    }
    // A LIMIT without an ORDER BY, as the UI's lists send, reads an index and
    // stops: any rows meeting the conditions will do, so each page holds the
    // LIMIT's count of them, all matches.
    // The UI's outcome list as it sends it, byte for byte, without an order:
    // any 250 of Utils' completed invocations, through the Finished lanes.
    let original = include_str!("../../ui_queries/service_outcomes_any.sql");
    let original_all = original.replace("\n      LIMIT 250", "");
    assert_ne!(original_all, original);
    let unordered = [
        (original, "entry_by_status_created/1", original_all.as_str()),
        (
            "SELECT ss.id AS id FROM sys_invocation_status ss \
             WHERE ss.target_service_name IN ('Utils') LIMIT 25",
            "entry_by_created/1",
            "SELECT id FROM sys_invocation_status WHERE target_service_name = 'Utils'",
        ),
        (
            "SELECT ss.id AS id FROM sys_invocation_status ss \
             WHERE ss.status = 'invoked' AND ss.target_service_name IN ('Promises') \
             AND ss.partition_key BETWEEN 0 AND 18446744073709551615 LIMIT 10",
            "entry_by_status_created/1",
            "SELECT id FROM sys_invocation_status \
             WHERE status = 'invoked' AND target_service_name = 'Promises'",
        ),
        // The status's values are complete: excluding some selects the
        // others' lanes, here those of invocations that haven't completed.
        (
            "SELECT ss.id AS id FROM sys_invocation_status ss \
             WHERE ss.status != 'completed' AND ss.target_service_name IN ('Utils') LIMIT 10",
            "entry_by_status_created/1",
            "SELECT id FROM sys_invocation_status \
             WHERE status <> 'completed' AND target_service_name = 'Utils'",
        ),
        (
            "SELECT ss.id AS id FROM sys_invocation_status ss \
             WHERE ss.status NOT IN ('completed', 'paused') \
             AND ss.target_service_name IN ('Utils') LIMIT 10",
            "entry_by_status_created/1",
            "SELECT id FROM sys_invocation_status \
             WHERE status NOT IN ('completed', 'paused') AND target_service_name = 'Utils'",
        ),
        (
            "SELECT id FROM sys_invocation_status \
             WHERE target_service_name IN ('Utils') AND idempotency_key IS NULL LIMIT 25",
            "entry_by_created/1",
            "SELECT id FROM sys_invocation_status \
             WHERE target_service_name = 'Utils' AND idempotency_key IS NULL",
        ),
    ];
    for (sql, index, all) in unordered {
        let plan = explained(sql).await;
        assert!(
            plan.contains("IndexScanExec") && plan.contains(&format!("index={index}")),
            "{sql}: {plan}"
        );
        let page = rows(new.as_ref(), sql).await;
        let all: HashSet<_> = rows(old.as_ref(), all).await.into_iter().collect();
        assert!(!all.is_empty(), "{sql}");
        let limit: usize = sql.rsplit(' ').next().unwrap().parse().unwrap();
        assert_eq!(page.len(), limit.min(all.len()), "{sql}");
        assert!(page.iter().all(|row| all.contains(row)), "{sql}");
        assert_eq!(
            page.iter().collect::<HashSet<_>>().len(),
            page.len(),
            "{sql}"
        );
    }
    // Without a condition the index narrows by, it scans: the scan stops at
    // the LIMIT too.
    for sql in [
        "SELECT id FROM sys_invocation_status LIMIT 25",
        "SELECT id FROM sys_invocation_status WHERE idempotency_key IS NOT NULL LIMIT 25",
    ] {
        let plan = explained(sql).await;
        assert!(!plan.contains("IndexScanExec"), "{sql}: {plan}");
    }
    // The service's scheduled invocations, none yet, through the status index:
    // the scheduled lanes hold none of Counter's running invocations, so it
    // fetches no status. Its invoked ones are all of its active invocations,
    // and the read fetches their statuses only, not the partition's every
    // status. The newest failures read only failed keys.
    let count = async |condition: &str| -> u64 {
        rows(
            old.as_ref(),
            &format!("SELECT COUNT(*) FROM sys_invocation_status {condition}"),
        )
        .await[0][0]
            .parse()
            .unwrap()
    };
    let statuses = count("").await;
    let counter_active =
        count("WHERE target_service_name = 'Counter' AND status <> 'completed'").await;
    let status_source = |plan: &str| {
        plan.lines()
            .find(|line| line.contains("index=entry_by_status_created/1"))
            .unwrap()
            .to_owned()
    };
    // With a column the indexes' keys don't hold, the read fetches each status.
    // The UI's scheduled and oldest pages read only what the keys hold, and
    // fetch none (below).
    let fetching = |sql: &str| sql.replacen("SELECT", "SELECT modified_at,", 1);
    let source = status_source(&analyzed(&fetching(scheduled)).await);
    assert_eq!(metric(&source, "output_rows"), Some(0), "{source}");
    assert_eq!(metric(&source, "entry_index_statuses"), Some(0), "{source}");
    let invoked = scheduled.replace("'scheduled'", "'invoked'");
    let source = status_source(&analyzed(&fetching(&invoked)).await);
    assert_eq!(
        metric(&source, "entry_index_statuses"),
        Some(counter_active),
        "{source}"
    );
    let source = status_source(&analyzed(&invoked).await);
    assert_eq!(
        [
            metric(&source, "output_rows"),
            metric(&source, "entry_index_statuses")
        ],
        [Some(counter_active), Some(0)],
        "{source}"
    );
    assert!(
        counter_active < statuses / 3,
        "{counter_active} of {statuses}"
    );
    // Ten failures: one window of statuses, and fewer keys than the succeeded
    // invocations the read never visits.
    let succeeded = count("WHERE completion_result = 'success'").await;
    let failures = status_source(&analyzed(&fetching(&failed_page)).await);
    assert_eq!(
        metric(&failures, "entry_index_statuses"),
        Some(25),
        "{failures}"
    );
    assert!(
        metric(&failures, "entry_index_keys_examined").unwrap() < succeeded,
        "{failures}"
    );
    let expected = rows(old.as_ref(), promises).await;
    assert!(expected.concat().contains(&orphan.to_string()));
    assert_eq!(
        sorted(rows(new.as_ref(), promises).await),
        sorted(
            expected
                .into_iter()
                .filter(|row| !row.contains(&orphan.to_string()))
                .collect()
        )
    );
    // The page fetches only the "promise" handler's 120 statuses of the 175
    // its runs hold: the index keeps the handler in its value, and the read
    // checks it there before fetching.
    let plan = analyzed(page).await;
    assert!(
        plan.contains("entry_index_reads=1") && !plan.contains("entry_index_scans=1"),
        "{plan}"
    );
    assert_eq!(metric(&plan, "entry_index_statuses"), Some(120), "{plan}");
    // As does a range of handlers.
    let range = analyzed(&handler_range).await;
    assert_eq!(metric(&range, "entry_index_statuses"), Some(120), "{range}");
    // One run, ("Promises", "promise"), whatever the service's type; every one
    // of its keys examined at least once.
    assert_eq!(metric(&plan, "entry_index_runs"), Some(1), "{plan}");
    assert!(
        metric(&plan, "entry_index_keys_examined") >= Some(120),
        "{plan}"
    );
    // Oldest first, Counter's one run is read backwards: partitions merge
    // without a sort, and the read stops after the LIMIT, having fetched the
    // statuses of the windows it needed rather than all 300.
    let plan = explained(oldest).await;
    assert!(
        plan.contains("index=entry_by_created/1")
            && plan.contains("SortPreservingMergeExec")
            && !plan.contains("SortExec:"),
        "{plan}"
    );
    let plan = analyzed(&fetching(oldest)).await;
    assert!(plan.contains("entry_index_reads=1"), "{plan}");
    assert_eq!(metric(&plan, "entry_index_runs"), Some(1), "{plan}");
    assert_eq!(metric(&plan, "entry_index_statuses"), Some(275), "{plan}");
    assert!(
        metric(&plan, "entry_index_keys_examined") < Some(300),
        "{plan}"
    );
    // The UI's query reads the keys alone, as far.
    let plan = analyzed(oldest).await;
    assert_eq!(metric(&plan, "entry_index_statuses"), Some(0), "{plan}");
    assert!(
        metric(&plan, "entry_index_keys_examined") < Some(300),
        "{plan}"
    );
    // The time window's one run, the service in its hour, backwards: it reads
    // back from the window's end, examining none of the keys older than it, and
    // one window of statuses, of the window's two handlers, holds its 7 rows.
    let plan = analyzed(&fetching(&window_oldest)).await;
    assert_eq!(
        [
            "entry_index_runs",
            "entry_index_keys_examined",
            "entry_index_statuses"
        ]
        .map(|name| metric(&plan, name)),
        [Some(1), Some(33), Some(25)],
        "{plan}"
    );
    // The window's own query needs only what the keys hold, which the status
    // index's hold too, but it sorts: the creation index's keys alone, read in
    // order with its bound, not every status lane since the window's start.
    let plan = analyzed(&window_oldest).await;
    assert!(
        plan.contains("index=entry_by_created/1, fallback_fetch=7"),
        "{plan}"
    );
    assert_eq!(
        ["entry_index_runs", "entry_index_statuses"].map(|name| metric(&plan, name)),
        [Some(1), Some(0)],
        "{plan}"
    );
    // Too many runs: the read scans and sorts, before returning anything,
    // oldest first too.
    let plan = analyzed(&many_oldest).await;
    assert_eq!(
        metric(&plan, "entry_index_scans_too_many_runs"),
        Some(1),
        "{plan}"
    );
    // Too many runs: the read scans and sorts, before returning anything.
    let plan = analyzed(&many_newest).await;
    assert!(plan.contains("entry_index_scans=1"), "{plan}");
    assert_eq!(
        metric(&plan, "entry_index_scans_too_many_runs"),
        Some(1),
        "{plan}"
    );
    // The discovery that gave up examined keys, and says so.
    assert!(
        metric(&plan, "entry_index_keys_examined") > Some(0),
        "{plan}"
    );
    // The index's order satisfies the page's ORDER BY: partitions are merged,
    // not sorted, and the merge stops after the LIMIT.
    let plan = explained(page).await;
    assert!(
        plan.contains("IndexScanExec")
            && plan.contains("index=entry_by_created/1")
            && plan.contains("SortPreservingMergeExec")
            && !plan.contains("SortExec:"),
        "{plan}"
    );
    // The service's scheduled invocations: none, then two older than the 300
    // others. Newest first, the read rejects every other one before them.
    assert!(rows(new.as_ref(), scheduled).await.is_empty());
    let mut tx = store.transaction();
    for n in 0..2 {
        let id = scheduled_id(n);
        let mut metadata = PreFlightInvocationMetadata::mock_with_vqueue(id.partition_key());
        metadata.invocation_target = counter(format!("s{n}"));
        metadata.timestamps = StatusTimestamps::init(MillisSinceEpoch::new(scheduled_at(n)));
        metadata.creation_seq = Some(Seq::new(4000 + n));
        tx.put_invocation_status(
            &id,
            &InvocationStatus::Scheduled(ScheduledInvocation { metadata }),
        )
        .unwrap();
        // With its entry, as in any migrated partition.
        let created =
            UniqueTimestamp::from_unix_millis_unchecked(MillisSinceEpoch::new(scheduled_at(n)));
        let key = EntryKey::new(false, created.to_unix_millis(), 4000 + n, EntryId::from(id));
        tx.create_vqueue_entry_status(
            &EntryContext {
                qid: &VQueueId::custom(id.partition_key(), "q"),
                target: &counter(format!("s{n}")).entry_target_ref(),
                origin: Default::default(),
            },
            EntryStateRef {
                stage: Stage::Inbox,
                status: Status::Scheduled,
                entry_key: &key,
                metadata: &EntryMetadata::default(),
                stats: &EntryStatistics::new(created, key.run_at()),
            },
        );
    }
    tx.commit().await.unwrap();
    drop(tx);
    // Oldest first, the read now begins with them.
    matches_v1(oldest, true).await;
    matches_v1(scheduled, true).await;
    assert_eq!(
        sorted(rows(new.as_ref(), scheduled).await),
        sorted([0, 1].map(|n| vec![scheduled_id(n).to_string()]).into())
    );
    // Without a service, the index reads each hour's runs, one per service,
    // and returns V1's rows.
    let all_services = "SELECT id FROM sys_invocation_status WHERE target_handler_name = 'promise' \
        ORDER BY created_at DESC NULLS LAST LIMIT 5";
    let plan = explained(all_services).await;
    assert!(
        plan.contains("IndexScanExec") && plan.contains("index=entry_by_created/1"),
        "{plan}"
    );
    assert_eq!(
        rows(new.as_ref(), all_services).await,
        rows(old.as_ref(), all_services).await
    );
    // Where the index isn't maintained, the planner scans, with the same page.
    Configuration::set(Configuration::default());
    let plan = explained(page).await;
    assert!(
        plan.contains("TableScanExec") && !plan.contains("IndexScanExec"),
        "{plan}"
    );
    matches_v1(page, true).await;
    Configuration::set(config);

    // Broken correspondence fails the read instead of returning wrong rows: an
    // entry of another incarnation at the same time, an entry created at another
    // time than its invocation, or one without an invocation.
    let error = |sql: String| {
        let new = Arc::clone(&new);
        async move {
            match new.execute(&sql, Default::default()).await {
                Ok(response) => response.stream.try_collect::<Vec<_>>().await.err(),
                Err(error) => panic!("planning fails: {error}"),
            }
            .expect("the read fails")
            .to_string()
        }
    };
    // A keys-only read fetches no status, so it checks none of this: it reads
    // only a Complete index of a migrated partition, whose invocations and
    // entries are created and deleted together.
    let promises_fetched = fetching(promises);
    // Each newer than the last, so the read meets it first.
    for (index, seq, created, expected) in [
        (
            1000,
            1001,
            BASE - 1000,
            "but its vqueue entry by record 1001",
        ),
        (1000, 1000, BASE + 20_000, "but its vqueue entry at"),
        (1001, 1001, BASE + 30_000, "but no status"),
    ] {
        let id = InvocationId::from_parts(index * 997, InvocationUuid::from_u128(index.into()));
        let qid = VQueueId::custom(id.partition_key(), "q");
        let created = UniqueTimestamp::from_unix_millis_unchecked(MillisSinceEpoch::new(created));
        let key = EntryKey::new(false, created.to_unix_millis(), seq, EntryId::from(id));
        let mut tx = store.transaction();
        tx.create_vqueue_entry_status(
            &EntryContext {
                qid: &qid,
                target: &targets[0].entry_target_ref(),
                origin: Default::default(),
            },
            EntryStateRef {
                stage: Stage::Finished,
                status: Status::Succeeded,
                entry_key: &key,
                metadata: &EntryMetadata::default(),
                stats: &EntryStatistics::new(created, key.run_at()),
            },
        );
        tx.commit().await.unwrap();
        drop(tx);
        let message = error(promises_fetched.clone()).await;
        assert!(message.contains(expected), "{message}");
    }
}

/// A query of only what the entry indexes' keys hold reads the keys alone, and
/// returns V1's rows: through either index, newest or oldest first, and in no
/// order, as counts since a time do. The keys hold an invocation's ID,
/// partition key, service, handler, scope and creation time, and in the status
/// index its stage, effective status, `completed`, status and result. Such a
/// read fetches no status, and a state mutation the index holds is never a row.
/// `canonical_id`, which an old invocation's status lacks, is fetched. Until the
/// partition has fully migrated to vqueues, the same reads scan instead.
#[restate_core::test]
async fn covered_queries_read_the_entry_indexes_keys_alone() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    let mut config = Configuration::default();
    config.common.experimental.set_indexes(true);
    store.mark_fully_migrated_to_vqueues().await;
    store
        .verify_and_run_migrations(CancellationToken::new(), &config)
        .await
        .unwrap();
    Configuration::set(config);

    const BASE: u64 = 1_744_030_000_000;
    let scope = restate_types::Scope::try_non_interned("tenant").unwrap();
    let mut tx = store.transaction();
    // Succeeded, killed, running and new invocations of a service, its scoped
    // handler and an object's, created 10 ms apart. One status predates
    // `creation_seq`. Every fifth was called by the service `Edge`, the others
    // from outside; the scoped ones have a limit key of one or two levels
    // ([`origin`]).
    for n in 0..40u64 {
        let id = InvocationId::from_parts(n * 997, InvocationUuid::from_u128(n.into()));
        let target = match n % 3 {
            0 => InvocationTarget::service("Greeter", "greet"),
            1 => InvocationTarget::scoped_service("Greeter", "hi", scope.clone()),
            _ => InvocationTarget::virtual_object(
                "Counter",
                format!("k{n}"),
                "add",
                VirtualObjectHandlerType::Exclusive,
            ),
        };
        let created = MillisSinceEpoch::new(BASE + n * 10);
        // Entered their stages in the reverse of their creation order.
        let transitioned = MillisSinceEpoch::new(BASE + 1_000 - n * 7);
        let creation_seq = (n != 5).then(|| Seq::new(n));
        let (status, stage, entry_status) = match n % 4 {
            0 | 1 => {
                let mut completed = CompletedInvocation::mock_neo();
                completed.invocation_target = target.clone();
                (completed.source, completed.limit_key) = origin(n);
                // A finished entry enters Finished when its invocation completes.
                completed.timestamps = StatusTimestamps::new(
                    created,
                    transitioned,
                    None,
                    None,
                    None,
                    Some(transitioned),
                );
                completed.creation_seq = creation_seq;
                let outcome = if n % 4 == 1 {
                    completed.response_result = ResponseResultRef::Failure(KILLED_INVOCATION_ERROR);
                    Status::Killed
                } else {
                    Status::Succeeded
                };
                (
                    InvocationStatus::Completed(completed),
                    Stage::Finished,
                    outcome,
                )
            }
            2 => {
                let mut invoked = InFlightInvocationMetadata::mock();
                invoked.invocation_target = target.clone();
                (invoked.source, invoked.limit_key) = origin(n);
                invoked.timestamps = StatusTimestamps::init(created);
                invoked.creation_seq = creation_seq;
                (
                    InvocationStatus::Invoked(invoked),
                    Stage::Running,
                    Status::Started,
                )
            }
            _ => {
                let mut metadata = PreFlightInvocationMetadata::mock();
                metadata.invocation_target = target.clone();
                (metadata.source, metadata.limit_key) = origin(n);
                metadata.timestamps = StatusTimestamps::init(created);
                metadata.creation_seq = creation_seq;
                (
                    InvocationStatus::Inboxed(InboxedInvocation {
                        inbox_sequence_number: n,
                        metadata,
                    }),
                    Stage::Inbox,
                    Status::New,
                )
            }
        };
        tx.put_invocation_status(&id, &status).unwrap();
        let created = UniqueTimestamp::from_unix_millis_unchecked(created);
        let key = EntryKey::new(false, created.to_unix_millis(), n, EntryId::from(id));
        let mut stats = EntryStatistics::new(created, key.run_at());
        stats.transitioned_at = UniqueTimestamp::from_unix_millis_unchecked(transitioned);
        tx.create_vqueue_entry_status(
            &EntryContext {
                qid: &VQueueId::custom(id.partition_key(), "q"),
                target: &target.entry_target_ref(),
                origin: status.entry_origin(),
            },
            EntryStateRef {
                stage,
                status: entry_status,
                entry_key: &key,
                metadata: &EntryMetadata::default(),
                stats: &stats,
            },
        );
    }
    // In Counter's run and the new entries' lane, but no invocation.
    let mutation = UniqueTimestamp::from_unix_millis_unchecked(MillisSinceEpoch::new(BASE + 15));
    let mutation_key = EntryKey::new(
        false,
        mutation.to_unix_millis(),
        1,
        EntryId::new(restate_types::vqueues::EntryKind::StateMutation, [9; 16]),
    );
    tx.create_vqueue_entry_status(
        &EntryContext {
            qid: &VQueueId::custom(7, "q"),
            target: &EntryTargetRef::VirtualObject {
                scope: None,
                service: "Counter",
                key: "k2",
                handler: HandlerRef::StateMutation,
            },
            origin: Default::default(),
        },
        EntryStateRef {
            stage: Stage::Inbox,
            status: Status::New,
            entry_key: &mutation_key,
            metadata: &EntryMetadata::default(),
            stats: &EntryStatistics::new(mutation, mutation_key.run_at()),
        },
    );
    // The indexes registered on a migrated partition; the read checks the
    // migration again in its own snapshot, which the test takes back first.
    tx.put_state_machine_features(&PersistedFeatures::default())
        .unwrap();
    tx.commit().await.unwrap();
    drop(tx);
    let [old, new] = differential_sessions(&manager).await;

    let since = |at: u64| format!("created_at >= to_timestamp_millis({})", BASE + at);
    let by_created = |order: &str| {
        format!(
            "SELECT id, partition_key, target_service_name, target_handler_name, scope, \
             target_service_key, invoked_by_service_name, limit_key, created_at \
             FROM sys_invocation_status ORDER BY created_at {order} NULLS LAST LIMIT 100"
        )
    };
    let by_status = |order: &str| {
        format!(
            "SELECT id, stage, effective_status, completed, status, completion_result, \
             created_at FROM sys_invocation_status WHERE stage IN ('finished', 'inbox') \
             ORDER BY created_at {order} NULLS LAST LIMIT 100"
        )
    };
    // The finished ones by when they finished, which their entries' keys in
    // the transition index hold instead of when they were created.
    let by_transition = |order: &str| {
        format!(
            "SELECT id, partition_key, target_service_name, target_handler_name, scope, stage, \
             effective_status, completed, status, completion_result, transitioned_at \
             FROM sys_invocation_status WHERE completed \
             ORDER BY transitioned_at {order} NULLS LAST LIMIT 100"
        )
    };
    // (query, the index read first)
    let covered = [
        (by_created("DESC"), "entry_by_created/1"),
        (by_created("ASC"), "entry_by_created/1"),
        (by_status("DESC"), "entry_by_status_created/1"),
        (by_status("ASC"), "entry_by_status_created/1"),
        (by_transition("DESC"), "entry_by_status_transitioned/1"),
        (by_transition("ASC"), "entry_by_status_transitioned/1"),
        (
            format!(
                "SELECT count(*) FROM sys_invocation_status \
                 WHERE completed AND transitioned_at >= to_timestamp_millis({})",
                BASE + 900
            ),
            "entry_by_status_transitioned/1",
        ),
        (
            format!(
                "SELECT count(*) FROM sys_invocation_status \
                 WHERE effective_status = 'killed' AND {}",
                since(100)
            ),
            "entry_by_status_created/1",
        ),
        (
            format!(
                "SELECT target_service_name, target_handler_name, scope, count(*) \
                 FROM sys_invocation_status WHERE {} GROUP BY 1, 2, 3 ORDER BY 1, 2, 3",
                since(0)
            ),
            "entry_by_status_created/1",
        ),
        // A caller's newest invocations: a condition on a column only the
        // creation index's values hold, which the read checks on each key.
        (
            "SELECT id FROM sys_invocation_status WHERE invoked_by_service_name = 'Edge' \
             ORDER BY created_at DESC LIMIT 500"
                .to_owned(),
            "entry_by_created/1",
        ),
        // Every invocation, without a time or a LIMIT: the keys alone of the
        // first index that holds every column read, instead of a scan (G6).
        (
            "SELECT target_service_name, target_handler_name, scope, count(*) \
             FROM sys_invocation_status GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"
                .to_owned(),
            "entry_by_status_created/1",
        ),
        (
            "SELECT count(*) FROM sys_invocation_status WHERE invoked_by_service_name = 'Edge'"
                .to_owned(),
            "entry_by_created/1",
        ),
        // Conditions on what each index's values hold, checked on its keys and
        // values alone: no status is fetched to filter. Scopes are tested by
        // their presence: an equality on `scope`, a sharding column, keeps the
        // partitions it derives, which these IDs don't come from.
        // The creation index's values: handler, scope, object key, caller and
        // limit key, NULLs included.
        (
            "SELECT id FROM sys_invocation_status WHERE target_handler_name = 'hi' \
             ORDER BY created_at DESC LIMIT 100"
                .to_owned(),
            "entry_by_created/1",
        ),
        (
            "SELECT id FROM sys_invocation_status WHERE scope IS NOT NULL \
             ORDER BY created_at ASC LIMIT 100"
                .to_owned(),
            "entry_by_created/1",
        ),
        (
            "SELECT id FROM sys_invocation_status WHERE target_service_name = 'Counter' \
             AND target_service_key IN ('k2', 'k5', 'k11') ORDER BY created_at DESC LIMIT 100"
                .to_owned(),
            "entry_by_created/1",
        ),
        (
            "SELECT id FROM sys_invocation_status WHERE invoked_by_service_name IS NULL \
             ORDER BY created_at DESC LIMIT 100"
                .to_owned(),
            "entry_by_created/1",
        ),
        (
            "SELECT id, limit_key FROM sys_invocation_status WHERE limit_key IS NOT NULL \
             ORDER BY created_at DESC LIMIT 100"
                .to_owned(),
            "entry_by_created/1",
        ),
        (
            "SELECT id FROM sys_invocation_status \
             WHERE invoked_by_service_name = 'Edge' OR scope IS NOT NULL \
             ORDER BY created_at DESC LIMIT 100"
                .to_owned(),
            "entry_by_created/1",
        ),
        // The status indexes' values: handler and scope, under the lanes.
        (
            "SELECT id FROM sys_invocation_status WHERE status = 'completed' \
             AND target_handler_name = 'hi' ORDER BY created_at DESC LIMIT 100"
                .to_owned(),
            "entry_by_status_created/1",
        ),
        (
            "SELECT id FROM sys_invocation_status WHERE effective_status = 'killed' \
             AND scope IS NULL ORDER BY created_at ASC LIMIT 100"
                .to_owned(),
            "entry_by_status_created/1",
        ),
        (
            "SELECT id, transitioned_at FROM sys_invocation_status WHERE completed \
             AND scope IS NOT NULL ORDER BY transitioned_at DESC LIMIT 100"
                .to_owned(),
            "entry_by_status_transitioned/1",
        ),
        // No LIMIT: the first index whose keys and values hold the condition,
        // instead of a scan (G6).
        (
            "SELECT count(*) FROM sys_invocation_status WHERE scope IS NOT NULL".to_owned(),
            "entry_by_status_created/1",
        ),
        (
            "SELECT count(*) FROM sys_invocation_status WHERE limit_key IS NOT NULL".to_owned(),
            "entry_by_created/1",
        ),
    ];
    let source = async |sql: &str| {
        rows(new.as_ref(), &format!("EXPLAIN ANALYZE {sql}"))
            .await
            .concat()
            .join("\n")
            .lines()
            .find(|line| line.contains("IndexScanExec"))
            .unwrap_or_else(|| panic!("an index read: {sql}"))
            .to_owned()
    };
    let canonical = "SELECT id, canonical_id FROM sys_invocation_status ORDER BY created_at DESC NULLS LAST \
         LIMIT 100";
    // The killed ones by when they were killed, with what only their statuses
    // hold: each status is fetched, and checked against its entry's creation
    // record, the transition index's keys holding no creation time.
    let killed = "SELECT id, created_at, modified_at, transitioned_at FROM sys_invocation_status \
         WHERE effective_status = 'killed' ORDER BY transitioned_at DESC NULLS LAST LIMIT 100";
    // The finished ones by when they completed, which their entries entered
    // Finished at: the transition index serves `completed_at` too, either way.
    let by_completion = |order: &str| {
        format!(
            "SELECT id, completed_at FROM sys_invocation_status WHERE completed \
             ORDER BY completed_at {order} NULLS LAST LIMIT 100"
        )
    };
    for migrated in [false, true] {
        if migrated {
            let mut tx = store.transaction();
            tx.put_state_machine_features(&PersistedFeatures {
                vqueues: true,
                ..Default::default()
            })
            .unwrap();
            tx.commit().await.unwrap();
        }
        for (sql, index) in &covered {
            let expected = rows(old.as_ref(), sql).await;
            assert!(!expected.is_empty(), "{sql}");
            assert_eq!(rows(new.as_ref(), sql).await, expected, "{sql}");
            let read = source(sql).await;
            assert!(read.contains(&format!("index={index}")), "{read}");
            // The keys alone, or, not migrated, the scan.
            let path = if migrated {
                "entry_index_reads"
            } else {
                "entry_index_scans_not_migrated"
            };
            assert_eq!(metric(&read, path), Some(1), "{read}");
            assert_eq!(metric(&read, "entry_index_statuses"), Some(0), "{read}");
        }
        // A condition on a value the chosen index doesn't hold: the status
        // index's values hold no caller, so each status is fetched to check it.
        let mixed = "SELECT id FROM sys_invocation_status WHERE status = 'completed' \
            AND invoked_by_service_name = 'Edge' ORDER BY created_at DESC LIMIT 100";
        let expected = rows(old.as_ref(), mixed).await;
        assert!(!expected.is_empty(), "{mixed}");
        assert_eq!(rows(new.as_ref(), mixed).await, expected, "{mixed}");
        if migrated {
            let read = source(mixed).await;
            assert!(read.contains("index=entry_by_status_created/1"), "{read}");
            assert!(metric(&read, "entry_index_statuses") > Some(0), "{read}");
            // With a column only the statuses hold, the conditions on what the
            // creation index's values hold still apply to each key before its
            // status is fetched: only the matching invocations' are. So do
            // prefixes, which a read seeks of the service its keys hold.
            for condition in [
                "invoked_by_service_name = 'Edge'",
                "scope >= 'ten' AND scope < 'teo'",
                "limit_key IN ('tenant/eu', 'other')",
                "target_service_name = 'Counter' AND target_service_key IN ('k2', 'k5', 'k11')",
                "scope IS NULL AND invoked_by_service_name IS NULL",
                "scope LIKE 'ten%'",
                "invoked_by_service_name LIKE 'Ed%'",
                "starts_with(limit_key, 'tenant/')",
                "target_service_name LIKE 'Coun%'",
                "target_service_name LIKE 'C%' AND target_service_key LIKE 'k1%'",
            ] {
                let sql = format!(
                    "SELECT id, modified_at FROM sys_invocation_status WHERE {condition} \
                     ORDER BY created_at DESC LIMIT 100"
                );
                let expected = rows(old.as_ref(), &sql).await;
                assert!(!expected.is_empty(), "{sql}");
                assert_eq!(rows(new.as_ref(), &sql).await, expected, "{sql}");
                let read = source(&sql).await;
                assert!(read.contains("index=entry_by_created/1"), "{read}");
                assert_eq!(
                    metric(&read, "entry_index_statuses"),
                    Some(expected.len() as u64),
                    "{read}"
                );
            }
            // Since a time, without a LIMIT, the same (G7): the read fetches
            // the matching statuses since then, or, where RocksDB estimates
            // that the keys since then take much of the index, scans instead.
            for condition in ["TRUE", "invoked_by_service_name = 'Edge'"] {
                let sql = format!(
                    "SELECT id, modified_at FROM sys_invocation_status \
                     WHERE {condition} AND {} ORDER BY id",
                    since(200)
                );
                let expected = rows(old.as_ref(), &sql).await;
                assert!(!expected.is_empty(), "{sql}");
                assert_eq!(rows(new.as_ref(), &sql).await, expected, "{sql}");
                let read = source(&sql).await;
                assert!(read.contains("index=entry_by_created/1"), "{read}");
                // The read checked the estimate, of the memtables' keys here.
                assert!(
                    metric(&read, "entry_index_bytes_memtables") > Some(0),
                    "{read}"
                );
                let paths = (
                    metric(&read, "entry_index_reads"),
                    metric(&read, "entry_index_scans_wide_range"),
                );
                assert!(
                    paths == (Some(1), Some(0))
                        && metric(&read, "entry_index_statuses") == Some(expected.len() as u64)
                        || paths == (Some(0), Some(1)),
                    "{read}"
                );
            }
            // The planning node's `max-index-read-share` decides: all of the
            // index reads through it, none scans instead.
            let sql = format!(
                "SELECT id, modified_at FROM sys_invocation_status WHERE {} ORDER BY id",
                since(200)
            );
            let expected = rows(old.as_ref(), &sql).await;
            for (share, reads, scans) in [(1.0, 1, 0), (0.0, 0, 1)] {
                let mut config = Configuration::pinned().as_ref().clone();
                config.admin.query_engine.max_index_read_share = share;
                Configuration::set(config);
                assert_eq!(rows(new.as_ref(), &sql).await, expected, "{share}: {sql}");
                let read = source(&sql).await;
                assert_eq!(
                    (
                        metric(&read, "entry_index_reads"),
                        metric(&read, "entry_index_scans_wide_range")
                    ),
                    (Some(reads), Some(scans)),
                    "{share}: {read}"
                );
            }
            let mut config = Configuration::pinned().as_ref().clone();
            config.admin.query_engine.max_index_read_share =
                QueryEngineOptions::default().max_index_read_share;
            Configuration::set(config);
            // Allowed all of the index, such a read fetches the same statuses
            // sorted by their keys, in a batch from the planning node's query
            // memory, unless the planning node's switch turns that off.
            for disable in [false, true] {
                let mut config = Configuration::pinned().as_ref().clone();
                config.admin.query_engine.disable_sorted_index_fetches = disable;
                config.admin.query_engine.max_index_read_share = 1.0;
                Configuration::set(config);
                assert_eq!(rows(new.as_ref(), &sql).await, expected, "{sql}");
                let read = source(&sql).await;
                assert_eq!(read.contains("sorted_fetch="), !disable, "{read}");
                assert_eq!(
                    (
                        metric(&read, "entry_index_reads"),
                        metric(&read, "entry_index_statuses")
                    ),
                    (Some(1), Some(expected.len() as u64)),
                    "{read}"
                );
            }
            let mut config = Configuration::pinned().as_ref().clone();
            config.admin.query_engine.disable_sorted_index_fetches = false;
            config.admin.query_engine.max_index_read_share =
                QueryEngineOptions::default().max_index_read_share;
            Configuration::set(config);
            // Any rows of a service, with a column only the statuses hold: the
            // filter above the source holds the LIMIT. The read takes the keys
            // as they come, neither checking how much of the index they span,
            // all of it here, nor collecting them to sort first.
            let any = "SELECT id, modified_at FROM sys_invocation_status \
                WHERE target_service_name = 'Counter' LIMIT 5";
            assert_eq!(rows(new.as_ref(), any).await.len(), 5);
            let read = source(any).await;
            assert!(
                read.contains("index=entry_by_created/1") && !read.contains("sorted_fetch="),
                "{read}"
            );
            assert_eq!(
                (
                    metric(&read, "entry_index_reads"),
                    metric(&read, "entry_index_scans_wide_range")
                ),
                (Some(1), Some(0)),
                "{read}"
            );
            // The first rows since a time in an order the index doesn't
            // deliver: the sort above the read takes every row it finds, which
            // it fetches sorted by their keys.
            let first = format!(
                "SELECT id, modified_at FROM sys_invocation_status WHERE {} \
                 ORDER BY modified_at DESC, id LIMIT 5",
                since(200)
            );
            let expected = rows(old.as_ref(), &first).await;
            assert_eq!(expected.len(), 5);
            assert_eq!(rows(new.as_ref(), &first).await, expected, "{first}");
            let read = source(&first).await;
            assert!(
                read.contains("index=entry_by_created/1") && read.contains("sorted_fetch="),
                "{read}"
            );
        }
        // `canonical_id` is fetched: the old status shows none.
        let expected = rows(old.as_ref(), canonical).await;
        assert_eq!(rows(new.as_ref(), canonical).await, expected);
        assert_eq!(expected.iter().filter(|row| row[1].is_empty()).count(), 1);
        let read = source(canonical).await;
        assert_eq!(
            metric(&read, "entry_index_statuses"),
            Some(if migrated { 40 } else { 0 }),
            "{read}"
        );
        let expected = rows(old.as_ref(), killed).await;
        assert_eq!(expected.len(), 10);
        assert_eq!(rows(new.as_ref(), killed).await, expected);
        let read = source(killed).await;
        assert!(
            read.contains("index=entry_by_status_transitioned/1"),
            "{read}"
        );
        let killed_by_completion = "SELECT id, completed_at FROM sys_invocation_status \
             WHERE effective_status = 'killed' ORDER BY completed_at DESC NULLS LAST LIMIT 100";
        for (sql, count) in [
            (by_completion("DESC"), 20),
            (by_completion("ASC"), 20),
            (killed_by_completion.to_owned(), 10),
        ] {
            let expected = rows(old.as_ref(), &sql).await;
            assert_eq!(expected.len(), count, "{sql}");
            assert_eq!(rows(new.as_ref(), &sql).await, expected, "{sql}");
            let view = sql.replace("sys_invocation_status", "sys_invocation");
            assert_eq!(rows(new.as_ref(), &view).await, expected, "{view}");
            for read in [source(&sql).await, source(&view).await] {
                assert!(
                    read.contains("index=entry_by_status_transitioned/1"),
                    "{read}"
                );
            }
        }
        // The view's page reads the index too.
        let view = killed.replace("sys_invocation_status", "sys_invocation");
        assert_eq!(rows(new.as_ref(), &view).await, expected, "{view}");
        assert_eq!(rows(old.as_ref(), &view).await, expected, "V1: {view}");
        let read = source(&view).await;
        assert!(
            read.contains("index=entry_by_status_transitioned/1"),
            "{read}"
        );
        assert_eq!(
            metric(&read, "entry_index_statuses"),
            Some(if migrated { 10 } else { 0 }),
            "{read}"
        );
    }
    // The origins the creation index holds are each invocation's, as its status
    // shows them, and as its entry shows them; through the keys, an object's
    // key and a caller show, and no limit key is shown where none was set.
    let origins = "target_service_key, invoked_by_service_name, limit_key";
    let invocations = format!("SELECT id, {origins} FROM sys_invocation_status ORDER BY id");
    let entries = format!(
        "SELECT entry_id, {origins} FROM sys_vqueue_entry_status \
         WHERE entry_kind = 'invocation' ORDER BY entry_id"
    );
    let expected = rows(old.as_ref(), &invocations).await;
    assert_eq!(expected.len(), 40);
    for (session, sql) in [(&old, &entries), (&new, &entries), (&new, &invocations)] {
        assert_eq!(rows(session.as_ref(), sql).await, expected, "{sql}");
    }
    let shown =
        |column: usize, value: &str| expected.iter().filter(|row| row[column] == value).count();
    assert_eq!(
        [
            shown(2, "Edge"),
            shown(3, "tenant/eu"),
            shown(3, "tenant"),
            shown(3, "")
        ],
        [8, 6, 7, 27]
    );
    let callers = rows(
        old.as_ref(),
        "SELECT id FROM sys_invocation_status WHERE invoked_by_service_name = 'Edge' \
         ORDER BY created_at DESC LIMIT 500",
    )
    .await;
    assert_eq!(callers.len(), 8);
    // Every invocation once, newest first, and the state mutation's key read
    // but never a row.
    let read = source(&by_created("DESC")).await;
    assert_eq!(metric(&read, "output_rows"), Some(40), "{read}");
    assert!(
        metric(&read, "entry_index_keys_examined") >= Some(41),
        "{read}"
    );
}

/// The source and limit key of the `n`th invocation of
/// `covered_queries_read_the_entry_indexes_keys_alone`: every fifth called by
/// the service `Edge`, the others from outside; the scoped ones (`n % 3 == 1`)
/// with a limit key of two levels if even, of one if odd.
fn origin(n: u64) -> (Source, LimitKey<ReString>) {
    let source = if n.is_multiple_of(5) {
        Source::Service(
            InvocationId::from_parts(1, InvocationUuid::from_u128(999)),
            InvocationTarget::service("Edge", "route"),
        )
    } else {
        Source::Ingress(Default::default())
    };
    let limit_key = match (n % 3, n % 2) {
        (1, 0) => "tenant/eu".parse().unwrap(),
        (1, _) => "tenant".parse().unwrap(),
        _ => Default::default(),
    };
    (source, limit_key)
}

/// How long after it was created an invocation's entry entered its stage, in
/// milliseconds: NULL without an entry.
const TRANSITIONED_AFTER: &str =
    "CAST(transitioned_at AS BIGINT) - CAST(created_at AS BIGINT) AS transitioned_after";

/// The entry tells an invocation's `status` and `completion_result`, in the
/// table and in the view, whatever the invocation stored: each effective
/// status maps to one of each. Without an entry, or with a stored pair that
/// makes no effective status, the stored ones show, `inboxed` as `pending`
/// and `invoked` as `ready` in the view's status. V1 shows the same, and both
/// show when the entry entered its stage, NULL without one. Reads of the status
/// index return exactly the invocations a scan finds with that status, result
/// or `completed`, with their entries' transition times if asked.
#[restate_core::test]
async fn status_follows_the_entry() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    let mut config = Configuration::default();
    config.common.experimental.set_indexes(true);
    store.mark_fully_migrated_to_vqueues().await;
    store
        .verify_and_run_migrations(CancellationToken::new(), &config)
        .await
        .unwrap();
    Configuration::set(config.clone());

    const BASE: u64 = 1_744_020_000_000;
    let inboxed = || {
        InvocationStatus::Inboxed(InboxedInvocation {
            inbox_sequence_number: 1,
            metadata: PreFlightInvocationMetadata::mock(),
        })
    };
    let invoked = || InvocationStatus::Invoked(InFlightInvocationMetadata::mock());
    let completed = || InvocationStatus::Completed(CompletedInvocation::mock_neo());
    // (entry, stored status, [status, view's status, stage, effective status,
    // completion result]); the stored completed invocations succeeded.
    let cases = vec![
        (
            Some((Stage::Inbox, Status::New)),
            inboxed(),
            ["inboxed", "pending", "inbox", "new", ""],
        ),
        (
            Some((Stage::Inbox, Status::Scheduled)),
            InvocationStatus::Scheduled(ScheduledInvocation {
                metadata: PreFlightInvocationMetadata::mock(),
            }),
            ["scheduled", "scheduled", "inbox", "scheduled", ""],
        ),
        (
            Some((Stage::Inbox, Status::Started)),
            invoked(),
            ["invoked", "ready", "inbox", "ready", ""],
        ),
        (
            Some((Stage::Inbox, Status::Yielded)),
            invoked(),
            ["invoked", "ready", "inbox", "yielded", ""],
        ),
        (
            Some((Stage::Inbox, Status::BackingOff)),
            invoked(),
            ["invoked", "backing-off", "inbox", "backing-off", ""],
        ),
        (
            Some((Stage::Running, Status::BackingOff)),
            invoked(),
            ["invoked", "running", "running", "running", ""],
        ),
        (
            Some((Stage::Suspended, Status::Started)),
            InvocationStatus::Suspended {
                metadata: InFlightInvocationMetadata::mock(),
                awaiting_on: restate_types::journal_v2::UnresolvedFuture::unknown_from_iter([
                    restate_types::journal_v2::NotificationId::for_completion(1),
                ]),
            },
            ["suspended", "suspended", "suspended", "suspended", ""],
        ),
        (
            Some((Stage::Paused, Status::BackingOff)),
            InvocationStatus::Paused(InFlightInvocationMetadata::mock()),
            ["paused", "paused", "paused", "paused", ""],
        ),
        (
            Some((Stage::Finished, Status::Succeeded)),
            completed(),
            ["completed", "completed", "finished", "succeeded", "success"],
        ),
        (
            Some((Stage::Finished, Status::Failed)),
            completed(),
            ["completed", "completed", "finished", "failed", "failure"],
        ),
        (
            Some((Stage::Finished, Status::Killed)),
            completed(),
            ["completed", "completed", "finished", "killed", "failure"],
        ),
        (
            Some((Stage::Finished, Status::Cancelled)),
            completed(),
            ["completed", "completed", "finished", "cancelled", "failure"],
        ),
        // The entry wins over a stored status that says otherwise.
        (
            Some((Stage::Inbox, Status::New)),
            invoked(),
            ["inboxed", "pending", "inbox", "new", ""],
        ),
        (
            Some((Stage::Running, Status::Started)),
            inboxed(),
            ["invoked", "running", "running", "running", ""],
        ),
        // A stored success shows as nothing while the entry runs.
        (
            Some((Stage::Running, Status::Started)),
            completed(),
            ["invoked", "running", "running", "running", ""],
        ),
        // A pair no code path writes: the stored status shows.
        (
            Some((Stage::Inbox, Status::Succeeded)),
            invoked(),
            ["invoked", "ready", "inbox", "", ""],
        ),
        // No entry: the stored status shows.
        (None, inboxed(), ["inboxed", "pending", "", "", ""]),
        (None, invoked(), ["invoked", "ready", "", "", ""]),
        (
            None,
            completed(),
            ["completed", "completed", "", "", "success"],
        ),
    ];
    let mut expected = Vec::new();
    let mut orphans = HashSet::new();
    // Entries in a pair that makes no effective status, the `unknown` sentinel.
    let mut sentinels = HashSet::new();
    let mut tx = store.transaction();
    for (index, (entry, status, shown)) in cases.into_iter().enumerate() {
        let index = index as u64;
        let id = InvocationId::from_parts(index * 997, InvocationUuid::from_u128(index.into()));
        let created = MillisSinceEpoch::new(BASE + index * 1000);
        let mut status = status;
        match &mut status {
            InvocationStatus::Inboxed(inboxed) => {
                inboxed.metadata.timestamps = StatusTimestamps::init(created)
            }
            InvocationStatus::Scheduled(scheduled) => {
                scheduled.metadata.timestamps = StatusTimestamps::init(created)
            }
            InvocationStatus::Invoked(metadata)
            | InvocationStatus::Paused(metadata)
            | InvocationStatus::Suspended { metadata, .. } => {
                metadata.timestamps = StatusTimestamps::init(created)
            }
            InvocationStatus::Completed(completed) => {
                completed.timestamps = StatusTimestamps::init(created)
            }
            InvocationStatus::Free => unreachable!(),
        }
        let target = status.invocation_target().unwrap().clone();
        tx.put_invocation_status(&id, &status).unwrap();
        match entry {
            Some((stage, entry_status)) => {
                let qid = VQueueId::custom(id.partition_key(), "q");
                let created = UniqueTimestamp::from_unix_millis_unchecked(created);
                let key = EntryKey::new(false, created.to_unix_millis(), index, EntryId::from(id));
                // Entered its stage 500ms after it was created.
                let mut stats = EntryStatistics::new(created, key.run_at());
                stats.transitioned_at = UniqueTimestamp::from_unix_millis_unchecked(
                    MillisSinceEpoch::new(created.to_unix_millis().as_u64() + 500),
                );
                tx.create_vqueue_entry_status(
                    &EntryContext {
                        qid: &qid,
                        target: &target.entry_target_ref(),
                        origin: Default::default(),
                    },
                    EntryStateRef {
                        stage,
                        status: entry_status,
                        entry_key: &key,
                        metadata: &EntryMetadata::default(),
                        stats: &stats,
                    },
                );
            }
            None => {
                orphans.insert(id.to_string());
            }
        }
        let [table, view, stage, effective, result] = shown;
        if entry.is_some() && effective.is_empty() {
            sentinels.insert(id.to_string());
        }
        expected.push((
            id.to_string(),
            table,
            view,
            stage,
            effective,
            result,
            table == "completed",
            if entry.is_some() { "500" } else { "" },
        ));
    }
    tx.put_state_machine_features(&PersistedFeatures {
        vqueues: true,
        ..Default::default()
    })
    .unwrap();
    tx.commit().await.unwrap();
    drop(tx);
    let [old, new] = differential_sessions(&manager).await;

    let shown = |view: bool| {
        let mut rows: Vec<Vec<String>> = expected
            .iter()
            .map(
                |(id, table, in_view, stage, effective, result, completed, transitioned)| {
                    vec![
                        id.clone(),
                        if view { in_view } else { table }.to_string(),
                        result.to_string(),
                        stage.to_string(),
                        effective.to_string(),
                        completed.to_string(),
                        transitioned.to_string(),
                    ]
                },
            )
            .collect();
        rows.sort();
        rows
    };
    for (table, view) in [("sys_invocation_status", false), ("sys_invocation", true)] {
        let sql = format!(
            "SELECT id, status, completion_result, stage, effective_status, completed, \
             {TRANSITIONED_AFTER} FROM {table} ORDER BY id"
        );
        assert_eq!(rows(new.as_ref(), &sql).await, shown(view), "{sql}");
        assert_eq!(rows(old.as_ref(), &sql).await, shown(view), "V1: {sql}");
    }
    // `status` or `completion_result` alone reads the entries too, in a scan:
    // the LIMIT keeps it one, where the status index's keys alone would be
    // read instead (G6), which can't find the orphans.
    let sql = "SELECT id, status, completion_result FROM sys_invocation_status ORDER BY id \
        LIMIT 1000";
    let statuses: Vec<_> = shown(false)
        .into_iter()
        .map(|row| row[..3].to_vec())
        .collect();
    assert_eq!(rows(new.as_ref(), sql).await, statuses, "{sql}");
    assert_eq!(rows(old.as_ref(), sql).await, statuses, "V1: {sql}");

    // Each status, result and `completed` through the status index: the
    // invocations a scan finds with it, but the orphans, which the index can't
    // find.
    let conditions = [
        "inboxed",
        "scheduled",
        "invoked",
        "suspended",
        "paused",
        "completed",
    ]
    .map(|status| format!("status = '{status}'"))
    .into_iter()
    .chain([
        "completion_result = 'success'".to_owned(),
        "completion_result = 'failure'".to_owned(),
        "completion_result IS NULL AND status = 'invoked'".to_owned(),
        "completed".to_owned(),
        "NOT completed".to_owned(),
    ]);
    // Read for the IDs alone, the keys answer; with `modified_at`, which they
    // don't hold, each status is fetched, and with `transitioned_at`, which the
    // keys don't hold either, each entry too.
    let without = |rows: Vec<Vec<String>>, skipped: &HashSet<String>| {
        let mut ids: Vec<_> = rows
            .into_iter()
            .map(|row| row[0].clone())
            .filter(|id| !skipped.contains(id))
            .collect();
        ids.sort();
        ids
    };
    for condition in conditions {
        let page = |columns: &str| {
            format!(
                "SELECT {columns} FROM sys_invocation_status WHERE {condition} \
                 ORDER BY created_at DESC NULLS LAST LIMIT 100"
            )
        };
        let (keys, fetched) = (page("id"), page("id, modified_at"));
        let transitioned = page(&format!("id, {TRANSITIONED_AFTER}"));
        for page in [&keys, &fetched, &transitioned] {
            let plan = rows(new.as_ref(), &format!("EXPLAIN {page}"))
                .await
                .concat()
                .join("\n");
            assert!(
                plan.contains("index=entry_by_status_created/1"),
                "{page}: {plan}"
            );
        }
        // A scan, which fetches every status: the LIMIT keeps it one, where
        // the status index's keys alone would be read instead (G6).
        let scanned = rows(
            new.as_ref(),
            &format!(
                "SELECT id FROM sys_invocation_status WHERE {condition} \
                 ORDER BY created_at DESC NULLS LAST, id LIMIT 1000"
            ),
        )
        .await;
        let read = without(rows(new.as_ref(), &fetched).await, &orphans);
        assert!(!read.is_empty(), "{fetched}");
        assert_eq!(read, without(scanned.clone(), &orphans), "{fetched}");
        let with_transitions = rows(new.as_ref(), &transitioned).await;
        assert!(
            with_transitions.iter().all(|row| row[1] == "500"),
            "{transitioned}: {with_transitions:?}"
        );
        assert_eq!(without(with_transitions, &orphans), read, "{transitioned}");
        // The keys alone show NULL where the sentinel's fetched row shows its
        // stored status and result (below): there, a condition on them selects
        // the sentinel's invocation only when fetched.
        let skipped = orphans.union(&sentinels).cloned().collect();
        assert_eq!(
            without(rows(new.as_ref(), &keys).await, &skipped),
            without(scanned, &skipped),
            "{keys}"
        );
    }
    // The sentinel's row from the keys alone: its lane's stage and `completed`,
    // NULL in what the stored status tells a fetched row, as in its effective
    // status, for a pair outside supported operation.
    let [sentinel] = sentinels.iter().collect::<Vec<_>>()[..] else {
        panic!("one sentinel: {sentinels:?}");
    };
    let inbox = async |columns: &str| {
        rows(
            new.as_ref(),
            &format!(
                "SELECT {columns} FROM sys_invocation_status WHERE stage = 'inbox' \
                 ORDER BY created_at DESC NULLS LAST LIMIT 100"
            ),
        )
        .await
        .into_iter()
        .find(|row| &row[0] == sentinel)
        .unwrap()
    };
    let columns = "id, status, completion_result, stage, effective_status, completed";
    let fetched = inbox(&format!("{columns}, modified_at")).await;
    assert_eq!(fetched[1..6], ["invoked", "", "inbox", "", "false"]);
    assert_eq!(
        inbox(columns).await,
        [sentinel.as_str(), "", "", "inbox", "", "false"]
    );
}

/// Two partitions behind the workflow page, read in one lane or in two. One
/// hasn't migrated to vqueues: it scans and keeps only the newest of its 61
/// matches that the query may need, 51 (55 with `OFFSET 45`). The other reads
/// the index, emitting its 30 candidates. One lane merges both partitions as two
/// lanes do, and nothing sorts: the page is the newest of both partitions.
///
/// The migrated partition also holds one virtual object's page: its newest
/// invocations, read through its service's run, fetch only the statuses of its
/// own partition key.
#[restate_core::test]
async fn partitions_sharing_a_lane_bound_their_fallback() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut config = Configuration::default();
    config.common.experimental.set_indexes(true);
    Configuration::set(config.clone());

    const BASE: u64 = 1_744_010_000_000;
    let partitions = vec![
        (
            PartitionId::MIN,
            Partition::new(PartitionId::MIN, KeyRange::new(0, 999)),
        ),
        (
            PartitionId::from(1),
            Partition::new(PartitionId::from(1), KeyRange::new(1000, u64::MAX)),
        ),
    ];
    // (id, created) of every page invocation; the second partition's are odd.
    let mut page = Vec::new();
    for ((_, partition), (count, migrated)) in partitions.iter().zip([(61u64, false), (30, true)]) {
        let mut store = manager.open(partition, None).await.unwrap();
        store.mark_fully_migrated_to_vqueues().await;
        store
            .verify_and_run_migrations(CancellationToken::new(), &config)
            .await
            .unwrap();
        let start = partition.key_range.start();
        let mut tx = store.transaction();
        let mut put = |id: InvocationId, target: &InvocationTarget, created, seq| {
            let mut invoked = InFlightInvocationMetadata::mock();
            invoked.invocation_target = target.clone();
            invoked.timestamps = StatusTimestamps::init(created);
            invoked.creation_seq = Some(Seq::new(seq));
            tx.put_invocation_status(&id, &InvocationStatus::Invoked(invoked))
                .unwrap();
            let unique = UniqueTimestamp::from_unix_millis_unchecked(created);
            let key = EntryKey::new(false, unique.to_unix_millis(), seq, EntryId::from(id));
            tx.create_vqueue_entry_status(
                &EntryContext {
                    qid: &VQueueId::custom(id.partition_key(), "q"),
                    target: &target.entry_target_ref(),
                    origin: Default::default(),
                },
                EntryStateRef {
                    stage: Stage::Finished,
                    status: Status::Succeeded,
                    entry_key: &key,
                    metadata: &EntryMetadata::default(),
                    stats: &EntryStatistics::new(unique, key.run_at()),
                },
            );
        };
        for n in 0..count {
            let id = InvocationId::from_parts(start + n, InvocationUuid::from_u128(n.into()));
            let created = MillisSinceEpoch::new(BASE + 2 * n + u64::from(migrated));
            let target = InvocationTarget::workflow(
                "Promises",
                format!("w{start}-{n}"),
                "promise",
                WorkflowHandlerType::Shared,
            );
            put(id, &target, created, n + 1);
            page.push((created, id.to_string()));
        }
        if migrated {
            // Counter's run: 3 invocations of the object "k", under its own
            // partition key, and 40 of other objects under other keys.
            for n in 0..43u64 {
                let key = if n < 3 {
                    "k".to_owned()
                } else {
                    format!("o{n}")
                };
                let partition_key = if n < 3 {
                    ServiceId::new(None, "Counter", key.as_str()).partition_key()
                } else {
                    start + 100 + n
                };
                let id = InvocationId::from_parts(
                    partition_key,
                    InvocationUuid::from_u128((1000 + n).into()),
                );
                let target = InvocationTarget::virtual_object(
                    "Counter",
                    key,
                    "add",
                    VirtualObjectHandlerType::Exclusive,
                );
                put(id, &target, MillisSinceEpoch::new(BASE + n), 1000 + n);
            }
        }
        tx.put_state_machine_features(&PersistedFeatures {
            vqueues: migrated,
            ..Default::default()
        })
        .unwrap();
        tx.commit().await.unwrap();
    }
    page.sort_by(|a, b| b.cmp(a));
    let newest: Vec<_> = page.into_iter().map(|(_, id)| vec![id]).collect();

    let exact = include_str!("../../ui_queries/workflow_page.sql");
    let offset = exact.replace("LIMIT 51", "LIMIT 10 OFFSET 45");
    for parallelism in [1, 2] {
        let session = v2_session(&manager, partitions.clone(), parallelism).await;
        let plan = rows(session.as_ref(), &format!("EXPLAIN {exact}"))
            .await
            .concat()
            .join("\n");
        assert!(plan.contains("fallback_fetch=51"), "{plan}");
        assert!(!plan.contains("SortExec:"), "{plan}");
        assert_eq!(rows(session.as_ref(), exact).await, newest[..51]);
        assert_eq!(rows(session.as_ref(), &offset).await, newest[45..55]);
        for (sql, kept) in [(exact.to_owned(), 51), (offset.clone(), 55)] {
            let plan = rows(session.as_ref(), &format!("EXPLAIN ANALYZE {sql}"))
                .await
                .concat()
                .join("\n");
            let source = plan
                .lines()
                .find(|line| line.contains("IndexScanExec"))
                .unwrap();
            assert!(
                source.contains("entry_index_scans=1") && source.contains("entry_index_reads=1"),
                "{source}"
            );
            assert_eq!(metric(source, "output_rows"), Some(kept + 30), "{source}");
            // What each read produced, before the scanning partition's sort kept
            // its first rows.
            assert_eq!(metric(source, "read_rows"), Some(61 + 30), "{source}");
        }
        // The object's page pins its partition key, so it reads the object's
        // statuses alone (G0). With key-pinned scans switched off, it reads
        // Counter's run from its keys alone instead: each key's value holds
        // its object's key, so it fetches no status, and the condition keeps
        // the object's 3 of the run's 43. Both return the same rows.
        let object = "SELECT id FROM sys_invocation_status \
            WHERE target_service_name = 'Counter' AND target_service_key = 'k' \
            AND scope IS NULL ORDER BY created_at DESC NULLS LAST LIMIT 51";
        let analyzed = async || {
            rows(session.as_ref(), &format!("EXPLAIN ANALYZE {object}"))
                .await
                .concat()
                .join("\n")
        };
        let pinned = rows(session.as_ref(), object).await;
        assert_eq!(pinned.len(), 3);
        let plan = analyzed().await;
        assert!(
            plan.contains("TableScanExec") && !plan.contains("IndexScanExec"),
            "{plan}"
        );
        let mut config = Configuration::pinned().as_ref().clone();
        config.admin.query_engine.disable_key_pinned_scans = true;
        Configuration::set(config.clone());
        assert_eq!(rows(session.as_ref(), object).await, pinned);
        let plan = analyzed().await;
        let source = plan
            .lines()
            .find(|line| line.contains("IndexScanExec"))
            .unwrap();
        assert!(source.contains("entry_index_reads=1"), "{source}");
        assert_eq!(metric(source, "entry_index_statuses"), Some(0), "{source}");
        assert!(
            metric(source, "entry_index_keys_examined") >= Some(43),
            "{source}"
        );
        config.admin.query_engine.disable_key_pinned_scans = false;
        Configuration::set(config);
    }
}

/// The value of the first counter called `name` in an EXPLAIN ANALYZE plan.
fn metric(plan: &str, name: &str) -> Option<u64> {
    let (_, value) = plan.split_once(&format!("{name}="))?;
    let digits = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    value[..digits].parse().ok()
}

/// A query naming an idempotent invocation's service, handler, key, scope and
/// idempotency key, NULLs included, reads the statuses its derived IDs name by
/// key: three for an unscoped service without a key, two for a keyed target, as
/// it might be a workflow's run, one per scope. The rows are V1's, which scans,
/// and a query leaving a column unnamed reads as before, with the same rows.
#[restate_core::test]
async fn idempotent_invocations_are_read_by_their_derived_ids() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    let scope = restate_types::Scope::try_non_interned("tenant").unwrap();
    let service = InvocationTarget::service("Svc", "run");
    let invocations = [
        (service.clone(), Some("a")),
        (service.clone(), Some("b")),
        (service.clone(), None),
        (
            InvocationTarget::virtual_object(
                "Obj",
                "k",
                "add",
                VirtualObjectHandlerType::Exclusive,
            ),
            Some("a"),
        ),
        (service.clone().with_scope(Some(scope)), Some("a")),
        (
            InvocationTarget::workflow("Wf", "k", "run", WorkflowHandlerType::Workflow),
            Some("a"),
        ),
    ];
    let mut tx = store.transaction();
    let mut ids = Vec::new();
    for (target, idempotency_key) in invocations {
        let id = InvocationId::generate(&target, idempotency_key);
        let mut metadata = InFlightInvocationMetadata::mock();
        metadata.invocation_target = target;
        metadata.idempotency_key = idempotency_key.map(Into::into);
        tx.put_invocation_status(&id, &InvocationStatus::Invoked(metadata))
            .unwrap();
        ids.push(id.to_string());
    }
    tx.commit().await.unwrap();
    drop(tx);

    let [old, new] = differential_sessions(&manager).await;
    let unscoped = "target_service_key IS NULL AND scope IS NULL";
    for (condition, expected, looked_up) in [
        (
            format!("target_service_name = 'Svc' AND target_handler_name = 'run' AND {unscoped} AND idempotency_key = 'a'"),
            vec![&ids[0]],
            Some(3),
        ),
        (
            format!("target_service_name = 'Svc' AND target_handler_name = 'run' AND {unscoped} AND idempotency_key IN ('a', 'b')"),
            vec![&ids[0], &ids[1]],
            Some(6),
        ),
        (
            "target_service_name = 'Obj' AND target_handler_name = 'add' AND target_service_key = 'k' \
             AND scope IS NULL AND idempotency_key = 'a'".to_owned(),
            vec![&ids[3]],
            Some(2),
        ),
        (
            "target_service_name = 'Svc' AND target_handler_name = 'run' AND target_service_key IS NULL \
             AND scope = 'tenant' AND idempotency_key = 'a'".to_owned(),
            vec![&ids[4]],
            Some(1),
        ),
        (
            "target_service_name = 'Wf' AND target_handler_name = 'run' AND target_service_key = 'k' \
             AND scope IS NULL AND idempotency_key = 'a'".to_owned(),
            vec![&ids[5]],
            Some(2),
        ),
        // Without the scope, any scope's ID could match: the statuses are read.
        (
            "target_service_name = 'Svc' AND target_handler_name = 'run' AND target_service_key IS NULL \
             AND idempotency_key = 'a'".to_owned(),
            vec![&ids[0], &ids[4]],
            None,
        ),
        // An invocation without an idempotency key has a random ID.
        (
            format!("target_service_name = 'Svc' AND target_handler_name = 'run' AND {unscoped} \
             AND (idempotency_key = 'a' OR idempotency_key IS NULL)"),
            vec![&ids[0], &ids[2]],
            None,
        ),
    ] {
        let sql = format!("SELECT id FROM sys_invocation_status WHERE {condition} ORDER BY id");
        let mut expected: Vec<_> = expected.into_iter().map(|id| vec![id.clone()]).collect();
        expected.sort();
        assert_eq!(rows(old.as_ref(), &sql).await, expected, "v1: {sql}");
        assert_eq!(rows(new.as_ref(), &sql).await, expected, "v2: {sql}");
        let plan = rows(new.as_ref(), &format!("EXPLAIN ANALYZE {sql}"))
            .await
            .concat()
            .join("\n");
        assert_eq!(metric(&plan, "requested_keys").filter(|keys| *keys > 0), looked_up, "{sql}\n{plan}");
    }
    // Through the view the UI reads too.
    let view = format!(
        "SELECT id FROM sys_invocation WHERE target_service_name = 'Svc' \
         AND target_handler_name = 'run' AND {unscoped} AND idempotency_key = 'a'"
    );
    assert_eq!(
        rows(old.as_ref(), &view).await,
        [[ids[0].clone()]],
        "v1: {view}"
    );
    assert_eq!(
        rows(new.as_ref(), &view).await,
        [[ids[0].clone()]],
        "v2: {view}"
    );
    let plan = rows(new.as_ref(), &format!("EXPLAIN ANALYZE {view}"))
        .await
        .concat()
        .join("\n");
    let statuses = plan
        .lines()
        .find(|line| line.contains("MultiGetExec: table=sys_invocation_status"))
        .unwrap_or_else(|| panic!("looks_statuses_up: {view}\n{plan}"));
    assert_eq!(metric(statuses, "keys"), Some(3), "{view}\n{plan}");
}

/// One object's invocations since a time, joined with their journals: each
/// partition compares the creation index with the object's statuses (rule G0)
/// and reads the index for a short window, the statuses for a long one, with
/// the same rows and plan either way, also under a page of the aggregation.
/// A window wider than the default share scans before estimating the object's
/// statuses. Where the plan keeps some of the statuses by their position, the
/// statuses are scanned. With key-pinned scans off,
/// every window reads the index as any other query's (G7), and estimates
/// nothing of the object's.
#[restate_core::test]
async fn a_pinned_keys_recent_invocations_read_the_index_where_it_is_sparser() {
    use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
    use restate_storage_api::journal_table_v2::WriteJournalTable;
    use restate_types::journal_v2::{Entry, SleepCommand};
    use restate_types::storage::{StoredRawEntry, StoredRawEntryHeader};

    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let partition = Partition::new(PartitionId::MIN, KeyRange::FULL);
    let mut store = manager.open(&partition, None).await.unwrap();
    let mut config = Configuration::default();
    config.common.experimental.set_indexes(true);
    store.mark_fully_migrated_to_vqueues().await;
    store
        .verify_and_run_migrations(CancellationToken::new(), &config)
        .await
        .unwrap();
    Configuration::set(config);

    // 21 hours of 1,500 invocations each, flushed, as the entry index's own
    // tests have them: an hour takes about a 21st of the index, under the
    // default share a read may span. The object `hot` holds 1,000 of the
    // newest hour's and 100 of each older one's, a tenth of the statuses,
    // alternately of its handlers `add` and `get`; the others are of four
    // services, under keys of their own. Every fifth of hot's invocations has
    // a journal of three entries.
    const HOUR: u64 = 3_600_000;
    const FIRST: u64 = 1_744_009_200_000;
    const HOURS: u64 = 21;
    const NEWEST: u64 = FIRST + (HOURS - 1) * HOUR;
    let hot = ServiceId::new(None, "Counter", "hot").partition_key();
    let services = ["A", "B", "C", "D"];
    // (id, handler, created, journal entries) of hot's invocations.
    let mut hots = Vec::new();
    let mut tx = store.transaction();
    let mut n = 0u64;
    for hour in 0..HOURS {
        let count = if hour == HOURS - 1 { 1_000 } else { 100 };
        for i in 0..1_500 {
            n += 1;
            let created = FIRST + hour * HOUR + (i * 7919 % 1_500) * (HOUR / 1_500);
            let (key, target) = if i < count {
                let handler = if n.is_multiple_of(2) { "add" } else { "get" };
                let target = InvocationTarget::virtual_object(
                    "Counter",
                    "hot",
                    handler,
                    VirtualObjectHandlerType::Exclusive,
                );
                (hot, target)
            } else {
                let key = n.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 1;
                (
                    key,
                    InvocationTarget::service(services[(n % 4) as usize], "h"),
                )
            };
            let id = InvocationId::from_parts(key, InvocationUuid::from_u128(n.into()));
            if key == hot {
                let entries = if n.is_multiple_of(5) { 3 } else { 0 };
                for index in 0..entries {
                    let entry = StoredRawEntry::new(
                        StoredRawEntryHeader::new(MillisSinceEpoch::new(created)),
                        Entry::from(SleepCommand {
                            wake_up_time: 1.into(),
                            completion_id: index,
                            name: id.to_string().into(),
                        })
                        .encode::<ServiceProtocolV4Codec>(),
                    );
                    WriteJournalTable::put_journal_entry(&mut tx, &id, index, &entry, &[], None)
                        .unwrap();
                }
                hots.push((id, target.handler_name().to_string(), created, entries));
            }
            let created = MillisSinceEpoch::new(created);
            let mut completed = CompletedInvocation::mock_neo();
            completed.invocation_target = target.clone();
            completed.timestamps = StatusTimestamps::init(created);
            completed.creation_seq = Some(Seq::new(n));
            let status = InvocationStatus::Completed(completed);
            tx.put_invocation_status(&id, &status).unwrap();
            let created = UniqueTimestamp::from_unix_millis_unchecked(created);
            let entry_key = EntryKey::new(false, created.to_unix_millis(), n, EntryId::from(id));
            tx.create_vqueue_entry_status(
                &EntryContext {
                    qid: &VQueueId::custom(id.partition_key(), "q"),
                    target: &target.entry_target_ref(),
                    origin: status.entry_origin(),
                },
                EntryStateRef {
                    stage: Stage::Finished,
                    status: Status::Succeeded,
                    entry_key: &entry_key,
                    metadata: &EntryMetadata::default(),
                    stats: &EntryStatistics::new(created, entry_key.run_at()),
                },
            );
        }
    }
    tx.put_state_machine_features(&PersistedFeatures {
        vqueues: true,
        ..Default::default()
    })
    .unwrap();
    tx.commit().await.unwrap();
    store.partition_db().flush_memtables(true).await.unwrap();
    let session = v2_session(&manager, vec![(PartitionId::MIN, partition)], 1).await;

    // hot's invocations since `since`, with their journals' entries, by
    // handler, the most first.
    let page = |since: u64| {
        format!(
            "WITH inv AS (SELECT id, target_handler_name, journal_size \
             FROM sys_invocation_status WHERE partition_key = {hot} \
             AND created_at >= to_timestamp_millis({since})), \
             j AS (SELECT id, count(*) AS entries FROM sys_journal \
             WHERE partition_key = {hot} GROUP BY id) \
             SELECT inv.target_handler_name, count(*) AS invocations, \
             sum(inv.journal_size) AS journal_size, sum(j.entries) AS entries \
             FROM inv LEFT JOIN j ON j.id = inv.id \
             GROUP BY inv.target_handler_name ORDER BY invocations DESC, 1 LIMIT 5"
        )
    };
    let expected = |since: u64| {
        let mut groups: Vec<(String, u32, u32)> = Vec::new();
        for (_, handler, _, entries) in hots.iter().filter(|hot| hot.2 >= since) {
            match groups.iter_mut().find(|group| group.0 == *handler) {
                Some(group) => (group.1, group.2) = (group.1 + 1, group.2 + entries),
                None => groups.push((handler.clone(), 1, *entries)),
            }
        }
        groups.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        groups
            .into_iter()
            .map(|(handler, invocations, entries)| {
                vec![
                    handler,
                    invocations.to_string(),
                    "0".to_owned(),
                    if entries == 0 {
                        String::new()
                    } else {
                        entries.to_string()
                    },
                ]
            })
            .collect::<Vec<_>>()
    };
    let analyzed = async |sql: &str| {
        rows(session.as_ref(), &format!("EXPLAIN ANALYZE {sql}"))
            .await
            .concat()
            .join("\n")
    };
    let line = |plan: &str, needle: &str| {
        plan.lines()
            .find(|line| line.contains(needle))
            .unwrap_or_else(|| panic!("{needle}: {plan}"))
            .to_owned()
    };
    let minute = NEWEST + HOUR - 60_000;
    let in_minute = hots.iter().filter(|hot| hot.2 >= minute).count() as u64;
    // (since, the path the read takes, statuses it fetches), and every other
    // path scans all 3,000 of the object's statuses.
    for (since, path, fetched) in [
        (minute, "entry_index_reads", in_minute),
        (NEWEST, "entry_index_scans_dense_key", 0),
        (NEWEST - 3 * HOUR, "entry_index_scans_wide_range", 0),
    ] {
        let sql = page(since);
        let expected = expected(since);
        assert!(!expected.is_empty(), "{sql}");
        assert_eq!(rows(session.as_ref(), &sql).await, expected, "{sql}");
        let plan = analyzed(&sql).await;
        assert!(plan.contains("mode=CollectLeft"), "{plan}");
        let statuses = line(&plan, "IndexScanExec");
        assert!(
            statuses.contains("index=entry_by_created/1")
                && statuses.contains("scan_dense_key=true"),
            "{statuses}"
        );
        assert_eq!(metric(&statuses, path), Some(1), "{statuses}");
        assert_eq!(
            metric(&statuses, "entry_index_statuses"),
            Some(fetched),
            "{statuses}"
        );
        assert_eq!(
            statuses.contains("read_rows=3.00 K"),
            fetched == 0,
            "{statuses}"
        );
        // The object's statuses are estimated only within the share.
        assert_eq!(
            statuses.contains("entry_index_pinned_bytes_files="),
            since >= NEWEST,
            "{statuses}"
        );
    }
    // Where the plan keeps some of the object's statuses by their position, they
    // are scanned as before, whether or not the bound reaches the read as a
    // demand: the first rows in an order on a computed column or of a union,
    // or those after an OFFSET, at any depth short of a join or an aggregation,
    // whose page bounds none of them. The window alone compares.
    let base = format!(
        "SELECT id, journal_size, created_at FROM sys_invocation_status \
         WHERE partition_key = {hot} AND created_at >= to_timestamp_millis({minute})"
    );
    let alias = base.replace(
        "SELECT id,",
        "SELECT created_at + INTERVAL '1' SECOND AS t, id,",
    );
    let computed = base.replace("SELECT id,", "SELECT length(id) AS n, id,");
    let first = hots.iter().find(|hot| hot.2 >= minute).unwrap().0;
    // (query, its rows' count where the query fixes it, whether it compares)
    for (sql, count, compares) in [
        (base.clone(), Some(in_minute), true),
        (
            format!(
                "SELECT length(id) AS n, count(*), sum(journal_size) FROM ({base}) \
                 GROUP BY n ORDER BY n LIMIT 1"
            ),
            Some(1),
            true,
        ),
        (
            format!(
                "SELECT s.id, s.journal_size FROM (VALUES ('{first}')) AS v(x) \
                 JOIN ({base}) s ON s.id = v.x LIMIT 1"
            ),
            Some(1),
            true,
        ),
        (
            format!("SELECT id, journal_size FROM ({alias} ORDER BY t DESC LIMIT 3)"),
            Some(3),
            false,
        ),
        (
            format!("SELECT * FROM ({computed}) ORDER BY n, id LIMIT 3"),
            Some(3),
            false,
        ),
        (
            format!("{base} UNION ALL {base} ORDER BY id LIMIT 3"),
            Some(3),
            false,
        ),
        (format!("{base} OFFSET 1"), Some(in_minute - 1), false),
        (
            format!("{base} ORDER BY created_at DESC OFFSET 1"),
            Some(in_minute - 1),
            false,
        ),
        (
            format!(
                "SELECT s.id FROM (VALUES ('{first}')) AS v(x) \
                 JOIN ({base} OFFSET 1) s ON s.id = v.x"
            ),
            None,
            false,
        ),
    ] {
        let plan = rows(session.as_ref(), &format!("EXPLAIN {sql}"))
            .await
            .concat()
            .join("\n");
        let statuses: Vec<_> = plan
            .lines()
            .filter(|line| line.contains("table=sys_invocation_status"))
            .collect();
        assert!(
            !statuses.is_empty()
                && statuses
                    .iter()
                    .all(|line| line.contains("scan_dense_key=true") == compares),
            "{sql}\n{plan}"
        );
        if let Some(count) = count {
            assert_eq!(
                rows(session.as_ref(), &sql).await.len() as u64,
                count,
                "{sql}"
            );
        }
    }
    let mut config = Configuration::pinned().as_ref().clone();
    config.admin.query_engine.disable_key_pinned_scans = true;
    Configuration::set(config.clone());
    for since in [minute, NEWEST] {
        let sql = page(since);
        assert_eq!(rows(session.as_ref(), &sql).await, expected(since), "{sql}");
        let statuses = line(&analyzed(&sql).await, "IndexScanExec");
        assert!(
            !statuses.contains("scan_dense_key") && !statuses.contains("entry_index_pinned_bytes"),
            "{statuses}"
        );
        assert_eq!(
            metric(&statuses, "entry_index_reads"),
            Some(1),
            "{statuses}"
        );
    }
    config.admin.query_engine.disable_key_pinned_scans = false;
    Configuration::set(config);
}
