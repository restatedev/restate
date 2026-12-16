// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Shard-local JOINs prove colocation from declared sharding columns, never from
//! names or types, and give both inputs one admission per partition.

use restate_clock::{RoughTimestamp, UniqueTimestamp, time::MillisSinceEpoch};
use restate_limiter::{Level, LimitKey};
use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
use restate_storage_api::blob_table::{BlobBuilder, WriteBlobTable};
use restate_storage_api::invocation_status_table::{
    InFlightInvocationMetadata, InvocationStatus, StatusTimestamps, WriteInvocationStatusTable,
};
use restate_storage_api::journal_events::{EventView, WriteJournalEventsTable};
use restate_storage_api::journal_table::{JournalEntry, WriteJournalTable};
use restate_storage_api::journal_table_v2::WriteJournalTable as WriteJournalTableV2;
use restate_storage_api::vqueue_table::metadata::{VQueueLink, VQueueMeta};
use restate_storage_api::vqueue_table::{
    EntryContext, EntryKey, EntryMetadata, EntryStateRef, EntryValue, Stage, Status,
    WriteVQueueTable, stats::EntryStatistics,
};
use restate_types::blob::{BlobId, BlobKind};
use restate_types::config::Configuration;
use restate_types::identifiers::{InvocationId, InvocationUuid, PartitionKey, WithPartitionKey};
use restate_types::journal::CompletionResult;
use restate_types::journal_events::raw::RawEvent;
use restate_types::journal_events::{Event, PausedEvent};
use restate_types::journal_v2::{Entry, SleepCommand};
use restate_types::storage::{StoredRawEntry, StoredRawEntryHeader};
use restate_types::vqueues::{EntryId, EntryKind, EntryTargetRef, HandlerRef, VQueueId};
use restate_types::{PlainNodeId, Scope, ServiceName};
use restate_util_string::ReString;
use restate_worker_api::invoker::InvocationStatusReport;
use restate_worker_api::invoker::status_handle::InvocationStatusReportInner;
use restate_worker_api::{
    CapturedPartitionRead, CapturedPartitionState, PartitionCaptureRequirements,
    ProcessorsManagerCommand, ProcessorsManagerHandle, UserLimitCounterEntry,
    VQueueSchedulerStatus,
};

use crate::UserTables;
use crate::mocks::{enable_journal_blobs, put_output};
use crate::tables::blob::SysBlobTable;
use crate::tables::invocation_state::SysInvocationStateTable;
use crate::tables::invocation_status::SysInvocationStatusTable;
use crate::tables::journal::SysJournalTable;
use crate::tables::journal_events::SysJournalEventsTable;
use crate::tables::vqueue_meta::SysVqueueMetaTable;

use super::*;

/// A scope whose hash falls into `range`, so that a scoped invocation's ID and its
/// scope agree on the owning partition, as they do in a real cluster.
fn scope_in(range: KeyRange) -> Scope {
    (0..)
        .map(|n| Scope::try_non_interned(&format!("scope-{n}")).unwrap())
        .find(|scope| (range.start()..=range.end()).contains(&scope.partition_key()))
        .unwrap()
}

/// The invoker rows of `partition`: two in-flight invocations on its first keys.
/// The manager's handle reads them after admission.
fn invoker_rows(partition: PartitionId) -> Vec<InvocationStatusReport> {
    let start = partition_start(partition);
    (0..2)
        .map(|n| {
            InvocationStatusReport::new(
                InvocationId::from_parts(start + n, InvocationUuid::from_u128(n.into())),
                InvocationStatusReportInner::default(),
            )
        })
        .collect()
}

/// The live state the processor of the partition starting at `start` captures:
/// two scheduled vqueues, and one counter for the partition's scope.
fn capture_live(
    start: PartitionKey,
    scope: &Scope,
    requirements: PartitionCaptureRequirements,
) -> CapturedPartitionState {
    CapturedPartitionState {
        invoker: None,
        scheduler: requirements.scheduler.then(|| {
            (0..2)
                .map(|n| {
                    (
                        VQueueId::custom(start + n, "join"),
                        VQueueSchedulerStatus::default(),
                    )
                })
                .collect()
        }),
        user_limits: requirements.user_limits.then(|| {
            [UserLimitCounterEntry {
                partition_key: scope.partition_key(),
                scope: scope.as_str().to_owned(),
                l1: None,
                l2: None,
                level: Level::Scope,
                usage: 1,
                concurrency_limit: None,
                rule_pattern: None,
                num_waiters: 0,
            }]
            .into()
        }),
        most_active_targets: requirements.most_active_targets.then(Arc::default),
    }
}

/// A query execution: its session and query timestamp.
type Execution = (ReString, UniqueTimestamp);

/// Each admission's capture requirements, with the execution that requested it
/// and the partition it admitted.
///
/// A query that stops early, at a LIMIT, can return while some of its admissions
/// are still on their way to an owner. They are recorded whenever they arrive,
/// possibly while the next query runs, so a test of such queries counts only its
/// current execution's admissions ([`take_admissions`]).
type Captures = Arc<Mutex<Vec<(Execution, PartitionId, PartitionCaptureRequirements)>>>;

/// The capture requirements of every admission recorded so far.
fn requirements(captures: &Captures) -> Vec<PartitionCaptureRequirements> {
    captures
        .lock()
        .iter()
        .map(|(_, _, capture)| *capture)
        .collect()
}

/// Takes every recorded admission: the capture requirements of `execution`'s, and
/// the executions the others came from.
fn take_admissions(
    captures: &Captures,
    execution: &Execution,
) -> (Vec<PartitionCaptureRequirements>, Vec<Execution>) {
    let (current, others): (Vec<_>, Vec<_>) = std::mem::take(&mut *captures.lock())
        .into_iter()
        .partition(|(admitted, _, _)| admitted == execution);
    (
        current.into_iter().map(|(_, _, capture)| capture).collect(),
        others
            .into_iter()
            .map(|(admitted, _, _)| admitted)
            .collect(),
    )
}

/// Records one admission late, as if it had reached its owner after its query
/// returned: the first admission, at any owner, of a query whose SQL starts with
/// `prefix`. The read itself proceeds at once, so the query never waits for the
/// gate; only the record waits, until [`Self::release`] gets a permit.
struct AdmissionGate {
    prefix: &'static str,
    /// The delayed admission's capture. Set, under its lock, by the admission
    /// that claims the gate, so that only the first one is delayed and the
    /// capture is there as soon as the claim is.
    delayed: Mutex<Option<PartitionCaptureRequirements>>,
    /// The delayed record is added on a permit.
    release: tokio::sync::Semaphore,
    /// A permit once the delayed record is added.
    recorded: tokio::sync::Semaphore,
}

impl AdmissionGate {
    fn new(prefix: &'static str) -> Self {
        Self {
            prefix,
            delayed: Mutex::default(),
            release: tokio::sync::Semaphore::new(0),
            recorded: tokio::sync::Semaphore::new(0),
        }
    }
}

/// Storage and live state for every partition, with each admission's capture
/// requirements recorded.
async fn cross_schema_fixture() -> (MultiFixture<impl NetworkSender>, Captures) {
    cross_schema_fixture_with(None).await
}

/// [`cross_schema_fixture`], delaying the admission `gate` selects.
async fn cross_schema_fixture_with(
    gate: Option<Arc<AdmissionGate>>,
) -> (MultiFixture<impl NetworkSender>, Captures) {
    let manager = Arc::new(OnceLock::<Arc<PartitionStoreManager>>::new());
    let captures: Captures = Arc::default();
    let fixture = setup_with_scanners({
        let manager = Arc::clone(&manager);
        let captures = Arc::clone(&captures);
        move |node, sources| {
            sources.register_declared_scanner::<SysInvocationStatusTable>(Arc::new(
                SysInvocationStatusTable::create_local_scanner(),
            ));
            SysJournalTable::register_scanners(sources);
            sources.register_declared_scanner::<SysBlobTable>(Arc::new(
                SysBlobTable::create_local_scanner(),
            ));
            sources.register_declared_scanner::<SysJournalEventsTable>(Arc::new(
                SysJournalEventsTable::create_local_scanner(),
            ));
            sources.register_declared_scanner::<SysVqueueMetaTable>(Arc::new(
                SysVqueueMetaTable::create_local_scanner(),
            ));
            crate::local_scanners::register_live_scanners(sources);
            let (commands, mut receiver) = tokio::sync::mpsc::channel(32);
            sources.register_processor_reads(
                ProcessorsManagerHandle::new(
                    commands,
                    Arc::new(crate::distributed::tests::UnusedRuleBook),
                    Arc::new(crate::distributed::tests::TestInvokers(Box::new(
                        invoker_rows,
                    ))),
                ),
                crate::mocks::query_io(),
            );
            let manager = Arc::clone(&manager);
            let captures = Arc::clone(&captures);
            let gate = gate.clone();
            tokio::spawn(async move {
                while let Some(command) = receiver.recv().await {
                    let ProcessorsManagerCommand::ReadPartition(request) = command else {
                        panic!("expected capture")
                    };
                    assert_eq!(node, owner(request.partition));
                    let execution = (
                        request.metadata.session_id.clone(),
                        request.metadata.query_ts,
                    );
                    let delayed = gate.as_ref().filter(|gate| {
                        request.metadata.redacted_sql.starts_with(gate.prefix) && {
                            let mut delayed = gate.delayed.lock();
                            let first = delayed.is_none();
                            if first {
                                *delayed = Some(request.capture);
                            }
                            first
                        }
                    });
                    match delayed {
                        Some(gate) => {
                            let (gate, captures) = (Arc::clone(gate), Arc::clone(&captures));
                            let (partition, capture) = (request.partition, request.capture);
                            tokio::spawn(async move {
                                gate.release.acquire().await.unwrap().forget();
                                captures.lock().push((execution, partition, capture));
                                gate.recorded.add_permits(1);
                            });
                        }
                        None => {
                            captures
                                .lock()
                                .push((execution, request.partition, request.capture))
                        }
                    }
                    let store = manager
                        .get()
                        .unwrap()
                        .get_partition_store(request.partition)
                        .await
                        .unwrap();
                    let range = store.partition_key_range();
                    let read = CapturedPartitionRead {
                        partition: request.partition,
                        storage: request.capture.storage.then(|| {
                            store
                                .query_read(tokio_util::sync::CancellationToken::new())
                                .unwrap()
                                .0
                        }),
                        live: capture_live(range.start(), &scope_in(range), request.capture),
                        timing: restate_worker_api::CaptureTiming::admitted_at(
                            tokio::time::Instant::now(),
                        ),
                    };
                    let _ = request.response.send(Ok(read));
                }
            });
        }
    })
    .await;
    assert!(manager.set(Arc::clone(&fixture.store_manager)).is_ok());
    let now = MillisSinceEpoch::new(1_744_010_000_000);
    let at = UniqueTimestamp::try_from_unix_millis(now).unwrap();
    for mut store in fixture.stores.iter().cloned() {
        let range = store.partition_key_range();
        let start = range.start();
        let partition = u64::from(u16::from(store.partition_id()));
        let mut tx = store.transaction();
        // Three unscoped invocations, two of them in flight, and one scoped one,
        // created in that order, partition by partition: partition 7 holds the
        // four newest.
        let created = |n: u64| {
            let mut invocation = InFlightInvocationMetadata::mock();
            invocation.timestamps =
                StatusTimestamps::init(MillisSinceEpoch::new(now.as_u64() + 4 * partition + n));
            invocation
        };
        for n in 0..3 {
            tx.put_invocation_status(
                &InvocationId::from_parts(start + n, InvocationUuid::from_u128(n.into())),
                &InvocationStatus::Invoked(created(n)),
            )
            .unwrap();
        }
        let scope = scope_in(range);
        let mut scoped = created(3);
        scoped.invocation_target = scoped.invocation_target.with_scope(Some(scope.clone()));
        tx.put_invocation_status(
            &InvocationId::from_parts(scope.partition_key(), InvocationUuid::from_u128(9)),
            &InvocationStatus::Invoked(scoped),
        )
        .unwrap();
        // One entry, the first invocation's, in the first of the partition's two
        // scheduled vqueues.
        put_inboxed_queue(
            &mut tx,
            &VQueueId::custom(start, "join"),
            &InvocationId::from_parts(start, InvocationUuid::from_u128(0)),
            at,
        );
        tx.commit().await.unwrap();
    }
    (fixture, captures)
}

/// A vqueue of the `join` service, with `invocation`'s entry inboxed, its stage
/// key written as the scheduler writes it, for index access.
fn put_inboxed_queue(
    tx: &mut impl WriteVQueueTable,
    qid: &VQueueId,
    invocation: &InvocationId,
    at: UniqueTimestamp,
) {
    tx.create_vqueue(
        qid,
        &VQueueMeta::new(
            at,
            None,
            LimitKey::None,
            VQueueLink::Service(ServiceName::new("join")),
        ),
    );
    let key = EntryKey::new(false, at.to_unix_millis(), 1, EntryId::from(invocation));
    tx.put_vqueue_inbox(
        qid,
        Stage::Inbox,
        &key,
        &EntryValue {
            status: Status::New,
            metadata: EntryMetadata::default(),
            stats: EntryStatistics::new(at, key.run_at()),
        },
    );
    tx.create_vqueue_entry_status(
        &EntryContext {
            qid,
            target: &EntryTargetRef::Service {
                scope: None,
                service: "join",
                handler: "run",
            },
            origin: Default::default(),
        },
        EntryStateRef {
            stage: Stage::Inbox,
            status: Status::New,
            entry_key: &key,
            metadata: &EntryMetadata::default(),
            stats: &EntryStatistics::new(at, key.run_at()),
        },
    );
}

/// Both captures a colocated invocation JOIN needs.
fn invoker_and_storage() -> PartitionCaptureRequirements {
    PartitionCaptureRequirements {
        storage: true,
        invoker: true,
        ..Default::default()
    }
}

#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn sharding_columns_colocate_cross_schema_joins_with_shared_admission() {
    let (fixture, captures) = cross_schema_fixture().await;
    let env = environment(4, 1).with_distributed_execution(fixture.network.clone());
    env.register_tables(UserTables::new(
        fixture.partitions.clone(),
        fixture.scanners.clone(),
    ))
    .await
    .unwrap();
    let engine = DataFusionQueryEngine::from_env(env, None);
    let session = engine.create_session(SessionOptions::default()).unwrap();
    let partitions = fixture.partitions.0.len();
    let storage_and = |live: PartitionCaptureRequirements| PartitionCaptureRequirements {
        storage: true,
        ..live
    };
    let invoker = invoker_and_storage();
    let scheduler = storage_and(PartitionCaptureRequirements {
        scheduler: true,
        ..Default::default()
    });
    let user_limits = storage_and(PartitionCaptureRequirements {
        user_limits: true,
        ..Default::default()
    });
    // Each colocated query admits every partition once, capturing both inputs.
    #[rustfmt::skip]
    let colocated = [
        // Invocation IDs alone, without a redundant partition-key equality.
        ("SELECT COUNT(*) FROM sys_invocation_status s JOIN sys_invocation_state l ON s.id = l.id", "16", Some(invoker)),
        // Vqueue IDs across the scheduler and vqueue entries.
        ("SELECT COUNT(*) FROM sys_scheduler q JOIN sys_vqueue_entry_status e ON q.id = e.vqueue_id", "8", Some(scheduler)),
        // Different derivations of one shard-key space: an invocation and its entry.
        ("SELECT COUNT(*) FROM sys_invocation_status s JOIN sys_vqueue_entry_status e ON s.id = e.entry_id", "8", Some(storage_and(Default::default()))),
        // Scope-derived counters and scoped invocations.
        ("SELECT COUNT(*) FROM sys_user_limits u JOIN sys_invocation_status s ON u.scope = s.scope", "8", Some(user_limits)),
        // Lineage follows aliases and reordered projections: `partition_key` here is an invocation ID.
        ("SELECT COUNT(*) FROM (SELECT created_at, id AS partition_key FROM sys_invocation_status) s \
          RIGHT JOIN (SELECT retry_count, id AS invocation FROM sys_invocation_state) l ON s.partition_key = l.invocation", "16", Some(invoker)),
        // Preserved sides keep unmatched rows.
        ("SELECT COUNT(*) FROM sys_invocation_status s LEFT JOIN sys_invocation_state l ON s.id = l.id", "32", Some(invoker)),
        ("SELECT COUNT(*) FROM sys_invocation_status s FULL JOIN sys_invocation_state l ON s.id = l.id", "32", Some(invoker)),
        // A filtered input misses most partitions; they capture storage only.
        ("SELECT COUNT(*) FROM (SELECT id FROM sys_invocation_state WHERE partition_key = 0) l \
          RIGHT JOIN sys_invocation_status s ON l.id = s.id", "32", None),
        // An explicit partition-key equality still proves colocation.
        ("SELECT COUNT(*) FROM sys_invocation_status s JOIN sys_invocation_state l \
          ON s.partition_key = l.partition_key AND s.id = l.id", "16", Some(invoker)),
    ];
    for (sql, expected, capture) in colocated {
        captures.lock().clear();
        assert_sql(
            session.as_ref(),
            "colocated_join_results",
            sql,
            &[&[expected]],
        )
        .await;
        let captures = requirements(&captures);
        assert_eq!(
            captures.len(),
            partitions,
            "one_admission_per_partition: {sql}"
        );
        if let Some(capture) = capture {
            assert!(
                captures.iter().all(|c| *c == capture),
                "combined_capture: {sql}"
            );
        }
    }
    // `NOT IN` sees its whole subquery: the NULL scopes of the first partition's
    // unscoped invocations empty the result, although the subquery has no rows
    // on the other partitions.
    let boundary = fixture.partitions.0[1].1.key_range.start();
    assert_sql(
        session.as_ref(),
        "null_aware_anti_join_stays_global",
        &format!(
            "SELECT COUNT(*) FROM sys_invocation_status s WHERE s.scope NOT IN \
             (SELECT scope FROM sys_invocation_status WHERE partition_key < {boundary})"
        ),
        &[&["0"]],
    )
    .await;
    // A queue-restricted input reads the stage index inside the shared admission.
    let qid = VQueueId::custom(fixture.partitions.0[0].1.key_range.start(), "join");
    let sql = format!(
        "SELECT COUNT(*) FROM sys_scheduler q JOIN sys_vqueue_entry_status e \
         ON q.id = e.vqueue_id WHERE e.vqueue_id = '{qid}'"
    );
    captures.lock().clear();
    assert_sql(session.as_ref(), "index_join_results", &sql, &[&["1"]]).await;
    assert_eq!(
        requirements(&captures),
        [storage_and(PartitionCaptureRequirements {
            scheduler: true,
            ..Default::default()
        })],
        "index_join_shares_one_admission"
    );
    let plan = session
        .execute(&format!("EXPLAIN {sql}"), QueryOptions {})
        .await
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| array_value_to_string(batch.column(1), row).unwrap())
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(plan.contains("IndexScanExec"), "{plan}");

    // Without a sharding-column proof, each input is admitted separately.
    #[rustfmt::skip]
    let global = [
        // `invoked_by_id` holds invocation IDs too, but names the caller.
        ("SELECT COUNT(*) FROM sys_invocation_status s JOIN sys_invocation_state l ON s.invoked_by_id = l.id", "0"),
        // A column literally named `partition_key` proves nothing. The 8
        // invocations with an inboxed entry show `inboxed`, the other 24
        // their stored `invoked`.
        ("SELECT COUNT(*) FROM (SELECT status AS partition_key FROM sys_invocation_status) a \
          JOIN (SELECT status AS partition_key FROM sys_invocation_status) b ON a.partition_key = b.partition_key", "640"),
        // Expressions may change which values compare equal.
        ("SELECT COUNT(*) FROM sys_invocation_status s JOIN sys_invocation_state l ON trim(s.id) = l.id", "16"),
        // NULL scopes match each other but determine no shard.
        ("SELECT COUNT(*) FROM sys_invocation_status a JOIN sys_invocation_status b \
          ON a.scope IS NOT DISTINCT FROM b.scope", "584"),
        // A scope's shard key is its hash, an ID's is the key it encodes.
        ("SELECT COUNT(*) FROM sys_user_limits u JOIN sys_invocation_status s ON u.scope = s.id", "0"),
    ];
    for (sql, expected) in global {
        captures.lock().clear();
        assert_sql(session.as_ref(), "global_join_results", sql, &[&[expected]]).await;
        assert_eq!(
            requirements(&captures).len(),
            2 * partitions,
            "separate_admissions: {sql}"
        );
    }
}

/// Serves `first` on the first read and `then` afterwards. Two providers sharing one
/// selector plan the inputs of one JOIN against different snapshots.
#[derive(Clone, Debug)]
struct Reread {
    reads: Arc<std::sync::atomic::AtomicUsize>,
    first: Partitions,
    then: Partitions,
}

impl Reread {
    fn new(first: Partitions, then: Partitions) -> Self {
        Self {
            reads: Default::default(),
            first,
            then,
        }
    }
}

#[async_trait]
impl SelectPartitions for Reread {
    async fn get_live_partitions(
        &self,
    ) -> Result<Vec<(PartitionId, Partition)>, restate_types::errors::GenericError> {
        let read = self
            .reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(if read == 0 { &self.first } else { &self.then }.0.clone())
    }
}

/// Runs `sql`, returning its single value, with each table reading partitions
/// through its own selector.
async fn count_with_selectors(
    fixture: &MultiFixture<impl NetworkSender>,
    (status, state): (Reread, Reread),
    sql: &str,
) -> String {
    let env = environment(4, 1).with_distributed_execution(fixture.network.clone());
    env.register_table::<SysInvocationStatusTable>(
        "public",
        "sys_invocation_status",
        SysInvocationStatusTable::create_provider(status, &fixture.scanners),
    )
    .unwrap();
    env.register_table::<SysInvocationStateTable>(
        "public",
        "sys_invocation_state",
        SysInvocationStateTable::create_provider(state, &fixture.scanners),
    )
    .unwrap();
    let engine = DataFusionQueryEngine::from_env(env, None);
    let session = engine.create_session(SessionOptions::default()).unwrap();
    let result = session.execute(sql, QueryOptions {}).await.unwrap();
    let batches = result.stream.try_collect::<Vec<_>>().await.unwrap();
    array_value_to_string(batches[0].column(0), 0).unwrap()
}

/// Case name, selectors, query with its JOIN condition as `{on}`, expected value,
/// admissions, combined captures.
type TopologyCase<'a> = (
    &'a str,
    &'a dyn Fn() -> (Reread, Reread),
    &'a str,
    &'a str,
    usize,
    usize,
);

/// Each input reads the partitions of its own source, and a JOIN of both reads
/// only those where it can produce rows: for an inner or semi JOIN, those of both
/// inputs, for a LEFT or anti JOIN the left input's, for a FULL JOIN either's.
/// Every row matches the same query without a shard-local JOIN, and a boundary
/// that moved between the inputs' reads keeps ordinary execution.
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_inputs_keep_their_sources_and_require_consistent_topologies() {
    let (fixture, captures) = cross_schema_fixture().await;
    let all = fixture.partitions.clone();
    let only = |ids: std::ops::RangeInclusive<u16>| {
        Partitions(
            all.0
                .iter()
                .filter(|(id, _)| ids.contains(&u16::from(*id)))
                .cloned()
                .collect(),
        )
    };
    // A split moved the boundary between the last two partitions.
    let split = {
        let mut split = all.clone();
        let last = split.0.len() - 1;
        let (left, right) = (split.0[last - 1].1.key_range, split.0[last].1.key_range);
        let mid = right.start() + (right.end() - right.start()) / 2;
        split.0[last - 1].1.key_range = KeyRange::new(left.start(), mid);
        split.0[last].1.key_range = KeyRange::new(mid + 1, right.end());
        split
    };
    let fixed = |status: Partitions, state: Partitions| {
        (
            Reread::new(status.clone(), status),
            Reread::new(state.clone(), state),
        )
    };
    let shared = |first: Partitions, then: Partitions| {
        let selector = Reread::new(first, then);
        (selector.clone(), selector)
    };
    // Every partition holds four invocations, two of them with invocation state.
    let inner = "SELECT COUNT(*) FROM sys_invocation_status s JOIN sys_invocation_state l ON {on}";
    let outer =
        "SELECT COUNT(*) FROM sys_invocation_status s LEFT JOIN sys_invocation_state l ON {on}";
    let full =
        "SELECT COUNT(*) FROM sys_invocation_status s FULL JOIN sys_invocation_state l ON {on}";
    let exists = |not: &str| {
        format!(
            "SELECT COUNT(*) FROM sys_invocation_status s WHERE {not} EXISTS \
             (SELECT 1 FROM sys_invocation_state l WHERE {{on}})"
        )
    };
    let (semi, anti) = (exists(""), exists("NOT"));
    // The object page's shape: the semi JOIN's subquery limits itself to one
    // partition, and one invocation state, by its own condition.
    let key = all.0[2].1.key_range.start();
    let semi_on_key = format!(
        "SELECT COUNT(*) FROM sys_invocation_status s WHERE EXISTS \
         (SELECT 1 FROM sys_invocation_state l WHERE {{on}} AND l.partition_key = {key})"
    );
    #[rustfmt::skip]
    let cases: [TopologyCase; 13] = [
        // Disjoint sources stay disjoint: no partition borrows the other's universe.
        // An inner JOIN reads nothing then, and a LEFT JOIN the left input's.
        ("disjoint", &|| fixed(only(0..=0), only(7..=7)), inner, "0", 0, 0),
        ("disjoint", &|| fixed(only(0..=0), only(7..=7)), outer, "4", 1, 0),
        // A source restricted to a subset limits an inner JOIN to its partitions,
        // and a LEFT JOIN where it is the right input reads every left partition.
        ("subset", &|| fixed(all.clone(), only(0..=3)), inner, "8", 4, 4),
        ("subset", &|| fixed(all.clone(), only(0..=3)), outer, "32", 8, 4),
        // A subquery of one partition, by its source or by its own condition: a
        // semi JOIN reads only that partition, an anti JOIN every left partition.
        ("one", &|| fixed(all.clone(), only(2..=2)), &semi, "2", 1, 1),
        ("condition", &|| fixed(all.clone(), all.clone()), &semi_on_key, "1", 1, 1),
        ("one", &|| fixed(all.clone(), only(2..=2)), &anti, "30", 8, 1),
        // A LEFT JOIN whose left input is restricted reads only its partitions.
        ("left one", &|| fixed(only(2..=2), all.clone()), outer, "4", 1, 1),
        // A FULL JOIN reads either input's partitions: 2 and 3 have both.
        ("overlap", &|| fixed(only(0..=3), only(2..=5)), full, "20", 6, 2),
        ("overlap", &|| fixed(only(0..=3), only(2..=5)), inner, "4", 2, 2),
        // A later read without a partition still agrees on every shared range.
        ("shrunk", &|| shared(all.clone(), only(0..=6)), inner, "14", 7, 7),
        // A boundary that moved between the two reads keeps ordinary execution.
        ("split", &|| shared(all.clone(), split.clone()), inner, "16", 16, 0),
        ("split", &|| shared(all.clone(), split.clone()), outer, "32", 16, 0),
    ];
    for (case, selectors, query, expected, admissions, combined) in cases {
        captures.lock().clear();
        let actual =
            count_with_selectors(&fixture, selectors(), &query.replace("{on}", "s.id = l.id"))
                .await;
        let observed = requirements(&captures);
        captures.lock().clear();
        let control = count_with_selectors(
            &fixture,
            selectors(),
            &query.replace("{on}", "trim(s.id) = l.id"),
        )
        .await;
        assert_eq!(
            (&actual, &control),
            (&expected.to_owned(), &expected.to_owned()),
            "{case}: {query}"
        );
        assert_eq!(observed.len(), admissions, "{case}: {query}: {observed:?}");
        assert_eq!(
            observed
                .iter()
                .filter(|c| **c == invoker_and_storage())
                .count(),
            combined,
            "{case}: {query}: {observed:?}"
        );
    }
}

restate_storage_query_api::define_schema! {
    flaky_node_rows_schema {
        name: "test_flaky_node_rows",
        sharding: ShardingScheme::ByNode(None),
        sharding_columns { plain_node_id: PlainNodeId, gen_node_id: GenerationalNodeId },
        columns {
            plain_node_id: ReString => DataType::Utf8,
            gen_node_id: ReString => DataType::Utf8,
        }
    }
}

restate_storage_query_api::define_schema! {
    late_node_rows_schema {
        name: "test_late_node_rows",
        sharding: ShardingScheme::ByNode(None),
        sharding_columns { plain_node_id: PlainNodeId, gen_node_id: GenerationalNodeId },
        columns {
            plain_node_id: ReString => DataType::Utf8,
            gen_node_id: ReString => DataType::Utf8,
        }
    }
}

/// Node rows whose scan on N2 emits a row for a stale generation, `N2:9`, and then
/// fails.
#[derive(Debug, Clone)]
struct LateNodeRows(NodeRows);

impl QuerySource for LateNodeRows {
    type Schema = LateNodeRowsSchema;
}

impl Scan for LateNodeRows {
    fn scan(
        &self,
        projection: SchemaRef,
        filters: &[datafusion::logical_expr::Expr],
        batch_size: usize,
        limit: Option<usize>,
    ) -> SendableRecordBatchStream {
        if self.0.node.as_plain() != PlainNodeId::new(2) {
            return self.0.scan(projection, filters, batch_size, limit);
        }
        let schema = NodeRows::schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["N2"])),
                Arc::new(StringArray::from(vec!["N2:9"])),
            ],
        )
        .unwrap();
        let indices: Vec<_> = projection
            .fields()
            .iter()
            .map(|field| schema.index_of(field.name()).unwrap())
            .collect();
        Box::pin(RecordBatchStreamAdapter::new(
            projection,
            stream::iter([
                batch.project(&indices).map_err(Into::into),
                Err(datafusion::error::DataFusionError::Execution(
                    "scan failed".to_owned(),
                )),
            ]),
        ))
    }
}

/// Node rows whose scan fails on N2.
#[derive(Debug, Clone)]
struct FlakyNodeRows(NodeRows);

impl QuerySource for FlakyNodeRows {
    type Schema = FlakyNodeRowsSchema;
}

impl Scan for FlakyNodeRows {
    fn scan(
        &self,
        projection: SchemaRef,
        filters: &[datafusion::logical_expr::Expr],
        batch_size: usize,
        limit: Option<usize>,
    ) -> SendableRecordBatchStream {
        if self.0.node.as_plain() == PlainNodeId::new(2) {
            return Box::pin(RecordBatchStreamAdapter::new(
                projection,
                stream::iter([Err(datafusion::error::DataFusionError::Execution(
                    "scan failed".to_owned(),
                ))]),
            ));
        }
        self.0.scan(projection, filters, batch_size, limit)
    }
}

/// Sorted rows, with columns joined by `|`, and sorted warned nodes.
async fn rows_and_warnings(session: &dyn QuerySession, sql: &str) -> (Vec<String>, Vec<String>) {
    let (mut rows, warned, _) = rows_of_execution(session, sql).await;
    rows.sort();
    (rows, warned)
}

/// [`rows_and_warnings`], with the rows in the order the query returned them,
/// and the execution that produced them.
async fn rows_of_execution(
    session: &dyn QuerySession,
    sql: &str,
) -> (Vec<String>, Vec<String>, Execution) {
    let result = session.execute(sql, QueryOptions {}).await.unwrap();
    let execution = (result.metadata.session_id.clone(), result.metadata.query_ts);
    let diagnostics = result.diagnostics;
    let batches = result.stream.try_collect::<Vec<_>>().await.unwrap();
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| array_value_to_string(column, row).unwrap())
                    .collect::<Vec<_>>()
                    .join("|")
            })
        })
        .collect();
    let mut warned: Vec<_> = diagnostics
        .warnings()
        .iter()
        .map(|warning| warning.node_id.to_string())
        .collect();
    warned.sort();
    (rows, warned, execution)
}

#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_sharding_columns_join_per_node_and_drop_failed_nodes() {
    let fixture = setup_with_scanners(|node, sources| {
        sources.register_node_scanner::<FlakyNodeRows>(Arc::new(FlakyNodeRows(NodeRows {
            node,
            reads: Default::default(),
        })));
        sources.register_node_scanner::<LateNodeRows>(Arc::new(LateNodeRows(NodeRows {
            node,
            reads: Default::default(),
        })));
    })
    .await;
    let engine = |distributed: bool| {
        let env = environment(4, 1);
        let env = if distributed {
            env.with_distributed_execution(fixture.network.clone())
        } else {
            env
        };
        env.register_table::<NodeRows>(
            "public",
            "nodes",
            Arc::new(NodeFanOutTableProvider::declared::<NodeRows>(
                fixture.metadata.clone(),
                fixture.scanners.clone(),
                None,
            )),
        )
        .unwrap();
        env.register_table::<FlakyNodeRows>(
            "public",
            "flaky_nodes",
            Arc::new(NodeFanOutTableProvider::declared::<FlakyNodeRows>(
                fixture.metadata.clone(),
                fixture.scanners.clone(),
                None,
            )),
        )
        .unwrap();
        env.register_table::<LateNodeRows>(
            "public",
            "late_nodes",
            Arc::new(NodeFanOutTableProvider::declared::<LateNodeRows>(
                fixture.metadata.clone(),
                fixture.scanners.clone(),
                None,
            )),
        )
        .unwrap();
        DataFusionQueryEngine::from_env(env, None)
    };
    let strings = |values: &[&str]| values.iter().map(|v| (*v).to_owned()).collect::<Vec<_>>();
    let distributed = engine(true);
    let session = distributed
        .create_session(SessionOptions::default())
        .unwrap();
    // EXPLAIN shows the join each node runs, although node tasks are opaque.
    let explain = session
        .execute(
            "EXPLAIN SELECT a.gen_node_id FROM nodes a JOIN nodes b ON a.plain_node_id = b.plain_node_id",
            QueryOptions {},
        )
        .await
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .iter()
        .flat_map(|batch| (0..batch.num_rows()).map(|row| array_value_to_string(batch.column(1), row).unwrap()))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        explain.contains("task=[shard-local HashJoinExec: mode=CollectLeft"),
        "{explain}"
    );
    // One task per node runs both scans and the join; N4 has no node scanner.
    for (sql, tasks, warned) in [
        (
            "SELECT a.gen_node_id FROM nodes a JOIN nodes b ON a.plain_node_id = b.plain_node_id",
            3,
            &["N4"][..],
        ),
        // An expression proves nothing: each input fans out on its own.
        (
            "SELECT a.gen_node_id FROM nodes a JOIN nodes b ON trim(a.plain_node_id) = b.plain_node_id",
            6,
            &["N4", "N4"][..],
        ),
    ] {
        let before = fixture.tasks.lock().len();
        assert_eq!(
            rows_and_warnings(session.as_ref(), sql).await,
            (strings(&["N1:1", "N2:1", "N3:1"]), strings(warned)),
            "{sql}"
        );
        assert_eq!(fixture.tasks.lock().len() - before, tasks, "{sql}");
    }
    // A sorted page: each node's task keeps its own newest rows of `a`, beneath
    // the JOIN, and the sort above all tasks picks the newest 2.
    let before = fixture.tasks.lock().len();
    assert_eq!(
        rows_of_execution(
            session.as_ref(),
            "SELECT a.gen_node_id FROM nodes a LEFT JOIN nodes b ON a.plain_node_id = b.plain_node_id \
             ORDER BY a.gen_node_id DESC LIMIT 2",
        )
        .await
        .0,
        strings(&["N3:1", "N2:1"]),
    );
    assert_eq!(fixture.tasks.lock().len() - before, 3);
    // A failed node drops its joined rows rather than NULL-extending the left side.
    assert_eq!(
        rows_and_warnings(
            session.as_ref(),
            "SELECT a.gen_node_id FROM nodes a LEFT JOIN flaky_nodes b ON a.plain_node_id = b.plain_node_id",
        )
        .await,
        (strings(&["N1:1", "N3:1"]), strings(&["N2", "N4"])),
    );
    // A node failing after it emitted output keeps that output and stops: here the
    // stale N2 row joins on the plain node ID...
    assert_eq!(
        rows_and_warnings(
            session.as_ref(),
            "SELECT a.gen_node_id, b.gen_node_id FROM nodes a LEFT JOIN late_nodes b ON a.plain_node_id = b.plain_node_id",
        )
        .await,
        (
            strings(&["N1:1|N1:1", "N2:1|N2:9", "N3:1|N3:1"]),
            strings(&["N2", "N4"])
        ),
    );
    // ...but not on the generation, and the failure that follows never turns into
    // a NULL-extended N2 row.
    assert_eq!(
        rows_and_warnings(
            session.as_ref(),
            "SELECT a.gen_node_id, b.gen_node_id FROM nodes a LEFT JOIN late_nodes b ON a.gen_node_id = b.gen_node_id",
        )
        .await,
        (strings(&["N1:1|N1:1", "N3:1|N3:1"]), strings(&["N2", "N4"])),
    );
    // Without distribution, only the coordinator's own node can run its task.
    let local = engine(false);
    let session = local.create_session(SessionOptions::default()).unwrap();
    assert_eq!(
        rows_and_warnings(
            session.as_ref(),
            "SELECT a.gen_node_id FROM nodes a JOIN nodes b ON a.gen_node_id = b.gen_node_id",
        )
        .await,
        (strings(&["N1:1"]), strings(&["N2", "N3", "N4"])),
    );
}

/// The rows a query may return: any of these, or exactly these, in this order.
enum Valid<'a> {
    Among(&'a [String]),
    Exactly(Vec<String>),
}

/// Query, row count, rows it may return, and admissions when shard-local.
type LimitCase<'a> = (
    String,
    usize,
    Option<Valid<'a>>,
    Option<std::ops::RangeInclusive<usize>>,
);

/// Bounds above an outer JOIN keep it shard-local when its preserved rows give
/// enough: any `n` rows of a LIMIT, or the first `n` rows of a sort whose copy on
/// the preserved side each partition then applies to its own rows.
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn limits_keep_joins_shard_local_when_the_preserved_rows_suffice() {
    // One admission of the RIGHT JOIN is recorded late, during the next case, as
    // a query that stops early can leave admissions in flight. Each case counts
    // only its own execution's admissions.
    let gate = Arc::new(AdmissionGate::new("SELECT l.id, s.id"));
    let (fixture, captures) = cross_schema_fixture_with(Some(Arc::clone(&gate))).await;
    // One lane per owner group, which reads all of its owner's partitions at
    // once, and production-sized batches.
    let env = environment(1, 8192).with_distributed_execution(fixture.network.clone());
    env.register_tables(UserTables::new(
        fixture.partitions.clone(),
        fixture.scanners.clone(),
    ))
    .await
    .unwrap();
    let engine = DataFusionQueryEngine::from_env(env, None);
    let session = engine.create_session(SessionOptions::default()).unwrap();
    let rows = async |sql: &str| rows_and_warnings(session.as_ref(), sql).await.0;
    let left = "SELECT s.id, l.id FROM sys_invocation_status s LEFT JOIN sys_invocation_state l ON s.id = l.id";
    let inner =
        "SELECT s.id, l.id FROM sys_invocation_status s JOIN sys_invocation_state l ON s.id = l.id";
    let view = "SELECT id, status FROM sys_invocation";
    let (all_left, all_inner, all_view) = (rows(left).await, rows(inner).await, rows(view).await);
    let among = |rows| Some(Valid::Among(rows));
    #[rustfmt::skip]
    let mut cases: Vec<LimitCase> = vec![
        // Any 3 preserved rows give 3 rows: each owner opens all of its partitions
        // at once, each once, and an owner that starts after the limit is met
        // opens none.
        (format!("{left} LIMIT 3"), 3, among(&all_left), Some(1..=8)),
        ("SELECT l.id, s.id FROM sys_invocation_state l RIGHT JOIN sys_invocation_status s ON l.id = s.id LIMIT 3".to_owned(), 3, None, Some(1..=8)),
        (format!("{view} LIMIT 3"), 3, among(&all_view), Some(1..=8)),
        // An OFFSET needs its skipped rows too.
        (format!("{left} LIMIT 3 OFFSET 30"), 2, among(&all_left), Some(8..=8)),
        // Inner JOINs bound no input; 3 rows take two partitions of 2.
        (format!("{inner} LIMIT 3"), 3, among(&all_inner), Some(2..=8)),
        // A smaller bound on the preserved side selects rows globally.
        ("SELECT s.id, l.id FROM (SELECT id FROM sys_invocation_status LIMIT 1) s LEFT JOIN sys_invocation_state l ON s.id = l.id LIMIT 3".to_owned(), 1, among(&all_left), None),
        // So does any bound on the other side.
        ("SELECT s.id, l.id FROM sys_invocation_status s LEFT JOIN (SELECT id FROM sys_invocation_state LIMIT 1) l ON s.id = l.id LIMIT 3".to_owned(), 3, None, None),
        // A sort without a LIMIT reads every row.
        (format!("{left} ORDER BY s.created_at DESC"), 32, among(&all_left), Some(8..=8)),
    ];
    // The first rows of a sort, `ORDER BY … LIMIT n OFFSET k`: DataFusion copies
    // the sort onto the preserved side when its order reads only that side. Each
    // partition keeps its own first `n + k` then, and the sort above all of them
    // needs every partition: each is admitted once, for both inputs. The rows are
    // the first of the same query without its LIMIT.
    let preserved = |bound: &str| {
        format!(
            "SELECT s.id, l.id FROM (SELECT id, created_at FROM sys_invocation_status {bound}) s \
             LEFT JOIN sys_invocation_state l ON s.id = l.id ORDER BY s.created_at DESC"
        )
    };
    #[rustfmt::skip]
    let sorted = [
        // The UI's page of the view, whose JOIN is a RIGHT one, and a LEFT JOIN.
        // Partition 7 holds the newest three invocations; with the OFFSET, the
        // last comes from partition 6.
        (format!("{view} ORDER BY created_at DESC"), 3, 0, true),
        (format!("{left} ORDER BY s.created_at DESC"), 3, 0, true),
        (format!("{left} ORDER BY s.created_at DESC"), 3, 2, true),
        // Without a copy, as before: an inner JOIN, an order on the other side.
        (format!("{inner} ORDER BY s.created_at DESC"), 3, 0, true),
        (format!("{left} ORDER BY l.id DESC NULLS LAST, s.id"), 3, 0, true),
        // A bound of the preserved input's own still selects rows globally: a sort
        // that keeps fewer rows than the enclosing one needs, or an OFFSET.
        (preserved("ORDER BY created_at DESC LIMIT 1"), 3, 0, false),
        (preserved("ORDER BY created_at DESC LIMIT 3 OFFSET 2"), 3, 0, false),
    ];
    for (sql, limit, offset, local) in sorted {
        let all = rows_of_execution(session.as_ref(), &sql).await.0;
        let first: Vec<_> = all.into_iter().skip(offset).take(limit).collect();
        let sql = match offset {
            0 => format!("{sql} LIMIT {limit}"),
            offset => format!("{sql} LIMIT {limit} OFFSET {offset}"),
        };
        let admissions = local.then_some(8..=8);
        cases.push((sql, first.len(), Some(Valid::Exactly(first)), admissions));
    }
    let delayed_into = format!("{view} LIMIT 3");
    let mut delayed_from = None;
    for (sql, expected, valid, admissions) in cases {
        captures.lock().clear();
        if sql == delayed_into {
            // The RIGHT JOIN's delayed admission is recorded now, during this case.
            gate.release.add_permits(1);
            gate.recorded.acquire().await.unwrap().forget();
        }
        let (actual, _, execution) = rows_of_execution(session.as_ref(), &sql).await;
        let (mut observed, others) = take_admissions(&captures, &execution);
        if sql == delayed_into {
            // Recorded during this case, the late admission still counts as the
            // RIGHT JOIN's, not this query's.
            let delayed_from = delayed_from.as_ref().unwrap();
            assert!(others.contains(delayed_from), "{sql}: {others:?}");
        }
        if sql.starts_with(gate.prefix) {
            // Its first admission is recorded later, during the next case.
            let delayed = *gate.delayed.lock();
            observed.extend(Some(
                delayed.expect("the RIGHT JOIN's first admission is delayed"),
            ));
            delayed_from = Some(execution);
        }
        assert_eq!(actual.len(), expected, "{sql}: {actual:?}");
        match valid {
            Some(Valid::Among(valid)) => assert!(
                actual.iter().all(|row| valid.contains(row)),
                "{sql}: {actual:?}"
            ),
            Some(Valid::Exactly(valid)) => assert_eq!(actual, valid, "{sql}"),
            None => {}
        }
        let combined = observed
            .iter()
            .filter(|c| **c == invoker_and_storage())
            .count();
        match admissions {
            // Shard-local: every admission captures both inputs.
            Some(admissions) => {
                assert!(admissions.contains(&observed.len()), "{sql}: {observed:?}");
                assert_eq!(combined, observed.len(), "{sql}: {observed:?}");
            }
            None => assert_eq!(combined, 0, "{sql}: {observed:?}"),
        }
    }
    // A partition read runs its JOIN once per partition, and the copy of the sort
    // right above the preserved read keeps that partition's first 3 rows.
    for sql in [
        format!("{view} ORDER BY created_at DESC LIMIT 3"),
        format!("{left} ORDER BY s.created_at DESC LIMIT 3"),
    ] {
        let plan = rows_of_execution(session.as_ref(), &format!("EXPLAIN {sql}"))
            .await
            .0
            .into_iter()
            .find_map(|row| row.strip_prefix("physical_plan|").map(str::to_owned))
            .unwrap();
        let lines: Vec<&str> = plan.lines().collect();
        let reads: Vec<_> = (0..lines.len())
            .filter(|&at| lines[at].contains("TableScanExec: table=sys_invocation_status"))
            .collect();
        assert_eq!(reads.len(), 3, "one per owner: {plan}");
        for at in reads {
            let ancestors = ancestors(&lines, at);
            assert!(
                ancestors[0].contains("SortExec: TopK(fetch=3)")
                    && is_join(ancestors[1])
                    && ancestors[2].contains("PartitionReadExec"),
                "{sql}: {plan}"
            );
        }
    }
}

/// Operators below the partition reads, as a shard-local JOIN places them,
/// run as a fresh copy for every partition. Each partition holds a different
/// population: partition `p` adds `p + 1` invocations that join nothing, and
/// on even partitions one of its two joined invocations targets a service the
/// query's filter rejects. Under EXPLAIN ANALYZE, with one lane per owner,
/// which runs all of its partitions' copies at once, and with a lane per
/// partition, each owner's stage shows exactly its own partitions' counts,
/// every copy merged once: its scan read every status, its filter kept the
/// qualifying ones, and its LEFT JOIN output each of those once. (A LEFT JOIN,
/// because it reads all of its left side; an inner sort-merge join stops
/// reading once the other side has no more rows.) Each stage is the one task
/// its owner installed for this query, every task completes, and no metric
/// shows as missing, partial, ambiguous or truncated.
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn operators_below_the_partition_reads_report_every_copy() {
    let (mut fixture, captures) = cross_schema_fixture().await;
    // Per owner: statuses scanned, kept by the filter, joined.
    let mut expected: HashMap<GenerationalNodeId, [usize; 3]> = HashMap::new();
    for store in fixture.stores.iter_mut() {
        let partition = store.partition_id();
        let p = u64::from(u16::from(partition));
        let start = store.partition_key_range().start();
        let rejected = p % 2 == 0;
        let mut tx = store.transaction();
        if rejected {
            let mut dropped = InFlightInvocationMetadata::mock();
            dropped.invocation_target =
                restate_types::invocation::InvocationTarget::service("Drop", "h");
            tx.put_invocation_status(
                &InvocationId::from_parts(start, InvocationUuid::from_u128(0)),
                &InvocationStatus::Invoked(dropped),
            )
            .unwrap();
        }
        for n in 0..=p {
            tx.put_invocation_status(
                &InvocationId::from_parts(
                    start + 10 + n,
                    InvocationUuid::from_u128(100 + u128::from(n)),
                ),
                &InvocationStatus::Invoked(InFlightInvocationMetadata::mock()),
            )
            .unwrap();
        }
        tx.commit().await.unwrap();
        // The fixture's four statuses, two of them joined, and these.
        let scanned = 4 + p as usize + 1;
        let counts = expected.entry(owner(partition)).or_default();
        counts[0] += scanned;
        counts[1] += scanned - usize::from(rejected);
        counts[2] += scanned - usize::from(rejected);
    }
    assert_eq!(expected.len(), 3);
    // One lane per owner, which runs a fresh copy for each of its partitions,
    // all at once; then a lane per partition.
    for target_partitions in [1, 4] {
        let env =
            environment(target_partitions, 1).with_distributed_execution(fixture.network.clone());
        env.register_tables(UserTables::new(
            fixture.partitions.clone(),
            fixture.scanners.clone(),
        ))
        .await
        .unwrap();
        let engine = DataFusionQueryEngine::from_env(env, None);
        let session = engine.create_session(SessionOptions::default()).unwrap();
        let text = async |sql: &str| {
            let result = session.execute(sql, QueryOptions {}).await.unwrap();
            let metadata = result.metadata;
            let lines = result
                .stream
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .iter()
                .flat_map(|batch| {
                    let column = batch.num_columns() - 1;
                    (0..batch.num_rows())
                        .map(move |row| array_value_to_string(batch.column(column), row).unwrap())
                })
                .collect::<Vec<_>>();
            (metadata, lines)
        };
        let join = "FROM sys_invocation_status s LEFT JOIN sys_invocation_state l ON s.id = l.id \
        WHERE upper(s.target_service_name) <> 'DROP'";
        let sql = format!("EXPLAIN ANALYZE SELECT s.id {join}");
        let (metadata, lines) = text(&sql).await;
        let plan = lines.join("\n");
        eprintln!("target_partitions={target_partitions}\n{sql}\n{plan}");
        let metric = |line: &str, name: &str| -> usize {
            let start = line
                .find(&format!("{name}="))
                .unwrap_or_else(|| panic!("{name}: {line}"));
            line[start + name.len() + 1..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse()
                .unwrap()
        };
        let stages: Vec<Vec<&str>> = plan.lines().fold(Vec::new(), |mut stages, line| {
            if line.contains("NetworkCoalesceExec") {
                stages.push(vec![line]);
            } else if let Some(stage) = stages.last_mut() {
                stage.push(line);
            }
            stages
        });
        assert_eq!(stages.len(), 3, "{plan}");
        // This execution admitted every partition exactly once, each at its
        // owner.
        let execution = (metadata.session_id.clone(), metadata.query_ts);
        let mut admitted: Vec<PartitionId> = std::mem::take(&mut *captures.lock())
            .into_iter()
            .filter(|(admitting, _, _)| *admitting == execution)
            .map(|(_, partition, _)| partition)
            .collect();
        admitted.sort();
        let all: Vec<PartitionId> = fixture
            .stores
            .iter()
            .map(|store| store.partition_id())
            .collect();
        assert_eq!(admitted, all, "{plan}");
        // The tasks this execution installed, by their full IDs: three, one
        // per owner, of one runtime query.
        let tasks: Vec<(
            GenerationalNodeId,
            restate_types::net::distributed_query::QueryTaskId,
        )> = fixture
            .tasks
            .lock()
            .iter()
            .filter(|task| {
                task.id.session_id == metadata.session_id && task.id.query_ts == metadata.query_ts
            })
            .map(|task| (task.owner, task.id.clone()))
            .collect();
        assert_eq!(tasks.len(), 3, "{tasks:#?}");
        assert!(
            tasks
                .iter()
                .all(|(_, id)| id.runtime_query_id == tasks[0].1.runtime_query_id && id.task == 0),
            "{tasks:#?}"
        );
        let installed: HashMap<GenerationalNodeId, u64> =
            tasks.iter().map(|(owner, id)| (*owner, id.stage)).collect();
        assert_eq!(installed.len(), 3, "{tasks:#?}");
        let mut owners = std::collections::HashSet::new();
        for stage in &stages {
            let find = |prefix: &str| {
                stage
                    .iter()
                    .position(|line| line.trim_start().starts_with(prefix))
                    .unwrap_or_else(|| panic!("{prefix}: {plan}"))
            };
            let reads = find("PartitionReadExec");
            let joined_at = stage
                .iter()
                .position(|line| {
                    let line = line.trim_start();
                    line.starts_with("HashJoinExec") || line.starts_with("SortMergeJoinExec")
                })
                .unwrap_or_else(|| panic!("JOIN: {plan}"));
            let filter = find("FilterExec: upper(target_service_name");
            let scan = stage
                .iter()
                .rposition(|line| line.contains("TableScanExec: table=sys_invocation_status"))
                .unwrap();
            // Below the partition reads, on this stage's owner.
            assert!(
                reads < joined_at && joined_at < filter && filter < scan,
                "{plan}"
            );
            let owner = *expected
                .keys()
                .find(|owner| stage[scan].contains(&format!("owner={owner},")))
                .unwrap_or_else(|| panic!("{plan}"));
            assert!(owners.insert(owner), "{plan}");
            let number = stage[0]
                .split("[Stage ")
                .nth(1)
                .and_then(|rest| rest.split(']').next())
                .and_then(|number| number.parse::<u64>().ok())
                .unwrap_or_else(|| panic!("{plan}"));
            assert_eq!(installed[&owner], number, "{plan}");
            let [scanned, kept, joined] = expected[&owner];
            assert_eq!(
                (
                    metric(stage[scan], "output_rows"),
                    metric(stage[filter], "output_rows"),
                    metric(stage[joined_at], "output_rows"),
                    metric(stage[reads], "output_rows"),
                ),
                (scanned, kept, joined, joined),
                "{owner}: {plan}"
            );
            assert!(stage[0].contains("tasks_completed=1"), "{plan}");
            if target_partitions == 1 {
                assert!(stage[reads].contains("parallelism=1,"), "{plan}");
            }
        }
        for marker in [
            "metrics_missing",
            "metrics_partial",
            "metrics_ambiguous",
            "metrics_truncated",
        ] {
            assert!(!plan.contains(marker), "{marker}: {plan}");
        }
        // The same totals, counted by the queries themselves.
        let count = async |sql: String| text(&sql).await.1[0].parse::<usize>().unwrap();
        let total = |at: usize| expected.values().map(|counts| counts[at]).sum::<usize>();
        assert_eq!(
        count(
            "SELECT COUNT(*) FROM sys_invocation_status WHERE upper(target_service_name) <> 'DROP'"
                .to_owned()
        )
        .await,
        total(1)
    );
        assert_eq!(count(format!("SELECT COUNT(*) {join}")).await, total(2));
    }
}

/// The ancestors of the operator at line `at` of `plan`, an EXPLAIN's physical
/// plan, nearest first.
fn ancestors<'a>(lines: &[&'a str], at: usize) -> Vec<&'a str> {
    let indent = |line: &str| line.len() - line.trim_start().len();
    let mut depth = indent(lines[at]);
    let mut ancestors = Vec::new();
    for line in lines[..at].iter().rev() {
        if indent(line) < depth {
            depth = indent(line);
            ancestors.push(*line);
        }
    }
    ancestors
}

fn is_join(line: &str) -> bool {
    line.contains("HashJoinExec") || line.contains("SortMergeJoinExec")
}

/// Whether every JOIN of `plan`, an EXPLAIN's physical plan, runs inside a
/// partition read: shard by shard.
fn joins_in_partition_reads(plan: &str) -> bool {
    let lines: Vec<&str> = plan.lines().collect();
    let joins: Vec<_> = (0..lines.len()).filter(|&at| is_join(lines[at])).collect();
    !joins.is_empty()
        && joins.iter().all(|&at| {
            ancestors(&lines, at)
                .iter()
                .any(|line| line.contains("PartitionReadExec"))
        })
}

/// Whether a union in `plan`, an EXPLAIN's physical plan, is a JOIN's input
/// inside a partition read: read shard by shard, not above the shards.
fn union_in_shard_join(plan: &str) -> bool {
    let lines: Vec<&str> = plan.lines().collect();
    (0..lines.len())
        .filter(|&at| lines[at].contains("UnionExec"))
        .any(|at| {
            let ancestors = ancestors(&lines, at);
            ancestors
                .iter()
                .position(|line| is_join(line))
                .is_some_and(|join| {
                    ancestors[join..]
                        .iter()
                        .any(|line| line.contains("PartitionReadExec"))
                })
        })
}

/// Journal entries for [`cross_schema_fixture`]'s partitions: each partition's
/// first invocation has three entries in the V2 layout, and its second
/// invocation two in the V1 layout; at the first one's partition key, two
/// invocations without a status have entries too, one in each layout, so that
/// the layouts' rows interleave under one key.
/// A V2 entry is named by its invocation's ID.
async fn put_journals<N: NetworkSender>(fixture: &MultiFixture<N>) {
    let now = MillisSinceEpoch::new(1_744_010_000_000);
    for mut store in fixture.stores.iter().cloned() {
        let start = store.partition_key_range().start();
        let invocation =
            |n: u64| InvocationId::from_parts(start + n, InvocationUuid::from_u128(n.into()));
        // Uuids 5 and 9 at the first invocation's key: V2, V1, V2 in key order.
        let at_first = |uuid| InvocationId::from_parts(start, InvocationUuid::from_u128(uuid));
        let mut tx = store.transaction();
        for id in [invocation(0), at_first(9)] {
            for index in 0..3 {
                let entry = StoredRawEntry::new(
                    StoredRawEntryHeader::new(now),
                    Entry::from(SleepCommand {
                        wake_up_time: 1.into(),
                        completion_id: index,
                        name: id.to_string().into(),
                    })
                    .encode::<ServiceProtocolV4Codec>(),
                );
                WriteJournalTableV2::put_journal_entry(&mut tx, &id, index, &entry, &[], None)
                    .unwrap();
            }
        }
        for id in [invocation(1), at_first(5)] {
            for index in 0..2 {
                let entry = JournalEntry::Completion(CompletionResult::Empty);
                WriteJournalTable::put_journal_entry(&mut tx, &id, index, &entry).unwrap();
            }
        }
        tx.commit().await.unwrap();
    }
}

/// A JOIN input that unions a table's layouts, the journal's V1 and V2 tables, is
/// shard-local when its column is the same sharding column in every layout: each
/// shard reads both layouts' share of its partitions. Its rows are the global
/// JOIN's, over the entries of [`put_journals`].
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn unions_of_a_tables_layouts_join_shard_locally() {
    let (fixture, _captures) = cross_schema_fixture().await;
    put_journals(&fixture).await;
    let env = environment(4, 1).with_distributed_execution(fixture.network.clone());
    env.register_tables(UserTables::new(
        fixture.partitions.clone(),
        fixture.scanners.clone(),
    ))
    .await
    .unwrap();
    let engine = DataFusionQueryEngine::from_env(env, None);
    let session = engine.create_session(SessionOptions::default()).unwrap();
    let explain = async |sql: &str| {
        session
            .execute(&format!("EXPLAIN {sql}"), QueryOptions {})
            .await
            .unwrap()
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows())
                    .map(|row| array_value_to_string(batch.column(1), row).unwrap())
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    #[rustfmt::skip]
    let joins = [
        ("SELECT s.id, j.index FROM sys_invocation_status s JOIN sys_journal j ON {on}", "s.id", "j.id", 40),
        ("SELECT s.id, j.index FROM sys_invocation_status s LEFT JOIN sys_journal j ON {on}", "s.id", "j.id", 56),
        ("SELECT a.id, a.index FROM sys_journal a JOIN sys_journal b ON {on} AND a.index = b.index", "a.id", "b.id", 80),
    ];
    // Journal entries come by invocation, then index: the merge's key takes both.
    let plan = explain(
        "SELECT a.id FROM sys_journal a JOIN sys_journal b ON a.id = b.id AND a.index = b.index",
    )
    .await;
    assert!(
        plan.contains("on=[(invocation_id(id)@2, invocation_id(id)@2), (index@1, index@1)]")
            && !plan.contains("filter="),
        "merges_on_both_terms: {plan}"
    );
    for (sql, left, right, count) in joins {
        let local = sql.replace("{on}", &format!("{left} = {right}"));
        // A cast hides the sharding columns: one global JOIN.
        let global = sql.replace(
            "{on}",
            &format!("CAST({left} AS VARCHAR) = CAST({right} AS VARCHAR)"),
        );
        let plan = explain(&local).await;
        assert!(
            joins_in_partition_reads(&plan) && union_in_shard_join(&plan),
            "shard_local: {plan}"
        );
        // Both layouts' rows come in the ID's order: combined, they still merge.
        assert!(
            plan.contains("SortMergeJoinExec") && !plan.contains("SortExec:"),
            "merges_in_order: {plan}"
        );
        assert!(
            !plan.contains("invocation_id(id@"),
            "no_text_parsing: {plan}"
        );
        let global_plan = explain(&global).await;
        assert!(
            !joins_in_partition_reads(&global_plan) && !union_in_shard_join(&global_plan),
            "global: {global_plan}"
        );
        let (rows, _) = rows_and_warnings(session.as_ref(), &local).await;
        assert_eq!(rows.len(), count, "{local}");
        assert_eq!(
            rows,
            rows_and_warnings(session.as_ref(), &global).await.0,
            "same_rows_as_global: {local}"
        );
    }
}

/// Shard-local JOINs on ID columns whose reads come in a common native order merge
/// them on that order's function: no hash table, no split of a partition's rows,
/// no sort, and the rows a hash JOIN gives. Other JOINs keep hashing. Each
/// partition holds four invocations, the first with an entry, until the last
/// part adds more of both.
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn id_joins_merge_on_native_orders() {
    let (fixture, _captures) = cross_schema_fixture().await;
    let env = environment(4, 1).with_distributed_execution(fixture.network.clone());
    env.register_tables(UserTables::new(
        fixture.partitions.clone(),
        fixture.scanners.clone(),
    ))
    .await
    .unwrap();
    let engine = DataFusionQueryEngine::from_env(env, None);
    let session = engine.create_session(SessionOptions::default()).unwrap();
    let explain = async |sql: &str| {
        session
            .execute(&format!("EXPLAIN {sql}"), QueryOptions {})
            .await
            .unwrap()
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows())
                    .map(|row| array_value_to_string(batch.column(1), row).unwrap())
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    const STATUS_ENTRY: &str =
        "FROM sys_invocation_status s LEFT JOIN sys_vqueue_entry_status e ON s.id = e.entry_id";
    #[rustfmt::skip]
    let merged = [
        ("SELECT COUNT(*) FROM sys_invocation_status s JOIN sys_vqueue_entry_status e ON s.id = e.entry_id", "8", "base_entry_id"),
        (&format!("SELECT COUNT(*) {STATUS_ENTRY}"), "32", "base_entry_id"),
        (&format!("SELECT COUNT(*) FROM (SELECT s.id {STATUS_ENTRY} LIMIT 5)"), "5", "base_entry_id"),
        ("SELECT COUNT(*) FROM sys_invocation_status s WHERE EXISTS \
          (SELECT 1 FROM sys_vqueue_entry_status e WHERE e.entry_id = s.id)", "8", "base_entry_id"),
        // A filter on an input keeps its order.
        ("SELECT COUNT(*) FROM sys_invocation_status s JOIN sys_vqueue_entry_status e \
          ON s.id = e.entry_id WHERE e.status = 'new'", "8", "base_entry_id"),
        // The partition keys' equality holds for every merged pair.
        ("SELECT COUNT(*) FROM sys_invocation_status s JOIN sys_vqueue_entry_status e \
          ON s.partition_key = e.partition_key AND s.id = e.entry_id", "8", "base_entry_id"),
        // A table ordered by both functions joins itself on the first.
        ("SELECT COUNT(*) FROM sys_invocation_status a JOIN sys_invocation_status b ON a.id = b.id", "32", "invocation_id"),
        // The live invoker state reports its invocations in ID order.
        ("SELECT COUNT(*) FROM sys_invocation_status s JOIN sys_invocation_state l ON s.id = l.id", "16", "invocation_id"),
        // The view most queries read, which joins them on ID and partition key.
        ("SELECT COUNT(*) FROM sys_invocation WHERE status <> 'x'", "32", "invocation_id"),
    ];
    for (sql, expected, function) in merged {
        let plan = explain(sql).await;
        // On key fields the reads emit, not on a function of the IDs' text.
        assert!(
            plan.contains("SortMergeJoinExec") && plan.contains(&format!("{function}(id)@")),
            "merges_on_{function}: {plan}"
        );
        assert!(
            !plan.contains(&format!("{function}(id@")),
            "no_text_parsing: {plan}"
        );
        assert!(!plan.contains("HashJoinExec"), "no_hash_join: {plan}");
        assert!(!plan.contains("SortExec:"), "no_sort: {plan}");
        assert!(!plan.contains("filter="), "no_checked_equality: {plan}");
        assert_sql(session.as_ref(), "merged_join_results", sql, &[&[expected]]).await;
    }
    // Key fields never reach a query's output.
    let batches = session
        .execute(
            "SELECT * FROM sys_invocation_status s JOIN sys_vqueue_entry_status e ON s.id = e.entry_id",
            QueryOptions {},
        )
        .await
        .unwrap()
        .stream
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let schema = batches[0].schema();
    assert!(
        schema
            .fields()
            .iter()
            .all(|field| !field.name().contains("base_entry_id(")),
        "no_key_fields_in_output: {schema:?}"
    );
    // Another equality is checked on merged pairs.
    let sql = format!("SELECT COUNT(*) {STATUS_ENTRY} AND e.vqueue_id = s.target_service_name");
    let plan = explain(&sql).await;
    assert!(
        plan.contains("SortMergeJoinExec") && plan.contains("filter="),
        "{plan}"
    );
    assert_sql(
        session.as_ref(),
        "checked_equality_results",
        &sql,
        &[&["32"]],
    )
    .await;
    // No common order: scopes have no ordering function, and `NOT IN` needs the
    // whole subquery.
    #[rustfmt::skip]
    let hashed = [
        ("SELECT COUNT(*) FROM sys_user_limits u JOIN sys_invocation_status s ON u.scope = s.scope", "8"),
        ("SELECT COUNT(*) FROM sys_invocation_status s WHERE s.id NOT IN \
          (SELECT entry_id FROM sys_vqueue_entry_status)", "24"),
    ];
    for (sql, expected) in hashed {
        let plan = explain(sql).await;
        assert!(
            plan.contains("HashJoinExec") && !plan.contains("SortMergeJoinExec"),
            "hashes: {plan}"
        );
        assert_sql(session.as_ref(), "hashed_join_results", sql, &[&[expected]]).await;
    }
    // A filter that fixes an ID makes any order on it hold trivially; the live
    // scheduler still declares none, writes no key fields, and hashes.
    let fixed = VQueueId::custom(fixture.partitions.0[0].1.key_range.start(), "join");
    let sql = format!(
        "SELECT COUNT(*) FROM sys_vqueue_meta m JOIN sys_scheduler q \
         ON m.id = q.id WHERE q.id = '{fixed}'"
    );
    let plan = explain(&sql).await;
    assert!(
        plan.contains("HashJoinExec") && !plan.contains("SortMergeJoinExec"),
        "undeclared_orders_hash: {plan}"
    );
    assert_sql(session.as_ref(), "fixed_id_join_results", &sql, &[&["1"]]).await;
    // An owner whose entry read uses the stage index hashes: index reads come in
    // index order.
    let qid = VQueueId::custom(fixture.partitions.0[0].1.key_range.start(), "join");
    let sql = format!(
        "SELECT COUNT(*) FROM sys_invocation_status s JOIN sys_vqueue_entry_status e \
         ON s.id = e.entry_id WHERE e.vqueue_id = '{qid}'"
    );
    let plan = explain(&sql).await;
    assert!(
        plan.contains("IndexScanExec") && plan.contains("HashJoinExec"),
        "index_reads_hash: {plan}"
    );
    assert!(
        !plan.contains("SortMergeJoinExec"),
        "index_reads_hash: {plan}"
    );
    assert_sql(session.as_ref(), "index_join_results", &sql, &[&["1"]]).await;
    // Merges united on one owner keep their templates on one partition.
    let plan = explain(
        "SELECT s.id FROM sys_invocation_status s WHERE EXISTS \
         (SELECT 1 FROM sys_vqueue_entry_status e WHERE e.entry_id = s.id) UNION ALL \
         SELECT a.id FROM sys_invocation_status a WHERE EXISTS \
         (SELECT 1 FROM sys_invocation_status b WHERE b.id = a.id)",
    )
    .await;
    assert!(
        plan.matches("SortMergeJoinExec").count() >= 2 && !plan.contains("RepartitionExec"),
        "united_merges_keep_one_partition: {plan}"
    );

    // Merges match the rows hash JOINs do. Each partition gets two more
    // invocations at its first key, uuids 1 and 256, whose IDs' text sorts the
    // other way, and three more entries at that key: uuid 256's, one of an
    // invocation that doesn't exist, and a state mutation's.
    let now = MillisSinceEpoch::new(1_744_010_000_000);
    let at = UniqueTimestamp::try_from_unix_millis(now).unwrap();
    for mut store in fixture.stores.iter().cloned() {
        let start = store.partition_key_range().start();
        let qid = VQueueId::custom(start, "join");
        let invocation = |uuid| InvocationId::from_parts(start, InvocationUuid::from_u128(uuid));
        let mut tx = store.transaction();
        for uuid in [1, 256] {
            tx.put_invocation_status(
                &invocation(uuid),
                &InvocationStatus::Invoked(InFlightInvocationMetadata::mock()),
            )
            .unwrap();
        }
        let entries = [
            EntryId::from(&invocation(256)),
            EntryId::from(&invocation(512)),
            EntryId::new(EntryKind::StateMutation, [1; 16]),
        ];
        for (seq, entry) in (2..).zip(entries) {
            let target = if entry.kind() == EntryKind::StateMutation {
                EntryTargetRef::VirtualObject {
                    scope: None,
                    service: "join",
                    key: "k",
                    handler: HandlerRef::StateMutation,
                }
            } else {
                EntryTargetRef::Service {
                    scope: None,
                    service: "join",
                    handler: "run",
                }
            };
            let key = EntryKey::new(false, now, seq, entry);
            tx.create_vqueue_entry_status(
                &EntryContext {
                    qid: &qid,
                    target: &target,
                    origin: Default::default(),
                },
                EntryStateRef {
                    stage: Stage::Inbox,
                    status: Status::New,
                    entry_key: &key,
                    metadata: &EntryMetadata::default(),
                    stats: &EntryStatistics::new(at, key.run_at()),
                },
            );
        }
        // Events of both new invocations.
        for uuid in [1, 256] {
            for lsn in 0..2 {
                let event = RawEvent::from(Event::Paused(PausedEvent { last_failure: None }));
                tx.put_journal_event(
                    &invocation(uuid),
                    EventView::new(now, lsn as u32, event),
                    lsn,
                )
                .unwrap();
            }
        }
        tx.commit().await.unwrap();
    }
    const FROM_STATUS: &str = "FROM sys_invocation_status s";
    // The new invocations of the first two partitions.
    let looked_up = fixture.partitions.0[..2]
        .iter()
        .flat_map(|(_, partition)| {
            [1, 256].map(|uuid| {
                format!(
                    "'{}'",
                    InvocationId::from_parts(
                        partition.key_range.start(),
                        InvocationUuid::from_u128(uuid)
                    )
                )
            })
        })
        .collect::<Vec<_>>()
        .join(", ");
    #[rustfmt::skip]
    let joins = [
        (format!("SELECT s.id, e.entry_id {FROM_STATUS} JOIN sys_vqueue_entry_status e ON {{on}}"), "s.id", "e.entry_id"),
        (format!("SELECT s.id, e.entry_id {FROM_STATUS} LEFT JOIN sys_vqueue_entry_status e ON {{on}}"), "s.id", "e.entry_id"),
        (format!("SELECT s.id, e.entry_id {FROM_STATUS} RIGHT JOIN sys_vqueue_entry_status e ON {{on}}"), "s.id", "e.entry_id"),
        (format!("SELECT s.id, e.entry_id {FROM_STATUS} FULL JOIN sys_vqueue_entry_status e ON {{on}}"), "s.id", "e.entry_id"),
        (format!("SELECT s.id {FROM_STATUS} WHERE EXISTS (SELECT 1 FROM sys_vqueue_entry_status e WHERE {{on}})"), "e.entry_id", "s.id"),
        (format!("SELECT s.id {FROM_STATUS} WHERE NOT EXISTS (SELECT 1 FROM sys_vqueue_entry_status e WHERE {{on}})"), "e.entry_id", "s.id"),
        ("SELECT a.id, b.id FROM sys_invocation_status a JOIN sys_invocation_status b ON {on}".to_owned(), "a.id", "b.id"),
        // A checked equality that holds for the scoped invocations only, NULL for
        // the others: their rows come padded.
        ("SELECT a.id, b.id FROM sys_invocation_status a RIGHT JOIN sys_invocation_status b ON {on} AND a.scope = b.scope".to_owned(), "a.id", "b.id"),
        ("SELECT a.id, b.id FROM sys_invocation_status a FULL JOIN sys_invocation_status b ON {on} AND a.scope = b.scope".to_owned(), "a.id", "b.id"),
        // Invocations looked up by ID.
        (format!("SELECT s.id, e.entry_id {FROM_STATUS} LEFT JOIN sys_vqueue_entry_status e ON {{on}} WHERE s.id IN ({looked_up})"), "s.id", "e.entry_id"),
        // Every source's reads write the key fields of their records.
        (format!("SELECT s.id, e.id {FROM_STATUS} JOIN sys_journal_events e ON {{on}}"), "s.id", "e.id"),
        ("SELECT a.id, b.id FROM sys_vqueue_meta a JOIN sys_vqueue_meta b ON {on}".to_owned(), "a.id", "b.id"),
        (format!("SELECT s.id, l.id {FROM_STATUS} LEFT JOIN sys_invocation_state l ON {{on}}"), "s.id", "l.id"),
    ];
    let plan = explain(&format!(
        "SELECT s.id {FROM_STATUS} JOIN sys_vqueue_entry_status e ON s.id = e.entry_id \
         WHERE s.id IN ({looked_up})"
    ))
    .await;
    assert!(
        plan.contains("MultiGetExec") && plan.contains("SortMergeJoinExec"),
        "lookups_merge: {plan}"
    );
    for (sql, function) in [
        (
            format!("SELECT COUNT(*) {FROM_STATUS} JOIN sys_journal_events e ON s.id = e.id"),
            "invocation_id",
        ),
        (
            "SELECT COUNT(*) FROM sys_vqueue_meta a JOIN sys_vqueue_meta b ON a.id = b.id"
                .to_owned(),
            "vqueue_id",
        ),
    ] {
        let plan = explain(&sql).await;
        assert!(
            plan.contains(&format!("on=[({function}(id)@1, {function}(id)@1)]")),
            "key_fields_on_both_sides: {plan}"
        );
        assert!(
            !plan.contains(&format!("{function}(id@")),
            "no_text_parsing: {plan}"
        );
    }
    // A column named like a key field is none: the merge still compares the key
    // fields the reads emit.
    let keyed = |value: &str| {
        format!(
            "SELECT s.id, s.\"base_entry_id(id)\", e.entry_id FROM (SELECT id, {value} AS \"base_entry_id(id)\" \
             FROM sys_invocation_status) s JOIN sys_vqueue_entry_status e ON {{on}}"
        )
    };
    let named_like_keys = [
        format!("arrow_cast(X'{}', 'FixedSizeBinary(25)')", "00".repeat(25)),
        "'x'".to_owned(),
        "id".to_owned(),
    ]
    .map(|value| (keyed(&value), "s.id", "e.entry_id"));
    let joins = joins.into_iter().chain(named_like_keys);
    for (sql, left, right) in joins {
        let merged = sql.replace("{on}", &format!("{left} = {right}"));
        // A cast hides the sharding columns: one global hash JOIN.
        let hashed = sql.replace(
            "{on}",
            &format!("CAST({left} AS VARCHAR) = CAST({right} AS VARCHAR)"),
        );
        let plan = explain(&merged).await;
        assert!(
            plan.contains("SortMergeJoinExec") && !plan.contains("HashJoinExec"),
            "merges: {plan}"
        );
        assert!(explain(&hashed).await.contains("HashJoinExec"), "{hashed}");
        let (rows, _) = rows_and_warnings(session.as_ref(), &merged).await;
        assert!(!rows.is_empty(), "{merged}");
        assert_eq!(
            rows,
            rows_and_warnings(session.as_ref(), &hashed).await.0,
            "same_rows_as_hashed: {merged}"
        );
    }
}

/// A shard-local hash join publishes its build keys as a dynamic filter, and
/// the probe side's source of the same partition reads it. Each partition's
/// copy of the template has its own filter: with several copies running at
/// once, a shared one would drop a partition's matches by another partition's
/// keys, and the page would show NULL where an entry exists. The probe source
/// reads the keys by primary key, once the join has published them, instead of
/// scanning its partition. With `disable-dynamic-filters`, the probe source
/// takes none, and the page is the same.
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_filters_stay_within_each_partition() {
    let (fixture, _captures) = cross_schema_fixture().await;
    // Several lanes per owner, and batches of one row, so copies interleave.
    let env = environment(4, 1).with_distributed_execution(fixture.network.clone());
    env.register_tables(UserTables::new(
        fixture.partitions.clone(),
        fixture.scanners.clone(),
    ))
    .await
    .unwrap();
    let engine = DataFusionQueryEngine::from_env(env, None);
    let session = engine.create_session(SessionOptions::default()).unwrap();
    const PAGE: &str = "SELECT s.id, e.stage FROM sys_invocation_status s \
         LEFT JOIN sys_vqueue_entry_status e ON s.id = e.entry_id \
         ORDER BY s.created_at DESC, s.id";
    // Every row, merged on ID order without a filter; the page is its first 20.
    let (all, ..) = rows_of_execution(session.as_ref(), PAGE).await;
    assert_eq!(all.len(), 32);
    assert_eq!(all.iter().filter(|row| !row.ends_with('|')).count(), 8);
    let page = format!("{PAGE} LIMIT 20");
    let plan = rows_of_execution(session.as_ref(), &format!("EXPLAIN {page}"))
        .await
        .0
        .join("\n");
    let probe = plan
        .lines()
        .find(|line| line.contains("table=sys_vqueue_entry_status"))
        .unwrap_or_else(|| panic!("a probe read: {plan}"));
    assert!(plan.contains("HashJoinExec"), "{plan}");
    assert!(probe.contains("dynamic_filters=1"), "{plan}");
    for _ in 0..10 {
        assert_eq!(
            rows_of_execution(session.as_ref(), &page).await.0,
            all[..20],
            "{page}"
        );
    }
    // Every partition's probe source reads its build keys, all of its 4
    // statuses, by key, and finds the 8 entries.
    let analyzed = rows_of_execution(session.as_ref(), &format!("EXPLAIN ANALYZE {page}"))
        .await
        .0
        .join("\n");
    let probes: Vec<_> = analyzed
        .lines()
        .filter(|line| line.contains("TableScanExec: table=sys_vqueue_entry_status"))
        .collect();
    let total = |name: &str| -> u64 {
        probes
            .iter()
            .map(|line| {
                let start = line.find(&format!("{name}=")).expect(name) + name.len() + 1;
                let digits: String = line[start..]
                    .chars()
                    .take_while(char::is_ascii_digit)
                    .collect();
                digits.parse::<u64>().unwrap()
            })
            .sum()
    };
    assert_eq!(total("dynamic_lookups"), 8, "{analyzed}");
    assert_eq!(total("requested_keys"), 32, "{analyzed}");
    assert_eq!(total("read_rows"), 8, "{analyzed}");
    let mut config = Configuration::pinned().as_ref().clone();
    config.admin.query_engine.disable_dynamic_filters = true;
    Configuration::set(config.clone());
    let plan = rows_of_execution(session.as_ref(), &format!("EXPLAIN {page}"))
        .await
        .0
        .join("\n");
    assert!(plan.contains("HashJoinExec"), "{plan}");
    assert!(!plan.contains("dynamic_filters="), "{plan}");
    assert_eq!(
        rows_of_execution(session.as_ref(), &page).await.0,
        all[..20],
        "{page}"
    );
    config.admin.query_engine.disable_dynamic_filters = false;
    Configuration::set(config);
}

/// A join on the coordinator, which a subquery's LIMIT forces, relays its
/// build keys to the owners: each owner's source reads them by key once the
/// join has its build side, instead of every entry. With
/// `disable-dynamic-filters`, nothing is relayed, and the rows are the same.
///
/// A relayed filter can reach sources that read its column at different
/// positions, here `scope` through both sides of a join on it: each must
/// evaluate it on its own columns.
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn coordinator_joins_relay_their_keys_to_the_owners() {
    let (fixture, _captures) = cross_schema_fixture().await;
    let env = environment(4, 1).with_distributed_execution(fixture.network.clone());
    env.register_tables(UserTables::new(
        fixture.partitions.clone(),
        fixture.scanners.clone(),
    ))
    .await
    .unwrap();
    let engine = DataFusionQueryEngine::from_env(env, None);
    let session = engine.create_session(SessionOptions::default()).unwrap();
    const QUERY: &str = "SELECT e.entry_id, e.stage FROM sys_vqueue_entry_status e \
         WHERE e.entry_id IN (SELECT e2.entry_id FROM sys_vqueue_entry_status e2 \
         ORDER BY e2.entry_id LIMIT 3)";
    const SCOPES: &str = "SELECT a.partition_key, a.id, b.scope \
         FROM sys_invocation_status a JOIN sys_invocation_status b ON a.scope = b.scope \
         WHERE a.scope IN (SELECT scope FROM sys_invocation_status \
         WHERE scope IS NOT NULL ORDER BY scope LIMIT 3) ORDER BY a.id";
    // The keys each owner's source read by key, at run time.
    let keyed = || -> usize {
        fixture
            .reads
            .lock()
            .accesses
            .iter()
            .map(|(_, access)| match access {
                PrimaryRead::MultiGet(keys) => keys.len(),
                _ => 0,
            })
            .sum()
    };
    let explain = async || {
        rows_of_execution(session.as_ref(), &format!("EXPLAIN {QUERY}"))
            .await
            .0
            .join("\n")
    };
    let plan = explain().await;
    assert!(plan.contains("RelayFiltersExec"), "{plan}");
    let before = keyed();
    let (rows, _) = rows_and_warnings(session.as_ref(), QUERY).await;
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(keyed() - before, 3, "{plan}");
    // The owners' reports describe their stages: the sources show how many
    // filters they read, not the filters' state, which only the owners see
    // complete.
    let analyzed = rows_of_execution(session.as_ref(), &format!("EXPLAIN ANALYZE {QUERY}"))
        .await
        .0
        .join("\n");
    assert!(!analyzed.contains("metrics_shape_mismatch"), "{analyzed}");
    let lookups: usize = analyzed
        .lines()
        .filter_map(|line| line.split("dynamic_lookups=").nth(1))
        .map(|rest| {
            rest.chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse::<usize>()
                .unwrap()
        })
        .sum();
    assert!(lookups > 0, "{analyzed}");
    let (scopes, _) = rows_and_warnings(session.as_ref(), SCOPES).await;
    assert!(!scopes.is_empty());

    let mut config = Configuration::pinned().as_ref().clone();
    config.admin.query_engine.disable_dynamic_filters = true;
    Configuration::set(config.clone());
    let plan = explain().await;
    assert!(!plan.contains("RelayFiltersExec"), "{plan}");
    let before = keyed();
    assert_eq!(rows_and_warnings(session.as_ref(), QUERY).await.0, rows);
    assert_eq!(keyed(), before, "{plan}");
    assert_eq!(rows_and_warnings(session.as_ref(), SCOPES).await.0, scopes);
    config.admin.query_engine.disable_dynamic_filters = false;
    Configuration::set(config);
}

/// Dynamic filters never change a query's rows. Each query runs with them off,
/// which is the reference, and must return the same rows with them on, twice,
/// with several lanes per owner and one-row batches so that partition copies
/// interleave, and once with key lists of at most 2 values, so that larger
/// build sides publish a hash lookup instead, of which only the bounds reach
/// the sources. The queries cover the join shapes: kept rows on either or both
/// sides, semi and anti joins, keys of two columns, computed and nullable keys,
/// empty build sides, two filters on one source, a view, and joins on the
/// coordinator whose filters are relayed. With them off, no source reads a
/// filter and nothing is relayed; with them on, the shapes they serve do.
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn dynamic_filters_never_change_a_querys_rows() {
    let (fixture, _captures) = cross_schema_fixture().await;
    let env = environment(4, 1).with_distributed_execution(fixture.network.clone());
    env.register_tables(UserTables::new(
        fixture.partitions.clone(),
        fixture.scanners.clone(),
    ))
    .await
    .unwrap();
    let engine = DataFusionQueryEngine::from_env(env, None);
    let session = engine.create_session(SessionOptions::default()).unwrap();
    let small_lists = engine
        .create_session(SessionOptions {
            allow_statements: true,
            ..Default::default()
        })
        .unwrap();
    rows_of_execution(
        small_lists.as_ref(),
        "SET datafusion.optimizer.hash_join_inlist_pushdown_max_distinct_values = 2",
    )
    .await;
    const STATUS_ENTRY: &str =
        "sys_invocation_status s {} sys_vqueue_entry_status e ON s.id = e.entry_id";
    let none = "TIMESTAMP '2000-01-01T00:00:00Z'";
    // (query, whether a source reads a filter with them on). Joins on IDs alone
    // merge on their native order, and a merge join publishes no filter.
    let cases: Vec<(String, bool)> = vec![
        (
            format!(
                "SELECT s.id, e.stage FROM {} ORDER BY s.created_at DESC, s.id LIMIT 20",
                STATUS_ENTRY.replace("{}", "LEFT JOIN")
            ),
            true,
        ),
        (
            format!(
                "SELECT s.id, e.stage FROM {} ORDER BY s.id LIMIT 5",
                STATUS_ENTRY.replace("{}", "LEFT JOIN")
            ),
            true,
        ),
        (
            format!(
                "SELECT s.id, e.stage FROM {}",
                STATUS_ENTRY.replace("{}", "JOIN")
            ),
            false,
        ),
        (
            format!(
                "SELECT s.id, e.entry_id FROM {}",
                STATUS_ENTRY.replace("{}", "RIGHT JOIN")
            ),
            false,
        ),
        (
            format!(
                "SELECT s.id, e.entry_id FROM {}",
                STATUS_ENTRY.replace("{}", "FULL JOIN")
            ),
            false,
        ),
        (
            "SELECT s.id FROM sys_invocation_status s \
             WHERE s.id IN (SELECT entry_id FROM sys_vqueue_entry_status)"
                .to_owned(),
            false,
        ),
        (
            "SELECT s.id FROM sys_invocation_status s \
             WHERE s.id NOT IN (SELECT entry_id FROM sys_vqueue_entry_status)"
                .to_owned(),
            false,
        ),
        (
            "SELECT s.id FROM sys_invocation_status s WHERE NOT EXISTS \
             (SELECT 1 FROM sys_vqueue_entry_status e WHERE e.entry_id = s.id)"
                .to_owned(),
            false,
        ),
        (
            format!(
                "SELECT s.id, e.stage FROM {} AND s.partition_key = e.partition_key",
                STATUS_ENTRY.replace("{}", "JOIN")
            ),
            false,
        ),
        (
            "SELECT s.id, e.stage FROM sys_invocation_status s \
             JOIN sys_vqueue_entry_status e ON concat(s.id, '') = e.entry_id"
                .to_owned(),
            true,
        ),
        (
            "SELECT a.id, b.id FROM sys_invocation_status a \
             JOIN sys_invocation_status b ON a.scope = b.scope"
                .to_owned(),
            true,
        ),
        (
            "SELECT a.id, b.id FROM sys_invocation_status a \
             LEFT JOIN sys_invocation_status b ON a.scope = b.scope AND a.id <> b.id"
                .to_owned(),
            true,
        ),
        (
            format!(
                "SELECT e.entry_id FROM sys_vqueue_entry_status e WHERE e.entry_id IN \
                 (SELECT id FROM sys_invocation_status WHERE created_at < {none})"
            ),
            false,
        ),
        (
            "SELECT e.entry_id, e.stage FROM sys_vqueue_entry_status e WHERE e.entry_id IN \
             (SELECT s.id FROM sys_invocation_status s ORDER BY s.created_at DESC, s.id LIMIT 3)"
                .to_owned(),
            true,
        ),
        (
            format!(
                "SELECT e.entry_id FROM sys_vqueue_entry_status e WHERE e.entry_id IN \
                 (SELECT s.id FROM sys_invocation_status s WHERE s.created_at < {none} \
                 ORDER BY s.id LIMIT 3)"
            ),
            true,
        ),
        (
            "SELECT a.partition_key, a.id, b.scope FROM sys_invocation_status a \
             JOIN sys_invocation_status b ON a.scope = b.scope WHERE a.scope IN \
             (SELECT scope FROM sys_invocation_status WHERE scope IS NOT NULL \
             ORDER BY scope LIMIT 3)"
                .to_owned(),
            true,
        ),
        (
            "SELECT e.entry_id FROM sys_vqueue_entry_status e WHERE e.entry_id IN \
             (SELECT id FROM sys_invocation_status ORDER BY created_at DESC, id LIMIT 12) \
             AND e.entry_id IN \
             (SELECT id FROM sys_invocation_status ORDER BY created_at, id LIMIT 30)"
                .to_owned(),
            true,
        ),
        (
            "SELECT id, status FROM sys_invocation ORDER BY created_at DESC, id LIMIT 10"
                .to_owned(),
            true,
        ),
        (
            "SELECT v.entry_id FROM sys_vqueues v WHERE v.id IN \
             (SELECT vm.id FROM sys_vqueue_meta vm ORDER BY vm.id LIMIT 3)"
                .to_owned(),
            true,
        ),
    ];
    let explain = async |sql: &str| {
        rows_of_execution(session.as_ref(), &format!("EXPLAIN {sql}"))
            .await
            .0
            .join("\n")
    };
    let reads_filters =
        |plan: &str| plan.contains("dynamic_filters=") || plan.contains("RelayFiltersExec");

    let mut config = Configuration::pinned().as_ref().clone();
    config.admin.query_engine.disable_dynamic_filters = true;
    Configuration::set(config.clone());
    let mut expected = Vec::with_capacity(cases.len());
    for (sql, _) in &cases {
        let plan = explain(sql).await;
        assert!(!reads_filters(&plan), "{sql}\n{plan}");
        expected.push(rows_and_warnings(session.as_ref(), sql).await.0);
    }
    config.admin.query_engine.disable_dynamic_filters = false;
    Configuration::set(config);

    for ((sql, filtered), expected) in cases.iter().zip(&expected) {
        let plan = explain(sql).await;
        if *filtered {
            assert!(reads_filters(&plan), "{sql}\n{plan}");
        }
        for _ in 0..2 {
            assert_eq!(
                &rows_and_warnings(session.as_ref(), sql).await.0,
                expected,
                "{sql}"
            );
        }
        assert_eq!(
            &rows_and_warnings(small_lists.as_ref(), sql).await.0,
            expected,
            "small key lists: {sql}"
        );
    }
}

/// A join's complete filter on invocation IDs names no complete journal keys,
/// an invocation and an index, but narrows the journal's scan: the journal
/// reads only the entries of the invocations the filter names, as it would for
/// the same condition in the query. On the coordinator and within partitions,
/// the rows are the same as with dynamic filters off.
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_filters_narrow_journal_reads_to_their_invocations() {
    let (fixture, _captures) = cross_schema_fixture().await;
    put_journals(&fixture).await;
    let env = environment(4, 1).with_distributed_execution(fixture.network.clone());
    env.register_tables(UserTables::new(
        fixture.partitions.clone(),
        fixture.scanners.clone(),
    ))
    .await
    .unwrap();
    let engine = DataFusionQueryEngine::from_env(env, None);
    let session = engine.create_session(SessionOptions::default()).unwrap();
    let metric = |analyzed: &str, table: &str, name: &str| -> u64 {
        analyzed
            .lines()
            .filter(|line| line.contains(&format!("table={table}")))
            .filter_map(|line| line.split(&format!("{name}=")).nth(1))
            .map(|rest| {
                rest.chars()
                    .take_while(char::is_ascii_digit)
                    .collect::<String>()
                    .parse::<u64>()
                    .unwrap()
            })
            .sum()
    };
    // (query, journal entries read with dynamic filters on), out of the 80 entries
    // with them off.
    for (sql, narrowed) in [
        // On the coordinator: the three oldest invocations, of the first
        // partition: the first's three entries and the second's two.
        (
            "SELECT j.id, j.index FROM sys_journal j WHERE j.id IN \
             (SELECT s.id FROM sys_invocation_status s ORDER BY s.created_at, s.id LIMIT 3)",
            5,
        ),
        // Within each partition, its four statuses: the same five entries of its
        // first two invocations, and the three of the invocation without a status
        // at its first key, of uuid 9. The journal reads every listed partition
        // key with every listed uuid, and the scoped invocation's uuid is 9 too.
        // The page is the 7 rows of the four newest statuses: no invocation's
        // entries are split by the LIMIT, whose order doesn't tell them apart.
        (
            "SELECT s.id, j.index FROM sys_invocation_status s LEFT JOIN sys_journal j \
             ON j.id = s.id ORDER BY s.created_at DESC, s.id LIMIT 7",
            8 * 8,
        ),
    ] {
        let analyze = async || {
            rows_of_execution(session.as_ref(), &format!("EXPLAIN ANALYZE {sql}"))
                .await
                .0
                .join("\n")
        };
        let rows = rows_and_warnings(session.as_ref(), sql).await.0;
        let analyzed = analyze().await;
        assert_eq!(
            metric(&analyzed, "sys_journal.v", "read_rows"),
            narrowed,
            "{analyzed}"
        );
        // Every partition's read of each layout, narrowed.
        assert_eq!(
            metric(&analyzed, "sys_journal.v", "dynamic_lookups"),
            16,
            "{analyzed}"
        );

        let mut config = Configuration::pinned().as_ref().clone();
        config.admin.query_engine.disable_dynamic_filters = true;
        Configuration::set(config.clone());
        assert_eq!(
            rows_and_warnings(session.as_ref(), sql).await.0,
            rows,
            "{sql}"
        );
        assert_eq!(
            metric(&analyze().await, "sys_journal.v", "read_rows"),
            80,
            "{sql}"
        );
        config.admin.query_engine.disable_dynamic_filters = false;
        Configuration::set(config);
    }
    // A journal scan with a partition key of its own narrows too (#6264): to the
    // key and the filter's invocations both. The first partition's first key
    // holds 8 entries, 3 of them its status's, uuid 0; its second key holds the
    // 2 of its status's, uuid 1, which the scan's key excludes; its third key
    // holds only a status, uuid 2. (statuses' keys, rows, entries read with
    // dynamic filters on), out of the key's 8 with them off.
    let key = fixture.stores[0].partition_key_range().start();
    let id = |key: u64, uuid: u128| InvocationId::from_parts(key, InvocationUuid::from_u128(uuid));
    let (matched, elsewhere, unmatched) = (id(key, 0), id(key + 1, 1), id(key + 2, 2));
    let small_lists = engine
        .create_session(SessionOptions {
            allow_statements: true,
            ..Default::default()
        })
        .unwrap();
    rows_of_execution(
        small_lists.as_ref(),
        "SET datafusion.optimizer.hash_join_inlist_pushdown_max_distinct_values = 1",
    )
    .await;
    for (keys, mut expected, narrowed) in [
        (format!("= {key}"), vec![format!("{matched}|3")], 3),
        (
            format!("IN ({key}, {})", key + 1),
            vec![format!("{elsewhere}|"), format!("{matched}|3")],
            3,
        ),
        // Disjoint: the filter's only invocation is under another key.
        (format!("= {}", key + 2), vec![format!("{unmatched}|")], 0),
    ] {
        expected.sort();
        let sql = format!(
            "WITH inv AS (SELECT id FROM sys_invocation_status WHERE partition_key {keys}), \
             j AS (SELECT id, count(*) AS entries FROM sys_journal \
             WHERE partition_key = {key} GROUP BY id) \
             SELECT inv.id, j.entries FROM inv LEFT JOIN j ON j.id = inv.id"
        );
        let analyze = async |session: &dyn QuerySession| {
            rows_of_execution(session, &format!("EXPLAIN ANALYZE {sql}"))
                .await
                .0
                .join("\n")
        };
        assert_eq!(rows_and_warnings(session.as_ref(), &sql).await.0, expected);
        let analyzed = analyze(session.as_ref()).await;
        assert!(analyzed.contains("RelayFiltersExec"), "{analyzed}");
        assert_eq!(
            metric(&analyzed, "sys_journal.v", "read_rows"),
            narrowed,
            "{analyzed}"
        );
        assert_eq!(
            metric(&analyzed, "sys_journal.v", "dynamic_lookups"),
            2,
            "{analyzed}"
        );
        // A hash table lookup lists no invocations: the scan keeps its read.
        assert_eq!(
            rows_and_warnings(small_lists.as_ref(), &sql).await.0,
            expected
        );
        if expected.len() > 1 {
            let analyzed = analyze(small_lists.as_ref()).await;
            assert_eq!(metric(&analyzed, "sys_journal.v", "read_rows"), 8);
            assert_eq!(metric(&analyzed, "sys_journal.v", "dynamic_lookups"), 0);
        }

        let mut config = Configuration::pinned().as_ref().clone();
        config.admin.query_engine.disable_dynamic_filters = true;
        Configuration::set(config.clone());
        assert_eq!(rows_and_warnings(session.as_ref(), &sql).await.0, expected);
        assert_eq!(
            metric(
                &analyze(session.as_ref()).await,
                "sys_journal.v",
                "read_rows"
            ),
            8,
            "{sql}"
        );
        config.admin.query_engine.disable_dynamic_filters = false;
        Configuration::set(config);
    }
    // One key's invocations since a time, by a column only their statuses
    // hold, as an object's page joins them with their journals: with indexes
    // on, the statuses are an index read that each partition compares with the
    // key's statuses (G0), which scans here, unmigrated. The plan around it is
    // the scan's: the join builds from the statuses, collected on one side,
    // and relays their IDs to the journal, which reads only theirs; with
    // dynamic filters off, every entry under the key. The rows are the scan's.
    let page = format!(
        "WITH inv AS (SELECT id, journal_size FROM sys_invocation_status \
         WHERE partition_key = {key} AND created_at >= to_timestamp_millis(1744010000000)), \
         j AS (SELECT id, count(*) AS entries FROM sys_journal \
         WHERE partition_key = {key} GROUP BY id) \
         SELECT inv.journal_size, count(*) AS invocations, sum(j.entries) AS entries \
         FROM inv LEFT JOIN j ON j.id = inv.id GROUP BY inv.journal_size"
    );
    let scanned = rows_and_warnings(session.as_ref(), &page).await.0;
    assert_eq!(scanned, ["0|1|3"]);
    let mut config = Configuration::pinned().as_ref().clone();
    config.common.experimental.set_indexes(true);
    Configuration::set(config.clone());
    let analyzed = rows_of_execution(session.as_ref(), &format!("EXPLAIN ANALYZE {page}"))
        .await
        .0
        .join("\n");
    let statuses = analyzed
        .lines()
        .find(|line| line.contains("table=sys_invocation_status"))
        .unwrap();
    assert!(
        statuses.contains("IndexScanExec")
            && statuses.contains("index=entry_by_created/1")
            && statuses.contains("scan_dense_key=true"),
        "{analyzed}"
    );
    assert!(
        analyzed.contains("mode=CollectLeft") && analyzed.contains("RelayFiltersExec"),
        "{analyzed}"
    );
    assert_eq!(metric(&analyzed, "sys_journal.v", "read_rows"), 3);
    assert_eq!(metric(&analyzed, "sys_journal.v", "dynamic_lookups"), 2);
    assert_eq!(rows_and_warnings(session.as_ref(), &page).await.0, scanned);
    config.admin.query_engine.disable_dynamic_filters = true;
    Configuration::set(config.clone());
    let analyzed = rows_of_execution(session.as_ref(), &format!("EXPLAIN ANALYZE {page}"))
        .await
        .0
        .join("\n");
    assert!(
        analyzed.contains("scan_dense_key=true") && analyzed.contains("mode=CollectLeft"),
        "{analyzed}"
    );
    assert_eq!(metric(&analyzed, "sys_journal.v", "read_rows"), 8);
    assert_eq!(rows_and_warnings(session.as_ref(), &page).await.0, scanned);
    config.admin.query_engine.disable_dynamic_filters = false;
    Configuration::set(config.clone());
    // A join that probes such a read with its build side's keys: invocation
    // IDs narrow it to the key's statuses of those IDs, which replaces the
    // read; service names, which the statuses are read by no faster than the
    // read finds them, leave the read as it is.
    let service = rows_and_warnings(
        session.as_ref(),
        &format!("SELECT target_service_name FROM sys_invocation_status WHERE id = '{matched}'"),
    )
    .await
    .0;
    for (on, value, lookups) in [
        ("s.id = v.x", matched.to_string(), 1),
        ("s.target_service_name = v.x", service[0].clone(), 0),
    ] {
        let probe = format!(
            "SELECT s.id, s.journal_size FROM (VALUES ('{value}')) AS v(x) \
             JOIN sys_invocation_status s ON {on} WHERE s.partition_key = {key} \
             AND s.created_at >= to_timestamp_millis(1744010000000)"
        );
        let analyzed = rows_of_execution(session.as_ref(), &format!("EXPLAIN ANALYZE {probe}"))
            .await
            .0
            .join("\n");
        assert!(analyzed.contains("scan_dense_key=true"), "{analyzed}");
        assert_eq!(
            (
                metric(&analyzed, "sys_invocation_status", "dynamic_lookups"),
                metric(&analyzed, "sys_invocation_status", "entry_index_scans")
            ),
            (lookups, 1 - lookups),
            "{analyzed}"
        );
        assert_eq!(
            rows_and_warnings(session.as_ref(), &probe).await.0,
            [format!("{matched}|0")]
        );
    }
    // Nor where the plan relies on the scan's rows: a join that merges with the
    // journal on their key order, shard-local, or a LIMIT that takes the first
    // of them, which a JOIN's input isn't shown as its demand, whether its
    // shards run the JOIN, by hashing, or not. (query, its JOIN, shard-local)
    for (sql, join, shard_local) in [
        (
            format!(
                "SELECT s.id, s.journal_size, j.index FROM sys_invocation_status s \
                 JOIN sys_journal j ON j.id = s.id WHERE s.partition_key = {key} \
                 AND j.partition_key = {key} AND s.created_at >= to_timestamp_millis(1744010000000)"
            ),
            "SortMergeJoinExec",
            true,
        ),
        (
            format!(
                "SELECT s.id, j.index FROM (SELECT id FROM sys_invocation_status \
                 WHERE partition_key = {key} AND journal_size >= 0 \
                 AND created_at >= to_timestamp_millis(1744010000000) LIMIT 3) s \
                 JOIN sys_journal j ON j.id = s.id"
            ),
            "HashJoinExec",
            false,
        ),
        (
            format!(
                "SELECT s.id, s.journal_size, l.id FROM (SELECT id, journal_size, partition_key \
                 FROM sys_invocation_status WHERE partition_key = {key} \
                 AND created_at >= to_timestamp_millis(1744010000000) LIMIT 5) s \
                 LEFT JOIN sys_invocation_state l ON l.partition_key = s.partition_key LIMIT 3"
            ),
            "HashJoinExec",
            true,
        ),
    ] {
        let plan = rows_of_execution(session.as_ref(), &format!("EXPLAIN {sql}"))
            .await
            .0
            .join("\n");
        let statuses = plan
            .lines()
            .find(|line| line.contains("table=sys_invocation_status"))
            .unwrap();
        assert!(
            statuses.contains("TableScanExec")
                && plan.contains(join)
                && joins_in_partition_reads(&plan) == shard_local,
            "{plan}"
        );
    }
    config.common.experimental.set_indexes(false);
    Configuration::set(config);
    // A semi-join also restricts the scan to its statuses' keys, which it reads
    // within its own.
    let semi = format!(
        "SELECT j.id, j.index FROM sys_journal j WHERE j.partition_key = {key} AND j.id IN \
         (SELECT s.id FROM sys_invocation_status s WHERE s.partition_key IN ({key}, {}) \
         ORDER BY s.created_at, s.id LIMIT 2)",
        key + 1
    );
    let analyzed = rows_of_execution(session.as_ref(), &format!("EXPLAIN ANALYZE {semi}"))
        .await
        .0
        .join("\n");
    assert!(
        analyzed.contains("join_keys=") && analyzed.contains("RelayFiltersExec"),
        "{analyzed}"
    );
    assert_eq!(
        metric(&analyzed, "sys_journal.v", "read_rows"),
        3,
        "{analyzed}"
    );
    assert_eq!(
        rows_and_warnings(session.as_ref(), &semi).await.0,
        (0..3)
            .map(|index| format!("{matched}|{index}"))
            .collect::<Vec<_>>()
    );
    // Journal events have no primary key lookups, and narrow their scan the same
    // way, by invocation. The fixture has none: the reads are what's checked.
    let events = "SELECT e.id FROM sys_journal_events e WHERE e.id IN \
         (SELECT s.id FROM sys_invocation_status s ORDER BY s.created_at, s.id LIMIT 3)";
    let analyzed = rows_of_execution(session.as_ref(), &format!("EXPLAIN ANALYZE {events}"))
        .await
        .0
        .join("\n");
    assert_eq!(
        metric(&analyzed, "sys_journal_events", "dynamic_lookups"),
        8,
        "{analyzed}"
    );
}

/// A subquery that names one invocation reads only that invocation's journal
/// entries, both as `id = (...)` and as `id IN (...)`, at any parallelism
/// (#6264). The owners read by the subquery's value, which `=` sends them, and
/// by the key of the join that `IN` is planned as: the journal is the larger
/// input, so the join builds on the subquery's row and relays its key. Entries
/// with 8 KiB names, more than the 64 MiB pool holds once a join builds on the
/// journal, lie beside the chosen invocation, under its partition key. The
/// query plans over the chosen invocation's owner alone, one stage, and over
/// every owner, a union of stages.
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subquerys_invocation_reads_only_its_journal() {
    let (fixture, _captures) = cross_schema_fixture().await;
    put_journals(&fixture).await;
    const TOP: &str = "SELECT id FROM sys_invocation_status ORDER BY journal_size DESC, id LIMIT 1";
    let queries = ["=", "IN"].map(|op| {
        format!(
            "SELECT index, entry_type, name, entry_json FROM sys_journal \
             WHERE id {op} ({TOP}) ORDER BY index"
        )
    });
    // A session over `partitions` at parallelism 1 and one at 4.
    let sessions = async |partitions: &Partitions| {
        let mut sessions = Vec::new();
        for parallelism in [1, 4] {
            let env =
                environment(parallelism, 128).with_distributed_execution(fixture.network.clone());
            env.register_tables(UserTables::new(
                partitions.clone(),
                fixture.scanners.clone(),
            ))
            .await
            .unwrap();
            let engine = DataFusionQueryEngine::from_env(env, None);
            let session = engine.create_session(SessionOptions::default()).unwrap();
            sessions.push((parallelism, engine, session));
        }
        sessions
    };
    // A query's rows, in order, and how many journal entries the owners read
    // for it: the fixture observes the journal's reads, and no other table's
    // these queries read.
    let journal_reads = async |session: &dyn QuerySession, sql: &str| -> (Vec<String>, usize) {
        let before = fixture.reads.lock().rows;
        let rows = rows_of_execution(session, sql).await.0;
        (rows, fixture.reads.lock().rows - before)
    };

    // The reference: with dynamic filters off, every owner scans its whole
    // journal, the 80 entries of `put_journals`. Each entry is named by its
    // invocation, so the rows are the chosen invocation's.
    let every_owner = sessions(&fixture.partitions).await;
    let chosen = rows_of_execution(every_owner[0].2.as_ref(), TOP).await.0[0].clone();
    let mut config = Configuration::pinned().as_ref().clone();
    config.admin.query_engine.disable_dynamic_filters = true;
    Configuration::set(config.clone());
    let (expected, reads) = journal_reads(every_owner[0].2.as_ref(), &queries[0]).await;
    config.admin.query_engine.disable_dynamic_filters = false;
    Configuration::set(config);
    assert_eq!((expected.len(), reads), (3, 80), "{expected:?}");
    assert!(
        expected
            .iter()
            .all(|row| row.split('|').nth(2) == Some(&chosen)),
        "{chosen}: {expected:?}"
    );

    let chosen: InvocationId = chosen.parse().unwrap();
    let (partition, _) = fixture
        .partitions
        .0
        .iter()
        .find(|(_, partition)| {
            let range = partition.key_range;
            range.start() <= chosen.partition_key() && chosen.partition_key() <= range.end()
        })
        .unwrap();
    let mut store = fixture
        .stores
        .iter()
        .find(|store| store.partition_id() == *partition)
        .unwrap()
        .clone();
    let entry = StoredRawEntry::new(
        StoredRawEntryHeader::new(MillisSinceEpoch::new(1_744_010_000_000)),
        Entry::from(SleepCommand {
            wake_up_time: 1.into(),
            completion_id: 1,
            name: "x".repeat(8 * 1024).into(),
        })
        .encode::<ServiceProtocolV4Codec>(),
    );
    let beside = InvocationId::from_parts(chosen.partition_key(), InvocationUuid::from_u128(99));
    let mut tx = store.transaction();
    for index in 0..5_000 {
        WriteJournalTableV2::put_journal_entry(&mut tx, &beside, index, &entry, &[], None).unwrap();
    }
    tx.commit().await.unwrap();

    // The chosen invocation, the first of every owner's, is the first of its
    // own owner's too.
    let one_owner = Partitions(
        fixture
            .partitions
            .0
            .iter()
            .filter(|(id, _)| owner(*id) == owner(*partition))
            .cloned()
            .collect(),
    );
    let one_owner = sessions(&one_owner).await;
    for (owners, sessions) in [("one owner", &one_owner), ("every owner", &every_owner)] {
        for (parallelism, _, session) in sessions {
            for sql in &queries {
                assert_eq!(
                    journal_reads(session.as_ref(), sql).await,
                    (expected.clone(), 3),
                    "{owners}, parallelism {parallelism}: {sql}"
                );
            }
        }
    }
}

/// At query parallelism 1, DataFusion builds a hash join on its left input
/// unless it can compare its inputs' sizes, and `sys_vqueue_meta` has no row
/// estimate. A subquery of one row still builds the join, as at higher
/// parallelism: the join holds one queue ID, and the owners read that queue's
/// metadata by key. `IN` and an explicit join return the `=` form's row. With
/// dynamic filters off, the join builds on the same input and the metadata,
/// eight rows in all, streams past it. A subquery pinned to one partition key
/// also narrows the other input's reads to that key, within its partition.
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_subqueries_build_their_joins_at_parallelism_one() {
    let (fixture, _captures) = cross_schema_fixture().await;
    let env = environment(1, 128).with_distributed_execution(fixture.network.clone());
    env.register_tables(UserTables::new(
        fixture.partitions.clone(),
        fixture.scanners.clone(),
    ))
    .await
    .unwrap();
    let engine = DataFusionQueryEngine::from_env(env, None);
    let session = engine.create_session(SessionOptions::default()).unwrap();
    const ONE: &str = "SELECT vqueue_id FROM sys_vqueue_entry_status ORDER BY vqueue_id LIMIT 1";
    let joins = [
        format!("SELECT id FROM sys_vqueue_meta WHERE id IN ({ONE})"),
        format!("SELECT m.id FROM sys_vqueue_meta m JOIN ({ONE}) q ON m.id = q.vqueue_id"),
    ];
    // A join's rows, the rows its build side held, and the metadata rows read.
    let run = async |sql: &str| {
        let rows = rows_of_execution(session.as_ref(), sql).await.0;
        let analyzed = rows_of_execution(session.as_ref(), &format!("EXPLAIN ANALYZE {sql}"))
            .await
            .0
            .join("\n");
        let built = analyzed
            .lines()
            .find(|line| line.contains("HashJoinExec"))
            .and_then(|line| super::analyze::metric(line, "build_input_rows"));
        let read: u64 = analyzed
            .lines()
            .filter(|line| line.contains("table=sys_vqueue_meta"))
            .filter_map(|line| super::analyze::metric(line, "read_rows"))
            .map(|rows| rows.parse::<u64>().unwrap())
            .sum();
        (rows, built, read)
    };
    let expected = rows_of_execution(
        session.as_ref(),
        &format!("SELECT id FROM sys_vqueue_meta WHERE id = ({ONE})"),
    )
    .await
    .0;
    assert_eq!(expected.len(), 1);
    for sql in &joins {
        assert_eq!(
            run(sql).await,
            (expected.clone(), Some("1".into()), 1),
            "{sql}"
        );
    }

    let mut config = Configuration::pinned().as_ref().clone();
    config.admin.query_engine.disable_dynamic_filters = true;
    Configuration::set(config.clone());
    for sql in &joins {
        assert_eq!(
            run(sql).await,
            (expected.clone(), Some("1".into()), 8),
            "{sql}"
        );
    }
    config.admin.query_engine.disable_dynamic_filters = false;
    Configuration::set(config.clone());

    // A subquery pinned to one partition key passes that key to the other
    // input's reads, on their owners. Beside the queue of the first partition's
    // first key, a queue of its next key, with an inboxed entry of its own,
    // shares the partition, so reading the partition alone reads both. The
    // pinned queue's metadata is still read by key with dynamic filters on;
    // with them off, the partition's read skips the other key's queue. The
    // object page's shape, the inboxed entries of a limited metadata subquery,
    // reads only the pinned key's entry.
    let mut store = fixture.stores[0].clone();
    let pinned = store.partition_key_range().start();
    let mut tx = store.transaction();
    put_inboxed_queue(
        &mut tx,
        &VQueueId::custom(pinned + 1, "beside"),
        &InvocationId::from_parts(pinned + 1, InvocationUuid::from_u128(1)),
        UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_010_000_000)).unwrap(),
    );
    tx.commit().await.unwrap();
    let pinned_one = format!(
        "SELECT vqueue_id FROM sys_vqueue_entry_status WHERE partition_key = {pinned} \
         ORDER BY vqueue_id LIMIT 1"
    );
    let page = format!(
        "SELECT v.entry_id FROM sys_vqueue_entry_status v WHERE v.vqueue_id IN \
         (SELECT id FROM sys_vqueue_meta WHERE partition_key = {pinned} LIMIT 250) \
         AND v.stage = 'inbox' ORDER BY v.next_at ASC NULLS LAST LIMIT 26"
    );
    // (query, its rows, the narrowed table)
    let cases = [
        (
            format!("SELECT id FROM sys_vqueue_meta WHERE id IN ({pinned_one})"),
            format!("SELECT id FROM sys_vqueue_meta WHERE id = ({pinned_one})"),
            "sys_vqueue_meta",
        ),
        (
            format!(
                "SELECT m.id FROM sys_vqueue_meta m JOIN ({pinned_one}) q ON m.id = q.vqueue_id"
            ),
            format!("SELECT id FROM sys_vqueue_meta WHERE id = ({pinned_one})"),
            "sys_vqueue_meta",
        ),
        (
            page,
            format!(
                "SELECT entry_id FROM sys_vqueue_entry_status \
                 WHERE partition_key = {pinned} AND stage = 'inbox'"
            ),
            "sys_vqueue_entry_status",
        ),
    ];
    // A metric of the reads of `table`, summed over its owners.
    let total = |analyzed: &str, table: &str, name: &str| -> Option<u64> {
        analyzed
            .lines()
            .filter(|line| line.contains(&format!("table={table}")))
            .filter_map(|line| super::analyze::metric(line, name))
            .map(|value| value.parse::<u64>().unwrap())
            .reduce(|a, b| a + b)
    };
    for disabled in [false, true] {
        config.admin.query_engine.disable_dynamic_filters = disabled;
        Configuration::set(config.clone());
        for (sql, reference, table) in &cases {
            let expected = rows_of_execution(session.as_ref(), reference).await.0;
            assert_eq!(expected.len(), 1, "{reference}");
            assert_eq!(
                rows_of_execution(session.as_ref(), sql).await.0,
                expected,
                "{sql}"
            );
            let analyzed = rows_of_execution(session.as_ref(), &format!("EXPLAIN ANALYZE {sql}"))
                .await
                .0
                .join("\n");
            let narrowed = analyzed.lines().any(|line| {
                line.contains(&format!("table={table}"))
                    && line.contains(&format!("join_keys=[{pinned}]"))
            });
            // The metadata by key, its one queue, with filters on; the stage
            // index's one key of the pinned partition key otherwise.
            let (requested, stage_keys) = match *table {
                "sys_vqueue_meta" => (Some(u64::from(!disabled)), None),
                _ => (Some(0), Some(1)),
            };
            assert_eq!(
                (
                    narrowed,
                    total(&analyzed, table, "read_rows"),
                    total(&analyzed, table, "requested_keys"),
                    total(&analyzed, table, "stage_keys_visited"),
                ),
                (true, Some(1), requested, stage_keys),
                "dynamic filters disabled: {disabled}, {sql}\n{analyzed}"
            );
        }
    }
    config.admin.query_engine.disable_dynamic_filters = false;
    Configuration::set(config);
}

/// A journal entry whose content went to a blob names its blob, whose ID holds
/// the invocation's partition key: the entry joins its blob within its
/// partition, on the partition's owner, and the owner reads the blob by key.
/// Each partition holds its first invocation's two outputs, one stored in a
/// blob and one inline, and an unrelated blob; partition 0's store also still
/// holds a blob of partition 1's keys, as after a split, which no owner lists.
/// The rows are the global JOIN's. A blob ID reaches only its partition, and a
/// page by `id` spans the owners.
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn journal_entries_join_their_blobs_within_each_owner() {
    let (fixture, _captures) = cross_schema_fixture().await;
    let blob_of =
        |partition_key, kind| BlobId::new(kind, RoughTimestamp::new(1_000), partition_key, [1; 14]);
    let mut expected = HashMap::<&str, Vec<String>>::new();
    let mut expect = |query, row: String| expected.entry(query).or_default().push(row);
    // Every listed blob ID, and the entry naming each journal blob.
    let (mut ids, mut named) = (Vec::new(), Vec::new());
    for mut store in fixture.stores.iter().cloned() {
        enable_journal_blobs(&mut store).await;
        let start = store.partition_key_range().start();
        let partition = store.partition_id();
        let invocation = InvocationId::from_parts(start, InvocationUuid::from_u128(0));
        let mut tx = store.transaction();
        let blob = put_output(&mut tx, &invocation, 0, 100).expect("in a blob");
        assert_eq!(put_output(&mut tx, &invocation, 1, 1), None, "inline");
        ids.extend([
            blob.to_string(),
            blob_of(start, BlobKind::Generic).to_string(),
        ]);
        named.push((partition, blob, invocation));
        let mut generic = vec![blob_of(start, BlobKind::Generic)];
        if partition == PartitionId::MIN {
            generic.push(blob_of(
                partition_start(PartitionId::from(1)),
                BlobKind::Generic,
            ));
        }
        for id in generic {
            tx.put_blob(
                id,
                BlobBuilder::new(BlobKind::Generic).build(b"gen".as_slice()),
            )
            .unwrap();
        }
        tx.commit().await.unwrap();
        expect("inner", format!("{invocation}|0|journal"));
        expect("left", format!("{invocation}|0|journal"));
        expect("left", format!("{invocation}|1|"));
        expect("blobs", "journal|0".to_owned());
        expect("blobs", "generic|".to_owned());
        expect("statuses", format!("{invocation}|{blob}"));
    }
    let env = environment(4, 1).with_distributed_execution(fixture.network.clone());
    env.register_tables(UserTables::new(
        fixture.partitions.clone(),
        fixture.scanners.clone(),
    ))
    .await
    .unwrap();
    let engine = DataFusionQueryEngine::from_env(env, None);
    let session = engine.create_session(SessionOptions::default()).unwrap();
    let plan_of = async |sql: &str| rows_of_execution(session.as_ref(), sql).await.0.join("\n");
    let blob_reads = |analyzed: &str, name: &str| -> u64 {
        analyzed
            .lines()
            .filter(|line| line.contains("TableScanExec: table=sys_blob"))
            .filter_map(|line| line.split(&format!("{name}=")).nth(1))
            .map(|rest| {
                rest.chars()
                    .take_while(char::is_ascii_digit)
                    .collect::<String>()
                    .parse::<u64>()
                    .unwrap()
            })
            .sum()
    };
    assert_eq!(
        rows_and_warnings(session.as_ref(), "SELECT count(*) FROM sys_blob").await,
        (vec!["16".to_owned()], vec![]),
        "lists_each_owned_blob_once"
    );
    #[rustfmt::skip]
    let joins = [
        ("inner", "SELECT j.id, j.index, b.kind FROM sys_journal j JOIN sys_blob b ON {on}", "b.id", "j.content_blob_id"),
        ("left", "SELECT j.id, j.index, b.kind FROM sys_journal j LEFT JOIN sys_blob b ON {on}", "b.id", "j.content_blob_id"),
        ("blobs", "SELECT b.kind, j.index FROM sys_blob b LEFT JOIN sys_journal j ON {on}", "j.content_blob_id", "b.id"),
    ];
    for (name, sql, left, right) in joins {
        let local = sql.replace("{on}", &format!("{left} = {right}"));
        // A cast hides the sharding columns: a global JOIN, the reference.
        let global = sql.replace(
            "{on}",
            &format!("CAST({left} AS VARCHAR) = CAST({right} AS VARCHAR)"),
        );
        let plan = plan_of(&format!("EXPLAIN {local}")).await;
        assert!(joins_in_partition_reads(&plan), "shard_local: {plan}");
        let global_plan = plan_of(&format!("EXPLAIN {global}")).await;
        assert!(
            !joins_in_partition_reads(&global_plan),
            "global: {global_plan}"
        );
        let (rows, warned) = rows_and_warnings(session.as_ref(), &local).await;
        let mut want = expected[name].clone();
        want.sort();
        assert_eq!((&rows, &warned), (&want, &vec![]), "{local}");
        assert_eq!(
            rows_and_warnings(session.as_ref(), &global).await.0,
            rows,
            "same_rows_as_global: {local}"
        );
    }
    // Through an invocation's status too. Only the first JOIN is shard-local: a
    // JOIN's output is no input of another one's (see `shard_joins`).
    let statuses = "SELECT s.id, b.id FROM sys_invocation_status s \
         JOIN sys_journal j ON j.id = s.id JOIN sys_blob b ON b.id = j.content_blob_id";
    let mut want = expected["statuses"].clone();
    want.sort();
    assert_eq!(
        rows_and_warnings(session.as_ref(), statuses).await,
        (want, vec![]),
        "{statuses}"
    );
    // Each owner looks up its partitions' blob IDs, one per partition, and
    // neither scans the blobs nor looks up the inline entries' NULL.
    let analyzed = plan_of(
        "EXPLAIN ANALYZE SELECT j.id, b.kind FROM sys_journal j \
         JOIN sys_blob b ON b.id = j.content_blob_id",
    )
    .await;
    assert_eq!(
        (
            blob_reads(&analyzed, "requested_keys"),
            blob_reads(&analyzed, "read_rows")
        ),
        (8, 8),
        "reads_blobs_by_key: {analyzed}"
    );
    // A blob ID names its partition: an entry found by its blob reads only that
    // partition's journal.
    let (partition, blob, invocation) = named[3];
    let by_blob = format!("SELECT id, index FROM sys_journal WHERE content_blob_id = '{blob}'");
    let plan = plan_of(&format!("EXPLAIN {by_blob}")).await;
    let scans: Vec<_> = plan
        .lines()
        .filter(|line| line.contains("TableScanExec: table=sys_journal"))
        .collect();
    assert!(
        !scans.is_empty()
            && scans
                .iter()
                .all(|line| line.contains(&format!("partitions=[{partition}]"))),
        "reads_one_partition: {plan}"
    );
    assert_eq!(
        rows_and_warnings(session.as_ref(), &by_blob).await,
        (vec![format!("{invocation}|0")], vec![]),
        "{by_blob}"
    );
    // A page by `id` over every owner holds the first IDs of all partitions.
    ids.sort();
    let page = "SELECT id FROM sys_blob ORDER BY id LIMIT 3";
    assert_eq!(
        rows_of_execution(session.as_ref(), page).await.0,
        ids[..3],
        "{page}"
    );
}

/// With DataFusion's physical scalar subqueries, as V2 plans them unless a
/// session `SET`s them off, the coordinator runs each uncorrelated subquery
/// once, and the owner tasks whose filters and projections read its value get
/// it with their Execute: only the slots they read, under the numbers of their
/// own scope, a subquery without rows as a typed NULL. The rows are those of
/// the join the planner makes of them otherwise. A subquery of more rows fails
/// before any journal read, and so does an Execute whose values aren't those
/// its task reads.
#[restate_core::test(flavor = "multi_thread", worker_threads = 4)]
async fn scalar_subqueries_bind_on_the_owners_that_read_them() {
    use arrow::ipc::reader::StreamReader;
    use datafusion::common::ScalarValue;
    use restate_types::net::distributed_query::QueryTaskBatch;

    let (fixture, _captures) = cross_schema_fixture().await;
    put_journals(&fixture).await;
    const TOP: &str = "SELECT id FROM sys_invocation_status ORDER BY journal_size DESC, id LIMIT 1";
    const COUNT: &str = "SELECT count(*) FROM sys_invocation_status";
    const MANY: &str =
        "SELECT index FROM sys_journal WHERE id = (SELECT id FROM sys_invocation_status)";
    const META: &str = "SELECT id FROM sys_vqueue_meta WHERE id = \
        (SELECT vqueue_id FROM sys_vqueue_entry_status ORDER BY vqueue_id LIMIT 1)";
    const REST: &str = "SELECT id FROM sys_vqueue_meta WHERE id <> \
        (SELECT id FROM sys_vqueue_meta ORDER BY id LIMIT 1) ORDER BY id";
    let next =
        format!("SELECT id FROM sys_invocation_status WHERE id <> ({TOP}) ORDER BY id LIMIT 1");
    let filter = format!(
        "SELECT index, entry_type, name FROM sys_journal WHERE id = ({TOP}) ORDER BY index"
    );
    // Each Execute's values, as `slot=value`s.
    let seen = Arc::new(Mutex::new(Vec::<Vec<String>>::new()));
    let observe = |change: fn(&mut QueryTaskBatch)| {
        let seen = Arc::clone(&seen);
        fixture.tamper.lock().execute_scalars = Some(Arc::new(move |values| {
            if values.is_empty() {
                return;
            }
            let bytes = values.clone().into_buffer();
            let batch = StreamReader::try_new(bytes.as_slice(), None)
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            seen.lock().push(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .zip(batch.columns())
                    .map(|(field, column)| {
                        let value = ScalarValue::try_from_array(column, 0).unwrap();
                        format!("{}={value:?}", field.name())
                    })
                    .collect(),
            );
            change(values);
        }));
    };
    let journal_reads = || fixture.reads.lock().rows;
    for parallelism in [1, 4] {
        let env = environment(parallelism, 128).with_distributed_execution(fixture.network.clone());
        env.register_tables(UserTables::new(
            fixture.partitions.clone(),
            fixture.scanners.clone(),
        ))
        .await
        .unwrap();
        let engine = DataFusionQueryEngine::from_env(env, None);
        let session = async |physical: bool| {
            let session = engine
                .create_session(SessionOptions {
                    allow_statements: true,
                    ..Default::default()
                })
                .unwrap();
            let set = "SET datafusion.optimizer.enable_physical_uncorrelated_scalar_subquery";
            rows_of_execution(session.as_ref(), &format!("{set} = {physical}")).await;
            session
        };
        let (joins, scalars) = (session(false).await, session(true).await);
        let value = async |sql: &str| rows_of_execution(joins.as_ref(), sql).await.0.remove(0);
        let top = value(TOP).await;
        let chosen = format!("{:?}", ScalarValue::from(top.as_str()));
        // As compared with an entry's name.
        let chosen_name = format!("{:?}", ScalarValue::LargeUtf8(Some(top)));
        let other = format!("{:?}", ScalarValue::from(value(&next).await.as_str()));
        let count: i64 = value(COUNT).await.parse().unwrap();
        let count = format!("{:?}", ScalarValue::Int64(Some(count)));
        assert_ne!(chosen, other);
        let entries = async |id: &str| {
            let sql = format!("SELECT count(*) FROM sys_journal WHERE id = ({id})");
            Some(value(&sql).await.parse::<usize>().unwrap())
        };
        let (all, top_entries, next_entries) = (
            value("SELECT count(*) FROM sys_journal")
                .await
                .parse()
                .unwrap(),
            entries(TOP).await,
            entries(&next).await,
        );
        let tasks = |n: usize, values: &[(usize, &str)]| {
            let values = values.iter().map(|(slot, value)| format!("{slot}={value}"));
            vec![values.collect::<Vec<_>>(); n]
        };
        // (query, each Execute's values, journal entries read when narrowed, if
        // not all of them): every owner's journal task reads the
        // chosen ID; one reads it beside the count of statuses, one only reads
        // it while the coordinator adds the count; a nested subquery's tasks
        // read its scope's slot 0, unlike the journal's. The nested subquery's
        // Top-K and the maximum hold dynamic filters, so the coordinator
        // rebuilds their tasks' plans from protobuf before sending them.
        let cases = [
            (filter.clone(), tasks(3, &[(0, &chosen)]), top_entries),
            (
                format!(
                    "SELECT index, name = ({TOP}) AS chosen, index + ({COUNT}) AS shifted \
                     FROM sys_journal ORDER BY index, chosen, shifted"
                ),
                tasks(3, &[(0, &chosen_name), (1, &count)]),
                None,
            ),
            (
                format!("SELECT count(*) + ({COUNT}) FROM sys_journal WHERE id = ({TOP})"),
                tasks(3, &[(1, &chosen)]),
                top_entries,
            ),
            (
                format!("SELECT index FROM sys_journal WHERE id = ({next}) ORDER BY index"),
                [tasks(3, &[(0, &chosen)]), tasks(3, &[(0, &other)])].concat(),
                next_entries,
            ),
            (
                format!("SELECT max(index) FROM sys_journal WHERE id = ({TOP})"),
                tasks(3, &[(0, &chosen)]),
                top_entries,
            ),
            // Each partition's copy of a shard-local join's template.
            (
                format!(
                    "SELECT j.index FROM sys_journal j JOIN sys_invocation_status s \
                     ON j.id = s.id WHERE j.id = ({TOP}) ORDER BY j.index"
                ),
                tasks(3, &[(0, &chosen)]),
                top_entries,
            ),
            (
                "SELECT index FROM sys_journal WHERE id = \
                 (SELECT id FROM sys_invocation_status WHERE journal_size > 1000000)"
                    .to_owned(),
                tasks(3, &[(0, &format!("{:?}", ScalarValue::Utf8(None)))]),
                Some(0),
            ),
        ];
        // The rows of the join form, for both settings below.
        let mut expected = Vec::new();
        for (sql, _, _) in &cases {
            expected.push(rows_of_execution(joins.as_ref(), sql).await.0);
        }
        let first = rows_of_execution(joins.as_ref(), META).await.0;
        assert_eq!(first.len(), 1, "parallelism {parallelism}");
        let ids = rows_of_execution(joins.as_ref(), "SELECT id FROM sys_vqueue_meta ORDER BY id")
            .await
            .0;
        observe(|_| {});
        // `disable-dynamic-filters` turns off reading by the values, never
        // binding them.
        for narrowing in [false, true] {
            let mut config = Configuration::pinned().as_ref().clone();
            config.admin.query_engine.disable_dynamic_filters = !narrowing;
            Configuration::set(config);
            for ((sql, expected_values, narrowed), expected) in cases.iter().zip(&expected) {
                let context = format!("parallelism {parallelism}, narrowing {narrowing}: {sql}");
                seen.lock().clear();
                let before = journal_reads();
                assert_eq!(
                    &rows_of_execution(scalars.as_ref(), sql).await.0,
                    expected,
                    "{context}"
                );
                let reads = journal_reads() - before;
                let expected_reads = narrowed.filter(|_| narrowing).unwrap_or(all);
                assert_eq!(reads, expected_reads, "{context}");
                let mut seen = std::mem::take(&mut *seen.lock());
                seen.sort();
                let mut expected_values = expected_values.clone();
                expected_values.sort();
                assert_eq!(seen, expected_values, "{context}");
            }
            // Another table, which reads by complete key, finds the chosen
            // queue; `<>`, which no key reads, scans for the rest.
            let context = format!("parallelism {parallelism}, narrowing {narrowing}");
            assert_eq!(
                rows_of_execution(scalars.as_ref(), META).await.0,
                first,
                "{context}"
            );
            assert_eq!(
                rows_of_execution(scalars.as_ref(), REST).await.0,
                ids[1..],
                "{context}"
            );
        }
        // Both stages show their owners' numbers: the subquery's, and the
        // journal's, which reads only the chosen invocation's entries. The
        // queue's metadata reads one row, by key, across all owners.
        let analyze = async |sql: &str| {
            let analyzed = rows_of_execution(scalars.as_ref(), &format!("EXPLAIN ANALYZE {sql}"))
                .await
                .0
                .join("\n");
            assert!(!analyzed.contains("metrics_shape_mismatch"), "{analyzed}");
            analyzed
        };
        let (analyzed, meta) = (analyze(&filter).await, analyze(META).await);
        let read_rows = |analyzed: &str, table: &str| {
            analyzed
                .lines()
                .filter(|line| line.contains(&format!("TableScanExec: table={table}")))
                .map(|line| {
                    super::analyze::metric(line, "read_rows")?
                        .parse::<usize>()
                        .ok()
                })
                .sum::<Option<usize>>()
        };
        assert_eq!(
            read_rows(&analyzed, "sys_journal"),
            top_entries,
            "{analyzed}"
        );
        assert!(
            read_rows(&analyzed, "sys_invocation_status").is_some_and(|rows| rows > 0),
            "{analyzed}"
        );
        assert_eq!(read_rows(&meta, "sys_vqueue_meta"), Some(1), "{meta}");

        // Once the next invocation's journal is the longest, the same query, in
        // the same session, reads by its ID.
        let next_id: InvocationId = value(&next).await.parse().unwrap();
        let mut promoted = InFlightInvocationMetadata::mock();
        promoted.journal_metadata.length = 100 + parallelism as u32;
        let mut store = fixture
            .stores
            .iter()
            .find(|store| {
                let range = store.partition_key_range();
                (range.start()..=range.end()).contains(&next_id.partition_key())
            })
            .unwrap()
            .clone();
        let mut tx = store.transaction();
        tx.put_invocation_status(&next_id, &InvocationStatus::Invoked(promoted))
            .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(value(TOP).await, next_id.to_string());
        let expected = rows_of_execution(joins.as_ref(), &filter).await.0;
        let before = journal_reads();
        assert_eq!(
            rows_of_execution(scalars.as_ref(), &filter).await.0,
            expected,
            "parallelism {parallelism}: after the change"
        );
        assert_eq!(
            Some(journal_reads() - before),
            next_entries,
            "parallelism {parallelism}: after the change"
        );

        // A subquery of more than one row fails the query once the owners have
        // installed their journal tasks, before any of them executes: each is
        // closed without an Execute arriving, and reads nothing. An Execute's
        // arrival is recorded as the owner dispatches it, before the close that
        // follows it.
        let (events, mut received) = tokio::sync::mpsc::unbounded_channel();
        fixture.tamper.lock().events = Some(events);
        fixture.tasks.lock().clear();
        let before = journal_reads();
        let result = scalars.execute(MANY, QueryOptions {}).await.unwrap();
        let failure = result.stream.try_collect::<Vec<_>>().await.unwrap_err();
        assert!(
            failure
                .to_string()
                .contains("Scalar subquery returned more than one row"),
            "{failure}"
        );
        assert_eq!(journal_reads(), before, "parallelism {parallelism}");
        let journal_tasks: Vec<_> = fixture
            .tasks
            .lock()
            .iter()
            .filter(|task| task.plan.contains("sys_journal"))
            .map(|task| task.id.clone())
            .collect();
        assert_eq!(journal_tasks.len(), 3, "parallelism {parallelism}");
        let mut closed = Vec::new();
        while closed.len() < journal_tasks.len() {
            // Only guards a hang.
            let event = tokio::time::timeout(Duration::from_secs(30), received.recv())
                .await
                .expect("every journal task is closed")
                .unwrap();
            if !journal_tasks.contains(&event.id) {
                continue;
            }
            assert_ne!(event.kind, "execute-received", "parallelism {parallelism}");
            if matches!(event.kind, "close" | "cancelled") && !closed.contains(&event.id) {
                closed.push(event.id);
            }
        }
        fixture.tamper.lock().events = None;

        let failures = [
            (
                filter.as_str(),
                (|values| *values = QueryTaskBatch::default()) as fn(&mut QueryTaskBatch),
                "doesn't carry the scalar subquery values its task reads",
            ),
            (
                filter.as_str(),
                |values| {
                    let batch = RecordBatch::try_from_iter_with_nullable([(
                        "0",
                        ScalarValue::Int64(Some(1)).to_array().unwrap(),
                        true,
                    )])
                    .unwrap();
                    let mut encoder =
                        crate::distributed::ipc::Encoder::new(batch.schema(), None).unwrap();
                    *values = encoder.encode(&batch).unwrap();
                },
                "unreadable scalar subquery values",
            ),
        ];
        for (sql, change, error) in failures {
            observe(change);
            let before = journal_reads();
            let result = scalars.execute(sql, QueryOptions {}).await.unwrap();
            let failure = result.stream.try_collect::<Vec<_>>().await.unwrap_err();
            assert!(failure.to_string().contains(error), "{error}: {failure}");
            assert_eq!(
                journal_reads(),
                before,
                "parallelism {parallelism}: {error}"
            );
        }
        fixture.tamper.lock().execute_scalars = None;
    }
}
