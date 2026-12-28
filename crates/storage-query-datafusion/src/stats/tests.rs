// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use futures::TryStreamExt;

use restate_clock::{MockClock, UniqueTimestamp, time::MillisSinceEpoch};
use restate_core::{TaskCenter, TaskKind, TestCoreEnvBuilder};
use restate_partition_store::PartitionStore;
use restate_partition_store::keys::KeyKind;
use restate_partition_store::keys::header::IndexScope;
use restate_partition_store::registry::IndexKind;
use restate_partition_store::stats::Stat;
use restate_partition_store::stats::aggregated::{
    ServiceStats as StoredServiceStats, ServiceStatsKey,
};
use restate_rocksdb::RocksDbManager;
use restate_storage_api::Transaction;
use restate_storage_api::vqueue_table::{
    EntryContext, EntryDeployment, EntryKey, EntryMetadata, EntryOrigin, EntryStateRef, Stage,
    Status, WriteVQueueTable, stats::EntryStatistics,
};
use restate_storage_query_api::{
    QueryEngine, QueryOptions, QuerySession, SessionOptions, SessionTable,
};
use restate_types::GenerationalNodeId;
use restate_types::LimitKey;
use restate_types::cluster_state::NodeState;
use restate_types::config::Configuration;
use restate_types::errors::GenericError;
use restate_types::identifiers::PartitionId;
use restate_types::partitions::Partition;
use restate_types::vqueues::{EntryId, EntryKind, EntryTargetRef, HandlerRef, VQueueId};
use restate_util_string::RestrictedValue;

use crate::context::DataFusionQueryEngine;
use crate::local_scanners::register_partition_scanners;
use crate::remote_query_scanner_client::create_remote_scanner_service;
use crate::remote_query_scanner_manager::{PartitionLocation, PartitionLocator};
use crate::remote_query_scanner_server::RemoteQueryScannerServer;
use crate::table_providers::ScanPredicate;
use crate::{DataFusionEnv, UserTables};

use super::*;

const TABLES: [&str; 4] = [
    "sys_service_stats",
    "sys_deployment_stats",
    "sys_virtual_object_stats",
    "sys_scope_stats",
];

#[derive(Clone, Debug)]
struct Partitions(Vec<Partition>);

#[async_trait]
impl SelectPartitions for Partitions {
    async fn get_live_partitions(&self) -> Result<Vec<(PartitionId, Partition)>, GenericError> {
        Ok(self.0.iter().map(|p| (p.partition_id, p.clone())).collect())
    }
}

struct LocalAndRpc;

impl PartitionLocator for LocalAndRpc {
    fn get_partition_target_node(&self, id: PartitionId) -> anyhow::Result<PartitionLocation> {
        Ok(if id == PartitionId::from(1) {
            PartitionLocation::Local
        } else {
            // Exercise the production open/next/close RPC path over loopback.
            PartitionLocation::Remote {
                node_id: GenerationalNodeId::new(1, 1).into(),
            }
        })
    }
}

struct Fixture {
    stores: Vec<PartitionStore>,
    manager: Arc<PartitionStoreManager>,
    env: DataFusionEnv,
    engine: QueryEngine,
    worker: RemoteScannerManager,
}

impl Fixture {
    async fn new(remote_objects: bool) -> Self {
        let mut core = TestCoreEnvBuilder::with_incoming_only_connector().add_mock_nodes_config();
        let env = DataFusionEnv::new(
            32 * 1024 * 1024,
            None,
            Some(2),
            &HashMap::from([("datafusion.execution.batch_size".into(), "2".into())]),
        )
        .unwrap()
        .with_mock_clock(MockClock::new())
        .unwrap();
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        let partitions = Partitions(vec![
            Partition::new(PartitionId::from(1), KeyRange::new(0, 99)),
            Partition::new(PartitionId::from(2), KeyRange::new(100, 199)),
        ]);
        let mut stores = Vec::new();
        for partition in &partitions.0 {
            stores.push(manager.open(partition, None).await.unwrap());
        }
        let coordinator = RemoteScannerManager::new(
            create_remote_scanner_service(core.networking.clone()),
            Arc::new(LocalAndRpc),
            core.metadata.clone(),
        );
        register_partition_scanners(manager.clone(), env.io_executor().clone(), &coordinator);
        // A v1.8.2 coordinator asks for the table's name. It must find nothing, since it
        // would add the affinity entries to the pinned ones.
        assert!(
            coordinator
                .local_partition_scanner("sys_deployment_stats")
                .is_none()
        );
        let worker = RemoteScannerManager::local_only(core.metadata.clone());
        worker.register_partition_scanner::<SysServiceStatsTable>(Arc::new(
            SysServiceStatsTable::create_local_scanner(manager.clone(), env.io_executor().clone()),
        ));
        worker.register_partition_scanner::<DeploymentStatsSource>(Arc::new(
            SysDeploymentStatsTable::create_local_scanner(
                manager.clone(),
                env.io_executor().clone(),
            ),
        ));
        worker.register_partition_scanner::<SysScopeStatsTable>(Arc::new(
            SysScopeStatsTable::create_local_scanner(manager.clone(), env.io_executor().clone()),
        ));
        if remote_objects {
            worker.register_partition_scanner::<SysVirtualObjectStatsTable>(Arc::new(
                SysVirtualObjectStatsTable::create_local_scanner(
                    manager.clone(),
                    env.io_executor().clone(),
                ),
            ));
        }
        let server =
            RemoteQueryScannerServer::new(env.clone(), worker.clone(), &mut core.router_builder);
        let _core = core.build().await;
        TaskCenter::with_current(|tc| {
            tc.cluster_state()
                .clone()
                .updater()
                .upsert_node_state(GenerationalNodeId::new(1, 1), NodeState::Alive);
        });
        // Spawned like production, so shutdown stops it before the stores close.
        TaskCenter::spawn(
            TaskKind::SystemService,
            "test-statistics-scanner",
            server.run(),
        )
        .unwrap();
        env.register_tables(UserTables::new(partitions, coordinator))
            .await
            .unwrap();
        let engine = DataFusionQueryEngine::from_env(env.clone(), None);
        Self {
            stores,
            manager,
            env,
            engine,
            worker,
        }
    }

    fn session(&self) -> Arc<dyn QuerySession> {
        self.engine
            .create_session(SessionOptions::default())
            .unwrap()
    }
}

async fn complete(store: &mut PartitionStore) {
    let mut config = Configuration::pinned().as_ref().clone();
    config.common.experimental.set_indexes(true);
    // A partition fully migrated to vqueues, which the indexes need.
    store.mark_fully_migrated_to_vqueues().await;
    store
        .verify_and_run_migrations(Default::default(), &config)
        .await
        .unwrap();
}

async fn query(session: &dyn QuerySession, sql: &str) -> anyhow::Result<Vec<RecordBatch>> {
    Ok(session
        .execute(sql, QueryOptions {})
        .await?
        .stream
        .try_collect()
        .await?)
}

/// Checks that statistics queries fail, with an error containing `reason`, when
/// a partition they read has no Complete gauge. The summed service, deployment
/// and scope tables must fail before they return any row, whatever they select
/// and also with a `LIMIT`: a client that already got rows couldn't tell them
/// from a complete total. `sys_virtual_object_stats` streams each partition's
/// rows, so it may return rows first; it must still fail.
async fn assert_queries_fail(session: &dyn QuerySession) {
    let reason = "not complete";
    for table in [
        "sys_service_stats",
        "sys_deployment_stats",
        "sys_scope_stats",
    ] {
        for sql in [
            format!("SELECT * FROM {table}"),
            format!("SELECT * FROM {table} LIMIT 1"),
            format!("SELECT * FROM {table} ORDER BY service_name LIMIT 1"),
            // Without `num_entries`, the view must still keep the sum and wait.
            format!("SELECT service_name FROM {table} LIMIT 1"),
        ] {
            let mut stream = session.execute(&sql, QueryOptions {}).await.unwrap().stream;
            let error = loop {
                match stream.try_next().await {
                    Ok(Some(batch)) => {
                        assert_eq!(batch.num_rows(), 0, "{sql}: rows before the error")
                    }
                    Ok(None) => panic!("{sql}: no error"),
                    Err(error) => break error,
                }
            };
            assert!(error.to_string().contains(reason), "{sql}: {error}");
        }
        // The sum stays in the plan, so the view waits for every partition
        // whatever the query selects; a distinct aggregate under a `LIMIT`
        // could stop early.
        let explain = format!("EXPLAIN SELECT service_name FROM {table} LIMIT 1");
        let batches: Vec<_> = session
            .execute(&explain, QueryOptions {})
            .await
            .unwrap()
            .stream
            .try_collect()
            .await
            .unwrap();
        let plan = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
            .unwrap()
            .to_string();
        assert!(plan.contains("sum("), "{explain}: {plan}");
    }
    let sql = "SELECT * FROM sys_virtual_object_stats";
    let mut stream = session.execute(sql, QueryOptions {}).await.unwrap().stream;
    let error = loop {
        match stream.try_next().await {
            Ok(Some(_)) => {}
            Ok(None) => panic!("{sql}: no error"),
            Err(error) => break error,
        }
    };
    assert!(error.to_string().contains(reason), "{sql}: {error}");
}

async fn assert_rows(session: &dyn QuerySession, sql: &str, expected: &[&[Option<&str>]]) {
    let batches = query(session, sql).await.unwrap();
    let actual: Vec<Vec<Option<String>>> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        (!column.is_null(row)).then(|| array_value_to_string(column, row).unwrap())
                    })
                    .collect()
            })
        })
        .collect();
    let expected: Vec<Vec<Option<String>>> = expected
        .iter()
        .map(|row| row.iter().map(|value| value.map(str::to_owned)).collect())
        .collect();
    assert_eq!(actual, expected, "{sql}");
}

/// Entry writes, not raw statistics writes, establish the normal fixture.
async fn populate(store: &mut PartitionStore, second: bool) {
    let now = MillisSinceEpoch::new(1_744_010_000_000);
    let created = UniqueTimestamp::try_from_unix_millis(now).unwrap();
    let pk = if second { 110 } else { 10 };
    // The object's invocations carry the limit key `acme/eu`.
    let limit_key = LimitKey::L2(
        RestrictedValue::new(ReString::from_static("acme")).unwrap(),
        RestrictedValue::new(ReString::from_static("eu")).unwrap(),
    );
    let mut tx = store.transaction();
    let mut id = 0u8;
    for (target, partition_key, stage, status, deployment, count) in [
        (
            EntryTargetRef::VirtualObject {
                scope: Some("tenant"),
                service: "counter",
                key: "object",
                handler: HandlerRef::UserHandler("inc"),
            },
            pk,
            Stage::Running,
            Status::Started,
            Some("dp_one"),
            if second { 3 } else { 2 },
        ),
        (
            EntryTargetRef::VirtualObject {
                scope: Some("tenant"),
                service: "counter",
                key: "object",
                handler: HandlerRef::UserHandler("inc"),
            },
            pk,
            Stage::Finished,
            Status::Succeeded,
            Some("dp_one"),
            if second { 0 } else { 1 },
        ),
        (
            EntryTargetRef::VirtualObject {
                scope: second.then_some(""),
                service: "counter",
                key: "object",
                handler: HandlerRef::StateMutation,
            },
            pk + 1,
            Stage::Inbox,
            Status::New,
            None,
            1,
        ),
        (
            EntryTargetRef::Service {
                scope: None,
                service: "other",
                handler: "inc",
            },
            pk + 2,
            Stage::Running,
            Status::Started,
            Some("dp_two"),
            if second { 0 } else { 4 },
        ),
    ] {
        let kind = if matches!(
            &target,
            EntryTargetRef::VirtualObject {
                handler: HandlerRef::StateMutation,
                ..
            }
        ) {
            EntryKind::StateMutation
        } else {
            EntryKind::Invocation
        };
        let origin = match (&target, kind) {
            (EntryTargetRef::VirtualObject { .. }, EntryKind::Invocation) => EntryOrigin {
                invoked_by_service: None,
                limit_key: &limit_key,
            },
            _ => EntryOrigin::default(),
        };
        let qid = VQueueId::custom(partition_key, "stats-test");
        for _ in 0..count {
            id += 1;
            let key = EntryKey::new(false, now, u64::from(id), EntryId::new(kind, [id; 16]));
            tx.create_vqueue_entry_status(
                &EntryContext {
                    qid: &qid,
                    target: &target,
                    origin,
                },
                EntryStateRef {
                    stage,
                    status,
                    entry_key: &key,
                    metadata: &EntryMetadata {
                        deployment: deployment.map(|id| EntryDeployment::Pinned(id.into())),
                        ..Default::default()
                    },
                    stats: &EntryStatistics::new(created, key.run_at()),
                },
            );
        }
    }
    tx.commit().await.unwrap();
}

#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn statistics_have_shared_shapes_and_sum_before_count_filters_and_limits() {
    let mut config = Configuration::default();
    config.common.experimental.set_indexes(true);
    Configuration::set(config);
    let mut fixture = Fixture::new(true).await;
    let session = fixture.session();
    complete(&mut fixture.stores[0]).await;
    populate(&mut fixture.stores[0], false).await;
    // The local partition has rows, but the remote one has no Complete gauges.
    assert_queries_fail(session.as_ref()).await;
    complete(&mut fixture.stores[1]).await;
    populate(&mut fixture.stores[1], true).await;
    for (table, schema) in TABLES.into_iter().zip([
        super::legacy_schema::<ServiceStats>(),
        super::legacy_schema::<DeploymentStats>(),
        super::legacy_schema::<VirtualObjectStats>(),
        super::legacy_schema::<ScopeStats>(),
    ]) {
        let result = session
            .execute(&format!("SELECT * FROM {table}"), QueryOptions {})
            .await
            .unwrap();
        assert_eq!(
            result.stream.schema(),
            schema,
            "{table}: column order, types and nullability"
        );
        for field in result.stream.schema().fields() {
            assert!(
                matches!(field.data_type(), DataType::LargeUtf8 | DataType::UInt64),
                "V1 statistics retain large strings: {field:?}"
            );
        }
        result.stream.try_collect::<Vec<_>>().await.unwrap();
    }
    use Some as s;
    assert_rows(session.as_ref(),
        "SELECT * FROM sys_service_stats ORDER BY service_name, handler NULLS FIRST, kind, stage, status",
        &[
            &[s("counter"), None, s("state-mutation"), s("inbox"), s("new"), s("2")],
            &[s("counter"), s("inc"), s("invocation"), s("finished"), s("succeeded"), s("1")],
            &[s("counter"), s("inc"), s("invocation"), s("running"), s("running"), s("5")],
            &[s("other"), s("inc"), s("invocation"), s("running"), s("running"), s("4")],
        ]).await;
    assert_rows(
        session.as_ref(),
        "SELECT * FROM sys_deployment_stats ORDER BY deployment_id, service_name, assignment, stage, status",
        &[
            &[
                s("dp_one"),
                s("counter"),
                s("pinned"),
                s("finished"),
                s("succeeded"),
                s("1"),
            ],
            &[
                s("dp_one"),
                s("counter"),
                s("pinned"),
                s("running"),
                s("running"),
                s("5"),
            ],
            &[s("dp_two"), s("other"), s("pinned"), s("running"), s("running"), s("4")],
        ],
    )
    .await;
    assert_rows(session.as_ref(),
        "SELECT * FROM sys_virtual_object_stats ORDER BY service_name, scope NULLS FIRST, key, handler NULLS FIRST, kind, stage, status, partition_key",
        &[
            &[s("counter"), None, s("object"), None, s("state-mutation"), s("inbox"), s("new"), s("1"), s("11")],
            &[s("counter"), s(""), s("object"), None, s("state-mutation"), s("inbox"), s("new"), s("1"), s("111")],
            &[s("counter"), s("tenant"), s("object"), s("inc"), s("invocation"), s("finished"), s("succeeded"), s("1"), s("10")],
            &[s("counter"), s("tenant"), s("object"), s("inc"), s("invocation"), s("running"), s("running"), s("2"), s("10")],
            &[s("counter"), s("tenant"), s("object"), s("inc"), s("invocation"), s("running"), s("running"), s("3"), s("110")],
        ]).await;
    // Unscoped entries don't count; the empty scope is a scope.
    assert_rows(session.as_ref(),
        "SELECT * FROM sys_scope_stats ORDER BY scope, l1 NULLS FIRST, l2 NULLS FIRST, service_name, handler NULLS FIRST, kind, stage, status",
        &[
            &[s(""), None, None, s("counter"), None, s("state-mutation"), s("inbox"), s("new"), s("1")],
            &[s("tenant"), s("acme"), s("eu"), s("counter"), s("inc"), s("invocation"), s("finished"), s("succeeded"), s("1")],
            &[s("tenant"), s("acme"), s("eu"), s("counter"), s("inc"), s("invocation"), s("running"), s("running"), s("5")],
        ]).await;
    for table in [
        "sys_service_stats",
        "sys_deployment_stats",
        "sys_scope_stats",
    ] {
        for suffix in ["WHERE num_entries > 4", "ORDER BY num_entries DESC LIMIT 1"] {
            assert_rows(
                session.as_ref(),
                &format!("SELECT service_name, num_entries FROM {table} {suffix}"),
                &[&[s("counter"), s("5")]],
            )
            .await;
        }
    }
    // Several point reads to the same partition must not duplicate its rows.
    // The projection deliberately omits the routing column and every filter column.
    assert_rows(session.as_ref(),
        "SELECT num_entries FROM sys_virtual_object_stats WHERE partition_key IN (10, 11, 10, 110, 111) AND stage = 'running' ORDER BY num_entries",
        &[&[s("2")], &[s("3")]]).await;
    assert_rows(session.as_ref(),
        "SELECT COUNT(*) FROM sys_virtual_object_stats WHERE handler IS NULL AND (scope IS NULL OR scope = '')",
        &[&[s("2")]]).await;

    // One stored service gauge holds several stage/status buckets, so LIMIT can
    // stop between them. Storage plans from the initial filter even after the
    // live filter changes: with the live filter replaced by `true`, the read still
    // selects only counter/inc and never decodes the corrupt gauge of another
    // service. With `false`, the rows are filtered out.
    let store = &mut fixture.stores[0];
    let (snapshot, _) = store.query_read(Default::default()).unwrap();
    let scope = IndexScope {
        partition: store.partition_id(),
        index: snapshot
            .complete_index(StoredServiceStats::DEFINITION, IndexKind::Aggregate)
            .unwrap(),
    };
    drop(snapshot);
    let mut key = Vec::new();
    StoredServiceStats::encode_key(
        scope,
        ServiceStatsKey::borrowed("broken", Some("run"), EntryKind::Invocation),
        &mut key,
    );
    let mut tx = store.transaction();
    tx.raw_put_cf(KeyKind::Stats, &key, b"\xff");
    tx.commit().await.unwrap();
    drop(tx);

    let scanner = SysServiceStatsTable::create_local_scanner(
        fixture.manager.clone(),
        fixture.env.io_executor().clone(),
    );
    let schema = super::legacy_schema::<ServiceStats>();
    let text = |value: &str| {
        datafusion::logical_expr::lit(datafusion::scalar::ScalarValue::LargeUtf8(Some(
            value.to_owned(),
        )))
    };
    let initial = datafusion::physical_expr::planner::logical2physical(
        &col("service_name")
            .eq(text("counter"))
            .and(col("handler").eq(text("inc"))),
        &schema,
    );
    let (predicate, update) = ScanPredicate::updatable(initial);
    let rows = |limit| {
        scanner
            .scan_partition(
                PartitionId::from(1),
                KeyRange::new(0, 99),
                schema.clone(),
                Some(predicate.clone()),
                1,
                limit,
                Default::default(),
            )
            .unwrap()
            .try_collect::<Vec<_>>()
    };
    let count =
        |batches: Vec<RecordBatch>| batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    assert_eq!(count(rows(Some(1)).await.unwrap()), 1);
    update
        .update(datafusion::physical_expr::expressions::lit(true))
        .unwrap();
    assert_eq!(count(rows(None).await.unwrap()), 2);
    update
        .update(datafusion::physical_expr::expressions::lit(false))
        .unwrap();
    assert_eq!(count(rows(None).await.unwrap()), 0);
}

#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn visibility_follows_index_reads_per_session_and_remote_failures_never_become_partial_totals()
 {
    let mut config = Configuration::default();
    Configuration::set(config.clone());
    let mut fixture = Fixture::new(false).await;
    let hidden = fixture.session();
    for table in TABLES {
        assert!(
            hidden
                .execute(&format!("SELECT * FROM {table}"), QueryOptions {})
                .await
                .is_err()
        );
    }
    let aliases = || SessionOptions {
        tables: Some(
            TABLES
                .iter()
                .enumerate()
                .map(|(i, table)| SessionTable::new(*table, format!("selected_{i}")))
                .collect(),
        ),
        ..Default::default()
    };
    let hidden_aliases = fixture.engine.create_session(aliases()).unwrap();
    assert_rows(
        hidden_aliases.as_ref(),
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'public'",
        &[&[Some("0")]],
    )
    .await;
    // Enabling indexes makes the tables visible to new sessions.
    config.common.experimental.set_indexes(true);
    Configuration::set(config.clone());
    let visible = fixture.session();
    let visible_aliases = fixture.engine.create_session(aliases()).unwrap();
    assert_rows(visible.as_ref(),
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_name LIKE '%stats%'",
        &[&[Some("4")]]).await;
    assert_rows(
        visible_aliases.as_ref(),
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'public'",
        &[&[Some("4")]],
    )
    .await;
    assert!(
        hidden
            .execute("SELECT * FROM sys_service_stats", QueryOptions {})
            .await
            .is_err()
    );

    complete(&mut fixture.stores[0]).await;
    populate(&mut fixture.stores[0], false).await;
    // The local partition is healthy, but its remote partner has no gauges.
    for table in ["sys_service_stats", "sys_deployment_stats"] {
        let error = query(
            visible.as_ref(),
            &format!("SELECT SUM(num_entries) FROM {table}"),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("not complete"), "{error}");
    }
    complete(&mut fixture.stores[1]).await;
    populate(&mut fixture.stores[1], true).await;
    // An old worker without this scanner fails the query rather than contributing zero.
    assert!(
        query(
            visible.as_ref(),
            "SELECT SUM(num_entries) FROM sys_virtual_object_stats"
        )
        .await
        .is_err()
    );
    fixture
        .worker
        .register_partition_scanner::<SysVirtualObjectStatsTable>(Arc::new(
            SysVirtualObjectStatsTable::create_local_scanner(
                fixture.manager.clone(),
                fixture.env.io_executor().clone(),
            ),
        ));
    assert_rows(
        visible_aliases.as_ref(),
        "SELECT SUM(num_entries) FROM selected_0",
        &[&[Some("12")]],
    )
    .await;

    // A malformed remote counter must propagate a scan error, even if another
    // partition already returned valid contributions.
    let store = &mut fixture.stores[1];
    let (snapshot, _) = store.query_read(Default::default()).unwrap();
    let scope = IndexScope {
        partition: store.partition_id(),
        index: snapshot
            .complete_index(StoredServiceStats::DEFINITION, IndexKind::Aggregate)
            .unwrap(),
    };
    drop(snapshot);
    let mut key = Vec::new();
    StoredServiceStats::encode_key(
        scope,
        ServiceStatsKey::borrowed("broken", Some("run"), EntryKind::Invocation),
        &mut key,
    );
    let mut tx = store.transaction();
    tx.raw_put_cf(KeyKind::Stats, &key, b"\xff");
    tx.commit().await.unwrap();
    drop(tx);
    assert!(
        query(
            visible.as_ref(),
            "SELECT SUM(num_entries) FROM sys_service_stats"
        )
        .await
        .is_err()
    );
    assert_rows(
        visible.as_ref(),
        "SELECT SUM(num_entries) FROM sys_deployment_stats",
        &[&[Some("10")]],
    )
    .await;

    config.common.experimental.set_indexes(false);
    Configuration::set(config);
    assert!(
        fixture
            .session()
            .execute("SELECT * FROM sys_deployment_stats", QueryOptions {})
            .await
            .is_err()
    );
    assert_rows(
        visible.as_ref(),
        "SELECT SUM(num_entries) FROM sys_deployment_stats",
        &[&[Some("10")]],
    )
    .await;
}
