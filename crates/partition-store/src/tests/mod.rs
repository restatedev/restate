// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::fmt::Debug;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use futures::Stream;
use restate_core::TestCoreEnv;
use restate_types::partitions::Partition;
use tokio::sync::watch;
use tokio_stream::StreamExt;

use crate::{PartitionStore, PartitionStoreManager};
use restate_rocksdb::{RocksDbManager, SinglePoolExecutor};
use restate_storage_api::StorageError;
use restate_types::identifiers::{
    InvocationId, PartitionId, PartitionKey, PartitionProcessorRpcRequestId, ServiceId,
};
use restate_types::invocation::{InvocationTarget, ServiceInvocation, Source};
use restate_types::logs::Lsn;
use restate_types::sharding::KeyRange;
use restate_types::state_mut::ExternalStateMutation;

mod barrier_test;
mod durable_lsn_tracking_test;
mod fsm_position_test;
mod inbox_table_test;
mod invocation_status_table_test;
mod journal_events_table_test;
mod journal_table_test;
mod journal_table_v2_test;
mod locks_table_test;
mod outbox_table_test;
mod promise_table_test;
mod read_snapshot_test;
mod snapshots_test;
mod state_table_test;
mod timer_table_test;
mod virtual_object_status_table_test;
mod vqueue_table_test;

/// The storage pool that the reads of `store` continue on when they need the
/// disk.
fn low_pri_executor(store: &PartitionStore) -> SinglePoolExecutor {
    store.partition_db().rocksdb().executor().low_pri().clone()
}

async fn storage_test_environment() -> PartitionStore {
    storage_test_environment_with_manager(true).await.1
}

async fn storage_test_environment_with_manager(
    use_multi_db_layout: bool,
) -> (Arc<PartitionStoreManager>, PartitionStore) {
    //
    // create a rocksdb storage from options
    //
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(use_multi_db_layout)
        .await
        .expect("DB storage creation succeeds");
    // A single partition store that spans all keys.
    let store = manager
        .open(
            &Partition::new(PartitionId::MIN, KeyRange::new(0, PartitionKey::MAX - 1)),
            None,
        )
        .await
        .expect("DB storage creation succeeds");

    (manager, store)
}

/// Waits until `durable_lsn` announces `expected`.
///
/// Use this instead of asserting on the watch after a flush or a snapshot export: either can
/// return before RocksDB's completion listener publishes the LSN. An assertion that loses this
/// race also hangs the test, because it holds the watch's read lock while the panic hook exits
/// the process, which waits for the listener.
pub(crate) async fn wait_for_durable_lsn(
    durable_lsn: &mut watch::Receiver<Lsn>,
    expected: Lsn,
) -> anyhow::Result<()> {
    tokio::time::timeout(
        Duration::from_secs(10),
        durable_lsn.wait_for(|lsn| *lsn == expected),
    )
    .await
    .with_context(|| format!("waiting for durable LSN {expected}"))??;
    Ok(())
}

#[restate_core::test]
async fn read_write_single_db() {
    read_write(false).await;
}

#[restate_core::test]
async fn read_write_multi_db() {
    read_write(true).await;
}

async fn read_write(multi_db: bool) {
    let _env = TestCoreEnv::create_with_single_node(1, 1).await;

    let (manager, store) = storage_test_environment_with_manager(multi_db).await;

    inbox_table_test::run_tests(store.clone()).await;
    outbox_table_test::run_tests(store.clone()).await;
    state_table_test::run_tests(store.clone()).await;
    virtual_object_status_table_test::run_tests(store.clone()).await;
    timer_table_test::run_tests(store.clone()).await;
    vqueue_table_test::run_tests(store.clone()).await;
    locks_table_test::run_tests(store.clone()).await;

    snapshots_test::run_tests(manager.clone(), store).await;
}

pub(crate) fn mock_service_invocation(service_id: ServiceId) -> Box<ServiceInvocation> {
    let invocation_target = InvocationTarget::mock_from_service_id(service_id);
    Box::new(ServiceInvocation::initialize(
        InvocationId::mock_generate(&invocation_target),
        invocation_target,
        Source::Ingress(PartitionProcessorRpcRequestId::new()),
    ))
}

pub(crate) fn mock_random_service_invocation() -> Box<ServiceInvocation> {
    mock_service_invocation(ServiceId::mock_random())
}

pub(crate) fn mock_state_mutation(service_id: ServiceId) -> ExternalStateMutation {
    ExternalStateMutation::new(service_id, None, HashMap::default())
}

pub(crate) async fn assert_stream_eq<T: Send + Debug + PartialEq + 'static>(
    actual: impl Stream<Item = Result<T, StorageError>>,
    expected: Vec<T>,
) {
    let mut actual = pin!(actual);
    let mut items = expected.into_iter();

    while let Some(item) = actual.next().await {
        let got = item.expect("Fail result");
        let expected = items.next();

        assert_eq!(Some(got), expected);
    }

    assert_eq!(None, items.next());
}
