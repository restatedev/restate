// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use googletest::prelude::*;
use rand::{Rng, rng};

use restate_rocksdb::RocksDbManager;
use restate_storage_api::{
    Transaction,
    fsm_table::{PartitionDurability, ReadFsmTable, WriteFsmTable},
};
use restate_types::{
    identifiers::{PartitionId, PartitionKey},
    logs::{Lsn, SequenceNumber},
    partitions::Partition,
    sharding::KeyRange,
    time::MillisSinceEpoch,
};

use crate::PartitionStoreManager;
use crate::tests::wait_for_durable_lsn;

const PARTITION: Partition = Partition::new(
    PartitionId::MIN,
    KeyRange::new(PartitionKey::MIN, PartitionKey::MAX),
);

#[restate_core::test]
async fn track_latest_applied_lsn_single_db() -> anyhow::Result<()> {
    track_latest_applied_lsn(false).await
}

#[restate_core::test]
async fn track_latest_applied_lsn_multi_db() -> anyhow::Result<()> {
    track_latest_applied_lsn(true).await
}

async fn track_latest_applied_lsn(multi_db: bool) -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .pretty()
        .with_line_number(true)
        .with_file(true)
        .with_thread_names(true)
        .with_thread_ids(true)
        .init();

    RocksDbManager::init();

    let partition_store_manager = PartitionStoreManager::create(multi_db).await?;

    let mut partition_store = partition_store_manager.open(&PARTITION, None).await?;

    let mut watch_durable_lsn = partition_store.get_durable_lsn().await?;

    let mut txn = partition_store.transaction();
    txn.put_applied_lsn(Lsn::new(100)).unwrap();
    txn.commit().await.expect("commit succeeds");
    drop(txn);

    assert_eq!(
        Lsn::INVALID,
        *partition_store.get_durable_lsn().await?.borrow()
    );
    assert_eq!(Lsn::INVALID, *watch_durable_lsn.borrow());

    partition_store.partition_db().flush_memtables(true).await?;

    wait_for_durable_lsn(&mut watch_durable_lsn, Lsn::new(100)).await?;
    assert_eq!(
        Lsn::new(100),
        *partition_store.get_durable_lsn().await?.borrow()
    );

    drop(partition_store);
    partition_store_manager
        .close_partition_store(PARTITION.partition_id)
        .await;
    assert_eq!(Lsn::INVALID, *watch_durable_lsn.borrow());

    let mut partition_store = partition_store_manager.open(&PARTITION, None).await?;
    assert_eq!(
        Lsn::new(100),
        *partition_store.get_durable_lsn().await?.borrow(),
        "partition store should announce the durable LSN on open"
    );
    // The old watch stays reset after the database reopens.
    assert_eq!(Lsn::INVALID, *watch_durable_lsn.borrow());
    // The new watch recovers the durable position from storage.
    let mut watch_durable_lsn = partition_store.get_durable_lsn().await?;
    assert_eq!(Lsn::new(100), *watch_durable_lsn.borrow());

    partition_store.partition_db().flush_memtables(true).await?;

    let mut rng = rng();
    for lsn in 101..=200 {
        let mut txn = partition_store.transaction();
        txn.put_applied_lsn(Lsn::new(lsn)).unwrap();
        txn.put_inbox_seq_number(rng.next_u64()).unwrap();
        txn.commit().await.expect("commit succeeds");
        drop(txn);

        assert_eq!(
            Lsn::new(100),
            *partition_store.get_durable_lsn().await?.borrow(),
            "durable LSN remains unchanged"
        );
        assert_eq!(Lsn::new(100), *watch_durable_lsn.borrow());
    }

    partition_store.partition_db().flush_memtables(true).await?;
    wait_for_durable_lsn(&mut watch_durable_lsn, Lsn::new(200)).await?;

    Ok(())
}

#[restate_core::test]
async fn partition_durability_fsm() -> googletest::Result<()> {
    RocksDbManager::init();

    let partition_store_manager = PartitionStoreManager::create(true).await?;

    let mut partition_store = partition_store_manager.open(&PARTITION, None).await?;

    // by default, we don't have partition durability.
    assert_that!(partition_store.get_partition_durability().await?, none());
    let mut txn = partition_store.transaction();

    // lets update it to current.
    let now = MillisSinceEpoch::now();
    txn.put_partition_durability(&PartitionDurability {
        durable_point: Lsn::new(100),
        modification_time: now,
    })?;

    // commit.
    txn.commit().await?;
    drop(txn);

    // did it persist?
    let current_dur = partition_store.get_partition_durability().await?;
    assert_that!(
        current_dur,
        some(eq(PartitionDurability {
            durable_point: Lsn::new(100),
            modification_time: now,
        }))
    );

    // Validate that durability ordering is correct
    assert_that!(
        PartitionDurability {
            durable_point: Lsn::new(100),
            modification_time: now,
        },
        gt(PartitionDurability {
            durable_point: Lsn::new(99),
            modification_time: now,
        })
    );

    Ok(())
}
