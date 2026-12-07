// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use anyhow::anyhow;
use tokio_util::sync::CancellationToken;
use url::Url;

use restate_core::network::FailingConnector;
use restate_core::{Metadata, TestCoreEnv};
use restate_rocksdb::RocksDbManager;
use restate_storage_api::Transaction;
use restate_storage_api::deduplication_table::{
    DedupSequenceNumber, EpochSequenceNumber, ProducerId, ReadDeduplicationTable,
    WriteDeduplicationTable,
};
use restate_storage_api::fsm_table::{
    CachedEpochMetadata, CurrentReplicaSetState, OutboxGap, ReadFsmTable, RestoreMarker,
    WriteFsmTable,
};
use restate_storage_api::outbox_table::{OutboxMessage, ReadOutboxTable, WriteOutboxTable};
use restate_test_util::tempdir;
use restate_types::config::{Configuration, set_current_config};
use restate_types::identifiers::{LeaderEpoch, PartitionId, RestoreId, SnapshotId};
use restate_types::logs::Lsn;
use restate_types::nodes_config::ClusterFingerprint;
use restate_types::partition_table::{PinnedSnapshot, RestorePoint, SnapshotSource};
use restate_types::partitions::Partition;
use restate_types::partitions::state::ReplicaSetState;
use restate_types::replication::ReplicationProperty;
use restate_types::sharding::KeyRange;
use restate_types::time::MillisSinceEpoch;
use restate_types::{GenerationalNodeId, Version};

use super::mock_random_service_invocation;
use crate::restore::{RESTORE_OUTBOX_JUMP, recover_restored_store};
use crate::snapshots::{RestorePlan, SnapshotPartitionTask, SnapshotRepository};
use crate::start_progress::{SnapshotOrigin, StartPhase, StartProgress};
use crate::{OpenError, PartitionStore, PartitionStoreManager};

const OUTBOX_SEQ: u64 = 7;
const FOREIGN_SEQ: u64 = 4711;

/// The state of a partition in the cluster that is restored from: it has had leaders, has
/// received messages from another partition, and has messages of its own left to send.
async fn write_source_state(store: &mut PartitionStore, applied_lsn: u64) -> anyhow::Result<()> {
    let mut txn = store.transaction();
    txn.put_applied_lsn(Lsn::new(applied_lsn))?;
    for seq in [OUTBOX_SEQ - 2, OUTBOX_SEQ - 1] {
        txn.put_outbox_message(
            seq,
            &OutboxMessage::ServiceInvocation(mock_random_service_invocation()),
        )?;
    }
    txn.put_outbox_seq_number(OUTBOX_SEQ)?;
    txn.put_dedup_seq_number(
        ProducerId::self_producer().clone(),
        &DedupSequenceNumber::Esn(EpochSequenceNumber {
            leader_epoch: LeaderEpoch::from(5),
            sequence_number: 3,
        }),
    )?;
    txn.put_dedup_seq_number(
        ProducerId::Partition(PartitionId::from(9)),
        &DedupSequenceNumber::Sn(FOREIGN_SEQ),
    )?;
    txn.put_partition_config_state(&CachedEpochMetadata {
        version: Version::from(57),
        leader_node_id: GenerationalNodeId::new(3, 1),
        leader_epoch: LeaderEpoch::from(5),
        current: CurrentReplicaSetState {
            replica_set: ReplicaSetState {
                version: Version::from(9),
                members: Vec::new(),
            },
            modified_at: MillisSinceEpoch::now(),
            replication: ReplicationProperty::new_unchecked(1),
        },
        next: None,
    })?;
    txn.commit().await?;
    Ok(())
}

async fn write_applied_lsn(store: &mut PartitionStore, lsn: u64) -> anyhow::Result<()> {
    let mut txn = store.transaction();
    txn.put_applied_lsn(Lsn::new(lsn))?;
    txn.commit().await?;
    Ok(())
}

/// Exports the partition and publishes the snapshot to `repository` as cluster `cluster`.
async fn publish_snapshot(
    manager: &Arc<PartitionStoreManager>,
    partition_id: PartitionId,
    repository: &SnapshotRepository,
    (cluster_name, cluster_fingerprint): (&str, Option<ClusterFingerprint>),
) -> anyhow::Result<PinnedSnapshot> {
    // a closed partition is exported as it is
    manager.close(partition_id).await;
    SnapshotPartitionTask {
        snapshot_id: SnapshotId::new(),
        partition_id,
        commit_fence_tx: None,
        min_target_lsn: None,
        snapshot_base_path: tempdir()?.keep(),
        partition_store_manager: manager.clone(),
        cluster_name: cluster_name.to_owned(),
        cluster_fingerprint,
        node_name: "node".to_owned(),
        node_id: GenerationalNodeId::new(1, 1),
        snapshot_repository: repository.clone(),
    }
    .run()
    .await
    .map_err(|err| anyhow!("{err}"))?;
    let newest = repository
        .get_snapshot_candidates(partition_id)
        .await?
        .swap_remove(0);
    Ok(PinnedSnapshot {
        snapshot_id: newest.snapshot_id,
        path: newest.path,
    })
}

/// What a restored store looks like for leadership and for messages to other partitions.
async fn restored_state(
    store: &mut PartitionStore,
) -> anyhow::Result<(
    Option<Lsn>,
    Option<RestoreMarker>,
    u64,
    Option<DedupSequenceNumber>,
    bool,
)> {
    Ok((
        store.get_applied_lsn().await?,
        store.get_restore_marker()?,
        store.get_outbox_seq_number().await?,
        store
            .get_dedup_sequence_number(ProducerId::self_producer())
            .await?,
        store.get_partition_config_state().await?.is_some(),
    ))
}

const NO_LEADER_YET: Option<DedupSequenceNumber> =
    Some(DedupSequenceNumber::Esn(EpochSequenceNumber {
        leader_epoch: LeaderEpoch::INVALID,
        sequence_number: 0,
    }));

struct Env {
    _core: TestCoreEnv<FailingConnector>,
    manager: Arc<PartitionStoreManager>,
    source: SnapshotSource,
    source_repository: SnapshotRepository,
    source_dir: std::path::PathBuf,
    own_repository: SnapshotRepository,
    options: restate_types::config::SnapshotsOptions,
}

impl Env {
    async fn create() -> anyhow::Result<Self> {
        let core = TestCoreEnv::create_with_single_node(1, 1).await;
        let source_dir = tempdir()?.keep();
        let own_dir = tempdir()?.keep();
        let mut config = Configuration::default();
        config.worker.snapshots.destination =
            Some(Url::from_file_path(&own_dir).unwrap().to_string());
        let options = config.worker.snapshots.clone();
        set_current_config(config);

        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await?;
        let source = SnapshotSource {
            location: Url::from_file_path(&source_dir).unwrap().to_string(),
            cluster_name: "source-cluster".to_owned(),
            cluster_fingerprint: Some(ClusterFingerprint::generate()),
        };
        Ok(Self {
            _core: core,
            source_repository: SnapshotRepository::new_for_source(
                &source,
                &options,
                tempdir()?.keep(),
            )
            .await?,
            own_repository: SnapshotRepository::new_from_config(&options, tempdir()?.keep())
                .await?
                .expect("a destination is configured"),
            manager,
            source,
            source_dir,
            options,
        })
    }

    fn source_cluster(&self) -> (&str, Option<ClusterFingerprint>) {
        (&self.source.cluster_name, self.source.cluster_fingerprint)
    }

    fn own_cluster(&self) -> (String, Option<ClusterFingerprint>) {
        Metadata::with_current(|m| {
            let nodes_config = m.nodes_config_ref();
            (
                nodes_config.cluster_name().to_owned(),
                nodes_config.cluster_fingerprint(),
            )
        })
    }

    /// Publishes a snapshot of a partition of the source cluster with `applied_lsn`, and
    /// leaves no local store behind.
    async fn publish_source_partition(
        &self,
        partition: &Partition,
        applied_lsn: u64,
    ) -> anyhow::Result<PinnedSnapshot> {
        let mut store = self.manager.open(partition, None).await?;
        write_source_state(&mut store, applied_lsn).await?;
        drop(store);
        let pinned = publish_snapshot(
            &self.manager,
            partition.partition_id,
            &self.source_repository,
            self.source_cluster(),
        )
        .await?;
        self.manager.drop_partition_store(partition).await?;
        Ok(pinned)
    }
}

#[restate_core::test]
async fn partition_is_restored_from_its_pinned_snapshot() -> anyhow::Result<()> {
    let env = Env::create().await?;
    let manager = &env.manager;
    let plain = Partition::new(PartitionId::MIN, KeyRange::FULL);
    let pinned = env.publish_source_partition(&plain, 100).await?;

    let restore_id = RestoreId::new();
    let restore_point = |source: SnapshotSource, snapshot: PinnedSnapshot| RestorePoint {
        restore_id,
        source,
        snapshot,
    };
    let partition = plain
        .clone()
        .with_restore_point(restore_point(env.source.clone(), pinned.clone()));
    let first_gap = OutboxGap {
        start: OUTBOX_SEQ,
        end: OUTBOX_SEQ + RESTORE_OUTBOX_JUMP,
    };
    let restored_marker = Some(RestoreMarker {
        restore_id,
        restore_lsn: Lsn::new(101),
        outbox_gaps: vec![first_gap],
    });
    let restored = (
        Some(Lsn::new(100)),
        restored_marker,
        OUTBOX_SEQ + RESTORE_OUTBOX_JUMP,
        NO_LEADER_YET,
        false,
    );

    // The pinned snapshot is only accepted from the cluster and under the id that the restore
    // point names. A failed restore leaves no store behind, in particular no empty one.
    for (wrong, expected_error) in [
        (
            restore_point(
                SnapshotSource {
                    cluster_name: "another-cluster".to_owned(),
                    ..env.source.clone()
                },
                pinned.clone(),
            ),
            "does not match the cluster name",
        ),
        (
            restore_point(
                SnapshotSource {
                    cluster_fingerprint: Some(ClusterFingerprint::generate()),
                    ..env.source.clone()
                },
                pinned.clone(),
            ),
            "does not match the cluster fingerprint",
        ),
        (
            restore_point(
                env.source.clone(),
                PinnedSnapshot {
                    snapshot_id: SnapshotId::new(),
                    ..pinned.clone()
                },
            ),
            "describes snapshot",
        ),
        (
            restore_point(
                env.source.clone(),
                PinnedSnapshot {
                    path: "lsn_00000000000000000001-missing".to_owned(),
                    ..pinned.clone()
                },
            ),
            "failed to fetch snapshot metadata",
        ),
    ] {
        let wrong = plain.clone().with_restore_point(wrong);
        let Err(OpenError::Snapshot(err)) = manager.open(&wrong, None).await else {
            panic!("a restore from the wrong snapshot must fail");
        };
        assert!(
            format!("{err:#}").contains(expected_error),
            "{err:#} should contain '{expected_error}'"
        );
        assert!(
            manager
                .preview_drop_partition_store(&wrong)
                .await?
                .is_none()
        );
    }

    // The first open imports the pinned snapshot and prepares it. The state of the partition
    // itself is kept: what it applied from other partitions and what it has left to send.
    let progress = StartProgress::default();
    let mut store = manager
        .open_cancellable(&partition, None, &[], &CancellationToken::new(), &progress)
        .await?;
    assert_eq!(restored_state(&mut store).await?, restored);
    // An observer of the open saw where the store came from.
    let report = progress.report().expect("the open reported its steps");
    assert_eq!(report.phase, StartPhase::ImportingSnapshot);
    let imported = report.snapshot.expect("the import names its snapshot");
    assert_eq!(imported.snapshot_id, pinned.snapshot_id);
    assert_eq!(imported.origin, SnapshotOrigin::RestoreSource);
    assert_eq!(imported.downloaded_bytes, imported.total_bytes);
    assert_eq!(
        store
            .get_dedup_sequence_number(&ProducerId::Partition(PartitionId::from(9)))
            .await?,
        Some(DedupSequenceNumber::Sn(FOREIGN_SEQ))
    );
    assert_eq!(
        store.get_outbox_head_seq_number().await?,
        Some(OUTBOX_SEQ - 2)
    );

    // A restored store is opened as it is from then on.
    write_applied_lsn(&mut store, 150).await?;
    drop(store);
    manager.close(partition.partition_id).await;
    let mut store = manager.open(&partition, None).await?;
    assert_eq!(
        restored_state(&mut store).await?,
        (
            Some(Lsn::new(150)),
            restored.1.clone(),
            restored.2,
            restored.3,
            false
        )
    );
    drop(store);

    // A store whose import was not followed by its preparation, as after a crash in between,
    // is replaced by the pinned snapshot again. Nothing is prepared twice.
    let unprepared = env
        .source_repository
        .get_pinned(
            partition.partition_id,
            &pinned,
            &CancellationToken::new(),
            &StartProgress::default(),
        )
        .await?;
    let mut store = manager.open_from_snapshot(&partition, unprepared).await?;
    assert_eq!(store.get_restore_marker()?, None);
    write_applied_lsn(&mut store, 130).await?;
    drop(store);
    manager.close(partition.partition_id).await;
    let mut store = manager.open(&partition, None).await?;
    assert_eq!(restored_state(&mut store).await?, restored);

    // Once the cluster has a snapshot of its own, the partition starts from that one, and the
    // repository it was restored from is no longer needed.
    write_applied_lsn(&mut store, 200).await?;
    drop(store);
    let (own_name, own_fingerprint) = env.own_cluster();
    publish_snapshot(
        manager,
        partition.partition_id,
        &env.own_repository,
        (&own_name, own_fingerprint),
    )
    .await?;
    manager.drop_partition_store(&partition).await?;
    std::fs::remove_dir_all(&env.source_dir)?;
    let mut store = manager.open(&partition, None).await?;
    assert_eq!(
        restored_state(&mut store).await?,
        (
            Some(Lsn::new(200)),
            restored.1.clone(),
            restored.2,
            restored.3,
            false
        )
    );

    // A cluster that is restored from this one's snapshots prepares the store again, and
    // keeps the outbox indexes that the first restore skipped.
    let second_restore = RestoreId::new();
    let marker = recover_restored_store(&mut store, second_restore).await?;
    assert_eq!(
        marker,
        RestoreMarker {
            restore_id: second_restore,
            restore_lsn: Lsn::new(201),
            outbox_gaps: vec![
                first_gap,
                OutboxGap {
                    start: OUTBOX_SEQ + RESTORE_OUTBOX_JUMP,
                    end: OUTBOX_SEQ + 2 * RESTORE_OUTBOX_JUMP,
                },
            ],
        }
    );
    assert_eq!(
        restored_state(&mut store).await?,
        (
            Some(Lsn::new(200)),
            Some(marker),
            OUTBOX_SEQ + 2 * RESTORE_OUTBOX_JUMP,
            NO_LEADER_YET,
            false
        )
    );
    drop(store);

    // The partition's own snapshot belongs to the first restore. With the restore point of
    // another restore, it is refused.
    manager.drop_partition_store(&partition).await?;
    let other_restore = plain.with_restore_point(RestorePoint {
        restore_id: second_restore,
        source: env.source.clone(),
        snapshot: pinned,
    });
    assert!(matches!(
        manager.open(&other_restore, None).await,
        Err(OpenError::SnapshotNotFromRestore { .. })
    ));
    Ok(())
}

#[restate_core::test]
async fn restore_plan_pins_the_newest_snapshot_of_every_partition() -> anyhow::Result<()> {
    let env = Env::create().await?;
    let location = env.source.location.clone();
    let lower = Partition::new(PartitionId::from(0), KeyRange::new(0, u64::MAX / 2));
    let upper = Partition::new(
        PartitionId::from(1),
        KeyRange::new(u64::MAX / 2 + 1, u64::MAX),
    );

    // an empty repository
    std::fs::create_dir_all(&env.source_dir)?;
    let err = RestorePlan::read(&location, &env.options)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("found no partitions"), "{err:#}");

    // a repository that doesn't cover the key space
    env.publish_source_partition(&lower, 10).await?;
    let err = RestorePlan::read(&location, &env.options)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("whole key space"), "{err:#}");

    env.publish_source_partition(&upper, 20).await?;
    let newest_lower = env.publish_source_partition(&lower, 30).await?;
    let plan = RestorePlan::read(&location, &env.options).await?;
    assert_eq!(plan.source, env.source);
    let partitions: Vec<_> = plan.partitions().collect();
    assert_eq!(
        partitions
            .iter()
            .map(|p| (p.partition_id, p.key_range))
            .collect::<Vec<_>>(),
        vec![
            (lower.partition_id, lower.key_range),
            (upper.partition_id, upper.key_range)
        ]
    );
    assert_eq!(
        partitions[0].restore_point(),
        Some(&RestorePoint {
            restore_id: plan.restore_id,
            source: env.source.clone(),
            snapshot: newest_lower,
        })
    );
    assert_eq!(plan.partitions[0].min_applied_lsn, Lsn::new(30));
    assert_eq!(plan.partitions[1].min_applied_lsn, Lsn::new(20));

    // The planned partitions can be opened as they are.
    let mut store = env.manager.open(&partitions[1], None).await?;
    assert_eq!(
        store.get_restore_marker()?,
        Some(RestoreMarker {
            restore_id: plan.restore_id,
            restore_lsn: Lsn::new(21),
            outbox_gaps: vec![OutboxGap {
                start: OUTBOX_SEQ,
                end: OUTBOX_SEQ + RESTORE_OUTBOX_JUMP,
            }],
        })
    );

    // The restored cluster needs a repository of its own.
    let mut same = env.options.clone();
    same.destination = Some(format!("{location}/"));
    let err = RestorePlan::read(&location, &same).await.unwrap_err();
    assert!(err.to_string().contains("of its own"), "{err:#}");
    same.destination = None;
    let err = RestorePlan::read(&location, &same).await.unwrap_err();
    assert!(err.to_string().contains("of its own"), "{err:#}");

    // Snapshots of two clusters don't make one cluster.
    let foreign = SnapshotSource {
        cluster_name: "another-cluster".to_owned(),
        ..env.source.clone()
    };
    let foreign_repository =
        SnapshotRepository::new_for_source(&foreign, &env.options, tempdir()?.keep()).await?;
    std::fs::remove_dir_all(env.source_dir.join("1"))?;
    let mut store = env.manager.open(&upper, None).await?;
    write_source_state(&mut store, 40).await?;
    drop(store);
    publish_snapshot(
        &env.manager,
        upper.partition_id,
        &foreign_repository,
        (&foreign.cluster_name, foreign.cluster_fingerprint),
    )
    .await?;
    let err = RestorePlan::read(&location, &env.options)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("more than one cluster"), "{err:#}");
    Ok(())
}
