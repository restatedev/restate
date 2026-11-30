// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The features of each partition replica open on this node, for the cluster
//! table `partition_features`.
//!
//! Each replica is read through one snapshot, so its state-machine and storage
//! features agree with each other; two replicas, or two reports, may be at
//! different points. The reads block, so they run on the query IO pool.

use restate_storage_api::Result;
use restate_types::SemanticRestateVersion;
use restate_types::identifiers::PartitionId;
use restate_types::partitions::features::PersistedFeatures;
use restate_types::storage::StorageCodec;
use restate_util_string::ReString;

use crate::PartitionStoreManager;
use crate::features::PersistedEnabledFeatures;
use crate::fsm_table::{state_machine_features_key, storage_features_key};
use crate::keys::KeyKind;
use crate::read_snapshot::PartitionSnapshotReader;

use super::QueryIoExecutor;
use super::report::UnreadableReplica;

/// A storage feature enabled on a replica's store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageFeatureEntry {
    /// The persisted name, also of a feature this binary doesn't know.
    pub name: ReString,
    /// The oldest Restate version that can open the store with this feature.
    pub min_required_version: SemanticRestateVersion,
    /// The Restate version that enabled it, if recorded.
    pub enabled_by_version: Option<SemanticRestateVersion>,
}

/// The features of one open replica, as of one snapshot.
#[derive(Debug, Clone)]
pub struct ReplicaFeatures {
    pub partition_id: PartitionId,
    /// The state-machine features. A feature this binary doesn't know can't be
    /// represented, but a replica never runs with one: the partition's version
    /// barrier keeps binaries that don't know an enabled feature from starting it.
    pub state_machine: PersistedFeatures,
    pub storage: Vec<StorageFeatureEntry>,
}

/// The features of every replica open on this node.
#[derive(Debug, Clone, Default)]
pub struct FeatureReport {
    pub replicas: Vec<ReplicaFeatures>,
    pub unreadable: Vec<UnreadableReplica>,
}

impl PartitionStoreManager {
    /// Reads the features of every partition replica open on this node, on
    /// `executor`'s pool. A replica in the middle of opening or closing is
    /// skipped; one that closes meanwhile is left out.
    pub fn feature_report(
        &self,
        executor: &QueryIoExecutor,
    ) -> Result<impl Future<Output = Result<FeatureReport>> + Send + 'static> {
        let dbs = self.open_partition_dbs();
        executor.spawn(move || {
            let mut report = FeatureReport::default();
            for db in dbs {
                // Admitted until its reads are done; refused once the replica closes.
                let Ok(snapshot) = db.read_snapshot() else {
                    continue;
                };
                let partition_id = db.partition().id();
                match read_replica(&snapshot.reader(), partition_id) {
                    Ok(replica) => report.replicas.push(replica),
                    Err((record, error)) => report.unreadable.push(UnreadableReplica {
                        partition_id,
                        record,
                        error,
                    }),
                }
            }
            report
        })
    }
}

/// Reads one replica's features through `reader`, or names the record that
/// can't be read and why.
fn read_replica(
    reader: &PartitionSnapshotReader<'_>,
    partition_id: PartitionId,
) -> std::result::Result<ReplicaFeatures, (&'static str, String)> {
    const STATE_MACHINE: &str = "state_machine_features";
    const STORAGE: &str = "storage_features";

    let state_machine = reader
        .get_pinned(KeyKind::Fsm, &state_machine_features_key(partition_id))
        .map_err(|err| (STATE_MACHINE, err.to_string()))?
        .map(|value| StorageCodec::decode::<PersistedFeatures, _>(&mut value.as_ref()))
        .transpose()
        .map_err(|err| (STATE_MACHINE, err.to_string()))?
        .unwrap_or_default();

    let storage = reader
        .get_pinned(KeyKind::Fsm, &storage_features_key(partition_id))
        .map_err(|err| (STORAGE, err.to_string()))?
        .map(|value| serde_json::from_slice::<PersistedEnabledFeatures>(&value))
        .transpose()
        .map_err(|err| (STORAGE, err.to_string()))?
        .unwrap_or_default();

    Ok(ReplicaFeatures {
        partition_id,
        state_machine,
        storage: storage
            .barriers()
            .map(
                |(name, min_required_version, enabled_by_version)| StorageFeatureEntry {
                    name: name.clone(),
                    min_required_version: min_required_version.clone(),
                    enabled_by_version: enabled_by_version.cloned(),
                },
            )
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use tokio_util::sync::CancellationToken;

    use restate_rocksdb::RocksDbManager;
    use restate_storage_api::Transaction;
    use restate_storage_api::fsm_table::WriteFsmTable;
    use restate_types::config::Configuration;
    use restate_types::partitions::Partition;
    use restate_types::sharding::KeyRange;

    use crate::fsm_table::{get_storage_features_from_partition_db, put_storage_features_json};

    use super::*;

    #[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
    async fn feature_reports_list_unknown_storage_features_with_their_barrier() {
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        let partition = Partition::new(PartitionId::from(7), KeyRange::FULL);
        let mut store = manager.open(&partition, None).await.unwrap();
        store
            .verify_and_run_migrations(CancellationToken::new(), &Configuration::default())
            .await
            .unwrap();

        // A storage feature a newer binary enabled, and two state-machine features.
        let mut ledger = serde_json::to_value(
            get_storage_features_from_partition_db(store.partition_db())
                .unwrap()
                .unwrap_or_default(),
        )
        .unwrap();
        ledger["features"]["future-feature"] = serde_json::json!({"min_required_version": "1.8.0"});
        let partition_id = store.partition_id();
        put_storage_features_json(
            &mut store,
            partition_id,
            &serde_json::to_vec(&ledger).unwrap(),
        )
        .await
        .unwrap();
        let state_machine = PersistedFeatures {
            journal_v2: true,
            journal_v1_retired: true,
            ..Default::default()
        };
        let mut tx = store.transaction();
        tx.put_state_machine_features(&state_machine).unwrap();
        tx.commit().await.unwrap();

        let report = manager
            .feature_report(&QueryIoExecutor::new(NonZeroUsize::MIN))
            .unwrap()
            .await
            .unwrap();
        assert!(report.unreadable.is_empty());
        let [replica] = report.replicas.as_slice() else {
            panic!("expected one replica, got {:?}", report.replicas);
        };
        assert_eq!(replica.partition_id, partition_id);
        assert_eq!(replica.state_machine, state_machine);
        let persisted: PersistedEnabledFeatures = serde_json::from_value(ledger).unwrap();
        assert_eq!(
            replica.storage.iter().map(|e| &e.name).collect::<Vec<_>>(),
            persisted.names().collect::<Vec<_>>()
        );
        assert!(replica.storage.contains(&StorageFeatureEntry {
            name: ReString::from_static("future-feature"),
            min_required_version: SemanticRestateVersion::new(1, 8, 0),
            enabled_by_version: None,
        }));
    }
}
