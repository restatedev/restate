// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The status gauges kept before the registry, under static statistic IDs.
//!
//! Registered instances replace them (`crate::vqueue_table::STATUS_GAUGES`):
//! nothing maintains or reads the legacy keys any more, and this feature is never
//! enabled again. Restate 1.8.2 doesn't delete them: a store's leftover keys,
//! under the retired `KeyKind::LegacyStats`, and the feature's marker stay in
//! place as dead data, never read. Their merges keep whatever is stored, so they
//! never fail a read or a compaction, and the marker stays a known name that
//! can't be enabled again. A store that kept legacy gauges has them reset with
//! the legacy build's reset option before upgrading.

use rocksdb::WriteBatch;
use tokio_util::sync::CancellationToken;

use restate_storage_api::StorageError;
use restate_types::config::Configuration;
use restate_types::{RESTATE_VERSION_1_8_2, SemanticRestateVersion};
use restate_util_string::ReString;

use crate::{MigrationError, PartitionStore};

use super::{StorageFeature, StorageFeatures};

impl StorageFeature for super::TrackStatusGaugesFeature {
    fn persisted_name() -> &'static ReString {
        const NAME: &ReString = &ReString::from_static("status-gauges");
        NAME
    }

    fn min_required_version() -> &'static SemanticRestateVersion {
        &RESTATE_VERSION_1_8_2
    }

    fn should_enable(
        _config: &Configuration,
        _current_version: &SemanticRestateVersion,
        _is_store_empty: bool,
    ) -> bool {
        false
    }

    fn is_enabled(features: &StorageFeatures) -> bool {
        features.is_track_status_gauges
    }

    fn set_enabled(features: &mut StorageFeatures) {
        features.is_track_status_gauges = true;
    }

    async fn enable(
        _storage: &mut PartitionStore,
        _cancel: &CancellationToken,
        _config: &Configuration,
        _finalization: &mut WriteBatch,
    ) -> Result<(), MigrationError> {
        Err(StorageError::Generic(anyhow::anyhow!(
            "the legacy status gauges are retired; registered instances replace them"
        ))
        .into())
    }
}

#[cfg(test)]
mod tests {
    use rocksdb::ReadOptions;

    use restate_rocksdb::RocksDbManager;
    use restate_types::identifiers::PartitionId;
    use restate_types::partition_table::Partition;
    use restate_types::sharding::KeyRange;

    use crate::PartitionStoreManager;
    use crate::fsm_table::{get_storage_features_from_partition_db, put_storage_features_json};
    use crate::keys::KeyKind;
    use crate::stats::StatKind;

    use super::*;

    /// A legacy status gauge key of the retired layout, `key kind (2) | padding
    /// (2) | partition id (2) | statistic id (2) | aggregation kind (1) |
    /// reserved (1) | payload`.
    #[allow(deprecated)]
    fn legacy_key(partition_id: PartitionId, id: u16) -> Vec<u8> {
        let mut key = KeyKind::LegacyStats.as_bytes().to_vec();
        key.extend_from_slice(&[0, 0]);
        key.extend_from_slice(&(*partition_id).to_be_bytes());
        key.extend_from_slice(&id.to_be_bytes());
        key.extend_from_slice(&[StatKind::StageStatusBucketedGauge as u8, 0]);
        key.extend_from_slice(b"payload");
        key
    }

    /// The legacy keys in the store, as RocksDB holds them.
    fn legacy_keys(store: &PartitionStore) -> Vec<(Vec<u8>, Vec<u8>)> {
        let db = store.partition_db();
        let mut options = ReadOptions::default();
        options.set_total_order_seek(true);
        #[allow(deprecated)]
        options.set_iterate_range(rocksdb::PrefixRange(KeyKind::LegacyStats.as_bytes()));
        let mut it = db
            .rocksdb()
            .inner()
            .as_raw_db()
            .raw_iterator_cf_opt(db.cf_handle(), options);
        it.seek_to_first();
        let mut out = Vec::new();
        while it.valid() {
            out.push((it.key().unwrap().to_vec(), it.value().unwrap().to_vec()));
            it.next();
        }
        out
    }

    /// The range tombstones the store holds, counted in its files once its
    /// memtables are flushed.
    async fn range_tombstones(store: &PartitionStore) -> u64 {
        let db = store.partition_db();
        db.flush_memtables(true).await.unwrap();
        let properties = db
            .rocksdb()
            .inner()
            .as_raw_db()
            .property_value_cf(db.cf_handle(), "rocksdb.aggregated-table-properties")
            .unwrap()
            .unwrap();
        properties
            .split("; ")
            .find_map(|property| property.strip_prefix("# range deletions="))
            .unwrap()
            .parse()
            .unwrap()
    }

    fn ledger(store: &PartitionStore) -> serde_json::Value {
        serde_json::to_value(
            get_storage_features_from_partition_db(store.partition_db())
                .unwrap()
                .unwrap(),
        )
        .unwrap()
    }

    async fn open(store: &mut PartitionStore) {
        store
            .verify_and_run_migrations(CancellationToken::new(), &Configuration::default())
            .await
            .unwrap();
    }

    /// An open never deletes the legacy gauges: it writes no range tombstone,
    /// and a store that a legacy build left with gauges and their marker opens
    /// and keeps both, as dead data.
    #[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
    async fn opening_leaves_the_legacy_gauges_and_their_marker_in_place() {
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        let partition = Partition::new(PartitionId::from(10), KeyRange::FULL);
        let mut store = manager.open(&partition, None).await.unwrap();
        open(&mut store).await;
        assert_eq!(
            range_tombstones(&store).await,
            0,
            "no_tombstone_without_legacy_keys"
        );

        // Gauges of any statistic ID, and the marker.
        let mut seeded = ledger(&store);
        seeded["features"]["status-gauges"] = serde_json::json!({
            "min_required_version": *restate_types::RESTATE_VERSION_1_8_2,
        });
        put_storage_features_json(
            &mut store,
            partition.id(),
            &serde_json::to_vec(&seeded).unwrap(),
        )
        .await
        .unwrap();
        let legacy: Vec<_> = [1, 2, 3, 1023]
            .map(|id| (legacy_key(partition.id(), id), b"value".to_vec()))
            .into();
        let db = store.partition_db();
        for (key, value) in &legacy {
            db.rocksdb()
                .inner()
                .as_raw_db()
                .put_cf(db.cf_handle(), key, value)
                .unwrap();
        }

        for attempt in 0..2 {
            open(&mut store).await;
            assert_eq!(ledger(&store), seeded, "the_marker_stays: {attempt}");
            assert!(store.storage_features().is_track_status_gauges);
            assert_eq!(legacy_keys(&store), legacy, "the_keys_stay: {attempt}");
            assert_eq!(range_tombstones(&store).await, 0, "no_tombstone: {attempt}");
        }
    }
}
