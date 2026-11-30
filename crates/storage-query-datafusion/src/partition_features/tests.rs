// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use datafusion::arrow::util::display::array_value_to_string;

use restate_partition_store::snapshots::SnapshotCompatibility;
use restate_partition_store::{ReplicaFeatures, StorageFeatureEntry};
use restate_storage_query_api::tables::partition_features::PartitionFeatures;
use restate_types::identifiers::SnapshotId;
use restate_types::logs::{LogId, Lsn};
use restate_types::partitions::features::PersistedFeatures;

use super::*;

/// The rows of `batches`, rendered as strings, sorted.
fn rendered(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut rows: Vec<Vec<String>> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| array_value_to_string(column, row).unwrap())
                    .collect()
            })
        })
        .collect();
    rows.sort();
    rows
}

#[test]
fn rows_list_replica_and_latest_snapshot_features() {
    // Both engines decode the same batches.
    assert_eq!(
        PartitionFeaturesBuilder::schema(),
        PartitionFeatures::arrow_schema()
    );

    let partition_id = PartitionId::from(1);
    let report = FeatureReport {
        replicas: vec![ReplicaFeatures {
            partition_id,
            state_machine: PersistedFeatures {
                journal_v1_retired: true,
                ..Default::default()
            },
            storage: vec![StorageFeatureEntry {
                name: ReString::from_static("future-feature"),
                min_required_version: SemanticRestateVersion::new(1, 8, 0),
                enabled_by_version: Some(SemanticRestateVersion::new(1, 9, 0)),
            }],
        }],
        unreadable: Vec::new(),
    };
    // Partition 1's latest snapshot records its features; partition 2 has none yet.
    let snapshot_id = SnapshotId::new();
    let log_id = LogId::default_for_partition(partition_id);
    let snapshots = BTreeMap::from([
        (
            partition_id,
            PartitionSnapshotStatus {
                latest_snapshot_lsn: Lsn::new(42),
                latest_snapshot_id: snapshot_id,
                latest_snapshot_compatibility: Some(SnapshotCompatibility {
                    min_restate_version: SemanticRestateVersion::new(1, 8, 2),
                    storage_features: vec![ReString::from_static("future-feature")],
                    partition_features: vec![ReString::from_static("journal_v1_retired")],
                }),
                ..PartitionSnapshotStatus::none(log_id)
            },
        ),
        (PartitionId::from(2), PartitionSnapshotStatus::none(log_id)),
    ]);

    let node = GenerationalNodeId::new(1, 1);
    let scan = |snapshots| {
        // Two rows per batch, so the rows span several batches.
        let batches = batches(
            PartitionFeaturesBuilder::schema(),
            2,
            node,
            rows(&report, snapshots),
        )
        .unwrap();
        rendered(&batches)
    };
    let row = |kind: &str, source: &str, feature: &str, min: &str, enabled_by: &str| {
        let (id, lsn) = if source == "snapshot" {
            (snapshot_id.to_string(), "42".to_owned())
        } else {
            (String::new(), String::new())
        };
        ["N1", "N1:1", "1", kind, source, feature, min, enabled_by]
            .into_iter()
            .map(str::to_owned)
            .chain([id, lsn])
            .collect::<Vec<_>>()
    };
    let min_retired = PartitionFeatureChange::RetireJournalV1
        .min_required_version()
        .to_string();
    let replica_rows = vec![
        row(
            "partition",
            "replica",
            "journal_v1_retired",
            &min_retired,
            "",
        ),
        row("storage", "replica", "future-feature", "1.8.0", "1.9.0"),
    ];
    let mut expected = replica_rows.clone();
    expected.extend([
        row("partition", "snapshot", "journal_v1_retired", "", ""),
        row("storage", "snapshot", "future-feature", "", ""),
    ]);
    expected.sort();
    assert_eq!(scan(Some(&snapshots)), expected);

    // Without a snapshot repository, only the replica's rows.
    assert_eq!(scan(None), replica_rows);
}
