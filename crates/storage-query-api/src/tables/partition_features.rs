// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use datafusion::arrow::datatypes::DataType;

use restate_types::nodes_config::Role;
use restate_util_string::ReString;

use crate::{ShardingScheme, define_schema};

define_schema! {
    /// The features enabled on each partition replica on the worker nodes, and the
    /// features of each partition's latest snapshot, one row per feature. A worker
    /// reports the replicas it runs a partition processor for. Each replica keeps
    /// its own features: two replicas of a partition can be at different points.
    /// Query which features a partition's latest snapshot has with
    /// `WHERE source = 'snapshot' AND kind = 'partition'`.
    partition_features {
        name: "partition_features",
        sharding: ShardingScheme::ByNode(Some(Role::Worker)),
        sharding_columns { plain_node_id: PlainNodeId, gen_node_id: GenerationalNodeId },
        columns {
            /// The node reporting the row.
            plain_node_id: ReString => DataType::Utf8,
            /// The node's current generation.
            gen_node_id: ReString => DataType::Utf8,
            /// The partition the feature belongs to.
            partition_id: u32 => DataType::UInt32,
            /// `partition` for a feature of the partition's state machine, which all
            /// replicas enable at the same point of the log; `storage` for a feature of
            /// a replica's partition store, which each replica enables on its own.
            kind: ReString => DataType::Utf8,
            /// `replica` for a feature enabled on the node's replica; `snapshot` for a
            /// feature of a snapshot of the partition. For now, a node reports only the
            /// partition's latest snapshot, as it last saw it. A node without a snapshot
            /// repository reports no `snapshot` rows, and neither does a partition without
            /// a snapshot, or whose latest snapshot was taken by a server older than v1.8.2.
            source: ReString => DataType::Utf8,
            /// The feature's name, for example `journal_v1_retired`. Storage features
            /// this server doesn't know are listed too. Partition features this server
            /// doesn't know are not: a server can't run a partition with one, and a
            /// snapshot lists only those that the server taking it knew.
            feature: ReString => DataType::Utf8,
            /// The oldest Restate version that can run the replica with the feature,
            /// for a `replica` row: it limits downgrades. NULL for a `snapshot`
            /// row.
            min_required_version: Option<ReString> => DataType::Utf8,
            /// The Restate version that enabled a storage feature on the replica; NULL
            /// if not recorded, and for other rows.
            enabled_by_version: Option<ReString> => DataType::Utf8,
            /// The ID of the snapshot, for a `snapshot` row; NULL otherwise.
            snapshot_id: Option<ReString> => DataType::Utf8,
            /// The LSN of the snapshot, for a `snapshot` row; NULL otherwise. Nodes can
            /// report different latest snapshots of a partition for a while: the one with
            /// the highest LSN is the newest.
            snapshot_lsn: Option<u64> => DataType::UInt64,
        }
    }
}
