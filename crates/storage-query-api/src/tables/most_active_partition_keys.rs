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

use restate_types::identifiers::PartitionKey;
use restate_types::time::MillisSinceEpoch;

use crate::selection::OrderedF64;
use crate::{ShardingScheme, define_schema};

define_schema! {
    /// The partition keys with the most actions in each partition, over the last completed
    /// one-minute window.
    ///
    /// Each partition's leader counts the actions (journal entries) of its partition keys over a
    /// one-minute window. The table shows up to 25 partition keys with the most actions per
    /// partition. To reduce the noise, only keys with at least 1% of the partition's total actions
    /// are reported. Unscoped and unkeyed services are filtered out as well. See
    /// `sys_most_active_targets` for the services and keys behind each partition key.
    ///
    /// The counts and shares are approximate, and never higher than the actual ones.
    most_active_partition_keys {
        name: "sys_most_active_partition_keys",
        sharding: ShardingScheme::ByPartitionKey { is_leader_required: true },
        sharding_columns { partition_key: PartitionKey },
        columns {
            /// The partition key. Virtual objects and workflows with the same key, and services in
            /// the same scope, share a partition key.
            partition_key: PartitionKey => DataType::UInt64,
            /// The partition the partition key belongs to.
            partition_id: u32 => DataType::UInt32,
            /// Actions the partition key received within the window, across all of its services
            /// and keys. Approximate, see the table description.
            num_actions: u64 => DataType::UInt64,
            /// The share of the partition's actions within the window that the partition key
            /// received, from 0 to 1, rounded down to 4 decimal places. Approximate, see the table
            /// description.
            partition_action_share: OrderedF64 => DataType::Float64,
            /// Start of the window.
            window_start: MillisSinceEpoch => TimestampMillisecond,
            /// End of the window.
            window_end: MillisSinceEpoch => TimestampMillisecond,
        }
    }
}
