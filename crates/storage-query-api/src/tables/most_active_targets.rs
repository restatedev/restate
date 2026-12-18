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
use restate_util_string::ReString;

use crate::selection::OrderedF64;
use crate::{ShardingScheme, define_schema};

define_schema! {
    /// The services and keys with the most actions in each partition, over the last completed
    /// one-minute window.
    ///
    /// Each partition's leader counts the actions (journal entries) of its partition keys over a
    /// one-minute window. The table shows the services and keys behind the partition keys with the
    /// most actions: up to 25 partition keys per partition, and up to 4 sampled services and keys
    /// per partition key. To reduce the noise, only keys with at least 1% of the partition's total
    /// actions are reported. Unscoped and unkeyed services are filtered out as well.
    ///
    /// The counts and shares are approximate, and never higher than the actual ones. When a
    /// partition key has more than 4 services and keys, the 4 shown are picked at random, weighted
    /// towards the busier ones.
    most_active_targets {
        name: "sys_most_active_targets",
        sharding: ShardingScheme::ByPartitionKey { is_leader_required: true },
        sharding_columns { partition_key: PartitionKey },
        columns {
            /// The partition key. Virtual objects and workflows with the same key, and services in
            /// the same scope, share a partition key.
            partition_key: PartitionKey => DataType::UInt64,
            /// The partition the partition key belongs to.
            partition_id: u32 => DataType::UInt32,
            /// The scope of the service, if scoped. NULL for unscoped services.
            scope: Option<ReString> => DataType::Utf8,
            /// The name of the service.
            service_name: ReString => DataType::LargeUtf8,
            /// The key of the virtual object or the workflow ID. NULL for regular services.
            service_key: Option<ReString> => DataType::LargeUtf8,
            /// Actions this service and key received within the window. Approximate, see the
            /// table description.
            num_actions: u64 => DataType::UInt64,
            /// The share of the partition's actions within the window that this service and key
            /// received, from 0 to 1. Approximate, see the table description.
            partition_action_share: OrderedF64 => DataType::Float64,
            /// The share of the partition's actions within the window that the partition key
            /// received, across all of its services and keys, from 0 to 1. The same for every row
            /// of a partition key, and possibly more than the sum of their
            /// `partition_action_share`, as up to 4 of its services and keys are shown.
            /// Approximate, see the table description.
            partition_key_action_share: OrderedF64 => DataType::Float64,
            /// Start of the window.
            window_start: MillisSinceEpoch => TimestampMillisecond,
            /// End of the window.
            window_end: MillisSinceEpoch => TimestampMillisecond,
        }
    }
}
