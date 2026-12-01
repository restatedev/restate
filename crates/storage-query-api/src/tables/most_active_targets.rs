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
    /// The services and keys with the most actions in the last completed one-minute window of their
    /// partition.
    ///
    /// One row per service and key, for up to 4 services and keys of each of the 25 partition keys
    /// with the most actions in each partition, among those with at least 1% of it. Invocations of services without key or scope are
    /// left out, since each gets a partition key of its own. Actions and shares are lower bounds.
    most_active_targets {
        name: "sys_most_active_targets",
        sharding: ShardingScheme::ByPartitionKey { is_leader_required: true },
        sharding_columns { partition_key: PartitionKey },
        columns {
            /// The partition key. Virtual objects and workflows with the same key, and services in
            /// the same scope, share a partition key.
            partition_key: PartitionKey => DataType::UInt64,
            /// The scope of the service, if scoped. NULL for unscoped services.
            scope: Option<ReString> => DataType::LargeUtf8,
            /// The name of the service.
            service_name: ReString => DataType::LargeUtf8,
            /// The key of the virtual object or the workflow ID. NULL for regular services.
            service_key: Option<ReString> => DataType::LargeUtf8,
            /// Actions this service and key received within the window. Lower than the actual
            /// count if the partition key had more than 4 services and keys, or the partition more
            /// than 1024 partition keys, active within the window.
            actions: u64 => DataType::UInt64,
            /// The share of the partition's actions within the window that this service and key
            /// received, from 0 to 1.
            partition_share: OrderedF64 => DataType::Float64,
            /// The share of the partition's actions within the window that the partition key
            /// received, across all of its services and keys, from 0 to 1.
            partition_key_share: OrderedF64 => DataType::Float64,
            /// Start of the window.
            window_start: MillisSinceEpoch => TimestampMillisecond,
            /// End of the window.
            window_end: MillisSinceEpoch => TimestampMillisecond,
        }
    }
}
