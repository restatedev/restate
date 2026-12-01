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

use crate::{ShardingScheme, define_schema};

define_schema! {
    /// Services and keys behind the partition keys that were hot in the last completed hot key
    /// window of their partition.
    ///
    /// One row per service and key, for up to 4 services and keys per partition key that reached `worker.hot-key-threshold` actions within the window. Only available where `worker.hot-key-threshold` is set.
    hot_keys {
        name: "sys_hot_keys",
        sharding: ShardingScheme::ByPartitionKey { is_leader_required: true },
        sharding_columns { partition_key: PartitionKey },
        columns {
            /// The hot partition key. Virtual objects and workflows with the same key, and services
            /// in the same scope, share a partition key.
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
            /// Actions the partition key received within the window, across all of its services and
            /// keys. At least `worker.hot-key-threshold`. Lower than the actual count if the
            /// partition had more than 1024 partition keys active within the window.
            partition_key_actions: u64 => DataType::UInt64,
            /// Start of the window.
            window_start: MillisSinceEpoch => TimestampMillisecond,
            /// End of the window.
            window_end: MillisSinceEpoch => TimestampMillisecond,
        }
    }
}
