// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::table_macro::*;

use datafusion::arrow::datatypes::DataType;

define_sort_order!(sys_most_active_targets(partition_key));

define_table!(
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
    sys_most_active_targets(
    /// The partition key. Virtual objects and workflows with the same key, and services in the
    /// same scope, share a partition key.
    partition_key: DataType::UInt64,

    /// The partition the partition key belongs to.
    partition_id: DataType::UInt32,

    /// The scope of the service, if scoped. NULL for unscoped services.
    scope: DataType::LargeUtf8,

    /// The name of the service.
    service_name: DataType::LargeUtf8,

    /// The key of the virtual object or the workflow ID. NULL for regular services.
    service_key: DataType::LargeUtf8,

    /// Actions this service and key received within the window. Approximate, see the table
    /// description.
    num_actions: DataType::UInt64,

    /// The share of the partition's actions within the window that this service and key received,
    /// from 0 to 1. Approximate, see the table description.
    partition_action_share: DataType::Float64,

    /// The share of the partition's actions within the window that the partition key received,
    /// across all of its services and keys, from 0 to 1. The same for every row of a partition key,
    /// and possibly more than the sum of their `partition_action_share`, as up to 4 of its services
    /// and keys are shown. Approximate, see the table description.
    partition_key_action_share: DataType::Float64,

    /// Start of the window.
    window_start: TimestampMillisecond,

    /// End of the window.
    window_end: TimestampMillisecond,
));
