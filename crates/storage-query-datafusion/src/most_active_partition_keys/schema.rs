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

define_sort_order!(sys_most_active_partition_keys(partition_key));

define_table!(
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
    sys_most_active_partition_keys(
    /// The partition key. Virtual objects and workflows with the same key, and services in the
    /// same scope, share a partition key.
    partition_key: DataType::UInt64,

    /// The partition the partition key belongs to.
    partition_id: DataType::UInt32,

    /// Actions the partition key received within the window, across all of its services and
    /// keys. Approximate, see the table description.
    num_actions: DataType::UInt64,

    /// The share of the partition's actions within the window that the partition key received,
    /// from 0 to 1, rounded down to 4 decimal places. Approximate, see the table description.
    partition_action_share: DataType::Float64,

    /// Start of the window.
    window_start: TimestampMillisecond,

    /// End of the window.
    window_end: TimestampMillisecond,
));
