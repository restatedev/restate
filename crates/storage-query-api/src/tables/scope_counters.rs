// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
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
use restate_types::vqueues::EntryKind;
use restate_util_string::ReString;

use crate::{ShardingScheme, define_schema};

define_schema! {
    /// Counts of the scoped invocations and state mutations that entered the partitions, of
    /// those that ended, and of the invocations' journal entries and their bytes, by scope, limit
    /// key, service, handler and entry kind. Unscoped entries
    /// are not counted. The counts never decrease: rates follow from the difference between two
    /// reads. Counting starts when a partition enables the `scope-counters` feature; entries that
    /// were already in the partition then end without having been counted as admitted. The scope
    /// and limit key columns match `sys_scope_stats`.
    scope_counters {
        name: "sys_scope_counters",
        sharding: ShardingScheme::ByPartitionKey { is_leader_required: true },
        // A scope's entries are under its hash.
        sharding_columns { partition_key: PartitionKey, scope: Scope },
        columns {
            /// Internal column that is used for partitioning. Can be ignored.
            partition_key: PartitionKey => DataType::UInt64,
            /// The scope of the entries.
            scope: ReString => DataType::Utf8,
            /// The level-1 component of the entries' limit key, or NULL without a limit key.
            l1: Option<ReString> => DataType::Utf8,
            /// The level-2 component of the entries' limit key, or NULL without one.
            l2: Option<ReString> => DataType::Utf8,
            /// The service name.
            service_name: ReString => DataType::LargeUtf8,
            /// The handler name, or NULL for an external state mutation.
            handler: Option<ReString> => DataType::LargeUtf8,
            /// The kind of the entries.
            #[values([EntryKind::Invocation, EntryKind::StateMutation])]
            kind: EntryKind => DataType::Utf8,
            /// Entries that entered the partition: an invocation once, when it is accepted, even if
            /// it is scheduled for later; running again after a suspension, a retry or a pause is
            /// not counted again.
            num_admitted_total: u64 => DataType::UInt64,
            /// Entries that ended successfully.
            num_succeeded_total: u64 => DataType::UInt64,
            /// Entries that ended with a failure.
            num_failed_total: u64 => DataType::UInt64,
            /// Entries that were killed.
            num_killed_total: u64 => DataType::UInt64,
            /// Entries that were cancelled.
            num_cancelled_total: u64 => DataType::UInt64,
            /// Journal entries of the invocations, as counted in
            /// `restate_usage_leader_journal_entry_count_total`, also while they are running.
            /// Zero for state mutations.
            num_journal_entries_total: u64 => DataType::UInt64,
            /// Bytes of the invocations' journal entries, as counted in
            /// `restate_usage_leader_journal_entry_bytes_total`.
            journal_entry_bytes_total: u64 => DataType::UInt64,
        }
    }
}
