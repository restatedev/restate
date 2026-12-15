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

use restate_storage_api::vqueue_table::Stage;
use restate_types::vqueues::{EffectiveStatus, EntryKind};
use restate_util_string::ReString;

use crate::{ShardingScheme, define_schema};

define_schema! {
    /// Current VQueue entry counts of scoped entries by scope, limit key, service, handler, and
    /// entry kind. Unscoped entries are not counted. The scope and limit key columns match `sys_user_limits`.
    scope_stats {
        name: "sys_scope_stats",
        sharding: ShardingScheme::ByPartitionId { is_leader_required: false },
        // Rows aggregate a partition's entries; no column identifies the partition.
        sharding_columns {},
        columns {
            /// The scope of the entries.
            #[starts_with]
            scope: ReString => DataType::Utf8,
            /// The level-1 component of the entries' limit key, or NULL without a limit key.
            #[starts_with]
            l1: Option<ReString> => DataType::Utf8,
            /// The level-2 component of the entries' limit key, or NULL without one.
            #[starts_with]
            l2: Option<ReString> => DataType::Utf8,
            /// The service name.
            #[starts_with]
            service_name: ReString => DataType::LargeUtf8,
            /// The handler name, or NULL for an external state mutation (not a rollup).
            #[starts_with]
            handler: Option<ReString> => DataType::LargeUtf8,
            /// The kind of the entry or operation.
            #[values([EntryKind::Invocation, EntryKind::StateMutation])]
            kind: EntryKind => DataType::Utf8,
            /// VQueue stage: inbox, running, suspended, paused, or finished; NULL for a stage this
            /// version doesn't know.
            #[values(Stage::VALUES)]
            stage: Stage => DataType::Utf8,
            /// The entries' effective status, as in `sys_vqueue_entry_status`:
            /// what they are doing now, which also tells their stage. NULL if this
            /// version can't tell it from their stored stage and status.
            #[values(EffectiveStatus::VALUES)]
            status: EffectiveStatus => DataType::Utf8,
            /// Number of entries. Partition-local contributions are summed by the public SQL view.
            num_entries: u64 => DataType::UInt64,
        }
    }
}
