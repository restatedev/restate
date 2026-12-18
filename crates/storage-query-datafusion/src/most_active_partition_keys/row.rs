// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_worker_api::MostActiveTargetEntry;

use super::schema::SysMostActivePartitionKeysBuilder;

#[inline]
pub(super) fn append_most_active_partition_key_row(
    builder: &mut SysMostActivePartitionKeysBuilder,
    entry: &MostActiveTargetEntry,
) {
    let mut row = builder.row();

    row.partition_key(entry.partition_key);

    if row.is_partition_id_defined() {
        row.partition_id(entry.partition_id.into());
    }
    if row.is_num_actions_defined() {
        row.num_actions(entry.partition_key_actions);
    }
    if row.is_partition_action_share_defined() {
        row.partition_action_share(entry.partition_key_action_share());
    }
    if row.is_window_start_defined() {
        row.window_start(entry.window_start.as_u64() as i64);
    }
    if row.is_window_end_defined() {
        row.window_end(entry.window_end.as_u64() as i64);
    }
}
