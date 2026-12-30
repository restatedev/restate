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

use super::schema::SysMostActiveTargetsBuilder;

#[inline]
pub(super) fn append_most_active_target_row(
    builder: &mut SysMostActiveTargetsBuilder,
    entry: &MostActiveTargetEntry,
) {
    let mut row = builder.row();

    row.partition_key(entry.partition_key);

    if row.is_partition_id_defined() {
        row.partition_id(entry.partition_id.into());
    }

    if row.is_scope_defined()
        && let Some(scope) = &entry.scope
    {
        row.scope(scope.as_str());
    }
    if row.is_service_name_defined() {
        row.service_name(&entry.service_name);
    }
    if row.is_service_key_defined()
        && let Some(service_key) = &entry.service_key
    {
        row.service_key(service_key);
    }
    if row.is_num_actions_defined() {
        row.num_actions(entry.num_actions);
    }
    if row.is_partition_action_share_defined() {
        row.partition_action_share(entry.partition_action_share());
    }
    if row.is_scope_action_share_defined()
        && let Some(share) = entry.scope_action_share()
    {
        row.scope_action_share(share);
    }
    if row.is_window_start_defined() {
        row.window_start(entry.window_start.as_u64() as i64);
    }
    if row.is_window_end_defined() {
        row.window_end(entry.window_end.as_u64() as i64);
    }
}
