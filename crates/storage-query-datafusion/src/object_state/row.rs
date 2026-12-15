// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_partition_store::explicit_recovery_table::ErObjectStateKey;

use crate::object_state::schema::SysObjectStateBuilder;

#[inline]
pub(crate) fn append_object_state_row(
    builder: &mut SysObjectStateBuilder,
    key: ErObjectStateKey,
    value: &[u8],
) {
    let (partition_key, scope, service_name, service_key, state_key) = key.split();
    let mut row = builder.row();
    row.partition_key(partition_key);
    if let Some(scope) = &scope {
        row.scope(scope.as_str());
    }
    row.service_name(&service_name);
    row.service_key(&service_key);
    if row.is_key_defined()
        && let Ok(str) = std::str::from_utf8(&state_key)
    {
        row.key(str);
    }
    row.key_length(
        state_key
            .len()
            .try_into()
            .expect("key length to fit in a u64"),
    );
    if row.is_value_utf8_defined()
        && let Ok(str) = std::str::from_utf8(value)
    {
        row.value_utf8(str);
    }
    if row.is_value_defined() {
        row.value(value);
    }
    row.value_length(
        value
            .len()
            .try_into()
            .expect("value length to fit in a u64"),
    );
}
