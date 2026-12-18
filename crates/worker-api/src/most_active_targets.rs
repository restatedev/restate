// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_types::identifiers::{PartitionId, PartitionKey};
use restate_types::time::MillisSinceEpoch;
use restate_util_string::ReString;

/// A service and key behind one of the partition keys with the most actions in the last completed
/// window of its partition's leader, exposed by the `sys_most_active_targets` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MostActiveTargetEntry {
    pub partition_id: PartitionId,
    pub partition_key: PartitionKey,
    /// Actions the partition key received within the window, across all of its services and keys.
    pub partition_key_actions: u64,
    /// Actions the partition received within the window, across all of its partition keys.
    pub partition_actions: u64,
    pub scope: Option<ReString>,
    pub service_name: ReString,
    /// The key of the virtual object or the workflow ID. `None` for regular services.
    pub service_key: Option<ReString>,
    /// Actions this service and key received within the window.
    pub num_actions: u64,
    /// Actions the scope of this service and key received within the window, at least as many as
    /// it actually received. `None` for unscoped services.
    pub scope_actions: Option<u64>,
    pub window_start: MillisSinceEpoch,
    pub window_end: MillisSinceEpoch,
}

impl MostActiveTargetEntry {
    /// The share of the partition's actions that this service and key received, from 0 to 1.
    pub fn partition_action_share(&self) -> f64 {
        share(self.num_actions, self.partition_actions)
    }

    /// The share of the partition's actions that the partition key received, from 0 to 1.
    pub fn partition_key_action_share(&self) -> f64 {
        share(self.partition_key_actions, self.partition_actions)
    }

    /// The share of its scope's actions that this service and key received, from 0 to 1. `None`
    /// for unscoped services.
    pub fn scope_action_share(&self) -> Option<f64> {
        self.scope_actions
            .map(|scope_actions| share(self.num_actions, scope_actions))
    }
}

/// The share of `total` that `actions` are, rounded down to 4 decimal places.
fn share(actions: u64, total: u64) -> f64 {
    const SCALE: u64 = 10_000;
    let scaled = u128::from(actions) * u128::from(SCALE) / u128::from(total.max(1));
    scaled as f64 / SCALE as f64
}
