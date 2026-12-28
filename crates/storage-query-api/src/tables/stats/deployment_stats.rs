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
use restate_types::vqueues::{DeploymentAssignment, EffectiveStatus};
use restate_util_string::ReString;

use crate::{ShardingScheme, define_schema};

define_schema! {
    /// Current VQueue entry counts by deployment and service. An entry counts once: under the
    /// deployment it is pinned to, or, until it is pinned, under the one it has an affinity to.
    /// Combines handlers, scopes, and entry kinds; excludes entries with neither.
    deployment_stats {
        name: "sys_deployment_stats",
        sharding: ShardingScheme::ByPartitionId { is_leader_required: false },
        // Rows aggregate a partition's entries; no column identifies the partition.
        sharding_columns {},
        columns {
            /// The deployment identifier as exposed by the statistics table.
            #[starts_with]
            deployment_id: ReString => DataType::Utf8,
            /// The service name.
            #[starts_with]
            service_name: ReString => DataType::LargeUtf8,
            /// Why the entries count for the deployment: `pinned` if they are pinned to it,
            /// `affinity` if they aren't pinned yet but have an affinity to it.
            #[values(DeploymentAssignment::VALUES)]
            assignment: DeploymentAssignment => DataType::Utf8,
            /// VQueue stage, including finished entries; NULL for a stage this version doesn't know.
            #[values(Stage::VALUES)]
            stage: Stage => DataType::Utf8,
            /// The entries' effective status, as in `sys_vqueue_entry_status`:
            /// what they are doing now, which also tells their stage. NULL if this
            /// version can't tell it from their stored stage and status.
            #[values(EffectiveStatus::VALUES)]
            status: EffectiveStatus => DataType::Utf8,
            /// Partition-local contribution; the public view sums contributions.
            num_entries: u64 => DataType::UInt64,
        }
    }
}
