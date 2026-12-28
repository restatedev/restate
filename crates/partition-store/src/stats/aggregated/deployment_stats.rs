// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::ops::ControlFlow;

use restate_storage_api::vqueue_table::{Stage, Status};
use restate_storage_query_api::schema::{RecordProgress, row_written};
use restate_storage_query_api::selection::Selection;
use restate_storage_query_api::tables::stats::deployment_stats::{
    DeploymentStats as DeploymentStatsSchema, DeploymentStatsRow,
};
use restate_storage_query_api::{LogicalSchema, PreparedRead, RowSink, SchemaBinding, Table};
use restate_types::vqueues::EffectiveStatus;

use crate::keys::codecs::{DeploymentAssignmentCodec, ServiceNameCodec, StringCodec};
use crate::stats::macros::define_aggregated_stat;
use crate::{Result, break_on_err};

use super::StageStatusGauge;
use super::binding::{self, GaugeRow};

define_aggregated_stat!(
    /// Key for current entry counts grouped by deployment, service, and assignment.
    ///
    /// The payload orders `deployment_id -> service_name -> assignment` within each
    /// physical partition. Values combine handlers, scopes, and entry kinds into
    /// sparse stage/status counters. An entry contributes once: as `pinned` under the
    /// deployment it is pinned to, or, while unpinned, as `affinity` under the
    /// deployment it has an affinity to. Entries with neither do not contribute.
    /// Pinning and repinning move the contribution even when the entry's
    /// stage/status is unchanged.
    table: DeploymentStats,
    definition: "deployment_stats/2",
    // v1.8.2 shipped `deployment_stats/1`. The version can't be newer than the
    // binary's, so raise this one when the workspace version is next bumped.
    introduced: (1, 8, 2),
    schema: DeploymentStatsSchema,
    value: StageStatusGauge,
    key: DeploymentStatsKey(
        deployment_id: StringCodec => str,
        service_name: ServiceNameCodec => str,
        assignment: DeploymentAssignmentCodec,
    ),
    orders: &[&[
        restate_storage_query_api::ordering::OrderTerm::Column("deployment_id"),
        restate_storage_query_api::ordering::OrderTerm::Column("service_name"),
    ]],
);

pub enum DeploymentStatsBinding {}

impl SchemaBinding for DeploymentStatsBinding {
    type Schema = DeploymentStatsSchema;
    type Table = DeploymentStats;
    type Materializer = super::GaugeMaterializer<DeploymentStatsRow>;

    fn materialize_next(
        (key, payload): <Self::Table as Table>::Record<'_>,
        state: &mut Self::Materializer,
        emit: &mut impl RowSink<Self::Schema>,
    ) -> Result<RecordProgress> {
        let Some(GaugeRow {
            row,
            stage,
            status,
            count,
            last,
        }) = state.next(|| {
            let Some(counts) = binding::decode::<Self::Table>(payload)? else {
                return Ok(None);
            };
            let key = key.decode_all()?;
            Ok(Some((
                DeploymentStatsRow {
                    deployment_id: key.deployment_id,
                    service_name: key.service_name.into(),
                    assignment: key.assignment,
                    stage: Stage::Unknown,
                    status: EffectiveStatus::new(Stage::Unknown, Status::Unknown),
                    num_entries: 0,
                },
                counts,
            )))
        })?
        else {
            return Ok(RecordProgress::Done);
        };
        row.stage = stage;
        row.status = status;
        row.num_entries = count;
        row_written(emit.append(row))?;
        Ok(if last {
            RecordProgress::Done
        } else {
            RecordProgress::More
        })
    }

    fn prepare(selection: &Selection<Self::Schema>) -> Result<PreparedRead<Self::Table>> {
        binding::prepare::<Self::Table, Self::Schema>(selection)
    }

    fn materialize(
        (key, payload): <Self::Table as Table>::Record<'_>,
        emit: &mut impl for<'a> FnMut(
            <Self::Schema as LogicalSchema>::Row<'a>,
        ) -> ControlFlow<Result<()>>,
    ) -> ControlFlow<Result<()>> {
        let Some(counts) = break_on_err(binding::decode::<Self::Table>(payload))? else {
            return ControlFlow::Continue(());
        };
        let key = break_on_err(key.decode_all())?;
        let mut row = DeploymentStatsRow {
            deployment_id: key.deployment_id,
            service_name: key.service_name.into(),
            assignment: key.assignment,
            stage: Stage::Unknown,
            status: EffectiveStatus::new(Stage::Unknown, Status::Unknown),
            num_entries: 0,
        };
        for (stage, status, num_entries) in binding::effective_counts(counts) {
            row.stage = stage;
            row.status = status;
            row.num_entries = num_entries;
            emit(&row)?;
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use restate_types::sharding::PartitionId;
    use restate_types::vqueues::DeploymentAssignment;

    use crate::keys::header::IndexScope;
    use crate::stats::Stat;

    use super::*;

    #[test]
    fn generated_prefixes_match_complete_key_field_boundaries() {
        let partition_id = IndexScope {
            partition: PartitionId::from(8),
            index: 64,
        };
        let mut key = Vec::new();
        DeploymentStats::encode_key(
            partition_id,
            DeploymentStatsKey::borrowed("dp_1", "alpha", DeploymentAssignment::Pinned),
            &mut key,
        );

        let mut prefix = Vec::new();
        for fields in 0..=3 {
            prefix.clear();
            let builder = DeploymentStatsKey::prefix(partition_id, &mut prefix);
            match fields {
                0 => {}
                1 => {
                    builder.deployment_id("dp_1");
                }
                2 => {
                    builder.deployment_id("dp_1").service_name("alpha");
                }
                _ => {
                    builder
                        .deployment_id("dp_1")
                        .service_name("alpha")
                        .assignment(DeploymentAssignment::Pinned);
                }
            }
            assert!(key.starts_with(&prefix));
        }
        assert_eq!(prefix, key);
    }
}
