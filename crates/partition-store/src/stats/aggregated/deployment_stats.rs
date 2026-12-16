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

use bytes::Bytes;

use restate_storage_api::StorageError;
use restate_storage_api::vqueue_table::{Stage, Status};
use restate_storage_query_api::schema::{RecordProgress, row_written};
use restate_storage_query_api::selection::Selection;
use restate_storage_query_api::tables::stats::deployment_stats::{
    DeploymentStats as DeploymentStatsSchema, DeploymentStatsRow,
};
use restate_storage_query_api::{LogicalSchema, PreparedRead, RowSink, SchemaBinding, Table};
use restate_types::vqueues::EffectiveStatus;

use crate::keys::codecs::{ServiceNameCodec, StringCodec};
use crate::keys::header::IndexScope;
use crate::keys::{KeyDecoder, KeyKind};
use crate::registry::IndexKind;
use crate::scan::PhysicalScan;
use crate::stats::macros::define_aggregated_stat;
use crate::stats::{HEADER_LENGTH, Stat};
use crate::{ReadSnapshot, Result, break_on_err};

use super::StageStatusGauge;
use super::binding::{self, GaugeRow};

define_aggregated_stat!(
    /// Key for current entry counts grouped by pinned deployment and service.
    ///
    /// The payload orders `deployment_id -> service_name` within each physical
    /// partition. Values combine handlers, scopes, and entry kinds into sparse
    /// stage/status counters. Unpinned entries do not contribute; repinning moves
    /// the contribution even when the entry's stage/status is unchanged.
    table: DeploymentStats,
    definition: "deployment_stats/1",
    introduced: (1, 8, 2),
    schema: DeploymentStatsSchema,
    value: StageStatusGauge,
    key: DeploymentStatsKey(
        deployment_id: StringCodec => str,
        service_name: ServiceNameCodec => str,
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

/// The most `deployment_stats/1` keys a read checks for one deployment, one
/// per service with entries pinned to it. A deployment usually has a few
/// services; for one with more, the read stops at the key past this many and
/// opens every lane, as an unchecked read does.
pub(crate) const MAX_CHECKED_COUNT_KEYS: u64 = 64;

/// The longest deployment ID whose counts a read checks. Deployment IDs have
/// 26 bytes, so a longer value names no deployment; it is not copied into a
/// key prefix.
const MAX_CHECKED_DEPLOYMENT_BYTES: usize = 64;

/// What a check of a deployment's counts on a snapshot proved
/// ([`ReadSnapshot::pinned_pairs`]).
#[derive(Debug)]
pub(crate) enum PinnedPairs {
    /// Not checked: the snapshot's `deployment_stats/1` isn't Complete, or the
    /// value is too long to be a deployment ID.
    Unchecked,
    /// The deployment has more than [`MAX_CHECKED_COUNT_KEYS`] keys: nothing
    /// is proved, not even by the keys read.
    TooMany,
    /// The stage and status pairs that count some of its entries: no entry
    /// pinned to it is in any other pair.
    Pairs(Vec<(Stage, Status)>),
}

impl ReadSnapshot {
    /// The pairs in which this snapshot counts an entry pinned to
    /// `deployment`. The counts are written with the entries and read in this
    /// snapshot, so a pair they leave out holds none of its entries here.
    /// `keys` counts the keys read, those of a check that fails or reads too
    /// many included. The pairs are at most the distinct stage and status
    /// pairs, and the prefix at most a key header and the deployment's
    /// encoding: 9 bytes per 8, so 72 for `MAX_CHECKED_DEPLOYMENT_BYTES`.
    pub(crate) fn pinned_pairs(&self, deployment: &str, keys: &mut u64) -> Result<PinnedPairs> {
        if deployment.len() > MAX_CHECKED_DEPLOYMENT_BYTES {
            return Ok(PinnedPairs::Unchecked);
        }
        let Ok(index) = self.complete_index(DeploymentStats::DEFINITION, IndexKind::Aggregate)
        else {
            return Ok(PinnedPairs::Unchecked);
        };
        let mut prefix = Vec::new();
        DeploymentStatsKey::prefix(
            IndexScope {
                partition: self.partition_id(),
                index,
            },
            &mut prefix,
        )
        .deployment_id(deployment);
        let mut cursor =
            self.physical_cursor(PhysicalScan::Prefix(KeyKind::Stats, Bytes::from(prefix)))?;
        let mut pairs = Vec::new();
        while let Some((key, value)) = cursor.peek()? {
            *keys += 1;
            if *keys > MAX_CHECKED_COUNT_KEYS {
                return Ok(PinnedPairs::TooMany);
            }
            let payload = key
                .get(HEADER_LENGTH..)
                .ok_or(StorageError::DataIntegrityError)?;
            let key = KeyDecoder::<DeploymentStatsKey>::from_payload(payload).decode_all()?;
            if key.deployment_id == deployment
                && let Some(counts) = binding::decode::<DeploymentStats>(value)?
            {
                for (bucket, count) in counts {
                    let pair = (bucket.stage, bucket.status);
                    if count > 0 && !pairs.contains(&pair) {
                        pairs.push(pair);
                    }
                }
            }
            cursor.advance()?;
        }
        Ok(PinnedPairs::Pairs(pairs))
    }
}

#[cfg(test)]
mod tests {
    use restate_types::sharding::PartitionId;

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
            DeploymentStatsKey::borrowed("dp_1", "alpha"),
            &mut key,
        );

        let mut prefix = Vec::new();
        for fields in 0..=2 {
            prefix.clear();
            let builder = DeploymentStatsKey::prefix(partition_id, &mut prefix);
            match fields {
                0 => {}
                1 => {
                    builder.deployment_id("dp_1");
                }
                _ => {
                    builder.deployment_id("dp_1").service_name("alpha");
                }
            }
            assert!(key.starts_with(&prefix));
        }
        assert_eq!(prefix, key);
    }
}
