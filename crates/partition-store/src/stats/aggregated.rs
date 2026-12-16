// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Aggregations: how a statistic's counters are updated without reading them.
//!
//! # Concepts
//!
//! - **Counter** and **bucket**: a statistic's value is one unsigned counter
//!   ([`Gauge`]) or a sparse set of them keyed by a bucket, such as a stage and
//!   status pair ([`BucketedGauge`]; `bucketed_gauge` has the byte format and a
//!   traced example).
//! - **Merge operand**: a write does not read a counter to update it. It hands
//!   RocksDB a signed delta, `+1` on the new bucket and `-1` on the old one, and
//!   RocksDB adds it to the stored value later, when the key is read or compacted.
//! - **Full merge**: RocksDB applying the pending operands to the stored value,
//!   or to zero when the key is absent. **Partial merge**: RocksDB combining
//!   operands with each other first. Its result must behave exactly like the
//!   original operands in the later full merge, which is why partial totals are
//!   never clamped.
//! - **Zero is absent**: a counter at zero means the same as a missing key.
//!   Readers skip such values ([`Aggregate::should_filter`]) and the compaction
//!   filter drops them ([`Aggregate::should_filter_value`]).
//!
//! An [`Aggregate`] implementation fixes all of this for one kind of statistic;
//! [`AggregatedStatsMut`] is how a transaction records its deltas.

mod binding;
mod bucketed_gauge;
mod deployment_stats;
mod gauge;
#[cfg(test)]
mod logical_scan_tests;
mod scope_stats;
mod service_stats;
mod virtual_object_stats;

#[cfg(any(test, feature = "test-util"))]
pub mod test_util;

pub(crate) mod backfill;

/// Registers the status gauges as Complete, for tests that write every entry
/// afterwards and therefore need no backfill.
#[cfg(test)]
pub(crate) async fn complete_gauges(store: &mut crate::PartitionStore) {
    use restate_storage_api::Transaction;

    use crate::registry::{INDEX_DEFINITIONS, IndexKind, PublishedRegistry, Registry};
    use crate::walk::Walks;

    let mut registry = Registry::default();
    for definition in crate::vqueue_table::STATUS_GAUGES.definitions {
        let id = registry
            .register(definition.name, IndexKind::Aggregate)
            .unwrap();
        registry.set_complete(id).unwrap();
    }
    // Snapshot reads resolve the Complete index from the persisted registry.
    let partition_id = store.partition_id();
    let mut tx = store.transaction();
    crate::registry::records::RecordSink::put(
        &mut tx,
        &crate::registry::records::RecordKey::registry(partition_id),
        &registry,
    )
    .unwrap();
    tx.commit().await.unwrap();
    drop(tx);
    store.set_published_registry(PublishedRegistry::new(
        &registry,
        &Walks::default(),
        INDEX_DEFINITIONS,
    ));
}

/// The Complete index of statistic `S` in `store`.
#[cfg(test)]
pub(crate) fn complete_index_scope<S: Stat>(store: &crate::PartitionStore) -> IndexScope {
    IndexScope {
        partition: store.partition_id(),
        index: store
            .published_registry()
            .complete_index(S::DEFINITION, crate::registry::IndexKind::Aggregate)
            .unwrap(),
    }
}

// Re-exports
pub use binding::GaugeMaterializer;
pub use bucketed_gauge::{
    BucketedGauge, StageCounts, StageGauge, StageStatus, StageStatusCounts, StageStatusGauge,
};

pub(crate) use deployment_stats::PinnedPairs;
pub use deployment_stats::{DeploymentStats, DeploymentStatsBinding, DeploymentStatsKey};
pub use gauge::{Gauge, GaugeOp};
pub use scope_stats::{ScopeStats, ScopeStatsBinding, ScopeStatsKey};
pub use service_stats::{ServiceStats, ServiceStatsBinding, ServiceStatsKey};
pub use virtual_object_stats::{
    VirtualObjectStats, VirtualObjectStatsBinding, VirtualObjectStatsKey,
};

use tracing::error;

use crate::keys::KeyKind;
use crate::keys::header::IndexScope;
use crate::{PartitionStoreTransaction, StorageRead};

use super::{EncodeStatKey, Stat, StatKind, StatMergeValueCodec, StatValueCodec};

/// A statistic updated through an aggregation implementation.
pub trait AggregatedStat: Stat {
    type Aggregation: Aggregate<Output = Self::Value>;
}

/// The persisted kind, value types, and merge behavior of an aggregation implementation.
pub trait Aggregate {
    const STAT_KIND: StatKind;
    /// `Default` is the identity used for an absent key, including a compacted zero.
    type Output: Default + StatValueCodec;
    type MergeOperand: StatMergeValueCodec;

    /// Applies all operands and validates the final stored value. Intermediate
    /// signed totals may be negative or exceed the stored value's range; do not
    /// clamp them, as that would make the result depend on operand grouping.
    fn aggregate_full(
        existing_val: Self::Output,
        operands: impl Iterator<Item = crate::Result<Self::MergeOperand>>,
    ) -> anyhow::Result<Self::Output>;

    /// Combines operands without a stored base. `Ok(None)` declines the optional
    /// merge, for example when the net delta cannot fit in one operand. An empty
    /// but successful operand represents cancellation, not a declined merge.
    /// Malformed operands return an error.
    fn aggregate_partial(
        _operands: impl Iterator<Item = crate::Result<Self::MergeOperand>>,
    ) -> anyhow::Result<Option<Self::MergeOperand>>;

    /// Whether a stored value is the identity and can be removed by compaction.
    /// Malformed values must be retained. This must not be applied to merge operands.
    fn should_filter_value(value_payload: &[u8]) -> bool;

    /// Whether a decoded stored value should be omitted from query results.
    fn should_filter(value: &Self::Output) -> bool;
}

/// Records a transaction's deltas to the counters of one registered index: each
/// call appends a merge operand to a key; nothing is read.
pub(crate) struct AggregatedStatsMut<'a, 'b> {
    storage: &'a mut PartitionStoreTransaction<'b>,
    id: u32,
}

impl<'a, 'b> AggregatedStatsMut<'a, 'b> {
    pub fn new(storage: &'a mut PartitionStoreTransaction<'b>, id: u32) -> Self {
        Self { storage, id }
    }

    pub fn increment_stage_status<S, K>(&mut self, key: K, bucket: StageStatus)
    where
        S: AggregatedStat<Aggregation = StageStatusGauge>,
        K: EncodeStatKey<S>,
    {
        self.merge::<S, _>(key, StageStatusGauge::increment(bucket));
    }

    pub fn decrement_stage_status<S, K>(&mut self, key: K, bucket: StageStatus)
    where
        S: AggregatedStat<Aggregation = StageStatusGauge>,
        K: EncodeStatKey<S>,
    {
        self.merge::<S, _>(key, StageStatusGauge::decrement(bucket));
    }

    pub fn transition_stage_status<S, K>(
        &mut self,
        key: K,
        old_bucket: StageStatus,
        new_bucket: StageStatus,
    ) where
        S: AggregatedStat<Aggregation = StageStatusGauge>,
        K: EncodeStatKey<S>,
    {
        self.merge::<S, _>(key, StageStatusGauge::transition(old_bucket, new_bucket));
    }

    fn merge<S: AggregatedStat, K: EncodeStatKey<S>>(&mut self, key: K, operand: impl AsRef<[u8]>) {
        let key = {
            let scope = IndexScope {
                partition: self.storage.partition_id(),
                index: self.id,
            };
            let key_buf = self
                .storage
                .cleared_key_buffer_mut(S::encoded_key_len(&key));
            S::encode_key(scope, key, key_buf);
            key_buf.split()
        };

        self.storage.raw_merge_cf(KeyKind::Stats, key, operand);
    }
}

pub(super) fn partial_merge<'a>(
    stat_kind: StatKind,
    operands: impl IntoIterator<Item = &'a [u8]>,
) -> Option<Vec<u8>> {
    let result = match stat_kind {
        StatKind::AggregatedGauge => partial_merge_aggregator::<Gauge>(operands),
        StatKind::StageBucketedGauge => partial_merge_aggregator::<StageGauge>(operands),
        StatKind::StageStatusBucketedGauge => {
            partial_merge_aggregator::<StageStatusGauge>(operands)
        }
    };

    match result {
        Ok(value) => value,
        Err(err) => {
            error!(
                ?err,
                ?stat_kind,
                "failed to partial merge aggregated statistic"
            );
            None
        }
    }
}

pub(super) fn full_merge<'a>(
    stat_kind: StatKind,
    existing_val: Option<&[u8]>,
    operands: impl IntoIterator<Item = &'a [u8]>,
) -> Option<Vec<u8>> {
    let result = match stat_kind {
        StatKind::AggregatedGauge => full_merge_aggregator::<Gauge>(existing_val, operands),
        StatKind::StageBucketedGauge => full_merge_aggregator::<StageGauge>(existing_val, operands),
        StatKind::StageStatusBucketedGauge => {
            full_merge_aggregator::<StageStatusGauge>(existing_val, operands)
        }
    };

    match result {
        Ok(value) => Some(value),
        Err(err) => {
            error!(
                ?err,
                ?stat_kind,
                "failed to full merge aggregated statistic"
            );
            None
        }
    }
}

fn full_merge_aggregator<'a, A: Aggregate>(
    existing_val: Option<&[u8]>,
    operands: impl IntoIterator<Item = &'a [u8]>,
) -> anyhow::Result<Vec<u8>> {
    let existing_val = existing_val
        .map(A::Output::deserialize_from)
        .transpose()?
        .unwrap_or_default();
    let operands = operands.into_iter().map(A::MergeOperand::deserialize_from);
    let value = A::aggregate_full(existing_val, operands)?;

    let mut result = Vec::with_capacity(value.serialized_len());
    value.serialize_to(&mut result);
    Ok(result)
}

fn partial_merge_aggregator<'a, A: Aggregate>(
    operands: impl IntoIterator<Item = &'a [u8]>,
) -> anyhow::Result<Option<Vec<u8>>> {
    let operands = operands.into_iter().map(A::MergeOperand::deserialize_from);
    let Some(operand) = A::aggregate_partial(operands)? else {
        return Ok(None);
    };

    let mut result = Vec::with_capacity(operand.serialized_len());
    operand.serialize_to(&mut result);
    Ok(Some(result))
}
