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
use restate_types::identifiers::{BaseEntryId, CanonicalEntryId, PartitionKey};
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::{EffectiveStatus, EntryKind, VQueueId};
use restate_util_string::ReString;

use crate::selection::domain::Domain;
use crate::{ShardingScheme, define_schema};

define_schema! {
    /// Status of every vqueue entry.
    ///
    /// One row per entry (an invocation or a state mutation), with its stage, its attempts and how long it was blocked on each resource.
    vqueue_entry_status {
        name: "sys_vqueue_entry_status",
        sharding: ShardingScheme::ByPartitionKey { is_leader_required: false },
        sharding_columns {
            partition_key: PartitionKey,
            entry_id: BaseEntryId,
            vqueue_id: VQueueId,
            canonical_id: CanonicalEntryId,
            // A scoped entry's partition key is its scope's hash.
            scope: Scope,
        },
        // An unscoped entry with a key, a keyed invocation's or a state mutation's,
        // is keyed by that key. That rule is conditional on a NULL scope, so it
        // prunes shards but is not a sharding column.
        shard_keys: |domains: VqueueEntryStatusDomains| {
            super::state::partition_keys(
                Domain::all(),
                domains.scope,
                domains.target_service_key.try_map_values(Clone::clone),
            )
        },
        primary_key: entry_id,
        columns {
            /// Internal column that is used for partitioning. Can be ignored.
            partition_key: PartitionKey => DataType::UInt64,
            /// Resource identifier of the entry: an invocation ID or a state mutation
            /// ID, without its sequence number. Use `canonical_id` to distinguish
            /// incarnations of the same resource.
            // The same Arrow type as `sys_invocation_status.id`, so a join of the
            // two can narrow one side's scan to the other's keys.
            entry_id: BaseEntryId => DataType::Utf8,
            /// The VQueue Identifier (vq_...).
            vqueue_id: VQueueId => DataType::Utf8,
            /// The stage this entry currently belongs to. Choices are 'inbox', 'running', 'paused',
            /// 'suspended', and 'finished'; NULL for a stage this version doesn't know.
            #[values(Stage::VALUES)]
            #[starts_with]
            stage: Stage => DataType::Utf8,
            /// What the entry is doing now, its effective status, which also tells
            /// its stage. In the inbox: `new`, `scheduled`, `backing-off`, `ready`
            /// or `yielded`; then `running`, `suspended` or `paused`; once
            /// finished, its outcome: `succeeded`, `failed`, `killed` or
            /// `cancelled`. NULL if this version can't tell from the stored stage
            /// and status what the entry is doing; no status name selects such an
            /// entry.
            ///
            /// Until v1.8.2, this showed the stored status, which can be
            /// `started` and doesn't tell the stage.
            #[values(EffectiveStatus::VALUES)]
            status: EffectiveStatus => DataType::Utf8,
            /// Whether this entry currently holds a lock.
            has_lock: bool => DataType::Boolean,
            /// The next timestamp at which this entry is scheduled for the next transition.
            next_at: MillisSinceEpoch => TimestampMillisecond,
            /// Sequence number encoded in the entry ordering key.
            sequence_number: u64 => DataType::UInt64,
            /// Entry kind (`invocation` or `state-mutation`); NULL for a kind this version
            /// doesn't know.
            #[values(EntryKind::VALUES)]
            entry_kind: EntryKind => DataType::Utf8,
            /// Creation timestamp of the entry.
            created_at: MillisSinceEpoch => TimestampMillisecond,
            /// Timestamp of the latest stage transition.
            transitioned_at: MillisSinceEpoch => TimestampMillisecond,
            /// Number of times this entry has been moved to the run queue.
            num_attempts: u32 => DataType::UInt32,
            /// Number of times this entry has yielded execution due to transient errors.
            num_errors: u32 => DataType::UInt32,
            /// Number of times this entry has been moved to the paused stage.
            num_pauses: u32 => DataType::UInt32,
            /// Number of times this entry has been moved to the suspended stage.
            num_suspensions: u32 => DataType::UInt32,
            /// Number of times this entry has yielded execution.
            num_yields: u32 => DataType::UInt32,
            /// Timestamp of the first attempt to run this entry.
            first_attempt_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// Timestamp of the latest attempt to run this entry.
            latest_attempt_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// The realistic earliest time at which this entry can run its first attempt.
            first_runnable_at: MillisSinceEpoch => TimestampMillisecond,
            /// If set, the entry's pinned deployment identifier.
            deployment: Option<ReString> => DataType::Utf8,
            /// If set, the deployment the entry has an affinity to: its invocation asked to
            /// run there and isn't pinned to a deployment yet. NULL once pinned, when
            /// `deployment` is set instead. Since v1.8.3.
            affinity_deployment: Option<ReString> => DataType::Utf8,
            /// If set, the amount of memory in bytes the invocation seems to require on the invoker side.
            needed_memory: Option<u64> => DataType::UInt64,
            /// Number of retry attempts recorded in the entry metadata.
            retry_attempts: u32 => DataType::UInt32,
            /// Number of retries since the latest stored command.
            retry_count_since_last_stored_command: u32 => DataType::UInt32,
            /// Time the latest attempt spent waiting on global invoker capacity.
            latest_attempt_blocked_on_invoker_concurrency: i64 => DataType::Duration,
            /// Time the latest attempt spent blocked on user-defined per-vqueue throttling rules.
            latest_attempt_blocked_on_throttling_rules: i64 => DataType::Duration,
            /// Time the latest attempt spent blocked on node-level invoker throttling.
            latest_attempt_blocked_on_invoker_throttling: i64 => DataType::Duration,
            /// Time the latest attempt spent waiting on the invoker memory pool.
            latest_attempt_blocked_on_invoker_memory: i64 => DataType::Duration,
            /// Time the latest attempt spent waiting on user-defined concurrency limits.
            latest_attempt_blocked_on_concurrency_rules: i64 => DataType::Duration,
            /// Time the latest attempt spent waiting to acquire a virtual object lock.
            latest_attempt_blocked_on_lock: i64 => DataType::Duration,
            /// Time the latest attempt spent blocked on deployment concurrency capacity.
            latest_attempt_blocked_on_deployment_concurrency: i64 => DataType::Duration,
            /// Total time spent waiting on global invoker capacity across all attempts.
            total_blocked_on_invoker_concurrency: i64 => DataType::Duration,
            /// Total time spent blocked on user-defined per-vqueue throttling rules across all attempts.
            total_blocked_on_throttling_rules: i64 => DataType::Duration,
            /// Total time spent blocked on node-level invoker throttling across all attempts.
            total_blocked_on_invoker_throttling: i64 => DataType::Duration,
            /// Total time spent waiting on the invoker memory pool across all attempts.
            total_blocked_on_invoker_memory: i64 => DataType::Duration,
            /// Total time spent waiting on user-defined concurrency limits across all attempts.
            total_blocked_on_concurrency_rules: i64 => DataType::Duration,
            /// Total time spent waiting to acquire a virtual object lock across all attempts.
            total_blocked_on_lock: i64 => DataType::Duration,
            /// Total time spent blocked on deployment concurrency capacity across all attempts.
            total_blocked_on_deployment_concurrency: i64 => DataType::Duration,
            /// Canonical identifier of the entry: its resource ID followed by `_` and
            /// its sequence number.
            canonical_id: CanonicalEntryId => DataType::Utf8,
            /// The service the entry targets: the invoked service for an invocation,
            /// the virtual object whose state a state mutation changes. As
            /// `target_service_name` in `sys_invocation_status`. Since v1.8.2.
            target_service_name: ReString => DataType::LargeUtf8,
            /// The handler the entry invokes, for an invocation; NULL for a state
            /// mutation, which invokes none. Since v1.8.2.
            target_handler_name: Option<ReString> => DataType::LargeUtf8,
            /// The scope of the entry's target: an invocation's scope, or the scope of
            /// the virtual object a state mutation changes; NULL when unscoped. Since
            /// v1.8.2.
            scope: Option<ReString> => DataType::Utf8,
            /// The key of the virtual object or the workflow ID. Null for regular
            /// services. A state mutation shows the key of the virtual object whose
            /// state it changes. As `target_service_key` in `sys_invocation_status`.
            /// Since v1.8.2.
            target_service_key: Option<ReString> => DataType::LargeUtf8,
            /// The name of the caller service, if a service invoked the entry's
            /// invocation; NULL otherwise, and for a state mutation. As
            /// `invoked_by_service_name` in `sys_invocation_status`. Since v1.8.2.
            invoked_by_service_name: Option<ReString> => DataType::LargeUtf8,
            /// The limit key that was used for the entry's invocation. NULL if no
            /// limit key was set, and for a state mutation. As `limit_key` in
            /// `sys_invocation_status`. Since v1.8.2.
            limit_key: Option<ReString> => DataType::Utf8,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{IsNullExpr, binary, col, lit};
    use datafusion::physical_plan::PhysicalExpr;

    use restate_types::identifiers::partitioner::HashPartitioner;

    use crate::LogicalSchema;
    use crate::schema::sharding::PartitionKeySharding;
    use crate::tables::invocation_status::InvocationStatus;

    use super::*;

    /// The partitions a query with these conditions reads, `None` for every one:
    /// an equality on each column, or `IS NULL` for `None`.
    fn shard_keys<S: LogicalSchema<Sharding = PartitionKeySharding>>(
        conditions: &[(&str, Option<&str>)],
    ) -> Option<Vec<PartitionKey>> {
        let schema = S::arrow_schema();
        let filters: Vec<Arc<dyn PhysicalExpr>> = conditions
            .iter()
            .map(|(column, value)| {
                let column = col(column, &schema).unwrap();
                match value {
                    Some(value) => binary(column, Operator::Eq, lit(*value), &schema).unwrap(),
                    None => Arc::new(IsNullExpr::new(column)),
                }
            })
            .collect();
        S::candidate_shard_keys(&filters).unwrap().into_values()
    }

    #[test]
    fn entries_are_routed_like_their_invocations() {
        let hash = HashPartitioner::compute_partition_key;
        for (conditions, expected) in [
            (&[("scope", Some("tenant"))][..], Some(vec![hash("tenant")])),
            (
                &[("scope", None), ("target_service_key", Some("alice"))],
                Some(vec![hash("alice")]),
            ),
            // A scoped entry of that key is in its scope's partition, any of them.
            (&[("target_service_key", Some("alice"))], None),
            // An unscoped entry without a key is anywhere.
            (&[("scope", None)], None),
        ] {
            assert_eq!(
                shard_keys::<VqueueEntryStatus>(conditions),
                expected,
                "{conditions:?}"
            );
            assert_eq!(
                shard_keys::<InvocationStatus>(conditions),
                expected,
                "{conditions:?}"
            );
        }
    }
}
