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

use restate_partition_store::vqueue_table::TargetFields;

use crate::table_macro::*;

define_sort_order!(sys_vqueue_entry_status(partition_key));

define_table!(
    /// Status of every vqueue entry.
    ///
    /// One row per entry (an invocation or a state mutation), with its stage, its attempts and how long it was blocked on each resource.
    sys_vqueue_entry_status(
    /// Internal column that is used for partitioning. Can be ignored.
    partition_key: DataType::UInt64,

    /// Resource identifier of the entry: an invocation ID or a state mutation
    /// ID, without its sequence number. Use `canonical_id` to distinguish
    /// incarnations of the same resource.
    ///
    /// Due to quirks in DataFusion, this should remain `LargeUtf8` to match
    /// `id` in `sys_invocation_status` for dynamic filter pushdown.
    entry_id: DataType::LargeUtf8,

    /// The VQueue Identifier (vq_...).
    vqueue_id: DataType::LargeUtf8,

    /// The stage this entry currently belongs to. Choices are 'inbox', 'running', 'paused',
    /// 'suspended', and 'finished'; NULL for a stage this version doesn't know.
    stage: DataType::LargeUtf8,

    /// What the entry is doing now, its effective status, which also tells its
    /// stage. In the inbox: `new`, `scheduled`, `backing-off`, `ready` or
    /// `yielded`; then `running`, `suspended` or `paused`; once finished, its
    /// outcome: `succeeded`, `failed`, `killed` or `cancelled`. NULL if this
    /// version can't tell from the stored stage and status what the entry is
    /// doing; no status name selects such an entry.
    ///
    /// Until v1.8.2, this showed the stored status, which can be `started` and
    /// doesn't tell the stage.
    status: DataType::LargeUtf8,

    /// Whether this entry currently holds a lock.
    has_lock: DataType::Boolean,

    /// The next timestamp at which this entry is scheduled for the next transition.
    next_at: TimestampMillisecond,

    /// Sequence number encoded in the entry ordering key.
    sequence_number: DataType::UInt64,

    /// Entry kind (`invocation` or `state-mutation`); NULL for a kind this version
    /// doesn't know.
    entry_kind: DataType::LargeUtf8,

    /// Creation timestamp of the entry.
    created_at: TimestampMillisecond,

    /// Timestamp of the latest stage transition.
    transitioned_at: TimestampMillisecond,

    /// Number of times this entry has been moved to the run queue.
    num_attempts: DataType::UInt32,

    /// Number of times this entry has yielded execution due to transient errors.
    num_errors: DataType::UInt32,

    /// Number of times this entry has been moved to the paused stage.
    num_pauses: DataType::UInt32,

    /// Number of times this entry has been moved to the suspended stage.
    num_suspensions: DataType::UInt32,

    /// Number of times this entry has yielded execution.
    num_yields: DataType::UInt32,

    /// Timestamp of the first attempt to run this entry.
    first_attempt_at: TimestampMillisecond,

    /// Timestamp of the latest attempt to run this entry.
    latest_attempt_at: TimestampMillisecond,

    /// The realistic earliest time at which this entry can run its first attempt.
    first_runnable_at: TimestampMillisecond,

    /// If set, the entry's pinned deployment identifier.
    deployment: DataType::LargeUtf8,

    /// If set, the deployment the entry has an affinity to: its invocation asked to
    /// run there and isn't pinned to a deployment yet. NULL once pinned, when
    /// `deployment` is set instead. Since v1.8.3.
    affinity_deployment: DataType::LargeUtf8,

    /// If set, the amount of memory in bytes the invocation seems to require on the invoker side.
    needed_memory: DataType::UInt64,

    /// Number of retry attempts recorded in the entry metadata.
    retry_attempts: DataType::UInt32,

    /// Number of retries since the latest stored command.
    retry_count_since_last_stored_command: DataType::UInt32,

    /// Time the latest attempt spent waiting on global invoker capacity.
    latest_attempt_blocked_on_invoker_concurrency: DataType::Duration,

    /// Time the latest attempt spent blocked on user-defined per-vqueue throttling rules.
    latest_attempt_blocked_on_throttling_rules: DataType::Duration,

    /// Time the latest attempt spent blocked on node-level invoker throttling.
    latest_attempt_blocked_on_invoker_throttling: DataType::Duration,

    /// Time the latest attempt spent waiting on the invoker memory pool.
    latest_attempt_blocked_on_invoker_memory: DataType::Duration,

    /// Time the latest attempt spent waiting on user-defined concurrency limits.
    latest_attempt_blocked_on_concurrency_rules: DataType::Duration,

    /// Time the latest attempt spent waiting to acquire a virtual object lock.
    latest_attempt_blocked_on_lock: DataType::Duration,

    /// Time the latest attempt spent blocked on deployment concurrency capacity.
    latest_attempt_blocked_on_deployment_concurrency: DataType::Duration,

    /// Total time spent waiting on global invoker capacity across all attempts.
    total_blocked_on_invoker_concurrency: DataType::Duration,

    /// Total time spent blocked on user-defined per-vqueue throttling rules across all attempts.
    total_blocked_on_throttling_rules: DataType::Duration,

    /// Total time spent blocked on node-level invoker throttling across all attempts.
    total_blocked_on_invoker_throttling: DataType::Duration,

    /// Total time spent waiting on the invoker memory pool across all attempts.
    total_blocked_on_invoker_memory: DataType::Duration,

    /// Total time spent waiting on user-defined concurrency limits across all attempts.
    total_blocked_on_concurrency_rules: DataType::Duration,

    /// Total time spent waiting to acquire a virtual object lock across all attempts.
    total_blocked_on_lock: DataType::Duration,

    /// Total time spent blocked on deployment concurrency capacity across all attempts.
    total_blocked_on_deployment_concurrency: DataType::Duration,

    /// Canonical identifier of the entry: its resource ID followed by `_` and
    /// its sequence number.
    canonical_id: DataType::LargeUtf8,

    /// The service the entry targets: the invoked service for an invocation,
    /// the virtual object whose state a state mutation changes. As
    /// `target_service_name` in `sys_invocation_status`. Since v1.8.2.
    target_service_name: DataType::LargeUtf8,

    /// The handler the entry invokes, for an invocation; NULL for a state
    /// mutation, which invokes none. Since v1.8.2.
    target_handler_name: DataType::LargeUtf8,

    /// The scope of the entry's target: an invocation's scope, or the scope of
    /// the virtual object a state mutation changes; NULL when unscoped. Since
    /// v1.8.2.
    scope: DataType::LargeUtf8,

    /// The key of the virtual object or the workflow ID. Null for regular
    /// services. A state mutation shows the key of the virtual object whose
    /// state it changes. As `target_service_key` in `sys_invocation_status`.
    /// Since v1.8.2.
    target_service_key: DataType::LargeUtf8,

    /// The name of the caller service, if a service invoked the entry's
    /// invocation; NULL otherwise, and for a state mutation. As
    /// `invoked_by_service_name` in `sys_invocation_status`. Since v1.8.2.
    invoked_by_service_name: DataType::LargeUtf8,

    /// The limit key that was used for the entry's invocation. NULL if no
    /// limit key was set, and for a state mutation. As `limit_key` in
    /// `sys_invocation_status`. Since v1.8.2.
    limit_key: DataType::LargeUtf8,
));

impl SysVqueueEntryStatusBuilder {
    /// What the scan shows of an entry's target, which it then resolves for
    /// each entry. Filters stay above the scan (inexact), so a filter's columns
    /// are shown too.
    pub(crate) fn target_fields(&self) -> TargetFields {
        let arrays = &self.arrays;
        if arrays.target_service_key.is_some()
            || arrays.invoked_by_service_name.is_some()
            || arrays.limit_key.is_some()
        {
            TargetFields::WithOrigin
        } else if arrays.target_handler_name.is_some() {
            TargetFields::Handler
        } else if arrays.target_service_name.is_some() || arrays.scope.is_some() {
            TargetFields::Queue
        } else {
            TargetFields::None
        }
    }
}
