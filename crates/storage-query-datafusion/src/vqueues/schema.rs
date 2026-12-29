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

define_table!(
    /// Entries of each vqueue, by stage.
    ///
    /// One row per entry in a vqueue stage (inbox, running, paused, suspended or finished).
    sys_vqueues(
    /// Internal column that is used for partitioning. Can be ignored.
    partition_key: DataType::UInt64,

    /// The VQueue Identifier (vq_...).
    id: DataType::LargeUtf8,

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

    /// The entry will be eligible to run after this timestamp. Only present for entries
    /// that are in the stage=inbox.
    run_at: TimestampMillisecond,

    /// Sequence number encoded in the queue ordering key.
    sequence_number: DataType::UInt64,

    /// Resource identifier of the entry: an invocation ID or a state mutation
    /// ID, without its sequence number. Use `canonical_id` to distinguish
    /// incarnations of the same resource.
    ///
    /// Due to quirks in DataFusion, this should remain `LargeUtf8` to match
    /// `id` in `sys_invocation_status` for dynamic filter pushdown.
    entry_id: DataType::LargeUtf8,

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
    ///
    /// Due to quirks in DataFusion, this should remain `LargeUtf8` to match
    /// `id` in `sys_deployment` for dynamic filter pushdown.
    deployment: DataType::LargeUtf8,

    /// If set, the deployment the entry has an affinity to: its invocation asked to
    /// run there and isn't pinned to a deployment yet. NULL once pinned, when
    /// `deployment` is set instead. Since v1.8.3.
    ///
    /// An entry pinned since it entered its stage can still show its affinity here, and
    /// no `deployment`, until its next stage transition; `sys_vqueue_entry_status`
    /// always shows the current one.
    affinity_deployment: DataType::LargeUtf8,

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

impl SysVqueuesBuilder {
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
