// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/// Optional to have but adds description/help message to the metrics emitted to
/// the metrics' sink.
use metrics::{Unit, describe_counter, describe_gauge, describe_histogram};

pub const TYPE_LABEL: &str = "type";
pub const PARTITION_LABEL: &str = "partition";
pub const REASON_LABEL: &str = "reason";
pub const LEADER_LABEL: &str = "leader";
pub const LEADER_LABEL_LEADER: &str = "1";
pub const LEADER_LABEL_FOLLOWER: &str = "0";

// contains `reason' label and `partition`labels:
// - `version_barrier` indicates that the partition processor manager was unable to start
//                     the partition processor because the version of the running restate-server
//                     is not compatible with the version of the data in the partition store.
// - `snapshot-unavailable` indicates that the partition processor manager was unable to start
//                     the partition processor because the snapshot repository is not available or
//                     not configured.
pub const PARTITION_BLOCKED_FLARE: &str = "restate.partition.blocked_flare";
pub const FLARE_REASON_VERSION_BARRIER: &str = "version_barrier";
pub const FLARE_REASON_AHEAD_OF_LOG: &str = "ahead_of_log";
pub const FLARE_REASON_MIGRATION_BARRIER: &str = "migration_barrier";
pub const FLARE_REASON_SNAPSHOT_UNAVAILABLE: &str = "snapshot-unavailable";
pub const FLARE_REASON_MISSING_REQUIRED_FEATURES: &str = "missing_required_features";

pub const PARTITION_APPLY_COMMAND: &str = "restate.partition.apply_command_duration.seconds";
pub const PARTITION_WRITE_BATCH_SIZE_BYTES: &str = "restate.partition.write_batch_size.bytes";
pub const PARTITION_HANDLE_LEADER_ACTIONS: &str = "restate.partition.handle_leader_action.total";

pub const PARTITION_START: &str = "restate.partition.start.total";
// contains 'type' label
pub const PARTITION_STOP: &str = "restate.partition.stop.total";
// types of partition stop
pub const NORMAL_STOP: &str = "normal";
pub const STARTUP_ERROR_STOP: &str = "startup-error";
pub const GAP_STOP: &str = "log-gap-detected";
pub const ERROR_STOP: &str = "error";

pub const PARTITION_CLEANER_PURGE_DELAY: &str = "restate.partition.cleaner_purge_delay.seconds";

pub const SNAPSHOT_AGE: &str = "restate.partition.snapshot_age.seconds";

pub const USAGE_LEADER_ACTION_COUNT: &str = "restate.usage.leader_action_count.total";

pub const USAGE_LEADER_JOURNAL_ENTRY_COUNT: &str = "restate.usage.leader_journal_entry_count.total";
pub const USAGE_LEADER_JOURNAL_ENTRY_BYTES: &str = "restate.usage.leader_journal_entry_bytes.total";
pub const USAGE_LEADER_QUANTIZED_ACTION_COUNT: &str =
    "restate.usage.leader_quantized_action_count.total";
pub const USAGE_LEADER_HOT_KEY_COUNT: &str = "restate.usage.leader_hot_key_count.total";

pub const NUM_PARTITIONS: &str = "restate.num_partitions";
pub const NUM_ACTIVE_PARTITIONS: &str = "restate.num_active_partitions";
pub const NUM_ACTIVE_PARTITION_LEADERS: &str = "restate.num_active_partition_leaders";
pub const PARTITION_TIME_SINCE_LAST_STATUS_UPDATE: &str =
    "restate.partition.time_since_last_status_update.seconds";
pub const PARTITION_APPLIED_LSN_LAG: &str = "restate.partition.applied_lsn_lag";
pub const PARTITION_NUM_UNKNOWN_APPLIED_LSN_LAG: &str =
    "restate.partition.num_unknown_applied_lsn_lag";

pub const PARTITION_RECORD_COMMITTED_TO_READ_LATENCY_SECONDS: &str =
    "restate.partition.record_committed_to_read_latency.seconds";

pub const PARTITION_SHUFFLE_MESSAGE_COUNT: &str = "restate.partition.shuffle.message.total";
pub const PARTITION_SHUFFLE_INFLIGHT_RECORDS: &str = "restate.partition.shuffle.inflight";

pub const SELF_PROPOSER_INFLIGHT: &str = "restate.partition.self_proposer.inflight";
pub const SELF_PROPOSER_PENDING: &str = "restate.partition.self_proposer.pending";
pub const SELF_PROPOSER_RECEIVE_TO_PROPOSE: &str =
    "restate.partition.self_proposer.receive_to_propose.seconds";
pub const SELF_PROPOSER_CONGESTION_CONTROL_LIMIT: &str =
    "restate.partition.self_proposer.congestion_control_limit";
pub const SELF_PROPOSER_CONGESTION_CONTROL_GATED: &str =
    "restate.partition.self_proposer.congestion_control_gated_micros.total";

// Canary metrics, dimensioned by "partition_id"
/// dimensioned by "error_kind" (ERROR_KIND_*)
pub const CANARY_ERRORS: &str = "restate.canary.errors.total";
pub const CANARY_RPC_DEQUEUE: &str = "restate.canary.rpc_dequeue.us";
pub const CANARY_WRITE_TO_READ: &str = "restate.canary.write_to_read.us";
pub const CANARY_COMMIT: &str = "restate.canary.commit.us";
pub const CANARY_TOTAL: &str = "restate.canary.total.us";

pub const ERROR_KIND_NOT_LEADER: &str = "not_leader";
pub const ERROR_KIND_INTERNAL: &str = "internal";
pub const ERROR_KIND_DISABLED: &str = "disabled";
pub const ERROR_KIND_TIMEOUT: &str = "timeout";

pub(crate) fn describe_metrics() {
    describe_counter!(
        CANARY_ERRORS,
        Unit::Count,
        "Number of failed canaries per partition, dimensioned by error_kind"
    );
    describe_histogram!(
        CANARY_RPC_DEQUEUE,
        Unit::Microseconds,
        "Canary time from the leader's node receiving it to its processor dequeuing it"
    );
    describe_histogram!(
        CANARY_WRITE_TO_READ,
        Unit::Microseconds,
        "Canary time from the leader proposing it to applying it"
    );
    describe_histogram!(
        CANARY_COMMIT,
        Unit::Microseconds,
        "Canary time from being applied to the leader's reply, mostly the commit"
    );
    describe_histogram!(
        CANARY_TOTAL,
        Unit::Microseconds,
        "Canary time from the leader receiving it to its reply"
    );

    describe_gauge!(
        SELF_PROPOSER_INFLIGHT,
        Unit::Count,
        "Records admitted by each self-proposer flow awaiting local application acknowledgement"
    );
    describe_gauge!(
        SELF_PROPOSER_PENDING,
        Unit::Count,
        "Messages waiting in the invoker-effect or network-event input queue of the self-proposer"
    );
    describe_histogram!(
        SELF_PROPOSER_RECEIVE_TO_PROPOSE,
        Unit::Seconds,
        "Time from an invocation task's output, or a network RPC's receipt, until the self-proposer enqueues its records for appending; excludes work that proposed nothing"
    );
    describe_gauge!(
        SELF_PROPOSER_CONGESTION_CONTROL_LIMIT,
        Unit::Count,
        "Maximum number of records the self-proposer may have in flight, as set by congestion control"
    );
    describe_counter!(
        SELF_PROPOSER_CONGESTION_CONTROL_GATED,
        Unit::Microseconds,
        "Time a self-proposer flow was queued to propose but held back by congestion control, including flows that turn out to have nothing to propose"
    );

    describe_gauge!(
        PARTITION_BLOCKED_FLARE,
        Unit::Count,
        "A partition requires a higher restate-server version and is blocked from starting on this node"
    );
    describe_histogram!(
        PARTITION_APPLY_COMMAND,
        Unit::Seconds,
        "Time spent applying partition processor command"
    );
    describe_histogram!(
        PARTITION_WRITE_BATCH_SIZE_BYTES,
        Unit::Bytes,
        "Size in bytes of the write batches a partition processor commits to its partition store"
    );
    describe_histogram!(
        PARTITION_HANDLE_LEADER_ACTIONS,
        Unit::Count,
        "Number of actions the leader has performed"
    );

    describe_histogram!(
        PARTITION_CLEANER_PURGE_DELAY,
        Unit::Seconds,
        "Delay between the retention expiry of a completed invocation (or its journal) and the application of the cleaner's purge"
    );

    describe_counter!(
        PARTITION_START,
        Unit::Count,
        "Number of partition processor starts on this node"
    );

    describe_counter!(
        PARTITION_STOP,
        Unit::Count,
        "Number of partition processor stops on this node"
    );

    describe_counter!(
        USAGE_LEADER_ACTION_COUNT,
        Unit::Count,
        "Count of invocation actions processed by partition leaders"
    );

    describe_counter!(
        USAGE_LEADER_JOURNAL_ENTRY_COUNT,
        Unit::Count,
        "Count of specific journal entries processed by partition leaders"
    );

    describe_counter!(
        USAGE_LEADER_JOURNAL_ENTRY_BYTES,
        Unit::Bytes,
        "Total number of bytes of journal entries processed by partition leaders"
    );

    describe_counter!(
        USAGE_LEADER_QUANTIZED_ACTION_COUNT,
        Unit::Count,
        "Count of journal entries processed by partition leaders, where each entry counts as max(1, ceil(size / worker.quantized-action-size)). Only emitted if worker.quantized-action-size is set"
    );

    describe_counter!(
        USAGE_LEADER_HOT_KEY_COUNT,
        Unit::Count,
        "Count of partition keys that reached worker.hot-key-threshold actions within a one-minute window on partition leaders. A partition key that stays hot counts once per window. Only emitted if worker.hot-key-threshold is set"
    );

    describe_histogram!(
        PARTITION_RECORD_COMMITTED_TO_READ_LATENCY_SECONDS,
        Unit::Seconds,
        "Duration between the record commit time to read time"
    );

    describe_gauge!(
        NUM_PARTITIONS,
        Unit::Count,
        "Total number of partitions in the partition table"
    );

    describe_gauge!(
        NUM_ACTIVE_PARTITIONS,
        Unit::Count,
        "Number of partitions started by partition processor manager on this node"
    );

    describe_gauge!(
        NUM_ACTIVE_PARTITION_LEADERS,
        Unit::Count,
        "Number of active partition leaders started by partition processor manager on this node"
    );

    describe_gauge!(
        PARTITION_TIME_SINCE_LAST_STATUS_UPDATE,
        Unit::Seconds,
        "Current quantiles of the number of seconds since the last status update, across the partitions on this node"
    );

    describe_gauge!(
        PARTITION_APPLIED_LSN_LAG,
        Unit::Count,
        "Current quantiles of the number of records between last applied lsn and the log tail, across the partitions on this node"
    );

    describe_gauge!(
        PARTITION_NUM_UNKNOWN_APPLIED_LSN_LAG,
        Unit::Count,
        "Number of partitions with unknown applied lsn lag"
    );

    describe_gauge!(
        SNAPSHOT_AGE,
        Unit::Seconds,
        "Current quantiles of the age in seconds of the latest snapshot, across the partitions on this node"
    );

    describe_counter!(
        PARTITION_SHUFFLE_MESSAGE_COUNT,
        Unit::Count,
        "Number of records shuffled by source partition",
    );

    describe_gauge!(
        PARTITION_SHUFFLE_INFLIGHT_RECORDS,
        Unit::Count,
        "Number of inflight records by source partition"
    );
}
