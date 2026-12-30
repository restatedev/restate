// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use metrics::{Unit, describe_counter, describe_gauge, describe_histogram};

pub const INVOKER_ENQUEUE: &str = "restate.invoker.enqueue.total";
pub const INVOKER_INVOCATION_TASKS: &str = "restate.invoker.invocation_tasks.total";
pub const INVOKER_TASK_DURATION: &str = "restate.invoker.task_duration.seconds";
pub const INVOKER_INPUT_QUEUE_WAIT: &str = "restate.invoker.input_queue_wait.seconds";
pub const INVOKER_INPUT_QUEUE_LENGTH: &str = "restate.invoker.input_queue.length";
pub const INVOKER_EAGER_STATE_TRUNCATED: &str = "restate.invoker.eager_state_truncated.total";
pub const INVOKER_EAGER_SUSPENSION: &str = "restate.invoker.eager_suspension.total";
pub const INVOKER_TASK_SUSPENSIONS: &str = "restate.invoker.task_suspensions.total";

pub const INVOKER_SENT_BYTES: &str = "restate.invoker.sent.bytes.total";
pub const INVOKER_RECEIVED_BYTES: &str = "restate.invoker.received.bytes.total";
pub const INVOKER_CLIENT_REQUESTS: &str = "restate.invoker.client_requests.total";

pub const INVOKER_ACTION_THROTTLED: &str = "restate.invoker.action_throttled.total";
pub const INVOKER_ACTION_THROTTLING_WAIT_MICROS: &str =
    "restate.invoker.action_throttling_wait_micros.total";

pub const TASK_OP_STARTED: &str = "started";
pub const TASK_OP_SUSPENDED: &str = "suspended";
pub const TASK_OP_FAILED: &str = "failed";
pub const TASK_OP_COMPLETED: &str = "completed";

pub const EAGER_SUSPENSION_QUEUE_BLOCKED: &str = "queue_blocked";
pub const EAGER_SUSPENSION_INVOCATION_AWAITING: &str = "invocation_awaiting";
pub const EAGER_SUSPENSION_PREVIOUS_FAILED: &str = "previous_suspension_failed";

pub const SUSPENSION_REASON_SDK: &str = "sdk";
pub const SUSPENSION_REASON_REQUEST_RESPONSE: &str = "request_response";
pub const SUSPENSION_REASON_INACTIVITY_TIMEOUT: &str = "inactivity_timeout";
pub const SUSPENSION_REASON_INACTIVITY_TIMEOUT_UNACKED: &str = "inactivity_timeout_unacked";
pub const SUSPENSION_REASON_EAGER_SUSPENSION: &str = "eager_suspension";
pub const SUSPENSION_REASON_PAUSE: &str = "pause";

pub(crate) fn describe_metrics() {
    describe_counter!(
        INVOKER_ENQUEUE,
        Unit::Count,
        "Number of invocations that were added to the queue"
    );

    describe_counter!(
        INVOKER_INVOCATION_TASKS,
        Unit::Count,
        "Invocation task operation"
    );

    describe_histogram!(
        INVOKER_TASK_DURATION,
        Unit::Seconds,
        "Time taken to complete an invoker task"
    );

    describe_histogram!(
        INVOKER_INPUT_QUEUE_WAIT,
        Unit::Seconds,
        "Time from the partition processor sending a command to the invoker, such as starting an invocation or acknowledging a stored command, until the invoker handles it"
    );

    describe_gauge!(
        INVOKER_INPUT_QUEUE_LENGTH,
        Unit::Count,
        "Commands from the partition processor waiting in the invoker's input queue"
    );

    describe_counter!(
        INVOKER_EAGER_STATE_TRUNCATED,
        Unit::Count,
        "Number of invocations where eager state was truncated due to size limit"
    );

    describe_counter!(
        INVOKER_EAGER_SUSPENSION,
        Unit::Count,
        "Waiting invocations suspended because a queue is blocked on their permit, by trigger: a queue got blocked (queue_blocked), the invocation reported an await (invocation_awaiting), or an earlier eager suspension failed (previous_suspension_failed)"
    );

    describe_counter!(
        INVOKER_TASK_SUSPENSIONS,
        Unit::Count,
        "Invocation attempts that ended suspended, by reason: the SDK suspended on its own (sdk), the deployment runs in request/response mode (request_response), the inactivity timeout closed the request stream after the invoker saw everything the attempt wrote acknowledged as stored (inactivity_timeout) or while some of it was still unacknowledged (inactivity_timeout_unacked), a queue was blocked on the invocation's permit (eager_suspension), or the invoker closed the request stream to pause the invocation (pause; a pause that arrives after the request stream closed keeps the earlier reason). Sums up to restate.invoker.invocation_tasks.total with status suspended"
    );

    describe_counter!(
        INVOKER_SENT_BYTES,
        Unit::Bytes,
        "Total bytes sent to deployments by the invoker"
    );

    describe_counter!(
        INVOKER_RECEIVED_BYTES,
        Unit::Bytes,
        "Total bytes invoker has received from deployments"
    );

    describe_counter!(
        INVOKER_CLIENT_REQUESTS,
        Unit::Count,
        "Requests sent to deployments and their status codes"
    );

    describe_counter!(
        INVOKER_ACTION_THROTTLED,
        Unit::Count,
        "Number of actions that had to wait for node-level action throttling"
    );

    describe_counter!(
        INVOKER_ACTION_THROTTLING_WAIT_MICROS,
        Unit::Microseconds,
        "Cumulative number of microseconds actions waited on node-level action throttling"
    );
}
