// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Metrics of the query tasks this node runs for coordinators, in engine V2.

use metrics::{Unit, describe_counter, describe_gauge};

/// Labelled with `state`: `busy` or `idle`.
pub(crate) const TASKS: &str = "restate.query.tasks";
pub(crate) const TASK_MAX_AGE: &str = "restate.query.task_max_age.seconds";
pub(crate) const TASK_MAX_BUSY: &str = "restate.query.task_max_busy.seconds";
pub(crate) const TASK_REQUESTS: &str = "restate.query.task_requests";
pub(crate) const TASKS_REAPED: &str = "restate.query.tasks_reaped.total";

pub(crate) const STATE_LABEL: &str = "state";

pub(crate) fn describe_metrics() {
    describe_gauge!(
        TASKS,
        Unit::Count,
        "Query tasks installed on this node, by state: busy serving a coordinator's request, \
        or idle"
    );
    describe_gauge!(
        TASK_MAX_AGE,
        Unit::Seconds,
        "How long ago the oldest query task installed on this node was installed; 0 when none is"
    );
    describe_gauge!(
        TASK_MAX_BUSY,
        Unit::Seconds,
        "The longest a query task installed on this node has served requests without a pause. \
        A busy task is never reaped as idle"
    );
    describe_gauge!(
        TASK_REQUESTS,
        Unit::Count,
        "Requests and closings that this node's query tasks serve now, including those of \
        tasks already closed or reaped"
    );
    describe_counter!(
        TASKS_REAPED,
        Unit::Count,
        "Query tasks this node closed because no coordinator used them for 5 minutes"
    );
}
