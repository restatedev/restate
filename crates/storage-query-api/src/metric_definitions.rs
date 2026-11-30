// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Metrics of the queries this node coordinates, in either engine. A query runs
//! from its "Executing query" line until its "Query finished" line, see
//! [`crate::QueryEnd`].

use metrics::{Unit, describe_gauge, describe_histogram};

pub(crate) const RUNNING_QUERIES: &str = "restate.query.running";
pub(crate) const RUNNING_QUERIES_MAX_AGE: &str = "restate.query.running_max_age.seconds";
/// Labelled with `status`.
pub(crate) const QUERY_DURATION: &str = "restate.query.duration.seconds";

pub(crate) const STATUS_LABEL: &str = "status";

pub fn describe_metrics() {
    describe_gauge!(
        RUNNING_QUERIES,
        Unit::Count,
        "Queries this node coordinates that started and haven't finished: planning, \
        executing, or waiting for their consumer"
    );
    describe_gauge!(
        RUNNING_QUERIES_MAX_AGE,
        Unit::Seconds,
        "How long the oldest query this node coordinates has been running; 0 when none is"
    );
    describe_histogram!(
        QUERY_DURATION,
        Unit::Seconds,
        "How long the queries this node coordinated ran, from their arrival until their \
        output ended or was dropped, by status (completed, failed or cancelled)"
    );
}
