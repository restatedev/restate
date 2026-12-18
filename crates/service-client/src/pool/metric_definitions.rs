// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use metrics::{Gauge, Unit, counter, describe_counter, describe_gauge, describe_histogram, gauge};

use restate_types::time::MillisSinceEpoch;

// connection metrics
pub(crate) const CONNECTION_POOL_CONNECTION_OPENED: &str =
    "restate.connection_pool.connection_opened.total";
pub(crate) const CONNECTION_POOL_CONNECTION_CLOSED: &str =
    "restate.connection_pool.connection_closed.total";
pub(crate) const CONNECTION_POOL_CONNECTION_OPEN_FAILED: &str =
    "restate.connection_pool.connection_open_failed.total";

// stream metrics
pub(crate) const CONNECTION_POOL_STREAM_OPENED: &str =
    "restate.connection_pool.stream_opened.total";
pub(crate) const CONNECTION_POOL_STREAM_CLOSED: &str =
    "restate.connection_pool.stream_closed.total";
pub(crate) const CONNECTION_POOL_STREAM_OPEN_FAILED: &str =
    "restate.connection_pool.stream_open_failed.total";
pub(crate) const CONNECTION_POOL_ACQUIRE_STREAM_WAITERS: &str =
    "restate.connection_pool.acquire_stream_waiters";
pub(crate) const CONNECTION_POOL_ACQUIRE_STREAM_WAITS: &str =
    "restate.connection_pool.acquire_stream_waits.total";
pub(crate) const CONNECTION_POOL_ACQUIRE_STREAM_WAIT: &str =
    "restate.connection_pool.acquire_stream_wait_millis.total";
pub(crate) const CONNECTION_POOL_STREAM_DURATION: &str =
    "restate.connection_pool.stream_duration.seconds";

pub(crate) fn describe_metrics() {
    describe_counter!(
        CONNECTION_POOL_CONNECTION_OPENED,
        Unit::Count,
        "Number of opened h2 connection"
    );

    describe_counter!(
        CONNECTION_POOL_CONNECTION_CLOSED,
        Unit::Count,
        "Number of closed h2 connection"
    );

    describe_counter!(
        CONNECTION_POOL_CONNECTION_OPEN_FAILED,
        Unit::Count,
        "Number failed open connection attempts"
    );

    // stream metrics
    describe_counter!(
        CONNECTION_POOL_STREAM_OPENED,
        Unit::Count,
        "Number of opened h2 streams"
    );

    describe_counter!(
        CONNECTION_POOL_STREAM_CLOSED,
        Unit::Count,
        "Number of closed h2 streams"
    );

    describe_counter!(
        CONNECTION_POOL_STREAM_OPEN_FAILED,
        Unit::Count,
        "Number failed open stream attempts"
    );

    describe_gauge!(
        CONNECTION_POOL_ACQUIRE_STREAM_WAITERS,
        Unit::Count,
        "Requests currently blocked waiting for a free h2 stream, including those waiting for a new connection to be established"
    );

    describe_counter!(
        CONNECTION_POOL_ACQUIRE_STREAM_WAITS,
        Unit::Count,
        "Requests that had to wait for a free h2 stream (including time spent establishing a new connection), counted when the wait ends"
    );

    describe_counter!(
        CONNECTION_POOL_ACQUIRE_STREAM_WAIT,
        Unit::Milliseconds,
        "Accumulated time requests spent blocked waiting for a free h2 stream (including time spent establishing a new connection), added when a wait ends"
    );

    describe_histogram!(
        CONNECTION_POOL_STREAM_DURATION,
        Unit::Seconds,
        "Duration of a reserved h2 stream until it's dropped"
    );

    counter!(CONNECTION_POOL_CONNECTION_CLOSED).increment(0);
    counter!(CONNECTION_POOL_CONNECTION_OPENED).increment(0);

    counter!(CONNECTION_POOL_STREAM_OPENED).increment(0);
    counter!(CONNECTION_POOL_STREAM_CLOSED).increment(0);

    gauge!(CONNECTION_POOL_ACQUIRE_STREAM_WAITERS).increment(0);
    counter!(CONNECTION_POOL_ACQUIRE_STREAM_WAITS).increment(0);
    counter!(CONNECTION_POOL_ACQUIRE_STREAM_WAIT).increment(0);
}

/// Tracks a request blocked waiting for a free stream. It counts as a waiter until dropped, at
/// which point the wait is counted and its time added to the accumulated wait. Dropping covers a
/// granted stream, an error and a cancelled wait, so the waiters gauge can't leak.
///
/// The counters only move when a wait ends; the waiters gauge is what shows an ongoing stall.
///
/// The average wait in milliseconds of the requests that had to wait is the accumulated wait
/// divided by the number of waits, over the same window:
///
/// ```text
/// rate(restate_connection_pool_acquire_stream_wait_millis_total[5m])
///   / rate(restate_connection_pool_acquire_stream_waits_total[5m])
/// ```
///
/// Like the ingestion client's permit wait, this reads the cached wall clock, which is cheaper
/// than `Instant`. A single reading is only accurate to about a millisecond, but the error
/// averages out in the rates the counter is meant for.
pub(crate) struct AcquireStreamWait {
    since: MillisSinceEpoch,
    waiters: Gauge,
}

impl AcquireStreamWait {
    pub fn new() -> Self {
        let waiters = gauge!(CONNECTION_POOL_ACQUIRE_STREAM_WAITERS);
        waiters.increment(1);
        Self {
            since: MillisSinceEpoch::now(),
            waiters,
        }
    }
}

impl Drop for AcquireStreamWait {
    fn drop(&mut self) {
        self.waiters.decrement(1);
        counter!(CONNECTION_POOL_ACQUIRE_STREAM_WAITS).increment(1);
        counter!(CONNECTION_POOL_ACQUIRE_STREAM_WAIT)
            .increment(MillisSinceEpoch::now().saturating_sub_ms(self.since));
    }
}
