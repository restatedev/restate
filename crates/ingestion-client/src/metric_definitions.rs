// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::{num::NonZeroUsize, sync::Arc};

use metrics::{Counter, Gauge, Unit, counter, describe_counter, describe_gauge, gauge};

use restate_types::{
    identifiers::PartitionId, net::ingest::ResponseStatus, time::MillisSinceEpoch,
};

pub const INGESTION_CLIENT_MEMORY_BUDGET: &str = "restate.ingestion_client.memory_budget.bytes";
pub const INGESTION_CLIENT_PERMIT_WAITERS: &str = "restate.ingestion_client.permit_waiters";
pub const INGESTION_CLIENT_PERMIT_WAIT: &str = "restate.ingestion_client.permit_wait_millis.total";
pub const INGESTION_CLIENT_MEMORY_BUDGET_IN_USE: &str =
    "restate.ingestion_client.memory_budget_in_use.bytes";
pub const INGESTION_CLIENT_ACKED_RECORDS: &str = "restate.ingestion_client.acked_records.total";
pub const INGESTION_CLIENT_RPCS: &str = "restate.ingestion_client.rpcs.total";
pub const INGESTION_CLIENT_RPC_DURATION: &str = "restate.ingestion_client.rpc_millis.total";

pub const CLIENT_LABEL: &str = "client";
pub const PARTITION_ID_LABEL: &str = "partition_id";
pub const OUTCOME_LABEL: &str = "outcome";

pub(crate) fn describe_metrics() {
    describe_gauge!(
        INGESTION_CLIENT_MEMORY_BUDGET,
        Unit::Bytes,
        "Memory budget for in-flight records of an ingestion client"
    );
    describe_gauge!(
        INGESTION_CLIENT_PERMIT_WAITERS,
        Unit::Count,
        "Ingest requests currently blocked waiting for memory budget"
    );
    describe_counter!(
        INGESTION_CLIENT_PERMIT_WAIT,
        Unit::Milliseconds,
        "Accumulated time ingest requests spent blocked waiting for memory budget, added when a wait ends"
    );
    describe_gauge!(
        INGESTION_CLIENT_MEMORY_BUDGET_IN_USE,
        Unit::Bytes,
        "Bytes of the memory budget held by in-flight records, per target partition"
    );
    describe_counter!(
        INGESTION_CLIENT_ACKED_RECORDS,
        Unit::Count,
        "Records acknowledged by the target partition"
    );
    describe_counter!(
        INGESTION_CLIENT_RPCS,
        Unit::Count,
        "Ingest batch RPCs sent to the target partition, by outcome"
    );
    describe_counter!(
        INGESTION_CLIENT_RPC_DURATION,
        Unit::Milliseconds,
        "Accumulated round-trip time of ingest batch RPCs to the target partition, by outcome"
    );
}

/// Metrics shared by all users and sessions of a single ingestion client.
pub(crate) struct ClientMetrics {
    pub name: &'static str,
    permit_waiters: Gauge,
    permit_wait: Counter,
}

impl ClientMetrics {
    pub fn new(name: &'static str, memory_budget: NonZeroUsize) -> Self {
        gauge!(INGESTION_CLIENT_MEMORY_BUDGET, CLIENT_LABEL => name)
            .set(memory_budget.get() as f64);
        Self {
            name,
            permit_waiters: gauge!(INGESTION_CLIENT_PERMIT_WAITERS, CLIENT_LABEL => name),
            permit_wait: counter!(INGESTION_CLIENT_PERMIT_WAIT, CLIENT_LABEL => name),
        }
    }
}

/// Tracks an ingest request blocked on the memory budget. It counts as a waiter until dropped,
/// at which point its wait time is added to the accumulated wait. Dropping covers both a granted
/// permit and a cancelled wait, so the waiters gauge can't leak.
///
/// Durations in this module are taken from the cached wall clock, which is cheaper to read than
/// `Instant`. A single reading is only accurate to about a millisecond, but its staleness at the
/// start and the end of a measurement is independent of the measured duration, so the error
/// averages out in the `rate(duration) / rate(count)` averages these counters are meant for.
pub(crate) struct PermitWait {
    since: MillisSinceEpoch,
    metrics: Arc<ClientMetrics>,
}

impl PermitWait {
    pub fn new(metrics: Arc<ClientMetrics>) -> Self {
        metrics.permit_waiters.increment(1);
        Self {
            since: MillisSinceEpoch::now(),
            metrics,
        }
    }
}

impl Drop for PermitWait {
    fn drop(&mut self) {
        self.metrics.permit_waiters.decrement(1);
        self.metrics
            .permit_wait
            .increment(MillisSinceEpoch::now().saturating_sub_ms(self.since));
    }
}

/// Count and accumulated duration of ingest RPCs with one outcome.
struct RpcMetrics {
    count: Counter,
    duration: Counter,
}

impl RpcMetrics {
    fn new(client: &'static str, partition: &str, outcome: &'static str) -> Self {
        let labels = [
            (CLIENT_LABEL, client.to_owned()),
            (PARTITION_ID_LABEL, partition.to_owned()),
            (OUTCOME_LABEL, outcome.to_owned()),
        ];
        Self {
            count: counter!(INGESTION_CLIENT_RPCS, &labels),
            duration: counter!(INGESTION_CLIENT_RPC_DURATION, &labels),
        }
    }

    fn record(&self, elapsed_ms: u64) {
        self.count.increment(1);
        self.duration.increment(elapsed_ms);
    }
}

/// Per partition session metric handles.
pub(crate) struct SessionMetrics {
    pub budget_in_use: Gauge,
    pub acked_records: Counter,
    ack: RpcMetrics,
    error: RpcMetrics,
}

impl SessionMetrics {
    pub fn new(client: &ClientMetrics, partition: PartitionId) -> Self {
        let partition = partition.to_string();
        Self {
            budget_in_use: gauge!(
                INGESTION_CLIENT_MEMORY_BUDGET_IN_USE,
                CLIENT_LABEL => client.name,
                PARTITION_ID_LABEL => partition.clone(),
            ),
            acked_records: counter!(
                INGESTION_CLIENT_ACKED_RECORDS,
                CLIENT_LABEL => client.name,
                PARTITION_ID_LABEL => partition.clone(),
            ),
            ack: RpcMetrics::new(client.name, &partition, "ack"),
            error: RpcMetrics::new(client.name, &partition, "error"),
        }
    }

    /// Records an ingest RPC under the outcome of its `reply`: `ack`, or `error` for anything else.
    pub fn record_response<E>(&self, reply: &Result<ResponseStatus, E>, elapsed_ms: u64) {
        match reply {
            Ok(ResponseStatus::Ack) => self.ack.record(elapsed_ms),
            _ => self.error.record(elapsed_ms),
        }
    }
}
