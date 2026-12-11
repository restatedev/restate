// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

#![allow(unused)]

use metrics::{Unit, describe_counter, describe_gauge};

// value of label `kind` in TC_SPAWN are defined in [`crate::TaskKind`].
pub const TC_SPAWN: &str = "restate.task_center.spawned.total";
pub const TC_FINISHED: &str = "restate.task_center.finished.total";

pub const SCHEMA_SIZE_BYTES: &str = "restate.schema.size.bytes";

pub const TLS_CERT_EXPIRY_SECONDS: &str = "restate.tls.cert.expiry.seconds";
pub const TLS_CERT_LAST_RELOAD_SECONDS: &str = "restate.tls.cert.last_reload.seconds";
pub const TLS_CERT_RELOAD_ERRORS_TOTAL: &str = "restate.tls.cert.reload_errors.total";
pub const TLS_HANDSHAKES_TOTAL: &str = "restate.tls.handshakes.total";
pub const TLS_HANDSHAKE_ERRORS_TOTAL: &str = "restate.tls.handshake_errors.total";
pub const TLS_CONNECTIONS_TOTAL: &str = "restate.tls.connections.total";
pub const TLS_ACTIVE_CONNECTIONS: &str = "restate.tls.connections.active";

// values of label `status` in METRICS
pub const STATUS_COMPLETED: &str = "completed";
pub const STATUS_FAILED: &str = "failed";

pub fn describe_metrics() {
    describe_counter!(
        TC_SPAWN,
        Unit::Count,
        "Total tasks spawned by the task center"
    );

    describe_counter!(
        TC_FINISHED,
        Unit::Count,
        "Number of tasks that finished with 'status'"
    );

    describe_gauge!(
        SCHEMA_SIZE_BYTES,
        Unit::Bytes,
        "Size of the latest schema this node decoded, after decompression. Decoding cost grows with this size"
    );

    describe_gauge!(
        TLS_CERT_EXPIRY_SECONDS,
        Unit::Seconds,
        "Unix timestamp when the currently loaded leaf TLS certificate expires"
    );

    describe_gauge!(
        TLS_CERT_LAST_RELOAD_SECONDS,
        Unit::Seconds,
        "Unix timestamp of the last successful TLS certificate check or reload"
    );

    describe_counter!(
        TLS_CERT_RELOAD_ERRORS_TOTAL,
        Unit::Count,
        "Total TLS certificate reload attempts that failed"
    );

    describe_counter!(
        TLS_HANDSHAKES_TOTAL,
        Unit::Count,
        "Total completed inbound TLS handshakes by listener, protocol version, and key exchange group"
    );

    describe_counter!(
        TLS_HANDSHAKE_ERRORS_TOTAL,
        Unit::Count,
        "Total failed or timed-out inbound TLS handshakes by listener and reason"
    );

    describe_counter!(
        TLS_CONNECTIONS_TOTAL,
        Unit::Count,
        "Total inbound TCP connections accepted on TLS-enabled listeners by listener and transport"
    );

    describe_gauge!(
        TLS_ACTIVE_CONNECTIONS,
        Unit::Count,
        "Currently open inbound TCP connections on TLS-enabled listeners by listener and transport"
    );
}
