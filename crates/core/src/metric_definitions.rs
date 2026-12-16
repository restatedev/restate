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

// TLS certificate lifecycle and negotiation metrics. All of them carry a
// `listener` label naming the server that owns the certificate.
pub const TLS_CERT_EXPIRY_SECONDS: &str = "restate.tls.cert.expiry.seconds";
pub const TLS_CERT_LAST_RELOAD_SECONDS: &str = "restate.tls.cert.last_reload.seconds";
pub const TLS_CERT_RELOAD_ERRORS_TOTAL: &str = "restate.tls.cert.reload_errors.total";
pub const TLS_HANDSHAKES_TOTAL: &str = "restate.tls.handshakes.total";
pub const TLS_HANDSHAKE_ERRORS_TOTAL: &str = "restate.tls.handshake_errors.total";
pub const TLS_CONNECTIONS_TOTAL: &str = "restate.tls.connections.total";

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
        "Unix timestamp (seconds) at which the serving TLS certificate expires, by 'listener'"
    );
    describe_gauge!(
        TLS_CERT_LAST_RELOAD_SECONDS,
        Unit::Seconds,
        "Unix timestamp (seconds) of the last successful certificate reload check, by 'listener'"
    );
    describe_counter!(
        TLS_CERT_RELOAD_ERRORS_TOTAL,
        Unit::Count,
        "Number of failed TLS certificate reload attempts, by 'listener'"
    );
    describe_counter!(
        TLS_HANDSHAKES_TOTAL,
        Unit::Count,
        "Number of completed TLS handshakes, by 'listener', 'protocol_version' and 'kx_group'"
    );
    describe_counter!(
        TLS_HANDSHAKE_ERRORS_TOTAL,
        Unit::Count,
        "Number of failed TLS handshakes, by 'listener' and 'reason' (handshake|timeout)"
    );
    describe_counter!(
        TLS_CONNECTIONS_TOTAL,
        Unit::Count,
        "Number of accepted connections, by 'listener' and 'transport' (tls|plaintext)"
    );
}
