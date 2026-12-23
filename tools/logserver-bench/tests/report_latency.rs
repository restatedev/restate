// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::process::Command;

#[test]
fn write_summary_includes_the_final_interval() {
    // This run finishes before the first progress report. The 16 warmup records
    // must not contribute samples to the 128 / 4 measured batches.
    let output = Command::new(env!("CARGO_BIN_EXE_logserver-bench"))
        .env("NO_COLOR", "1")
        .env("RESTATE_DISABLE_TELEMETRY", "true")
        .args([
            "--metrics-port",
            "0",
            "--report-interval",
            "90s",
            "write-throughput",
            "--num-records",
            "128",
            "--records-per-batch",
            "4",
            "--warmup-records",
            "16",
            "--payload-size",
            "64",
            "--seed",
            "727",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let samples = stdout
        .lines()
        .find_map(|line| line.trim().strip_prefix("samples:").map(str::trim));
    assert_eq!(samples, Some("32"), "{stdout}");
}
