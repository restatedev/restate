// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

#![allow(clippy::large_futures)]

use std::time::Duration;

use enumset::EnumSet;
use googletest::IntoTestResult;
use http::StatusCode;

use restate_local_cluster_runner::{
    cluster::Cluster,
    node::{BinarySource, NodeSpec},
};
use restate_types::config::Configuration;
use restate_types::logs::metadata::{NodeSetSize, ProviderConfiguration, ReplicatedLogletConfig};
use restate_types::net::address::PeerNetAddress;
use restate_types::replication::ReplicationProperty;

/// `POST /query` must answer client-side SQL mistakes with 400 even when DataFusion wraps them in
/// transparent `Diagnostic`/`Context` layers, while genuine server faults stay 500.
///
/// Regression test for <https://github.com/restatedev/restate/issues/6161>: the route matched only
/// the outermost `DataFusionError` variant, so an unknown column in the SELECT list or WHERE clause
/// (a `Diagnostic(SchemaError)`) was answered 500 while the very same mistake in an ORDER BY clause
/// (a bare `SchemaError`) was answered 400.
#[test_log::test(tokio::test)]
async fn query_reports_client_errors_as_bad_request() -> googletest::Result<()> {
    let mut base_config = Configuration::new_unix_sockets();
    base_config.common.default_num_partitions = 1.try_into()?;

    let nodes = NodeSpec::new_test_nodes(
        base_config,
        BinarySource::CargoTest,
        EnumSet::all(),
        1,
        false,
    );

    let cluster = Cluster::builder()
        .cluster_name("query-error-status")
        .nodes(nodes)
        .temp_base_dir("query_error_status")
        .build()
        .start()
        .await?;

    let replicated_loglet_config = ReplicatedLogletConfig {
        target_nodeset_size: NodeSetSize::default(),
        replication_property: ReplicationProperty::new_unchecked(1),
    };

    cluster.nodes[0]
        .provision_cluster(
            None,
            ReplicationProperty::new_unchecked(1),
            Some(ProviderConfiguration::Replicated(replicated_loglet_config)),
            EnumSet::empty(),
        )
        .await
        .into_test_result()?;

    cluster.wait_healthy(Duration::from_secs(60)).await?;

    let admin_uds = cluster.nodes[0]
        .admin_address()
        .clone()
        .unwrap()
        .into_address()
        .unwrap();
    let PeerNetAddress::Uds(admin_uds) = admin_uds else {
        panic!("admin address must be a unix domain socket");
    };
    let client = reqwest::Client::builder().unix_socket(admin_uds).build()?;

    // Each case is (query, status the fixed route must answer, a fragment of the error body naming
    // the class). The first group was already 400 before the fix (the error reaches the route
    // unwrapped), the second group was answered 500 because the wrapper hid the client error and is
    // the bug this test pins, and the last group is a genuine server-side (or non-SQL) fault that
    // must stay 500. The body fragment also checks that the message is unchanged by the fix.
    let cases = [
        // --- Already 400 before the fix: unwrapped SQL, allow-list, and bare SchemaError. ---
        (
            "SELECT FROM",
            StatusCode::BAD_REQUEST,
            "SQL error: ParserError",
        ),
        (
            "SET datafusion.execution.batch_size = 1",
            StatusCode::BAD_REQUEST,
            "Statement not supported: SetVariable",
        ),
        (
            "CREATE TABLE scratch(a INT)",
            StatusCode::BAD_REQUEST,
            "DDL not supported",
        ),
        (
            "DELETE FROM state",
            StatusCode::BAD_REQUEST,
            "DML not supported",
        ),
        (
            "SELECT * FROM sys_vqueues ORDER BY nope",
            StatusCode::BAD_REQUEST,
            "No field named nope",
        ),
        (
            "SELECT 1 FROM sys_vqueues GROUP BY nope",
            StatusCode::BAD_REQUEST,
            "No field named nope",
        ),
        (
            "SELECT 1 FROM sys_vqueues HAVING nope > 1",
            StatusCode::BAD_REQUEST,
            "No field named nope",
        ),
        // --- Answered 500 before the fix: DataFusion wrapped the client error. ---
        // Diagnostic(Plan): unknown table / unknown function.
        (
            "SELECT * FROM no_such_table",
            StatusCode::BAD_REQUEST,
            "not found",
        ),
        (
            "SELECT no_such_fn(1)",
            StatusCode::BAD_REQUEST,
            "Invalid function 'no_such_fn'",
        ),
        // Diagnostic(SchemaError): unknown column in the SELECT list or WHERE clause.
        (
            "SELECT nope FROM sys_invocation",
            StatusCode::BAD_REQUEST,
            "No field named nope",
        ),
        (
            "SELECT * FROM sys_vqueues WHERE nope > 1",
            StatusCode::BAD_REQUEST,
            "No field named nope",
        ),
        // Context(Plan): the optimizer rejects a negative LIMIT.
        (
            "SELECT * FROM sys_vqueues LIMIT -1",
            StatusCode::BAD_REQUEST,
            "LIMIT must be >= 0",
        ),
        // Collection: two bad select items aggregate; the root cause is still a SchemaError.
        (
            "SELECT nope1, nope2 FROM sys_vqueues",
            StatusCode::BAD_REQUEST,
            "No field named nope1",
        ),
        // --- Genuine server-side faults: must stay 500. ---
        // ArrowError: division by zero is an execution fault.
        (
            "SELECT 1/0",
            StatusCode::INTERNAL_SERVER_ERROR,
            "Divide by zero",
        ),
        // Context(ArrowError): the runtime cast fails, so the root cause is not a planning error.
        (
            "SELECT CAST('x' AS INT)",
            StatusCode::INTERNAL_SERVER_ERROR,
            "Cannot cast string 'x'",
        ),
        // External: the malformed invocation id is raised by Restate's own table function.
        (
            "SELECT * FROM sys_invocation WHERE id = 'inv_missing'",
            StatusCode::INTERNAL_SERVER_ERROR,
            "non valid invocation id",
        ),
    ];

    for (query, expected, fragment) in cases {
        let response = client
            .post("http://localhost/query")
            .header("content-type", "application/json")
            .header("accept", "application/json")
            .json(&serde_json::json!({ "query": query }))
            .send()
            .await?;
        let status = response.status();
        let body = response.text().await?;
        assert_eq!(
            status, expected,
            "query {query:?} returned {status}: {body}"
        );
        assert!(
            body.contains(fragment),
            "query {query:?}: expected {fragment:?} in the error body: {body}"
        );
    }

    Ok(())
}
