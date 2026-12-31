// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use enumset::EnumSet;
use http::{Method, StatusCode};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use restate_core::{TaskCenter, TaskKind, cancellation_token};
use restate_local_cluster_runner::{
    cluster::Cluster,
    node::{BinarySource, NodeSpec},
};
use restate_types::config::Configuration;
use restate_types::net::address::PeerNetAddress;

struct AdminClient(reqwest::Client);

impl AdminClient {
    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> reqwest::Result<(StatusCode, Value)> {
        let mut request = self.0.request(method, format!("http://localhost{path}"));
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request
            .header(http::header::ACCEPT, "application/json")
            .send()
            .await?;
        let status = response.status();
        let body = response.bytes().await?;
        let mut body = serde_json::from_slice(&body).unwrap_or_default();
        sort_arrays(&mut body);
        Ok((status, body))
    }

    async fn get(&self, path: &str) -> reqwest::Result<(StatusCode, Value)> {
        self.send(Method::GET, path, None).await
    }

    async fn post(&self, path: &str, body: Value) -> reqwest::Result<(StatusCode, Value)> {
        self.send(Method::POST, path, Some(body)).await
    }
}

/// The Admin API returns handlers in any order.
fn sort_arrays(value: &mut Value) {
    match value {
        Value::Array(values) => {
            values.iter_mut().for_each(sort_arrays);
            values.sort_by_cached_key(Value::to_string);
        }
        Value::Object(fields) => fields.values_mut().for_each(sort_arrays),
        _ => {}
    }
}

/// With the schema table enabled, the Admin API keeps deployments in their home partition.
#[test_log::test(restate_core::test)]
async fn admin_api_on_home_partition() -> googletest::Result<()> {
    let mut config = Configuration::new_unix_sockets();
    config.common.default_num_partitions = 4;
    config.common.experimental.set_schema_table(true);

    let nodes = NodeSpec::new_test_nodes(config, BinarySource::CargoTest, EnumSet::all(), 1, true);
    let mut cluster = Box::pin(
        Cluster::builder()
            .cluster_name("schema_table")
            .nodes(nodes)
            .temp_base_dir("schema_table")
            .build()
            .start(),
    )
    .await?;
    cluster.wait_healthy(Duration::from_secs(30)).await?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    TaskCenter::spawn_unmanaged(TaskKind::TestRunner, "mock-service", async move {
        cancellation_token()
            .run_until_cancelled(mock_service_endpoint::listener::run_listener(
                listener,
                || {},
            ))
            .await
    })?;

    let Some(PeerNetAddress::Uds(admin_uds)) = cluster.nodes[0]
        .admin_address()
        .clone()
        .and_then(|address| address.into_address().ok())
    else {
        panic!("admin address must be a unix domain socket");
    };
    let admin = AdminClient(reqwest::Client::builder().unix_socket(admin_uds).build()?);

    // Until the partition has a leader that enabled the table, everything is retryable
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match admin.get("/deployments").await? {
                (StatusCode::SERVICE_UNAVAILABLE, _) => {
                    tokio::time::sleep(Duration::from_millis(100)).await
                }
                (status, body) => {
                    assert_eq!(status, StatusCode::OK, "{body}");
                    return Ok::<_, reqwest::Error>(());
                }
            }
        }
    })
    .await??;

    // A dry run answers like the registration, but stores nothing
    let v1 = json!({"uri": format!("http://127.0.0.1:{port}"), "version_id": "v1"});
    let mut dry_run = v1.clone();
    dry_run["dry_run"] = json!(true);
    let (status, planned) = admin.post("/deployments", dry_run).await?;
    assert_eq!(status, StatusCode::CREATED, "{planned}");
    assert_eq!(planned["services"][0]["revision"], 1);
    let (_, list) = admin.get("/deployments").await?;
    assert_eq!(list, json!({"deployments": []}));

    let (status, first) = admin.post("/deployments", v1.clone()).await?;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    let (status, again) = admin.post("/deployments", v1).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(again, first);

    // The same endpoint under another name is another deployment
    let mut v2 = json!({"uri": format!("http://localhost:{port}"), "version_id": "v1"});
    let (status, _) = admin.post("/deployments", v2.clone()).await?;
    assert_eq!(status, StatusCode::CONFLICT);
    v2["version_id"] = json!("v2");
    let (status, second) = admin.post("/deployments", v2).await?;
    assert_eq!(status, StatusCode::CREATED, "{second}");
    let (_, list) = admin.get("/deployments").await?;
    assert_eq!(list["deployments"].as_array().map(Vec::len), Some(2));

    let (_, service) = admin.get("/services/Counter").await?;
    assert_eq!(service["deployment_id"], second["id"]);
    assert_eq!(service["revision"], 2);
    let (_, services) = admin.get("/services").await?;
    assert_eq!(services, json!({"services": [service]}));

    // Roll back to the first deployment, and modify the service there
    let (status, promoted) = admin.post("/deployments/v1/promote", json!({})).await?;
    assert_eq!(status, StatusCode::OK, "{promoted}");
    let (status, modified) = admin
        .send(
            Method::PATCH,
            "/services/Counter",
            Some(json!({"public": false})),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{modified}");
    assert_eq!(modified["public"], false);
    let (_, service) = admin.get("/services/Counter").await?;
    assert_eq!(service, modified);
    assert_eq!(service["deployment_id"], first["id"]);
    let (status, _) = admin.get("/services/Counter/openapi").await?;
    assert_eq!(status, StatusCode::OK);

    // An update keeps the deployment
    let (status, updated) = admin
        .send(
            Method::PATCH,
            "/deployments/v2",
            Some(json!({"additional_headers": {"x-test": "1"}})),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["id"], second["id"]);
    assert_eq!(updated["additional_headers"]["x-test"], "1");

    // Subscriptions are in the metadata store, but their service is not
    let cluster_properties = json!({"bootstrap.servers": "127.0.0.1:1"});
    let (status, body) = admin
        .post(
            "/kafka-clusters",
            json!({"name": "kafka", "properties": cluster_properties}),
        )
        .await?;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    for (handler, expected) in [
        ("add", StatusCode::CREATED),
        ("unknown", StatusCode::BAD_REQUEST),
    ] {
        let subscription = json!({
            "source": "kafka://kafka/topic",
            "sink": format!("service://Counter/{handler}"),
        });
        let (status, body) = admin.post("/subscriptions", subscription).await?;
        assert_eq!(status, expected, "{body}");
    }

    // Nothing was copied to the metadata store, which the system tables show
    let (status, rows) = admin
        .post("/query", json!({"query": "SELECT id FROM sys_deployment"}))
        .await?;
    assert_eq!((status, rows), (StatusCode::OK, json!({"rows": []})));

    // Without the first deployment, the second one is the latest again
    let delete = |path| admin.send(Method::DELETE, path, None);
    let (status, _) = delete("/deployments/v1?force=true").await?;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, _) = delete("/deployments/v1?force=true").await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, service) = admin.get("/services/Counter").await?;
    assert_eq!(service["deployment_id"], second["id"]);
    let (_, deleted) = admin
        .post(
            "/deployments/bulk-delete",
            json!({"deployment_ids": [first["id"], second["id"]], "force": true}),
        )
        .await?;
    assert_eq!(deleted["succeeded"], json!([second["id"]]));
    assert_eq!(deleted["failed"][0]["deployment_id"], first["id"]);
    let (status, _) = admin.get("/services/Counter").await?;
    assert_eq!(status, StatusCode::NOT_FOUND);

    cluster.graceful_shutdown(Duration::from_secs(10)).await?;
    Ok(())
}
