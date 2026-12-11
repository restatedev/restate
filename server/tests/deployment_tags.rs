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
use http::StatusCode;
use http::header::ACCEPT;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use restate_core::{TaskCenter, TaskKind, cancellation_token};
use restate_local_cluster_runner::cluster::Cluster;
use restate_local_cluster_runner::node::{BinarySource, NodeSpec};
use restate_types::config::Configuration;
use restate_types::identifiers::DeploymentId;
use restate_types::net::address::PeerNetAddress;

/// Starts a mock service endpoint serving the `Counter` virtual object, and returns its URI.
async fn start_counter_endpoint(name: &'static str) -> googletest::Result<String> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let port = listener.local_addr()?.port();
    let (running_tx, running_rx) = oneshot::channel();
    TaskCenter::spawn_unmanaged(TaskKind::TestRunner, name, async move {
        cancellation_token()
            .run_until_cancelled(mock_service_endpoint::listener::run_listener(
                listener,
                move || {
                    let _ = running_tx.send(());
                },
            ))
            .await
    })?;
    running_rx.await?;
    Ok(format!("http://127.0.0.1:{port}"))
}

fn uds_client(address: PeerNetAddress) -> reqwest::Client {
    let PeerNetAddress::Uds(uds) = address else {
        panic!("addresses must be unix domain sockets");
    };
    reqwest::Client::builder()
        .unix_socket(uds)
        .build()
        .expect("reqwest client should build")
}

/// A request with a deployment tag runs on the deployment that the tag routes to, and records the
/// tag, as both query engines tell. Promoting a deployment routes the requests without a tag to
/// it, and only the deployments that no route leads to are removed without force.
#[test_log::test(restate_core::test)]
async fn deployment_tags_route_invocations() -> googletest::Result<()> {
    let mut base_config = Configuration::new_unix_sockets();
    base_config.common.default_num_partitions = 1;
    base_config.common.experimental.set_deployment_tags(true);

    let nodes = NodeSpec::new_test_nodes(
        base_config,
        BinarySource::CargoTest,
        EnumSet::all(),
        1,
        true,
    );
    let cluster = Cluster::builder()
        .cluster_name("deployment-tags")
        .nodes(nodes)
        .temp_base_dir("deployment_tags")
        .build()
        .start()
        .await?;
    cluster.wait_healthy(Duration::from_secs(30)).await?;

    let node = &cluster.nodes[0];
    let admin = uds_client(
        node.admin_address()
            .clone()
            .unwrap()
            .into_address()
            .unwrap(),
    );
    let ingress = uds_client(
        node.ingress_address()
            .clone()
            .unwrap()
            .into_address()
            .unwrap(),
    );

    let register = async |uri: &str, tag: Option<&str>| {
        let mut request = json!({ "uri": uri });
        if let Some(tag) = tag {
            request["tag"] = tag.into();
        }
        admin
            .post("http://localhost/deployments")
            .json(&request)
            .send()
            .await
    };
    let invoke = async |tag: Option<&str>| {
        let mut request = ingress.post("http://localhost/Counter/1/add").json(&1);
        if let Some(tag) = tag {
            request = request.header("x-restate-deployment-tag", tag);
        }
        request.send().await.map(|response| response.status())
    };

    let response = register(&start_counter_endpoint("stable").await?, None).await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let stable = response.json::<Value>().await?["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Tagging waits until the partitions record deployment tags, once their leader proposed it.
    let canary_uri = start_counter_endpoint("canary").await?;
    let response = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let response = register(&canary_uri, Some("canary")).await?;
            if response.status() != StatusCode::CONFLICT {
                return Ok::<_, reqwest::Error>(response);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await??;
    assert_eq!(response.status(), StatusCode::CREATED);
    let canary = response.json::<Value>().await?["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // A tag without a deployment rejects the request, rather than running it on another one.
    assert_eq!(invoke(Some("beta")).await?, StatusCode::NOT_FOUND);
    assert_eq!(invoke(Some("canary")).await?, StatusCode::OK);
    assert_eq!(invoke(None).await?, StatusCode::OK);

    let remove = async |deployment_id: &str| {
        admin
            .delete(format!("http://localhost/deployments/{deployment_id}"))
            .send()
            .await
            .map(|response| response.status())
    };
    assert_eq!(
        remove(&DeploymentId::new().to_string()).await?,
        StatusCode::NOT_FOUND
    );

    // Promoting the canary routes the requests without a tag to it too. The stable deployment
    // isn't removed right away: nodes might not have seen yet that it isn't routed to anymore.
    let response = admin
        .post(format!("http://localhost/deployments/{canary}/promote"))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.json::<Value>().await?["tags"], json!(["canary"]));
    assert_eq!(remove(&stable).await?, StatusCode::CONFLICT);
    assert_eq!(invoke(None).await?, StatusCode::OK);

    // Each row of the query as (tag, deployment id), sorted.
    let query =
        async |engine: &str, query: &str| -> reqwest::Result<Vec<(Option<String>, String)>> {
            let response = admin
                .post("http://localhost/query")
                .header(ACCEPT, "application/json")
                .header("x-restate-query-engine", engine)
                .json(&json!({ "query": query }))
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            let mut rows: Vec<_> = response["rows"]
                .as_array()
                .expect("rows")
                .iter()
                .map(|row| {
                    (
                        row["tag"].as_str().map(str::to_owned),
                        row["deployment_id"]
                            .as_str()
                            .expect("deployment id")
                            .to_owned(),
                    )
                })
                .collect();
            rows.sort();
            Ok(rows)
        };
    let canary_tag = Some("canary".to_owned());
    for engine in ["v1", "v2"] {
        let invocations = query(
            engine,
            "SELECT deployment_tag AS tag, pinned_deployment_id AS deployment_id \
                FROM sys_invocation WHERE target_service_name = 'Counter'",
        )
        .await?;
        let mut expected = vec![
            (None, canary.clone()),
            (None, stable.clone()),
            (canary_tag.clone(), canary.clone()),
        ];
        expected.sort();
        assert_eq!(invocations, expected, "{engine}");
        let routes = query(
            engine,
            "SELECT tag, deployment_id FROM sys_service_deployment WHERE name = 'Counter'",
        )
        .await?;
        assert_eq!(
            routes,
            vec![(None, canary.clone()), (canary_tag.clone(), canary.clone())],
            "{engine}"
        );
    }

    assert_eq!(remove(&canary).await?, StatusCode::CONFLICT);
    // Once the grace period passed, the stable deployment, without invocations in flight, is
    // removed without force.
    let removed = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = remove(&stable).await?;
            if status != StatusCode::CONFLICT {
                return Ok::<_, reqwest::Error>(status);
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await??;
    assert_eq!(removed, StatusCode::ACCEPTED);

    Ok(())
}
