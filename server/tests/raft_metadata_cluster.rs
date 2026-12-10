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

use anyhow::anyhow;
use bytestring::ByteString;
use enumset::enum_set;
use futures_util::never::Never;
use googletest::prelude::err;
use googletest::{IntoTestResult, assert_that, pat};
use rand::RngExt;
use rand::seq::IndexedMutRandom;
use restate_core::{TaskCenter, TaskKind, cancellation_token};
use restate_local_cluster_runner::cluster::{Cluster, StartedCluster};
use restate_local_cluster_runner::node::{BinarySource, HealthCheck, NodeSpec, TerminationSignal};
use restate_metadata_providers::create_client;
use restate_metadata_server::tests::Value;
use restate_metadata_store::{MetadataStoreClient, WriteError, retry_on_retryable_error};
use restate_types::config::{
    Configuration, MetadataClientKind, MetadataClientOptions, RaftOptions, set_current_config,
};
use restate_types::metadata::Precondition;
use restate_types::nodes_config::Role;
use restate_types::retries::RetryPolicy;
use restate_types::{PlainNodeId, Versioned};
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{debug, info, warn};

#[test_log::test(restate_core::test)]
async fn raft_metadata_cluster_smoke_test() -> googletest::Result<()> {
    let base_config = Configuration::new_unix_sockets();

    let nodes = NodeSpec::new_test_nodes(
        base_config,
        BinarySource::CargoTest,
        enum_set!(Role::MetadataServer),
        3,
        true,
    );
    let mut cluster = Cluster::builder()
        .cluster_name("raft_metadata_cluster_smoke_test")
        .nodes(nodes)
        .temp_base_dir("raft_metadata_cluster_smoke_test")
        .build()
        .start()
        .await?;

    cluster.wait_healthy(Duration::from_secs(30)).await?;

    let addresses = cluster
        .nodes
        .iter()
        .map(|node| node.advertised_address().clone().into_control())
        .collect();

    // Set a valid configuration with the cluster name for the GrpcMetadataServerClient to pick it up
    let mut configuration = Configuration::default();
    configuration
        .common
        .set_cluster_name(cluster.cluster_name().to_owned());
    set_current_config(configuration);

    let metadata_store_client_options = MetadataClientOptions {
        kind: MetadataClientKind::Replicated { addresses },
        ..MetadataClientOptions::default()
    };
    let client = create_client(metadata_store_client_options)
        .await
        .expect("to not fail");

    let value = Value::new(42);
    let value_version = value.version();
    let key = ByteString::from_static("my-key");

    let retry_policy = RetryPolicy::fixed_delay(Duration::from_millis(100), Some(10));
    // While all metadata servers are members of the cluster, not every server might have fully caught up and
    // therefore does not know about the current leader. In this case, the request can fail and requires
    // a retry.
    retry_on_retryable_error(retry_policy.clone(), || {
        client.put(key.clone(), &value, Precondition::DoesNotExist)
    })
    .await?;

    let stored_value =
        retry_on_retryable_error(retry_policy.clone(), || client.get::<Value>(key.clone())).await?;
    assert_eq!(stored_value, Some(value));

    let stored_value_version =
        retry_on_retryable_error(retry_policy.clone(), || client.get_version(key.clone())).await?;
    assert_eq!(stored_value_version, Some(value_version));

    let new_value = Value::new(1337);
    let new_value_version = new_value.version();
    assert_that!(
        retry_on_retryable_error(retry_policy.clone(), || client.put(
            key.clone(),
            &new_value,
            Precondition::MatchesVersion(value_version.next()),
        ))
        .await
        .map_err(|err| err.into_inner()),
        err(pat!(WriteError::FailedPrecondition(_)))
    );
    assert_that!(
        retry_on_retryable_error(retry_policy.clone(), || client.put(
            key.clone(),
            &new_value,
            Precondition::DoesNotExist
        ))
        .await
        .map_err(|err| err.into_inner()),
        err(pat!(WriteError::FailedPrecondition(_)))
    );

    retry_on_retryable_error(retry_policy.clone(), || {
        client.put(
            key.clone(),
            &new_value,
            Precondition::MatchesVersion(value_version),
        )
    })
    .await?;
    let stored_new_value =
        retry_on_retryable_error(retry_policy.clone(), || client.get::<Value>(key.clone())).await?;
    assert_eq!(stored_new_value, Some(new_value));

    retry_on_retryable_error(retry_policy.clone(), || {
        client.delete(key.clone(), Precondition::MatchesVersion(new_value_version))
    })
    .await?;
    assert!(
        retry_on_retryable_error(retry_policy.clone(), || client.get::<Value>(key.clone()))
            .await?
            .is_none()
    );

    cluster.graceful_shutdown(Duration::from_secs(3)).await?;

    Ok(())
}

#[test_log::test(restate_core::test)]
async fn raft_metadata_cluster_chaos_test() -> googletest::Result<()> {
    let num_nodes = 3;
    // Diagnostics: a debugging run can shorten the chaos and raise the nodes' log level.
    let chaos_duration = Duration::from_secs(
        std::env::var("RAFT_CHAOS_DURATION_SECS")
            .ok()
            .and_then(|secs| secs.parse().ok())
            .unwrap_or(20),
    );
    let expected_recovery_duration = Duration::from_secs(10);
    let mut base_config = Configuration::new_unix_sockets();
    base_config.metadata_server.set_raft_options(RaftOptions {
        raft_election_tick: NonZeroUsize::new(5).expect("5 to be non zero"),
        raft_heartbeat_tick: NonZeroUsize::new(2).expect("2 to be non zero"),
        ..RaftOptions::default()
    });
    if let Ok(log_filter) = std::env::var("RAFT_CHAOS_NODE_LOG_FILTER") {
        base_config.common.log_filter = log_filter;
    }

    let nodes = NodeSpec::new_test_nodes(
        base_config,
        BinarySource::CargoTest,
        enum_set!(Role::MetadataServer),
        num_nodes,
        true,
    );
    let mut cluster = Cluster::builder()
        .cluster_name("raft_metadata_cluster_chaos_test")
        .nodes(nodes)
        .temp_base_dir("raft_metadata_cluster_chaos_test")
        .build()
        .start()
        .await?;

    cluster.wait_healthy(Duration::from_secs(30)).await?;

    let addresses = cluster
        .nodes
        .iter()
        .map(|node| node.advertised_address().clone().into_control())
        .collect();

    // Set a valid configuration with the cluster name for the GrpcMetadataServerClient to pick it up
    let mut configuration = Configuration::default();
    configuration
        .common
        .set_cluster_name(cluster.cluster_name().to_owned());
    set_current_config(configuration);

    let metadata_store_client_options = MetadataClientOptions {
        kind: MetadataClientKind::Replicated { addresses },
        ..MetadataClientOptions::default()
    };
    let client = create_client(metadata_store_client_options)
        .await
        .expect("to not fail");

    let start_chaos = Instant::now();

    let (success_tx, success_rx) = watch::channel(0);
    let restarts = Arc::new(Mutex::new(Restarts::default()));

    let chaos_handle = TaskCenter::spawn_unmanaged(TaskKind::TestRunner, "chaos", {
        let restarts = Arc::clone(&restarts);
        async move {
            async fn restart_node(
                cluster: &mut StartedCluster,
                mut success_rx: watch::Receiver<i32>,
                expected_recovery_duration: Duration,
                restarts: &Mutex<Restarts>,
            ) -> anyhow::Result<Infallible> {
                // Diagnostics: the CI failures all began with node-1, the leader, being terminated
                // while the first write was in flight. Start like this every time.
                let mut first = true;
                loop {
                    let (node, signal) = if std::mem::take(&mut first) {
                        (&mut cluster.nodes[0], TerminationSignal::Sigterm)
                    } else {
                        (
                            cluster
                                .nodes
                                .choose_mut(&mut rand::rng())
                                .expect("at least one node being present"),
                            TerminationSignal::random(),
                        )
                    };
                    let name = node.node_name().to_owned();
                    let started = Instant::now();
                    restarts.lock().unwrap().in_progress = Some(name.clone());
                    info!(node = %name, ?signal, "Chaos: restarting node");

                    node.restart(signal).await?;

                    let took = started.elapsed();
                    info!(node = %name, ?took, "Chaos: node restarted");
                    {
                        let mut restarts = restarts.lock().unwrap();
                        restarts.in_progress = None;
                        if restarts
                            .slowest
                            .as_ref()
                            .is_none_or(|(_, slowest)| took > *slowest)
                        {
                            restarts.slowest = Some((name, took));
                        }
                    }
                    success_rx.mark_unchanged();
                    cluster
                        .wait_check_healthy(HealthCheck::MetadataServer, Duration::from_secs(10))
                        .await?;
                    tokio::time::timeout(expected_recovery_duration, success_rx.changed())
                        .await
                        .map_err(|_| {
                            anyhow!(
                                "Failed to accept new writes within the expected recovery duration"
                            )
                        })??;
                }
            }

            if let Some(result) = cancellation_token()
                .run_until_cancelled(restart_node(
                    &mut cluster,
                    success_rx,
                    expected_recovery_duration,
                    &restarts,
                ))
                .await
            {
                result?;
            }

            Ok::<_, anyhow::Error>(cluster)
        }
    })?;

    let key = ByteString::from_static("my-key");
    let mut current_version = None;
    let mut next_value = Value::new(1);
    let mut test_state = State::Write;

    info!("Starting the metadata cluster chaos test");

    let mut successes = 0;
    let mut failures = 0;
    let mut last_err = None;
    while start_chaos.elapsed() < chaos_duration {
        match test_state {
            State::Write => {
                let result = log_if_slow(
                    "put",
                    client.put(
                        key.clone(),
                        &next_value,
                        current_version
                            .map(Precondition::MatchesVersion)
                            .unwrap_or(Precondition::DoesNotExist),
                    ),
                )
                .await;
                if result.is_err() {
                    failures += 1;
                    last_err = Some(result.err().unwrap());
                    test_state = State::Reconcile;
                } else {
                    successes += 1;
                    success_tx.send_replace(successes);
                    current_version = Some(next_value.version());
                    next_value = Value {
                        value: next_value.value + 1,
                        version: next_value.version.next(),
                    };
                }
            }
            State::Reconcile => {
                let result = log_if_slow("get", client.get::<Value>(key.clone())).await;

                if let Ok(value) = result {
                    // assert that read value is next_value or next_value - 1
                    match value {
                        None => {
                            assert_eq!(current_version, None);
                            assert_eq!(next_value, Value::new(1));
                        }
                        Some(read_value) => {
                            let previous_value = Value {
                                value: next_value.value - 1,
                                version: next_value.version().prev(),
                            };
                            assert!(read_value == next_value || read_value == previous_value);

                            current_version = Some(read_value.version());
                            next_value = Value {
                                value: read_value.value + 1,
                                version: read_value.version.next(),
                            };
                        }
                    }

                    test_state = State::Write;
                } else {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }
    }

    // Diagnostics: let a restart in flight finish before cancelling the chaos, so that a node
    // which is slow to shut down logs its diagnostics before the cluster is torn down.
    let waiting = Instant::now();
    loop {
        let in_progress = restarts.lock().unwrap().in_progress.clone();
        let Some(node) = in_progress else {
            break;
        };
        if waiting.elapsed() > Duration::from_secs(120) {
            warn!(%node, "Diagnostics: gave up waiting for the restart to finish");
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    chaos_handle.cancel();
    let mut cluster = chaos_handle.await?.into_test_result()?;

    let slowest = restarts.lock().unwrap().slowest.clone();
    if let Some((node, took)) = slowest {
        assert!(
            took < Duration::from_secs(10),
            "restarting {node} took {took:?}; successful writes: {successes} failed writes: {failures}, last error: {}",
            last_err
                .as_ref()
                .map(|e| e.to_string())
                .unwrap_or_else(|| "none".to_owned())
        );
    }

    // make sure that we have written at least some values
    assert!(
        next_value.value > 1,
        "successful writes: {successes} failed writes: {failures}, last error: {}",
        last_err
            .map(|e| e.to_string())
            .unwrap_or_else(|| "none".to_owned())
    );

    info!(
        "Finished metadata cluster chaos test with value: {}",
        next_value.value
    );

    cluster.graceful_shutdown(Duration::from_secs(3)).await?;

    Ok(())
}

enum State {
    Write,
    Reconcile,
}

/// Diagnostics: the node being restarted, and the slowest restart so far.
#[derive(Default)]
struct Restarts {
    in_progress: Option<String>,
    slowest: Option<(String, Duration)>,
}

/// Diagnostics: logs every 5 s while `request` is pending.
async fn log_if_slow<F: std::future::Future>(what: &str, request: F) -> F::Output {
    let started = Instant::now();
    let mut request = std::pin::pin!(request);
    loop {
        match tokio::time::timeout(Duration::from_secs(5), &mut request).await {
            Ok(output) => return output,
            Err(_) => warn!("Diagnostics: {what} pending for {:?}", started.elapsed()),
        }
    }
}

#[test_log::test(restate_core::test)]
async fn raft_metadata_cluster_reconfiguration() -> googletest::Result<()> {
    let num_nodes = 3;
    let test_duration = Duration::from_secs(20);
    let expected_recovery_duration = Duration::from_secs(10);
    let mut base_config = Configuration::new_unix_sockets();
    base_config.metadata_server.set_raft_options(RaftOptions {
        raft_election_tick: NonZeroUsize::new(5).expect("5 to be non zero"),
        raft_heartbeat_tick: NonZeroUsize::new(2).expect("2 to be non zero"),
        ..RaftOptions::default()
    });

    let nodes = NodeSpec::new_test_nodes(
        base_config,
        BinarySource::CargoTest,
        // we need to run the admin role to exchange metadata information between nodes, this can
        // be removed once we have gossip support on every node
        enum_set!(Role::MetadataServer | Role::Admin),
        num_nodes,
        true,
    );
    let mut cluster = Cluster::builder()
        .cluster_name("raft_metadata_cluster_reconfiguration")
        .nodes(nodes)
        .temp_base_dir("raft_metadata_cluster_reconfiguration")
        .build()
        .start()
        .await?;

    cluster.wait_healthy(Duration::from_secs(30)).await?;

    // Set a valid configuration with the cluster name for the GrpcMetadataServerClient to pick it up
    let mut configuration = Configuration::default();
    configuration
        .common
        .set_cluster_name(cluster.cluster_name().to_owned());
    set_current_config(configuration);

    let addresses = cluster
        .nodes
        .iter()
        .map(|node| node.advertised_address().clone().into_control())
        .collect();

    let metadata_store_client_options = MetadataClientOptions {
        kind: MetadataClientKind::Replicated { addresses },
        ..MetadataClientOptions::default()
    };
    let client = create_client(metadata_store_client_options)
        .await
        .expect("to not fail");

    let (status_tx, mut status_rx) = watch::channel(0);

    let read_modify_write_task =
        TaskCenter::spawn_unmanaged(TaskKind::TestRunner, "read-modify-write", async {
            async fn read_modify_write(
                client: MetadataStoreClient,
                status_tx: watch::Sender<u32>,
            ) -> anyhow::Result<Never> {
                let retry_policy = RetryPolicy::exponential(
                    Duration::from_millis(50),
                    2.0,
                    None,
                    Some(Duration::from_secs(1)),
                );
                let lower_bound = AtomicU32::new(0);
                let upper_bound = AtomicU32::new(0);

                loop {
                    retry_on_retryable_error(retry_policy.clone(), || {
                        client.read_modify_write::<Value, _, _>("my_key".into(), |value| {
                            Ok::<_, Infallible>(if let Some(value) = value {
                                // make sure that we don't miss any writes as part of the reconfiguration
                                assert!(
                                    lower_bound.load(Ordering::Relaxed) <= value.value
                                        && value.value <= upper_bound.load(Ordering::Relaxed),
                                    "value should lie within the bounds"
                                );
                                let mut value = value.next_version();
                                value.value += 1;
                                upper_bound.store(value.value, Ordering::Relaxed);
                                value
                            } else {
                                Value::new(lower_bound.load(Ordering::Relaxed))
                            })
                        })
                    })
                    .await?;

                    // write was successful; update the lower bound wrt the upper one
                    let new_value = upper_bound.load(Ordering::Relaxed);
                    lower_bound.store(new_value, Ordering::Relaxed);
                    status_tx.send_replace(new_value);
                }
            }

            if let Some(result) = cancellation_token()
                .run_until_cancelled(read_modify_write(client, status_tx))
                .await
            {
                result?;
            }

            Ok(())
        })?;

    let start_reconfiguration = Instant::now();
    let mut rng = rand::rng();
    let mut successful_reconfigurations = 0;

    let mut step = async || -> anyhow::Result<()> {
        let cluster_status = cluster
            .get_metadata_cluster_status()
            .await
            .ok_or_else(|| anyhow!("failed to retrieve the cluster status"))?;

        let (leader, configuration) = cluster_status.into_inner();

        let leader = leader.ok_or_else(|| anyhow!("unknown metadata server leader"))?;

        // switch a random node from member to standby and standby to member
        let mut chosen_node = PlainNodeId::from(rng.random_range(1..=num_nodes));

        if configuration.num_members() == 1 && configuration.contains(chosen_node) {
            // we cannot remove the only remaining metadata server from the cluster; choose the next one
            chosen_node = PlainNodeId::from(u32::from(chosen_node) % num_nodes + 1);
        }

        if configuration.contains(chosen_node) {
            // remove metadata member
            info!(
                "Remove node {} from the metadata cluster at leader {}",
                chosen_node, leader
            );
            cluster.nodes[usize::try_from(u32::from(leader)).expect("to fit into usize") - 1]
                .remove_metadata_member(chosen_node)
                .await?;
        } else {
            // add metadata member
            info!("Add node {} to the metadata cluster", chosen_node);
            cluster.nodes[usize::try_from(u32::from(chosen_node)).expect("to fit into usize") - 1]
                .add_as_metadata_member()
                .await?;
        }

        status_rx.mark_unchanged();

        cluster
            .wait_check_healthy(HealthCheck::MetadataServer, expected_recovery_duration)
            .await
            .expect("the cluster to be healthy within the recovery duration");

        // wait for a successful read-modify-write operation
        tokio::time::timeout(expected_recovery_duration, status_rx.changed()).await.expect("we should be able to perform our read-modify-write operation within the recovery duration").expect("the read-modify-write task should not fail");

        Ok(())
    };

    while start_reconfiguration.elapsed() < test_duration {
        if let Err(err) = step().await {
            debug!("Test step failed with {err}. Retrying");
            // let's wait until we obtain the metadata cluster status with a known leader
            tokio::time::sleep(Duration::from_millis(50)).await;
        } else {
            successful_reconfigurations += 1;
        }
    }

    read_modify_write_task.cancel();
    read_modify_write_task.await?.into_test_result()?;

    assert!(
        successful_reconfigurations > 2,
        "We expect successfully reconfigure the metadata cluster"
    );

    // check one last time that all nodes are healthy
    cluster.wait_healthy(expected_recovery_duration).await?;
    cluster.graceful_shutdown(Duration::from_secs(3)).await?;

    Ok(())
}
