// Copyright (c) 2023 - 2025 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::num::NonZeroU8;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::anyhow;
use enumset::EnumSet;
use futures_util::StreamExt;
use googletest::{IntoTestResult, fail};
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tonic::transport::Channel;
use tracing::info;
use url::Url;

use restate_core::network::net_util::{DNSResolution, create_tonic_channel};
use restate_core::protobuf::cluster_ctrl_svc::{
    ClusterStateRequest, CreatePartitionSnapshotRequest,
    cluster_ctrl_svc_client::ClusterCtrlSvcClient, new_cluster_ctrl_client,
};
use restate_local_cluster_runner::cluster::Cluster;
use restate_local_cluster_runner::node::{BinarySource, HealthCheck, NodeSpec, TerminationSignal};
use restate_test_util::tempdir;
use restate_types::config::{Configuration, LogFormat, NetworkingOptions, SnapshotType};
use restate_types::identifiers::PartitionId;
use restate_types::logs::metadata::ProviderKind::Replicated;
use restate_types::logs::metadata::{NodeSetSize, ProviderConfiguration, ReplicatedLogletConfig};
use restate_types::net::address::PeerNetAddress;
use restate_types::protobuf::cluster::RunMode;
use restate_types::protobuf::cluster::node_state::State;
use restate_types::replication::ReplicationProperty;

#[derive(Deserialize)]
struct LatestSnapshotRef {
    retained_snapshots: Vec<SnapshotRef>,
}

#[derive(Deserialize)]
struct SnapshotRef {
    path: String,
}

#[derive(Deserialize)]
struct SnapshotMetadata {
    #[serde(default)]
    file_keys: std::collections::BTreeMap<String, String>,
}

/// How the chaos test damages an SST that only the latest snapshot references.
#[derive(Clone, Copy, Debug)]
enum Corruption {
    /// Remove the object, as a lost or deleted object would be.
    Delete,
    /// Flip bytes in the middle of the object. Its size stays the same and so does its
    /// fingerprint, a hash of the file's tail, so neither the restore's size check nor upload
    /// deduplication can tell the object apart from a valid one; only the block checksums
    /// verified during the restore reveal the damage.
    Overwrite,
}

const CORRUPTIONS: [Corruption; 2] = [Corruption::Delete, Corruption::Overwrite];

impl Corruption {
    fn index(self) -> usize {
        self as usize
    }

    /// Damages the SST at `path`, or leaves it alone if it is too small to overwrite safely.
    fn apply(self, path: &Path) -> anyhow::Result<bool> {
        match self {
            Corruption::Delete => std::fs::remove_file(path)?,
            Corruption::Overwrite => {
                let mut bytes = std::fs::read(path)?;
                // Stay in the second quarter, clear of the tail the fingerprint hashes: a damaged
                // footer or properties block would make this a different, or unreadable, SST rather
                // than one that only fails RocksDB's block checksums.
                let region = bytes.len() / 4;
                if region == 0 {
                    return Ok(false);
                }
                for byte in &mut bytes[region..2 * region] {
                    *byte = !*byte;
                }
                std::fs::write(path, &bytes)?;
            }
        }
        Ok(true)
    }

    fn describe(self) -> &'static str {
        match self {
            Corruption::Delete => "deleting",
            Corruption::Overwrite => "overwriting bytes of",
        }
    }
}

fn corrupt_latest_snapshot(
    snapshots_dir: &Path,
    partition_id: u32,
    corruption: Corruption,
) -> anyhow::Result<Option<PathBuf>> {
    let partition_dir = snapshots_dir.join(partition_id.to_string());
    let latest_json = partition_dir.join("latest.json");

    let latest: LatestSnapshotRef = serde_json::from_str(&std::fs::read_to_string(&latest_json)?)?;

    if latest.retained_snapshots.len() < 2 {
        return Ok(None);
    }

    let latest_metadata_path = partition_dir
        .join(&latest.retained_snapshots[0].path)
        .join("metadata.json");
    let latest_metadata: SnapshotMetadata =
        serde_json::from_str(&std::fs::read_to_string(&latest_metadata_path)?)?;
    let latest_ssts: HashSet<_> = latest_metadata.file_keys.values().collect();

    let mut older_ssts = HashSet::new();
    for older_ref in &latest.retained_snapshots[1..] {
        let metadata_path = partition_dir.join(&older_ref.path).join("metadata.json");
        if let Ok(content) = std::fs::read_to_string(&metadata_path)
            && let Ok(metadata) = serde_json::from_str::<SnapshotMetadata>(&content)
        {
            older_ssts.extend(metadata.file_keys.values().cloned());
        }
    }

    let exclusive_ssts: Vec<_> = latest_ssts
        .iter()
        .filter(|sst| !older_ssts.contains(**sst))
        .collect();

    if exclusive_ssts.is_empty() {
        return Ok(None);
    }

    let sst = partition_dir.join(exclusive_ssts[0]);
    if !corruption.apply(&sst)? {
        return Ok(None);
    }
    info!(
        "Corrupted latest snapshot of partition {} by {} {:?}",
        partition_id,
        corruption.describe(),
        sst
    );

    Ok(Some(sst))
}

#[test_log::test(restate_core::test(flavor = "multi_thread", worker_threads = 4))]
async fn incremental_snapshot_chaos() -> googletest::Result<()> {
    const NUM_NODES: u32 = 3;
    const NUM_PARTITIONS: u32 = 3;
    const DEFAULT_CHAOS_DURATION_SECS: u64 = 30;
    const EXPECTED_RECOVERY_DURATION: Duration = Duration::from_secs(15);
    const RETAIN_SNAPSHOTS: u8 = 3;
    const MAX_WAIT_TIMEOUT: Duration = Duration::from_secs(60);

    let chaos_duration_secs: u64 = std::env::var("CHAOS_DURATION_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_CHAOS_DURATION_SECS);
    let chaos_duration = Duration::from_secs(chaos_duration_secs);
    info!("Chaos test duration: {} seconds", chaos_duration_secs);

    let mut base_config = Configuration::new_unix_sockets();
    base_config.common.default_num_partitions = NUM_PARTITIONS.try_into()?;
    base_config.bifrost.default_provider = Replicated;
    base_config.common.log_filter = "warn,restate=info,restate_partition_store=debug".to_owned();
    base_config.common.log_format = LogFormat::Compact;
    base_config.common.log_disable_ansi_codes = true;

    let snapshots_dir = tempdir()?;
    base_config.worker.snapshots.destination = Some(
        Url::from_file_path(snapshots_dir.path())
            .unwrap()
            .to_string(),
    );
    base_config.worker.snapshots.experimental_snapshot_type = SnapshotType::Incremental;
    base_config.worker.snapshots.num_retained = NonZeroU8::new(RETAIN_SNAPSHOTS).unwrap();
    base_config.worker.snapshots.check_interval = Some(Duration::from_millis(100).into());

    let nodes = NodeSpec::new_test_nodes(
        base_config.clone(),
        BinarySource::CargoTest,
        EnumSet::all(),
        NUM_NODES,
        false,
    );

    let mut cluster = Box::pin(
        Cluster::builder()
            .cluster_name("incremental-snapshot-chaos")
            .nodes(nodes)
            .temp_base_dir("incremental_snapshot_chaos")
            .build()
            .start(),
    )
    .await?;

    let replicated_loglet_config = ReplicatedLogletConfig {
        target_nodeset_size: NodeSetSize::default(),
        replication_property: ReplicationProperty::new_unchecked(2),
    };

    info!("Provisioning the cluster");
    cluster.nodes[0]
        .provision_cluster(
            None,
            ReplicationProperty::new_unchecked(2),
            Some(ProviderConfiguration::Replicated(replicated_loglet_config)),
            EnumSet::empty(),
        )
        .await
        .into_test_result()?;

    let worker_1 = &cluster.nodes[0];
    let mut worker_1_ready = worker_1.lines("Partition [0-9]+ started".parse()?);

    info!("Waiting until the cluster is healthy");
    cluster.wait_healthy(Duration::from_secs(60)).await?;

    info!("Waiting until node-1 has started the partition processor");
    worker_1_ready.next().await;
    drop(worker_1_ready);

    let mut client = new_cluster_ctrl_client(
        create_tonic_channel(
            cluster.nodes[0].advertised_address().clone(),
            &NetworkingOptions::default(),
            DNSResolution::Gai,
        ),
        &base_config.networking,
    );

    info!("Waiting until partition processors have become leaders");
    wait_all_partitions_active(&mut client, NUM_PARTITIONS, MAX_WAIT_TIMEOUT).await?;

    let (running_tx, running_rx) = oneshot::channel();
    let addr: SocketAddr = ([127, 0, 0, 1], 0).into();
    let listener = TcpListener::bind(addr).await?;
    let addr = listener.local_addr()?;
    let mock_svc_port = addr.port();

    tokio::spawn(async move {
        info!("Starting mock service on http://{}", addr);
        if let Err(e) = mock_service_endpoint::listener::run_listener(listener, || {
            let _ = running_tx.send(());
        })
        .await
        {
            panic!("Error running listener: {e:?}");
        }
    });

    running_rx.await?;

    let worker_1 = &cluster.nodes[0];
    let admin_uds = worker_1
        .admin_address()
        .clone()
        .unwrap()
        .into_address()
        .unwrap();
    let PeerNetAddress::Uds(admin_uds) = admin_uds else {
        panic!("admin address must be a unix domain socket");
    };
    let admin_http_client = reqwest::Client::builder().unix_socket(admin_uds).build()?;
    let registration_response = admin_http_client
        .post("http://localhost/deployments")
        .header("content-type", "application/json")
        .json(&serde_json::json!({ "uri": format!("http://127.0.0.1:{mock_svc_port}") }))
        .send()
        .await?;
    assert!(registration_response.status().is_success());

    let ingress_clients: Vec<_> = cluster
        .nodes
        .iter()
        .map(|node| {
            let ingress_uds = node
                .ingress_address()
                .clone()
                .unwrap()
                .into_address()
                .unwrap();
            let PeerNetAddress::Uds(ingress_uds) = ingress_uds else {
                panic!("ingress address must be a unix domain socket");
            };
            reqwest::Client::builder()
                .unix_socket(ingress_uds)
                .build()
                .unwrap()
        })
        .collect();

    // make sure we have at least one snapshot per partition before chaos starts
    info!("Creating initial snapshots for all partitions");
    for partition_id in 0..NUM_PARTITIONS {
        let partition_dir = snapshots_dir.path().join(partition_id.to_string());
        let latest_json = partition_dir.join("latest.json");
        let start = Instant::now();
        while !latest_json.exists() && start.elapsed() < Duration::from_secs(5) {
            let _ = client
                .create_partition_snapshot(CreatePartitionSnapshotRequest {
                    partition_id,
                    min_target_lsn: None,
                    trim_log: false,
                })
                .await;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert!(
            latest_json.exists(),
            "Initial snapshot should have been created for partition {}",
            partition_id
        );
    }
    info!("Initial snapshots created for all partitions");

    let (success_tx, success_rx) = watch::channel(0u32);
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    info!("Starting incremental snapshot chaos test");

    let health_check_task = {
        let ingress_clients = ingress_clients.clone();
        let success_tx = success_tx.clone();
        let num_nodes = ingress_clients.len();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = shutdown_rx => {}
                _ = async {
                    let mut counter = 0u64;
                    loop {
                        let partition = (counter as u32) % NUM_PARTITIONS;
                        let node_idx = (counter as usize) % num_nodes;
                        counter = counter.wrapping_add(1);

                        let url = format!("http://localhost/Counter/{partition}/get");
                        let mut success = false;
                        let result: Result<reqwest::Response, _> =
                            ingress_clients[node_idx].post(&url).send().await;
                        if result.is_ok_and(|r| r.status().is_success()) {
                            success = true;
                        } else {
                            for (i, client) in ingress_clients.iter().enumerate() {
                                if i == node_idx {
                                    continue;
                                }
                                let result: Result<reqwest::Response, _> = client.post(&url).send().await;
                                if result.is_ok_and(|r| r.status().is_success()) {
                                    success = true;
                                    break;
                                }
                            }
                        }
                        if success {
                            success_tx.send_modify(|v| *v += 1);
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                } => {}
            }
        })
    };

    let chaos_start = Instant::now();
    let num_nodes = cluster.nodes.len();
    let mut invocation_counter = 0u64;
    let mut iteration = 0u64;
    // Corruptions that the restarted node had to recover from, per mode, and fallback restores
    // seen. The modes alternate so both a missing and a mutated SST are exercised.
    let mut corruptions_by_mode = [0usize; CORRUPTIONS.len()];
    let mut fallback_restores_by_mode = [0usize; CORRUPTIONS.len()];
    let mut fallback_restores = 0usize;
    let mut acked_sum = [0i64; NUM_PARTITIONS as usize];
    let mut attempted_sum = [0i64; NUM_PARTITIONS as usize];
    let mut success_rx = success_rx.clone();

    // Past the configured duration, keep going until both corruption modes ran, bounded so an
    // environment that cannot produce exclusive SSTs still ends the test.
    let max_chaos_duration = chaos_duration * 2;
    while chaos_start.elapsed() < chaos_duration
        || (corruptions_by_mode.contains(&0) && chaos_start.elapsed() < max_chaos_duration)
    {
        info!("Chaos iteration {}", iteration);

        for i in 0..10u64 {
            let counter_key = ((invocation_counter + i) % NUM_PARTITIONS as u64) as usize;
            let node_idx = (iteration as usize) % num_nodes;
            let url = format!("http://localhost/Counter/{counter_key}/add");
            let client = if cluster.nodes[node_idx].pid().is_some() {
                &ingress_clients[node_idx]
            } else {
                cluster
                    .nodes
                    .iter()
                    .position(|n| n.pid().is_some())
                    .map(|idx| &ingress_clients[idx])
                    .unwrap_or(&ingress_clients[0])
            };
            let delta = 1i32;
            attempted_sum[counter_key] += i64::from(delta);
            let result: Result<reqwest::Response, _> = client
                .post(&url)
                .header("content-type", "application/json")
                .body(delta.to_string())
                .send()
                .await;
            if result.is_ok_and(|r| r.status().is_success()) {
                acked_sum[counter_key] += i64::from(delta);
                success_tx.send_modify(|v| *v += 1);
            }
            invocation_counter += 1;
        }

        let partition_id = (iteration % NUM_PARTITIONS as u64) as u32;

        let client_node_idx = cluster
            .nodes
            .iter()
            .position(|n| n.pid().is_some())
            .unwrap_or(0);

        let mut client = new_cluster_ctrl_client(
            create_tonic_channel(
                cluster.nodes[client_node_idx].advertised_address().clone(),
                &NetworkingOptions::default(),
                DNSResolution::Gai,
            ),
            &base_config.networking,
        );

        let snapshot_result = client
            .create_partition_snapshot(CreatePartitionSnapshotRequest {
                partition_id,
                min_target_lsn: None,
                trim_log: true,
            })
            .await;

        let mut corruption = None;
        let mut corrupted_path = None;
        if let Ok(response) = snapshot_result {
            info!(
                "Snapshot created for partition {} at LSN {}",
                partition_id,
                response.into_inner().min_applied_lsn
            );

            if iteration >= 2 && iteration.is_multiple_of(2) {
                let attempted = corruptions_by_mode.iter().sum::<usize>();
                let mode = CORRUPTIONS[attempted % CORRUPTIONS.len()];
                match corrupt_latest_snapshot(snapshots_dir.path(), partition_id, mode) {
                    Ok(Some(path)) => {
                        corruption = Some(mode);
                        corrupted_path = Some(path);
                        info!(
                            "Corrupted latest snapshot for partition {}, fallback should be used",
                            partition_id
                        );
                    }
                    Ok(None) => {
                        info!(
                            "Could not corrupt partition {} (no exclusive SSTs or < 2 retained snapshots)",
                            partition_id
                        );
                    }
                    Err(e) => {
                        info!("Failed to corrupt partition {}: {}", partition_id, e);
                    }
                }
            }
        }

        // After a corruption, restart a node that hosts the corrupted partition, so that its
        // restore has to fall back past the corrupted snapshot.
        let mut node_to_restart = (iteration as usize) % num_nodes;
        let mut expect_fallback = false;
        if let Some(mode) = corruption {
            match nodes_hosting_partition(&mut client, partition_id).await {
                Ok(hosts) => {
                    if let Some(idx) = cluster.nodes.iter().position(|n| {
                        n.config()
                            .common
                            .force_node_id
                            .is_some_and(|id| hosts.contains(&u32::from(id)))
                    }) {
                        node_to_restart = idx;
                        corruptions_by_mode[mode.index()] += 1;
                        expect_fallback = true;
                    }
                }
                Err(e) => info!("Could not find nodes hosting partition {partition_id}: {e}"),
            }
        }
        let node_name;
        let db_dir;
        {
            let node = &mut cluster.nodes[node_to_restart];
            node_name = node.node_name().to_owned();
            db_dir = node.config().common.base_dir().join(&node_name).join("db");

            info!("Restarting node '{}' with data wipe", node_name);

            node.terminate()?;
            let _ = node.status().await;

            if db_dir.exists() {
                std::fs::remove_dir_all(&db_dir)?;
            }

            // killing a node can potentially leave stale leases lying around, causing flakiness
            if let Err(e) = node.restart(TerminationSignal::Sigterm).await {
                fail!("Failed to restart node: {e}")?;
            }
        }

        // Watch the restarted node's restore log lines. The stream is drained continuously so
        // the node's log pump is never blocked on it.
        let mut restore_lines = Box::pin(cluster.nodes[node_to_restart].lines(
            "(Found partition snapshot, restoring it|Restored from fallback snapshot)".parse()?,
        ));
        let mut restores = RestoreLog::default();

        let health = cluster.wait_check_healthy(HealthCheck::Worker, Duration::from_secs(30));
        let mut health = std::pin::pin!(health);
        let health_result = loop {
            tokio::select! {
                result = &mut health => break result,
                Some(line) = restore_lines.next() => restores.record(&line),
            }
        };
        if let Err(e) = health_result {
            fail!("Failed to wait for cluster health: {e}")?;
        }

        // Keep reading until restores have gone quiet: up to 30s for the first one (restores are
        // slow on a loaded machine), then 1s after the last line, as each partition logs its own.
        // After a corruption, wait the full 30s for the fallback line: the node also restores
        // its other partitions, which can log first. Health checks don't wait for restores.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let waiting_for_fallback = expect_fallback && restores.fallbacks == 0;
            let wait_until = if restores.restored && !waiting_for_fallback {
                tokio::time::Instant::now() + Duration::from_secs(1)
            } else {
                deadline
            };
            match tokio::time::timeout_at(wait_until, restore_lines.next()).await {
                Ok(Some(line)) => restores.record(&line),
                _ => break,
            }
        }
        // Stop watching: an unread stream would block the node's log pump while we wait below.
        drop(restore_lines);
        if !restores.restored {
            fail!(
                "Node '{}' did not restore any partition from snapshot after data wipe",
                node_name
            )?;
        }
        fallback_restores += restores.fallbacks;
        if expect_fallback && let Some(mode) = corruption {
            fallback_restores_by_mode[mode.index()] += restores.fallbacks;
        }
        info!("Node '{}' restored from snapshot", node_name);

        success_rx.mark_unchanged();
        tokio::time::timeout(EXPECTED_RECOVERY_DURATION, success_rx.changed())
            .await
            .map_err(|_| {
                anyhow!("Failed to process requests within the expected recovery duration")
            })
            .into_test_result()??;

        if let Some(path) = corrupted_path.as_ref()
            && matches!(corruption, Some(Corruption::Overwrite))
        {
            // Upload dedup by key and size would otherwise keep reusing the overwritten object.
            std::fs::remove_file(path)?;
        }

        iteration += 1;
    }

    let _ = shutdown_tx.send(());
    let _ = health_check_task.await;

    info!("Waiting for applied LSN convergence");
    let mut final_client = new_cluster_ctrl_client(
        create_tonic_channel(
            cluster.nodes[0].advertised_address().clone(),
            &NetworkingOptions::default(),
            DNSResolution::Gai,
        ),
        &base_config.networking,
    );

    const PARTITION_REPLICATION: usize = 2;
    for partition_id in 0..NUM_PARTITIONS {
        applied_lsn_converged(
            &mut final_client,
            PARTITION_REPLICATION,
            PartitionId::from(partition_id as u16),
            MAX_WAIT_TIMEOUT,
        )
        .await?;
        info!("Partition {} converged", partition_id);
    }

    let exercised_corruptions: usize = corruptions_by_mode.iter().sum();
    info!(
        "Corruptions exercised: {} ({:?}), fallback restores: {fallback_restores} ({fallback_restores_by_mode:?})",
        exercised_corruptions, corruptions_by_mode
    );
    for (idx, corruption) in CORRUPTIONS.iter().enumerate() {
        assert!(
            corruptions_by_mode[idx] > 0,
            "{corruption:?} was never exercised during the chaos run"
        );
        assert!(
            fallback_restores_by_mode[idx] > 0,
            "{corruption:?} corrupted {} snapshot(s), but no restore fell back to an older snapshot",
            corruptions_by_mode[idx]
        );
    }

    // Verify that no acknowledged counter updates were lost or corrupted across restarts and
    // fallback restores. Requests that errored at the HTTP layer may still have committed, so
    // the persisted value must lie in [acked_sum, attempted_sum].
    for counter_key in 0..NUM_PARTITIONS as usize {
        assert!(
            acked_sum[counter_key] > 0,
            "Counter/{counter_key} should have acknowledged updates"
        );
        let url = format!("http://localhost/Counter/{counter_key}/get");
        let response = ingress_clients[0].post(&url).send().await?;
        assert!(
            response.status().is_success(),
            "Counter/{counter_key}/get failed: {}",
            response.status()
        );
        let value: i64 = response.json().await?;
        assert!(
            value >= acked_sum[counter_key] && value <= attempted_sum[counter_key],
            "Counter/{counter_key} value {value} out of expected range [{}..={}]",
            acked_sum[counter_key],
            attempted_sum[counter_key]
        );
        info!(
            "Counter/{counter_key} verified: value={value} (acked={}, attempted={})",
            acked_sum[counter_key], attempted_sum[counter_key]
        );
    }

    let total_ops = *success_rx.borrow();
    info!(
        "Chaos test completed. Total successful operations: {}",
        total_ops
    );
    assert!(
        total_ops > 0,
        "Should have processed at least some operations successfully"
    );

    for partition_id in 0..NUM_PARTITIONS {
        let partition_dir = snapshots_dir.path().join(partition_id.to_string());
        let latest_json = partition_dir.join("latest.json");
        assert!(
            latest_json.exists(),
            "Snapshot metadata should exist for partition {}",
            partition_id
        );
    }

    info!("Incremental snapshot chaos test passed!");
    cluster.graceful_shutdown(Duration::from_secs(10)).await?;

    Ok(())
}

async fn wait_all_partitions_active(
    client: &mut ClusterCtrlSvcClient<Channel>,
    expected_partitions: u32,
    timeout: Duration,
) -> googletest::Result<()> {
    let start = Instant::now();
    loop {
        if start.elapsed() > timeout {
            fail!(
                "Timeout waiting for {} partitions to become active",
                expected_partitions
            )?;
        }

        let cluster_state = client
            .get_cluster_state(ClusterStateRequest {})
            .await?
            .into_inner()
            .cluster_state
            .unwrap();

        let active_partitions: u32 = cluster_state
            .nodes
            .values()
            .map(|n| {
                n.state
                    .as_ref()
                    .map(|s| match s {
                        State::Alive(s) => s
                            .partitions
                            .values()
                            .filter(|p| {
                                RunMode::try_from(p.effective_mode)
                                    .is_ok_and(|m| m == RunMode::Leader)
                            })
                            .count() as u32,
                        _ => 0,
                    })
                    .unwrap_or(0)
            })
            .sum();

        if active_partitions >= expected_partitions {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Ok(())
}

async fn applied_lsn_converged(
    client: &mut ClusterCtrlSvcClient<Channel>,
    expected_processors: usize,
    partition_id: PartitionId,
    timeout: Duration,
) -> googletest::Result<()> {
    assert!(expected_processors > 0);
    info!(
        "Waiting for {} partition processor(s) to converge on the same applied LSN for partition {}",
        expected_processors, partition_id
    );

    let start = Instant::now();
    loop {
        if start.elapsed() > timeout {
            fail!(
                "Timeout waiting for {} processors to converge on partition {}",
                expected_processors,
                partition_id
            )?;
        }

        let cluster_state = match client.get_cluster_state(ClusterStateRequest {}).await {
            Ok(response) => response.into_inner().cluster_state.unwrap(),
            Err(_) => {
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
        };

        let applied_lsns: Vec<_> = cluster_state
            .nodes
            .values()
            .filter_map(|n| {
                n.state.as_ref().and_then(|s| match s {
                    State::Alive(s) => s
                        .partitions
                        .get(&partition_id.into())
                        .and_then(|p| p.last_applied_log_lsn)
                        .map(|lsn| lsn.value),
                    _ => None,
                })
            })
            .collect();

        if applied_lsns.len() >= expected_processors
            && !applied_lsns.is_empty()
            && applied_lsns.iter().all(|lsn| *lsn == applied_lsns[0])
        {
            info!(
                "Partition {} converged at LSN {}",
                partition_id, applied_lsns[0]
            );
            break;
        }

        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Ok(())
}

async fn nodes_hosting_partition(
    client: &mut ClusterCtrlSvcClient<Channel>,
    partition_id: u32,
) -> anyhow::Result<Vec<u32>> {
    let cluster_state = client
        .get_cluster_state(ClusterStateRequest {})
        .await?
        .into_inner()
        .cluster_state
        .ok_or_else(|| anyhow!("no cluster state"))?;
    Ok(cluster_state
        .nodes
        .into_iter()
        .filter(|(_, n)| {
            matches!(&n.state, Some(State::Alive(s)) if s.partitions.contains_key(&partition_id))
        })
        .map(|(id, _)| id)
        .collect())
}

#[derive(Default)]
struct RestoreLog {
    restored: bool,
    fallbacks: usize,
}

impl RestoreLog {
    fn record(&mut self, line: &str) {
        self.restored = true;
        if line.contains("Restored from fallback snapshot") {
            self.fallbacks += 1;
        }
    }
}
