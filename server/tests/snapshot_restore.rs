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

use std::collections::BTreeSet;
use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use enumset::EnumSet;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::Code;
use tonic::transport::Channel;
use tracing::info;
use url::Url;

use mock_service_endpoint::handler::Gates;
use restate_core::network::net_util::{DNSResolution, create_tonic_channel};
use restate_core::protobuf::cluster_ctrl_svc::{
    ClusterStateRequest, CreatePartitionSnapshotRequest,
    cluster_ctrl_svc_client::ClusterCtrlSvcClient, new_cluster_ctrl_client,
};
use restate_core::protobuf::node_ctl_svc::{
    ClusterRestoreRequest, ProvisionClusterRequest, new_node_ctl_client,
};
use restate_local_cluster_runner::cluster::{Cluster, StartedCluster};
use restate_local_cluster_runner::node::{BinarySource, NodeSpec, TerminationSignal};
use restate_types::config::{Configuration, LogFormat, NetworkingOptions};
use restate_types::identifiers::{PartitionId, ServiceId, WithPartitionKey};
use restate_types::logs::metadata::ProviderKind::Replicated;
use restate_types::logs::metadata::{NodeSetSize, ProviderConfiguration, ReplicatedLogletConfig};
use restate_types::net::address::PeerNetAddress;
use restate_types::nodes_config::ClusterFeature;
use restate_types::partition_table::{FindPartition, PartitionTable};
use restate_types::protobuf::cluster::RunMode;
use restate_types::protobuf::cluster::node_state::State;
use restate_types::replication::ReplicationProperty;
use restate_types::{Version, config::SnapshotsOptions};

mod common;

const NUM_PARTITIONS: u16 = 4;
const NUM_NODES: u32 = 3;
const TIMEOUT: Duration = Duration::from_secs(120);

/// A cluster is restored from the partition snapshots of another cluster, which were taken at
/// different times while its partitions sent messages to each other, and continues from them:
/// the state of every partition is the one of its snapshot, the registered deployment is known
/// again, and new messages between all partitions arrive. An invocation that answers a call
/// which the caller's partition has no memory of doesn't stop that partition. A cluster restored
/// from the restored cluster's snapshots works the same.
#[test_log::test(tokio::test)]
async fn restore_cluster_from_partition_snapshots() -> anyhow::Result<()> {
    let repositories = restate_test_util::tempdir()?;
    let repository = |name: &str| {
        Url::from_file_path(repositories.path().join(name))
            .unwrap()
            .to_string()
    };
    let (mock_svc_port, gates) = start_mock_service().await?;

    // One counter per partition.
    let keys = keys_per_partition("key");
    // The counter of partition 0 calls the one of partition 2, see below.
    let gated_keys = keys_per_partition("gated");
    let (caller, callee) = (&gated_keys[0], &gated_keys[2]);
    let mut expected = [0; NUM_PARTITIONS as usize];
    let all_pairs = || {
        (0..keys.len()).flat_map(|from| {
            (0..keys.len())
                .filter(move |to| *to != from)
                .map(move |to| (from, to))
        })
    };

    info!("Starting the cluster that the snapshots are taken of");
    let mut source = TestCluster::start("source", &repository("source")).await?;
    source.cluster.nodes[0]
        .provision_cluster(
            Some(NUM_PARTITIONS.try_into()?),
            ReplicationProperty::new_unchecked(2),
            Some(log_provider()),
            EnumSet::empty(),
        )
        .await?;
    source.wait_ready().await?;
    source.register_deployment(mock_svc_port).await?;

    // Every partition changes its own state and sends a message to every other partition.
    for (partition, key) in keys.iter().enumerate() {
        source.add(key, 10).await?;
        expected[partition] += 10;
    }
    for (from, to) in all_pairs() {
        source.relay(&keys[from], &keys[to], 1).await?;
        expected[to] += 1;
    }
    source.await_counters(&keys, &expected).await?;
    // An invocation of partition 0 has started when its partition is snapshotted, and makes a
    // call to partition 2 afterwards. The callee is still running when its partition is
    // snapshotted. The later snapshot holds an invocation that will answer a call which the
    // earlier one doesn't know of.
    let caller_invocation = source
        .send(
            caller,
            "gated_call",
            serde_json::json!({ "key": callee, "value": 10 }),
        )
        .await?;
    within("the caller has started", async {
        gates.arrived(caller, 1).await;
        Ok(())
    })
    .await?;
    source.await_pinned_deployment(&caller_invocation).await?;
    // Partitions 0 and 1 are snapshotted now, 2 and 3 after more messages. The later
    // snapshots have applied messages that the earlier ones have not sent yet.
    for partition in [0, 1] {
        source.snapshot(partition).await?;
    }
    gates.open(caller);
    within("the callee has started", async {
        gates.arrived(callee, 1).await;
        Ok(())
    })
    .await?;
    // the restored caller waits again before it makes its call
    gates.close(caller);
    let mut restored = expected;
    for (from, to) in all_pairs() {
        source.relay(&keys[from], &keys[to], 1).await?;
        expected[to] += 1;
    }
    source.await_counters(&keys, &expected).await?;
    for partition in [2, 3] {
        source.snapshot(partition).await?;
        restored[partition as usize] = expected[partition as usize];
    }
    // What happens after a partition's snapshot is lost.
    for key in &keys {
        source.add(key, 100).await?;
    }
    source.shutdown().await?;

    // Two generations: a cluster restored from the first one's snapshots, and one restored
    // from the snapshots of that.
    let mut expected = restored;
    let mut restore_from = "source";
    for name in ["restored", "restored-again"] {
        info!("Restoring cluster '{name}' from the snapshots of '{restore_from}'");
        let mut cluster = TestCluster::start(name, &repository(name)).await?;
        cluster.cluster.nodes[0]
            .provision_cluster_from_snapshots(
                &repository(restore_from),
                ClusterFeature::default_features(),
                ReplicationProperty::new_unchecked(2),
                Some(log_provider()),
            )
            .await?;
        cluster.wait_ready().await?;

        // The restore can be queried: where every partition comes from, and that no replica
        // is still busy starting.
        let partitions = cluster
            .sql("SELECT partition_id, restore_id, restore_source FROM cluster.partitions ORDER BY partition_id")
            .await?;
        assert_eq!(partitions.len(), usize::from(NUM_PARTITIONS));
        for partition in &partitions {
            assert_eq!(partition["restore_id"], partitions[0]["restore_id"]);
            assert!(partition["restore_id"].is_string(), "{partition}");
            assert_eq!(
                partition["restore_source"],
                repository(restore_from).as_str()
            );
        }
        within("every replica has reached its log", async {
            loop {
                let starting = cluster
                    .sql("SELECT partition_id, plain_node_id, start_phase FROM cluster.partition_state WHERE start_failures IS NOT NULL")
                    .await?;
                if starting.is_empty() {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await?;

        // The partitions have the state of their snapshots, although the cluster started with
        // empty disks. Reading it invokes the deployment, which is known from the restored
        // schema: it's not registered again.
        cluster.await_counters(&keys, &expected).await?;

        if name == "restored" {
            // The callee finishes and answers the call that the caller's partition doesn't
            // know of.
            gates.open(callee);
            assert_eq!(cluster.get(callee).await?, 10);
            // Partition 0 has dropped the answer and carries on: it applies a message that
            // partition 2 sent afterwards.
            cluster.relay(&keys[2], &keys[0], 1).await?;
            expected[0] += 1;
            cluster.await_counters(&keys, &expected).await?;
            // The caller makes its call again, and gets the answer of its new callee.
            gates.open(caller);
            assert_eq!(cluster.get(caller).await?, 20);
            assert_eq!(cluster.get(callee).await?, 20);
        }

        // New messages arrive between all partitions, also at the partitions whose snapshot
        // had applied more messages of the sender than the sender's snapshot had sent.
        for round in 0..2 {
            for (from, to) in all_pairs() {
                cluster.relay(&keys[from], &keys[to], 1).await?;
                expected[to] += 1;
            }
            cluster.await_counters(&keys, &expected).await?;

            if round == 0 {
                // A restarted node continues from its local stores.
                info!("Restarting a node of cluster '{name}'");
                cluster.cluster.nodes[1]
                    .restart(TerminationSignal::Sigterm)
                    .await?;
                cluster.wait_ready().await?;
                cluster.await_counters(&keys, &expected).await?;
            }
        }

        for partition in 0..u32::from(NUM_PARTITIONS) {
            cluster.snapshot(partition).await?;
        }
        cluster.shutdown().await?;
        restore_from = name;
    }

    // A restore that can't finish says why. The snapshot of partition 0 has lost its files:
    // the restore is accepted, because the snapshot's description is there, but no node can
    // download it.
    let lost_partition = repositories.path().join(restore_from).join("0");
    let mut lost_files = 0;
    for snapshot in std::fs::read_dir(&lost_partition)? {
        let snapshot = snapshot?.path();
        if !snapshot.is_dir() {
            continue;
        }
        for file in std::fs::read_dir(snapshot)? {
            let file = file?.path();
            if file.extension().is_some_and(|extension| extension == "sst") {
                std::fs::remove_file(file)?;
                lost_files += 1;
            }
        }
    }
    ensure!(lost_files > 0, "partition 0 has no snapshot files to lose");

    info!("Restoring cluster 'incomplete' from the damaged snapshots of '{restore_from}'");
    let mut cluster = TestCluster::start("incomplete", &repository("incomplete")).await?;
    cluster.cluster.nodes[0]
        .provision_cluster_from_snapshots(
            &repository(restore_from),
            ClusterFeature::default_features(),
            ReplicationProperty::new_unchecked(2),
            Some(log_provider()),
        )
        .await?;
    let failing = within("the replicas of partition 0 report that they can't start", async {
        loop {
            let failing = cluster
                .sql("SELECT partition_id, plain_node_id, start_failures, start_last_error FROM cluster.partition_state WHERE start_failures >= 2")
                .await?;
            if failing.len() >= 2 {
                return Ok(failing);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await?;
    info!("The replicas that can't start: {failing:?}");
    for replica in &failing {
        assert_eq!(replica["partition_id"], 0, "{replica}");
        let error = replica["start_last_error"].as_str().unwrap_or_default();
        assert!(error.contains(".sst"), "{replica}");
    }
    // the other partitions are restored and get their leaders
    within(
        "the partitions with a complete snapshot have leaders",
        async {
            loop {
                if cluster.leaders().await? == BTreeSet::from([1, 2, 3]) {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        },
    )
    .await?;
    cluster.shutdown().await?;

    Ok(())
}

/// A cluster can't be restored from a repository that it would write its own snapshots to, nor
/// from one without snapshots. The failed attempts leave it unprovisioned.
#[test_log::test(tokio::test)]
async fn restore_is_refused_without_usable_snapshots() -> anyhow::Result<()> {
    let repositories = restate_test_util::tempdir()?;
    let own = Url::from_file_path(repositories.path().join("own"))
        .unwrap()
        .to_string();
    let empty = Url::from_file_path(repositories.path().join("empty"))
        .unwrap()
        .to_string();
    std::fs::create_dir_all(repositories.path().join("empty"))?;

    let mut cluster = TestCluster::start("refused", &own).await?;
    let mut client = new_node_ctl_client(
        create_tonic_channel(
            cluster.cluster.nodes[0].advertised_address().clone(),
            &NetworkingOptions::default(),
            DNSResolution::Gai,
        ),
        &NetworkingOptions::default(),
    );
    for (source, expected_error) in [(&own, "of its own"), (&empty, "found no partitions")] {
        let request = ProvisionClusterRequest {
            restore: Some(ClusterRestoreRequest {
                source: source.clone(),
                features: Vec::new(),
            }),
            ..ProvisionClusterRequest::default()
        };
        let status = within("the node answers the provision request", async {
            loop {
                match client.provision_cluster(request.clone()).await {
                    // the node is still starting
                    Err(status) if status.code() == Code::Unavailable => {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                    Err(status) => return Ok(status),
                    Ok(_) => bail!("restoring from '{source}' must fail"),
                }
            }
        })
        .await?;
        assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
        assert!(
            status.message().contains(expected_error),
            "'{}' should contain '{expected_error}'",
            status.message()
        );
    }

    // it can still be provisioned
    assert!(
        cluster.cluster.nodes[0]
            .provision_cluster(
                Some(NUM_PARTITIONS.try_into()?),
                ReplicationProperty::new_unchecked(2),
                Some(log_provider()),
                EnumSet::empty(),
            )
            .await?
    );
    cluster.wait_ready().await?;
    cluster.shutdown().await?;
    Ok(())
}

fn log_provider() -> ProviderConfiguration {
    ProviderConfiguration::Replicated(ReplicatedLogletConfig {
        target_nodeset_size: NodeSetSize::default(),
        replication_property: ReplicationProperty::new_unchecked(2),
    })
}

/// A key of the `Counter` service for every partition, ordered by partition.
fn keys_per_partition(prefix: &str) -> Vec<String> {
    let partition_table =
        PartitionTable::with_equally_sized_partitions(Version::MIN, NUM_PARTITIONS);
    (0..NUM_PARTITIONS)
        .map(|partition| {
            (0..)
                .map(|i| format!("{prefix}-{i}"))
                .find(|key| {
                    let partition_key =
                        ServiceId::new(None, "Counter", key.as_str()).partition_key();
                    partition_table.find_partition_id(partition_key).ok()
                        == Some(PartitionId::from(partition))
                })
                .expect("every partition owns some key")
        })
        .collect()
}

/// Starts the deployment of the `Counter` service, and returns its port and the gates that
/// hold back its gated handlers.
async fn start_mock_service() -> anyhow::Result<(u16, Gates)> {
    let (running_tx, running_rx) = oneshot::channel();
    let addr: SocketAddr = ([127, 0, 0, 1], 0).into();
    let listener = TcpListener::bind(addr).await?;
    let port = listener.local_addr()?.port();
    let gates = Gates::default();
    tokio::spawn({
        let gates = gates.clone();
        async move {
            if let Err(e) =
                mock_service_endpoint::listener::run_listener_with_gates(listener, gates, || {
                    let _ = running_tx.send(());
                })
                .await
            {
                panic!("Error running listener: {e:?}");
            }
        }
    });
    running_rx.await?;
    Ok((port, gates))
}

async fn within<T>(
    what: &str,
    future: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    tokio::time::timeout(TIMEOUT, future)
        .await
        .with_context(|| format!("timed out waiting until {what}"))?
}

struct TestCluster {
    cluster: StartedCluster,
    ctrl: ClusterCtrlSvcClient<Channel>,
    // Requests are counted, so that every one gets its own idempotency key and can be retried.
    requests: u64,
}

impl TestCluster {
    /// Starts the nodes of a cluster that writes its snapshots to `snapshot_destination`,
    /// without provisioning it.
    async fn start(name: &str, snapshot_destination: &str) -> anyhow::Result<Self> {
        let mut config = Configuration::new_unix_sockets();
        config.common.default_num_partitions = NUM_PARTITIONS;
        config.bifrost.default_provider = Replicated;
        "restate=debug,warn".clone_into(&mut config.common.log_filter);
        config.common.log_format = LogFormat::Compact;
        config.common.log_disable_ansi_codes = true;
        config.common.gossip.gossip_suspect_interval = Duration::from_secs(1).into();
        // for `sql`
        config.common.experimental.set_query_operator_tables(true);
        config.worker.snapshots = SnapshotsOptions {
            destination: Some(snapshot_destination.to_owned()),
            ..config.worker.snapshots
        };

        let nodes = NodeSpec::new_test_nodes(
            config.clone(),
            BinarySource::CargoTest,
            EnumSet::all(),
            NUM_NODES,
            false,
        );
        let cluster = Cluster::builder()
            .cluster_name(name)
            .nodes(nodes)
            .temp_base_dir(&format!("snapshot_restore_{name}"))
            .build()
            .start()
            .await?;
        let ctrl = new_cluster_ctrl_client(
            create_tonic_channel(
                cluster.nodes[0].advertised_address().clone(),
                &NetworkingOptions::default(),
                DNSResolution::Gai,
            ),
            &config.networking,
        );
        Ok(Self {
            cluster,
            ctrl,
            requests: 0,
        })
    }

    /// Waits until the nodes are healthy and every partition has a leader.
    async fn wait_ready(&mut self) -> anyhow::Result<()> {
        self.cluster.wait_healthy(TIMEOUT).await?;
        within("every partition has a leader", async {
            loop {
                match self.leaders().await {
                    Ok(leaders) if leaders.len() == usize::from(NUM_PARTITIONS) => return Ok(()),
                    Ok(_) => {}
                    // the cluster controller may not be reachable yet
                    Err(err) => info!("Could not get the cluster state yet: {err}"),
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await
    }

    /// The partitions that have a leader.
    async fn leaders(&mut self) -> anyhow::Result<BTreeSet<u32>> {
        Ok(self
            .partition_statuses()
            .await?
            .into_iter()
            .filter(|(_, mode, _)| *mode == RunMode::Leader)
            .map(|(partition, _, _)| partition)
            .collect())
    }

    /// For every partition processor of the cluster: its partition, mode and applied LSN.
    async fn partition_statuses(&mut self) -> anyhow::Result<Vec<(u32, RunMode, u64)>> {
        let cluster_state = self
            .ctrl
            .get_cluster_state(ClusterStateRequest {})
            .await?
            .into_inner()
            .cluster_state
            .context("no cluster state")?;
        Ok(cluster_state
            .nodes
            .values()
            .filter_map(|node| match node.state.as_ref()? {
                State::Alive(alive) => Some(alive),
                _ => None,
            })
            .flat_map(|alive| {
                alive.partitions.iter().map(|(partition, status)| {
                    (
                        *partition,
                        RunMode::try_from(status.effective_mode).unwrap_or(RunMode::Unknown),
                        status
                            .last_applied_log_lsn
                            .map(|lsn| lsn.value)
                            .unwrap_or(0),
                    )
                })
            })
            .collect())
    }

    /// Snapshots the partition with everything that its leader has applied so far.
    async fn snapshot(&mut self, partition: u32) -> anyhow::Result<()> {
        within("the partition is snapshotted", async {
            let applied_lsn = self
                .partition_statuses()
                .await?
                .into_iter()
                .filter(|(id, mode, _)| *id == partition && *mode == RunMode::Leader)
                .map(|(_, _, lsn)| lsn)
                .max()
                .context("the partition has no leader")?;
            loop {
                match self
                    .ctrl
                    .create_partition_snapshot(CreatePartitionSnapshotRequest {
                        partition_id: partition,
                        min_target_lsn: Some(applied_lsn),
                        trim_log: false,
                    })
                    .await
                {
                    Ok(response) => {
                        let response = response.into_inner();
                        info!(
                            "Snapshot {} of partition {partition} includes LSN {}",
                            response.snapshot_id, response.min_applied_lsn
                        );
                        return Ok(());
                    }
                    Err(status) => {
                        info!("Could not snapshot partition {partition} yet: {status}");
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                }
            }
        })
        .await
    }

    fn http_client(address: Option<PeerNetAddress>, what: &str) -> anyhow::Result<reqwest::Client> {
        let Some(PeerNetAddress::Uds(socket)) = address else {
            bail!("the {what} address must be a unix domain socket");
        };
        Ok(reqwest::Client::builder().unix_socket(socket).build()?)
    }

    fn ingress(&self) -> anyhow::Result<reqwest::Client> {
        let address = self.cluster.nodes[0]
            .ingress_address()
            .clone()
            .map(|address| address.into_address())
            .transpose()?;
        Self::http_client(address, "ingress")
    }

    fn admin(&self) -> anyhow::Result<reqwest::Client> {
        let address = self.cluster.nodes[0]
            .admin_address()
            .clone()
            .map(|address| address.into_address())
            .transpose()?;
        Self::http_client(address, "admin")
    }

    /// The rows of a query on the cluster's tables. It runs on the distributed query engine,
    /// which asks every node about the partition processors that it starts.
    async fn sql(&self, query: &str) -> anyhow::Result<Vec<serde_json::Value>> {
        let response = self
            .admin()?
            .post("http://localhost/query")
            .header("accept", "application/json")
            .header("x-restate-query-engine", "v2")
            .header("x-restate-query-level", "operator")
            .json(&serde_json::json!({ "query": query }))
            .send()
            .await?;
        let status = response.status();
        let body = response.text().await?;
        ensure!(status.is_success(), "'{query}' failed: {body}");
        let mut body: serde_json::Value = serde_json::from_str(&body)?;
        match body["rows"].take() {
            serde_json::Value::Array(rows) => Ok(rows),
            _ => bail!("'{query}' returned no rows: {body}"),
        }
    }

    async fn register_deployment(&self, port: u16) -> anyhow::Result<()> {
        let response = self
            .admin()?
            .post("http://localhost/deployments")
            .json(&serde_json::json!({ "uri": format!("http://127.0.0.1:{port}") }))
            .send()
            .await?;
        ensure!(
            response.status().is_success(),
            "registering the deployment failed: {}",
            response.text().await?
        );
        Ok(())
    }

    /// Calls a handler of the counter `key` and returns its response. Retries until it
    /// succeeds; the idempotency key makes that safe.
    async fn call(
        &mut self,
        key: &str,
        handler: &str,
        body: serde_json::Value,
    ) -> anyhow::Result<String> {
        self.requests += 1;
        let idempotency_key = format!("{}-{}", self.cluster.cluster_name(), self.requests);
        let ingress = self.ingress()?;
        let url = format!("http://localhost/Counter/{key}/{handler}");
        within(&format!("{url} succeeds"), async {
            loop {
                let response = ingress
                    .post(&url)
                    .header("idempotency-key", &idempotency_key)
                    .json(&body)
                    .send()
                    .await;
                match response {
                    Ok(response) if response.status().is_success() => {
                        return Ok(response.text().await?);
                    }
                    Ok(response) => info!(
                        "{url} failed with {}: {}",
                        response.status(),
                        response.text().await.unwrap_or_default()
                    ),
                    Err(err) => info!("{url} failed: {err}"),
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await
    }

    /// Starts a handler of the counter `key` without waiting for it, and returns the id of the
    /// invocation.
    async fn send(
        &mut self,
        key: &str,
        handler: &str,
        body: serde_json::Value,
    ) -> anyhow::Result<String> {
        self.requests += 1;
        let response = self
            .ingress()?
            .post(format!("http://localhost/Counter/{key}/{handler}/send"))
            .header(
                "idempotency-key",
                format!("{}-{}", self.cluster.cluster_name(), self.requests),
            )
            .json(&body)
            .send()
            .await?;
        let status = response.status();
        let body = response.text().await?;
        ensure!(status.is_success(), "sending {handler} failed: {body}");
        let body: serde_json::Value = serde_json::from_str(&body)?;
        body["invocationId"]
            .as_str()
            .map(str::to_owned)
            .with_context(|| format!("sending {handler} returned no invocation id: {body}"))
    }

    /// Waits until the invocation has run on its deployment, which is when it can make calls.
    async fn await_pinned_deployment(&self, invocation_id: &str) -> anyhow::Result<()> {
        let query = format!(
            "SELECT id FROM sys_invocation WHERE id = '{invocation_id}' AND pinned_deployment_id IS NOT NULL"
        );
        within("the invocation has run on its deployment", async {
            while self.sql(&query).await?.is_empty() {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Ok(())
        })
        .await
    }

    async fn add(&mut self, key: &str, value: i32) -> anyhow::Result<()> {
        self.call(key, "add", serde_json::json!(value)).await?;
        Ok(())
    }

    /// Lets the counter `from` send a message that adds `value` to the counter `to`.
    async fn relay(&mut self, from: &str, to: &str, value: i32) -> anyhow::Result<()> {
        self.call(
            from,
            "relay",
            serde_json::json!({ "key": to, "value": value }),
        )
        .await?;
        Ok(())
    }

    async fn get(&mut self, key: &str) -> anyhow::Result<i32> {
        let value = self.call(key, "get", serde_json::Value::Null).await?;
        value
            .trim()
            .parse()
            .with_context(|| format!("counter {key} has the unexpected value '{value}'"))
    }

    /// Waits until the counters have the expected values, and checks that they keep them.
    async fn await_counters(&mut self, keys: &[String], expected: &[i32]) -> anyhow::Result<()> {
        let mut actual = Vec::new();
        let reached = within("the counters have the expected values", async {
            loop {
                actual.clear();
                for key in keys {
                    actual.push(self.get(key).await?);
                }
                if actual == expected {
                    return Ok(());
                }
                // messages between partitions may still be under way
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await;
        reached.with_context(|| format!("counters are {actual:?}, expected {expected:?}"))?;

        // nothing is applied a second time
        tokio::time::sleep(Duration::from_secs(1)).await;
        for (key, expected) in keys.iter().zip(expected) {
            let value = self.get(key).await?;
            ensure!(
                value == *expected,
                "counter {key} changed from {expected} to {value}"
            );
        }
        Ok(())
    }

    async fn shutdown(&mut self) -> anyhow::Result<()> {
        self.cluster
            .graceful_shutdown(Duration::from_secs(30))
            .await?;
        Ok(())
    }
}
