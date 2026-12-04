// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{BTreeMap, HashMap};

use chrono::Utc;
use itertools::Itertools;

use restate_core::protobuf::node_ctl_svc::IdentResponse;
use restate_types::logs::LogId;
use restate_types::logs::LogletId;
use restate_types::logs::builder::LogsBuilder;
use restate_types::logs::metadata::{Chain, LogletParams, Logs, ProviderKind, SegmentIndex};
use restate_types::nodes_config::{
    ClusterFingerprint, LogServerConfig, MetadataServerState, NodeConfig, NodesConfiguration,
    QualifiedAddress, Role, StorageState, WorkerConfig, WorkerState,
};
use restate_types::partition_table::{PartitionReplication, PartitionTable};
use restate_types::protobuf::cluster::node_state::State;
use restate_types::protobuf::cluster::{
    AliveNode, ClusterState, DeadNode, NodeState, PartitionProcessorStatus, ReplayStatus, RunMode,
};
use restate_types::protobuf::common;
use restate_types::replicated_loglet::ReplicatedLogletParams;
use restate_types::replication::{NodeSet, ReplicationProperty};
use restate_types::{GenerationalNodeId, PlainNodeId, RestateVersion, Version};

use super::sql::{PartitionRow, ReadStreamRow, STARTS, SqlData, StartRow, Tables};
use super::*;

/// The tables a cluster returns with `sql`'s rows: those read once, and those sampled.
fn tables(sql: SqlData) -> (Tables, Tables) {
    fn rows<T: serde::Serialize>(
        rows: impl IntoIterator<Item = T>,
    ) -> Result<Vec<serde_json::Value>, String> {
        Ok(rows
            .into_iter()
            .map(|row| serde_json::to_value(row).expect("rows serialize"))
            .collect())
    }
    let settled = Tables::from([("partitions".to_owned(), rows(sql.memberships.into_values()))]);
    let sampled = Tables::from([
        (
            "loglet_workers".to_owned(),
            rows(sql.loglet_workers.into_values().flatten()),
        ),
        (
            "bifrost_read_streams".to_owned(),
            rows(sql.read_streams.into_values().flatten()),
        ),
        (STARTS.to_owned(), rows(sql.starts.into_values())),
    ]);
    (settled, sampled)
}

fn node(id: u32) -> NodeConfig {
    NodeConfig::builder()
        .name(format!("node-{id}"))
        .current_generation(GenerationalNodeId::new(id, 1))
        .address(format!("http://node-{id}:5122/").parse().unwrap())
        .roles(Role::Worker | Role::LogServer)
        .log_server_config(LogServerConfig {
            storage_state: StorageState::ReadWrite,
        })
        .worker_config(WorkerConfig {
            worker_state: WorkerState::Active,
        })
        .binary_version(RestateVersion::current())
        .build()
}

fn processor(mode: RunMode, replay: ReplayStatus, leader: u32) -> PartitionProcessorStatus {
    PartitionProcessorStatus {
        planned_mode: mode.into(),
        effective_mode: mode.into(),
        replay_status: replay.into(),
        last_observed_leader_epoch: Some(common::LeaderEpoch { value: 3 }),
        last_observed_leader_node: Some(common::NodeId {
            id: leader,
            generation: Some(1),
        }),
        last_applied_log_lsn: Some(common::Lsn { value: 100 }),
        target_tail_lsn: Some(common::Lsn { value: 101 }),
        updated_at: Some(std::time::SystemTime::now().into()),
        ..Default::default()
    }
}

fn alive(id: u32, partitions: Vec<(u32, PartitionProcessorStatus)>) -> NodeState {
    NodeState {
        state: Some(State::Alive(AliveNode {
            generational_node_id: Some(common::GenerationalNodeId { id, generation: 1 }),
            partitions: partitions.into_iter().collect(),
            uptime_s: 3_600,
            ..Default::default()
        })),
    }
}

fn replicated_chain(log: u32, sequencer: u32, nodeset: Vec<u32>, replication: &str) -> Chain {
    let params = ReplicatedLogletParams {
        loglet_id: LogletId::new(LogId::from(log), SegmentIndex::from(0)),
        sequencer: GenerationalNodeId::new(sequencer, 1),
        replication: replication.parse().unwrap(),
        nodeset: NodeSet::from(nodeset),
    };
    Chain::new(
        ProviderKind::Replicated,
        LogletParams::from(params.serialize().unwrap()),
    )
}

fn reader(node: u32, log: u32, state: &str, read_pointer: u64) -> ReadStreamRow {
    ReadStreamRow {
        plain_node_id: format!("N{node}"),
        log_id: log,
        read_pointer: Some(read_pointer),
        end_lsn: Some(u64::MAX),
        state: Some(state.to_owned()),
        current_segment: Some(0),
        is_tailing: Some(true),
        ..Default::default()
    }
}

fn membership(partition_id: u32, current: &str, next: Option<&str>) -> (u32, PartitionRow) {
    (
        partition_id,
        PartitionRow {
            partition_id,
            v_current: Some(1),
            current_replica_set: Some(current.to_owned()),
            v_next: next.map(|_| 2),
            next_replica_set: next.map(str::to_owned),
        },
    )
}

/// N3 is dead. Partition 0 is healthy, partition 1 is led by N1 but its log can't take appends
/// (only N1 of its nodeset is writable), and partition 2 has no leader while its replica set is
/// moved from [N2,N3] to [N1,N2].
pub(crate) fn cluster_that_lost_a_node() -> ClusterView {
    ClusterView::build(snapshot_of_a_cluster_that_lost_a_node())
}

fn logs_of_a_cluster_that_lost_a_node(log_0_replication: &str) -> Logs {
    let mut logs = LogsBuilder::default();
    for (log, sequencer, nodeset, replication) in [
        (0, 1, vec![1, 2], log_0_replication),
        (1, 1, vec![1, 3], "2"),
        (2, 3, vec![2, 3], "2"),
    ] {
        logs.add_log(
            LogId::from(log),
            replicated_chain(log, sequencer, nodeset, replication),
        )
        .unwrap();
    }
    logs.build()
}

fn snapshot_of_a_cluster_that_lost_a_node() -> Snapshot {
    let mut nodes_config = NodesConfiguration::new(
        Version::MIN,
        "test".to_owned(),
        ClusterFingerprint::generate(),
    );
    for id in 1..=3 {
        nodes_config.upsert_node(node(id));
    }

    let mut partition_table =
        PartitionTable::with_equally_sized_partitions(Version::MIN, 3).into_builder();
    partition_table.set_partition_replication(PartitionReplication::Limit(
        ReplicationProperty::new_unchecked(2),
    ));
    let partition_table = partition_table.build();

    let cluster_state = ClusterState {
        nodes: BTreeMap::from([
            (
                1,
                alive(
                    1,
                    vec![
                        (0, processor(RunMode::Leader, ReplayStatus::Active, 1)),
                        (1, processor(RunMode::Leader, ReplayStatus::Active, 1)),
                    ],
                ),
            ),
            (
                2,
                alive(
                    2,
                    vec![
                        (0, processor(RunMode::Follower, ReplayStatus::Active, 1)),
                        (2, processor(RunMode::Follower, ReplayStatus::CatchingUp, 3)),
                    ],
                ),
            ),
            (
                3,
                NodeState {
                    state: Some(State::Dead(DeadNode {
                        last_seen_alive: Some(std::time::SystemTime::now().into()),
                    })),
                },
            ),
        ]),
        ..Default::default()
    };

    let ident = |id: u32| {
        (
            PlainNodeId::new(id),
            IdentResponse {
                restate_version: "1.8.2".to_owned(),
                nodes_config_version: 1,
                ..Default::default()
            },
        )
    };

    let (tables, sampled) = tables(SqlData {
        memberships: HashMap::from([
            membership(0, "N1,N2", None),
            membership(1, "N1,N3", None),
            membership(2, "N2,N3", Some("N1,N2")),
        ]),
        loglet_workers: HashMap::new(),
        read_streams: HashMap::from([
            (
                0,
                vec![reader(1, 0, "Reading", 99), reader(2, 0, "Reading", 40)],
            ),
            (
                2,
                vec![
                    reader(2, 2, "AwaitingOrSealChain", 60),
                    reader(3, 2, "Reading", 1),
                ],
            ),
        ]),
        starts: HashMap::new(),
    });
    Snapshot {
        nodes_config,
        partition_table: Some(partition_table),
        logs: Some(logs_of_a_cluster_that_lost_a_node("2")),
        idents: HashMap::from([ident(1), ident(2)]),
        metadata_servers: BTreeMap::new(),
        tables,
        nodes_probed: true,
        dialed: HashMap::new(),
        warnings: Vec::new(),
        sample: Sample {
            captured_at: Utc::now(),
            cluster_state: Some(cluster_state),
            tables: sampled,
            warnings: Vec::new(),
        },
    }
}

#[test]
fn health_of_a_cluster_that_lost_a_node() {
    let view = cluster_that_lost_a_node();
    let health: Vec<_> = view.partitions.iter().map(|p| p.health).collect();
    assert_eq!(
        health,
        [
            PartitionHealth::Healthy,
            PartitionHealth::Unavailable,
            PartitionHealth::Unavailable,
        ]
    );
    assert_eq!(view.partitions[1].missing, [PlainNodeId::new(3)]);
    assert!(view.partitions[1].is_led());
    assert!(!view.partitions[2].is_led());
    assert_eq!(view.nodes[0].partitions.leaders, 2);
    assert_eq!(view.nodes[0].logs.sequencer, 2);
    assert_eq!(view.logs[2].sequencer_state, Some(SequencerState::Dead));
    assert_eq!(view.logs[1].writable_nodes, Some(1));

    let findings = analyze(&view);
    let found = |code: &str, subject: Subject| {
        findings
            .iter()
            .find(|f| f.code == code && f.subject == subject)
            .map(|f| f.severity)
    };
    assert_eq!(
        found("partition-log-down", Subject::Partition(1)),
        Some(Severity::Critical)
    );
    assert_eq!(
        found("partition-unavailable", Subject::Partition(2)),
        Some(Severity::Critical)
    );
    assert_eq!(
        found("reconfiguring", Subject::Partition(2)),
        Some(Severity::Info)
    );
    assert_eq!(
        found("replica-missing", Subject::Partition(1)),
        Some(Severity::Warning)
    );
    assert_eq!(
        found("catching-up", Subject::Partition(2)),
        Some(Severity::Warning)
    );
    assert_eq!(
        found("sequencer-dead", Subject::Log(2)),
        Some(Severity::Critical)
    );
    assert_eq!(
        found("nodeset-unwritable", Subject::Log(1)),
        Some(Severity::Critical)
    );
    // a dead node is a warning on its own; what it costs shows in the findings above
    assert_eq!(
        found("node-dead", Subject::Node(PlainNodeId::new(3))),
        Some(Severity::Warning)
    );
    assert!(!findings.iter().any(|f| f.subject == Subject::Partition(0)));
    // read streams: a reader waiting for a seal, and one on a node without the partition
    assert_eq!(
        found("reader-awaiting-seal", Subject::Log(2)),
        Some(Severity::Warning)
    );
    assert_eq!(
        found("reader-without-processor", Subject::Log(2)),
        Some(Severity::Info)
    );
    let leader = view.partitions[0].leader_replica().unwrap();
    assert_eq!(
        leader.reader.as_ref().and_then(|r| r.read_pointer),
        Some(99)
    );
    assert_eq!(view.nodes[1].logs.readers, 2);

    // N3 is dead: not eligible, and the even split spreads over N1 and N2
    let partitions: Vec<_> = view.partitions.iter().collect();
    let placement = PartitionPlacement::of(&view, &partitions);
    let n3 = placement
        .nodes
        .iter()
        .find(|s| s.node == PlainNodeId::new(3))
        .unwrap();
    assert!(!n3.eligible);
    assert_eq!((n3.leaders, n3.replicas), (0, 2));
    assert_eq!(placement.nodes[0].leaders, 2);
    assert_eq!(placement.even_leaders, 1.0);
    let logs: Vec<_> = view.logs.iter().collect();
    let placement = LogPlacement::of(&view, &logs);
    assert_eq!(placement.nodes[2].sequencers, 1);
    assert!(!placement.nodes[2].sequencer_eligible);
    // most severe first
    assert!(findings.is_sorted_by(|a, b| a.severity >= b.severity));
}

/// A replica reads the stream named after its partition, even when its node tails the log for
/// something else too; on a node that doesn't name its streams, the node's tailing one.
#[test]
fn replicas_read_their_own_stream() {
    let mut snapshot = snapshot_of_a_cluster_that_lost_a_node();
    let on_n1 = |name: Option<&str>, read_pointer| {
        serde_json::to_value(ReadStreamRow {
            name: name.map(str::to_owned),
            ..reader(1, 0, "Reading", read_pointer)
        })
        .unwrap()
    };
    let streams = snapshot
        .sample
        .tables
        .get_mut("bifrost_read_streams")
        .unwrap()
        .as_mut()
        .unwrap();
    streams.retain(|row| row["plain_node_id"] != "N1");
    streams.extend([on_n1(None, 7), on_n1(Some("pp-0"), 99)]);

    let view = ClusterView::build(snapshot);
    let read_pointer = |node: u32| {
        view.partitions[0]
            .replica_on(PlainNodeId::new(node))
            .and_then(|r| r.reader.as_ref()?.read_pointer)
    };
    assert_eq!(read_pointer(1), Some(99));
    assert_eq!(read_pointer(2), Some(40));
}

/// A log tells how much of it lies between its partition's archived snapshot and its tail: the
/// bytes from the snapshot's log byte offset to that of the replica furthest along, if both count
/// from the same base LSN, and the records that replica hasn't applied yet.
#[test]
fn bytes_between_the_snapshot_and_the_tail() {
    let mut view = large_cluster();
    let log_of_partition_0 = |view: &ClusterView| {
        view.logs
            .iter()
            .position(|l| l.partition_id == Some(0))
            .unwrap()
    };
    let snapshot_to_tail =
        |view: &ClusterView| view.snapshot_to_tail(&view.logs[log_of_partition_0(view)]);
    let p = &view.partitions[0];
    let snapshot_lsn = p.leader_replica().unwrap().archived_lsn.unwrap();
    let applied = p
        .replicas
        .iter()
        .filter_map(|r| r.applied_lsn)
        .max()
        .unwrap();
    let log = log_of_partition_0(&view);
    let tail = view.logs[log].tail_lsn.unwrap();
    // 120 bytes for each of the 120,000 records after the snapshot
    let to_tail = |unapplied| {
        Some(SnapshotToTail {
            snapshot_lsn,
            bytes: Some(SnapshotBytes {
                bytes: 120 * 120_000,
                unapplied,
            }),
        })
    };
    assert_eq!(snapshot_to_tail(&view), to_tail(Some(tail - applied - 1)));
    // Without the tail, only the bytes up to the replica furthest along are known.
    view.logs[log].tail_lsn = None;
    assert_eq!(snapshot_to_tail(&view), to_tail(None));
    // Of the replicas that report the same snapshot, the one with its byte offset tells, wherever
    // it is among them: older servers don't report it.
    let replicas = &mut view.partitions[0].replicas;
    for r in replicas.iter_mut() {
        r.archived_lsn = Some(snapshot_lsn);
    }
    replicas.sort_by_key(|r| r.archived_log_byte_offset.is_none());
    assert_eq!(snapshot_to_tail(&view), to_tail(None));

    // Replicas that count from another base LSN, e.g. after a snapshot from before byte offsets
    // turned on, can't be compared with the snapshot: only its LSN is known.
    for r in &mut view.partitions[0].replicas {
        r.byte_offsets_base_lsn = Some(3);
    }
    let expected = Some(SnapshotToTail {
        snapshot_lsn,
        bytes: None,
    });
    assert_eq!(snapshot_to_tail(&view), expected);
    // Nor can a replica behind the snapshot's offset, as offsets may differ between replicas.
    for r in &mut view.partitions[0].replicas {
        r.byte_offsets_base_lsn = Some(2);
        if r.archived_log_byte_offset.is_some() {
            r.archived_log_byte_offset = Some(applied * 120 + 1);
        }
    }
    assert_eq!(snapshot_to_tail(&view), expected);
    // Neither without the snapshot's byte offset, from servers that don't report it.
    for r in &mut view.partitions[0].replicas {
        r.archived_log_byte_offset = None;
    }
    assert_eq!(snapshot_to_tail(&view), expected);
    // And without a snapshot, there's nothing to tell.
    for r in &mut view.partitions[0].replicas {
        r.archived_lsn = None;
    }
    assert_eq!(snapshot_to_tail(&view), None);
}

/// Findings need evidence. With the cluster state: N3, dead, is the only metadata member, so the
/// metadata quorum is lost though no server answered; log 0's writable nodes are both in one
/// zone, too few for its replication across two; N1 and N2 both lead partition 0 in its newest
/// epoch. Without it, nothing tells which nodes are alive and which processors run.
#[test]
fn findings_need_evidence() {
    let snapshot = || {
        let mut snapshot = snapshot_of_a_cluster_that_lost_a_node();
        for (id, zone) in [(1, "z1"), (2, "z1"), (3, "z2")] {
            let mut config = snapshot
                .nodes_config
                .find_node_by_id(PlainNodeId::new(id))
                .unwrap()
                .clone();
            config.location = format!("r1.{zone}").parse().unwrap();
            if id == 3 {
                config.roles |= Role::MetadataServer;
                config.metadata_server_config.metadata_server_state = MetadataServerState::Member;
            }
            snapshot.nodes_config.upsert_node(config);
        }
        snapshot.logs = Some(logs_of_a_cluster_that_lost_a_node("{zone: 2}"));
        let n2 = snapshot
            .sample
            .cluster_state
            .as_mut()
            .unwrap()
            .nodes
            .get_mut(&2);
        let Some(State::Alive(n2)) = n2.and_then(|n| n.state.as_mut()) else {
            unreachable!("N2 is alive")
        };
        n2.partitions
            .insert(0, processor(RunMode::Leader, ReplayStatus::Active, 2));
        snapshot
    };
    let found = |findings: &[Finding], code: &str, subject: Subject| {
        findings
            .iter()
            .find(|f| f.code == code && f.subject == subject)
            .map(|f| f.severity)
    };

    let view = ClusterView::build(snapshot());
    let findings = analyze(&view);
    assert_eq!(
        found(&findings, "metadata-quorum", Subject::Metadata),
        Some(Severity::Critical)
    );
    assert_eq!(
        found(&findings, "metadata-no-leader", Subject::Metadata),
        None
    );
    assert_eq!(
        (view.logs[0].writable_nodes, view.logs[0].write_quorum),
        (Some(2), Some(false))
    );
    assert_eq!(
        found(&findings, "nodeset-unwritable", Subject::Log(0)),
        Some(Severity::Critical)
    );
    assert_eq!(
        view.partitions[0].rival_leaders(),
        [GenerationalNodeId::new(1, 1), GenerationalNodeId::new(2, 1)]
    );
    assert_eq!(
        found(&findings, "rival-leaders", Subject::Partition(0)),
        Some(Severity::Critical)
    );

    // N3 couldn't be asked either
    let mut snapshot = snapshot();
    snapshot.sample.cluster_state = None;
    snapshot.sample.warnings = vec!["cluster state unavailable: no admin node".to_owned()];
    snapshot
        .metadata_servers
        .insert(PlainNodeId::new(3), Err("timed out".to_owned()));
    let view = ClusterView::build(snapshot);
    assert!(
        view.partitions
            .iter()
            .all(|p| p.health == PartitionHealth::Unknown && p.missing.is_empty())
    );
    assert!(
        view.logs
            .iter()
            .all(|l| l.write_quorum.is_none() && !l.is_down())
    );
    assert_eq!(Summary::new(&view).partitions.unknown, 3);
    let findings = analyze(&view);
    assert!(
        findings.iter().all(|f| f.severity < Severity::Critical
            && !matches!(f.code, "node-unknown" | "reader-without-processor")),
        "{findings:?}"
    );
    assert_eq!(
        found(&findings, SOURCE_UNAVAILABLE, Subject::Cluster),
        Some(Severity::Warning)
    );
    assert_eq!(
        found(&findings, "metadata-member-down", Subject::Metadata),
        Some(Severity::Warning)
    );
}

/// A 20-node cluster with 256 partitions (replication 3) and as many logs (replication 2,
/// nodesets of 4), going through what real ones do: N7 is dead, N12 restarted and catches up,
/// N20 drains, N18 runs an older version and leadership leans towards N3. The partition N7 led
/// first has no leader yet, while its log's sequencer is still N7 and its tail segment is
/// sealed; four replica sets move off N7; logs have up to four segments.
pub(crate) fn large_cluster() -> ClusterView {
    ClusterView::build(large_cluster_snapshot())
}

/// What a cluster returns for `large_cluster`.
pub(crate) fn large_cluster_snapshot() -> Snapshot {
    use restate_metadata_server_grpc::grpc::{
        MetadataServerConfiguration, RaftSummary, SnapshotSummary, StatusResponse,
    };
    use restate_types::logs::Lsn;
    use restate_types::logs::metadata::{
        LogsConfiguration, NodeSetSize, ProviderConfiguration, ReplicatedLogletConfig,
    };
    use restate_types::nodes_config::MetadataServerConfig;

    use super::sql::LogletWorkerRow;

    const NODES: u32 = 20;
    const PARTITIONS: u32 = 256;
    const DEAD: u32 = 7;
    const RESTARTED: u32 = 12;
    const DRAINING: u32 = 20;
    const OLD_VERSION: u32 = 18;
    let generation = |node: u32| if node == RESTARTED { 4 } else { 2 };
    let gen_id = |node: u32| GenerationalNodeId::new(node, generation(node));

    let mut nodes_config = NodesConfiguration::new(
        Version::from(42),
        "prod-eu-1".to_owned(),
        ClusterFingerprint::generate(),
    );
    for id in 1..=NODES {
        let mut roles = Role::Worker | Role::LogServer;
        if id <= 5 {
            roles |= Role::MetadataServer;
        }
        if id <= 3 {
            roles |= Role::Admin | Role::HttpIngress;
        }
        nodes_config.upsert_node(
            NodeConfig::builder()
                .name(format!("prod-eu-1-{id:02}"))
                .current_generation(gen_id(id))
                .address(format!("http://10.0.1.{id}:5122/").parse().unwrap())
                .addresses(vec![QualifiedAddress {
                    address: format!("http://n{id}.eu-west-1.internal:5122/")
                        .parse()
                        .unwrap(),
                    location: Some("eu-west-1".parse().unwrap()),
                }])
                .ctrl_address(Some(format!("https://10.0.1.{id}:5123/").parse().unwrap()))
                .ctrl_addresses(vec![
                    QualifiedAddress {
                        address: format!("https://10.0.1.{id}:5123/").parse().unwrap(),
                        location: Some(
                            format!("eu-west-1.az{}", (id - 1) % 3 + 1).parse().unwrap(),
                        ),
                    },
                    QualifiedAddress {
                        address: format!(
                            "https://prod-eu-1-{id:02}.restate.eu-west-1.compute.internal:5123/"
                        )
                        .parse()
                        .unwrap(),
                        location: Some("eu-west-1".parse().unwrap()),
                    },
                ])
                .location(format!("eu-west-1.az{}", (id - 1) % 3 + 1).parse().unwrap())
                .roles(roles)
                .log_server_config(LogServerConfig {
                    storage_state: StorageState::ReadWrite,
                })
                .worker_config(WorkerConfig {
                    worker_state: if id == DRAINING {
                        WorkerState::Draining
                    } else {
                        WorkerState::Active
                    },
                })
                .metadata_server_config(MetadataServerConfig {
                    metadata_server_state: if id <= 5 {
                        MetadataServerState::Member
                    } else {
                        MetadataServerState::Standby
                    },
                })
                .binary_version(RestateVersion::current())
                .build(),
        );
    }

    let mut partition_table =
        PartitionTable::with_equally_sized_partitions(Version::from(3), PARTITIONS as u16)
            .into_builder();
    partition_table.set_partition_replication(PartitionReplication::Limit(
        ReplicationProperty::new_unchecked(3),
    ));
    let partition_table = partition_table.build();

    // replica sets spread over the 19 active workers; leadership leans towards N3
    let members = |p: u32| [p % 19 + 1, (p + 6) % 19 + 1, (p + 12) % 19 + 1];
    let first_leader = |p: u32| {
        let m = members(p);
        if m.contains(&3) {
            3
        } else {
            m[(p as usize / 19) % 3]
        }
    };
    let unled = (0..PARTITIONS).find(|p| first_leader(*p) == DEAD).unwrap();
    // a node that catches up doesn't lead
    let leader = |p: u32| {
        let m = members(p);
        match first_leader(p) {
            DEAD if p == unled => None,
            DEAD | RESTARTED => m.iter().copied().find(|n| *n != DEAD && *n != RESTARTED),
            l => Some(l),
        }
    };
    let moving: Vec<u32> = (0..PARTITIONS)
        .filter(|p| *p != unled && members(*p).contains(&DEAD))
        .take(4)
        .collect();
    let tail = |p: u32| 4_000_000 + u64::from(p) * 37_000 + u64::from(p * 13 % 5_000);

    let mut processors: BTreeMap<u32, Vec<(u32, PartitionProcessorStatus)>> = BTreeMap::new();
    let mut memberships = HashMap::new();
    let mut read_streams: HashMap<u32, Vec<ReadStreamRow>> = HashMap::new();
    let mut loglet_workers: HashMap<u32, Vec<LogletWorkerRow>> = HashMap::new();
    let mut logs = LogsBuilder::default();
    logs.set_configuration(LogsConfiguration {
        default_provider: ProviderConfiguration::Replicated(ReplicatedLogletConfig {
            replication_property: ReplicationProperty::new_unchecked(2),
            target_nodeset_size: NodeSetSize::ZERO,
        }),
    });

    for p in 0..PARTITIONS {
        let m = members(p);
        let leader = leader(p);
        let tail = tail(p);
        let epoch = 10 + u64::from(p % 7) + u64::from(first_leader(p) == DEAD);
        let leader_applied = tail - 1 - u64::from(p % 40);

        memberships.insert(
            p,
            PartitionRow {
                partition_id: p,
                v_current: Some(5),
                current_replica_set: Some(m.iter().map(|n| format!("N{n}")).join(",")),
                v_next: moving.contains(&p).then_some(6),
                next_replica_set: moving.contains(&p).then(|| {
                    let spare = (8..=11).find(|n| !m.contains(n)).unwrap();
                    m.iter()
                        .map(|n| if *n == DEAD { spare } else { *n })
                        .map(|n| format!("N{n}"))
                        .join(",")
                }),
            },
        );

        // the log: up to four segments, the tail one sequenced by the leader
        let segments = 1 + p % 4;
        let tail_base = tail - 100_000 - u64::from(p % 7) * 10_000;
        let bases: Vec<u64> = (0..segments)
            .rev()
            .map(|back| tail_base - u64::from(back) * 400_000)
            .collect();
        let nodeset: Vec<u32> = (0..4).map(|i| (p + i * 5) % 20 + 1).collect();
        let tail_sequencer = match leader {
            None => DEAD,
            Some(l) if p % 11 == 0 => m.iter().copied().find(|n| *n != l && *n != DEAD).unwrap(),
            Some(l) => l,
        };
        let params = |index: u32, sequencer: u32| {
            LogletParams::from(
                ReplicatedLogletParams {
                    loglet_id: LogletId::new(LogId::from(p), SegmentIndex::from(index)),
                    sequencer: gen_id(sequencer),
                    replication: ReplicationProperty::new_unchecked(2),
                    nodeset: NodeSet::from(nodeset.clone()),
                }
                .serialize()
                .unwrap(),
            )
        };
        // the builder numbers a log's segments from 0
        let first_index = 0;
        let mut chain = logs
            .add_log(
                LogId::from(p),
                Chain::with_base_lsn(
                    Lsn::from(bases[0]),
                    ProviderKind::Replicated,
                    params(
                        first_index,
                        if segments == 1 {
                            tail_sequencer
                        } else {
                            m[(p as usize) % 3]
                        },
                    ),
                ),
            )
            .unwrap();
        for (i, base) in bases.iter().enumerate().skip(1) {
            let sequencer = if i + 1 == bases.len() {
                tail_sequencer
            } else {
                m[(p as usize + i) % 3]
            };
            chain
                .append_segment(
                    Lsn::from(*base),
                    ProviderKind::Replicated,
                    params(first_index + i as u32, sequencer),
                )
                .unwrap();
        }
        let tail_index = first_index + segments - 1;
        let trim = leader_applied - 140_000;
        for node in nodeset.iter().filter(|n| **n != DEAD) {
            let workers = loglet_workers.entry(p).or_default();
            workers.push(LogletWorkerRow {
                plain_node_id: format!("N{node}"),
                log_id: p,
                segment_index: tail_index,
                known_global_tail: Some((tail - tail_base + 1) as u32),
                trim_point: (trim >= tail_base).then(|| (trim - tail_base + 1) as u32),
                is_sealed: Some(leader.is_none()),
                ..Default::default()
            });
            if trim < tail_base && segments > 1 {
                workers.push(LogletWorkerRow {
                    plain_node_id: format!("N{node}"),
                    log_id: p,
                    segment_index: tail_index - 1,
                    trim_point: Some((trim - bases[bases.len() - 2] + 1) as u32),
                    is_sealed: Some(true),
                    ..Default::default()
                });
            }
        }

        // the processors and their readers
        for (i, node) in m.iter().copied().enumerate() {
            if node == DEAD {
                continue;
            }
            let leads = leader == Some(node);
            let candidate = leader.is_none() && i == 1;
            let catching_up = node == RESTARTED;
            let applied = if catching_up {
                leader_applied - 140_000 - u64::from(p % 50) * 1_000
            } else if leads {
                leader_applied
            } else {
                leader_applied - u64::from(p % 25)
            };
            let status = PartitionProcessorStatus {
                planned_mode: if leads || candidate {
                    RunMode::Leader
                } else {
                    RunMode::Follower
                }
                .into(),
                effective_mode: if leads {
                    RunMode::Leader
                } else {
                    RunMode::Follower
                }
                .into(),
                replay_status: if catching_up {
                    ReplayStatus::CatchingUp
                } else {
                    ReplayStatus::Active
                }
                .into(),
                last_observed_leader_epoch: Some(common::LeaderEpoch { value: epoch }),
                last_observed_leader_node: leader.map(|l| common::NodeId {
                    id: l,
                    generation: Some(generation(l)),
                }),
                last_applied_log_lsn: Some(common::Lsn { value: applied }),
                durable_lsn: Some(common::Lsn {
                    value: applied - 3_000,
                }),
                last_archived_log_lsn: leads.then_some(common::Lsn {
                    value: leader_applied - 120_000,
                }),
                target_tail_lsn: Some(common::Lsn { value: tail }),
                last_applied_schema_version: Some(common::Version { value: 17 }),
                enabled_features: vec!["journal_v2".to_owned(), "vqueues".to_owned()],
                updated_at: Some(std::time::SystemTime::now().into()),
                // 120 bytes per record, also in the snapshot the leader reports
                byte_offsets_base_lsn: Some(common::Lsn { value: 2 }),
                log_byte_offset: Some(applied * 120),
                last_archived_log_byte_offset: leads.then_some((leader_applied - 120_000) * 120),
                last_archived_byte_offsets_base_lsn: leads.then_some(common::Lsn { value: 2 }),
                ..Default::default()
            };
            processors.entry(node).or_default().push((p, status));
            let read_pointer = applied + 1;
            read_streams.entry(p).or_default().push(ReadStreamRow {
                plain_node_id: format!("N{node}"),
                log_id: p,
                read_pointer: Some(read_pointer),
                end_lsn: Some(u64::MAX),
                state: Some(if leader.is_none() && !candidate {
                    "AwaitingOrSealChain".to_owned()
                } else {
                    "Reading".to_owned()
                }),
                current_segment: bases
                    .iter()
                    .rposition(|b| *b <= read_pointer)
                    .map(|at| first_index + at as u32),
                is_tailing: Some(true),
                name: Some(format!("pp-{p}")),
                role: Some(if leads { "leader" } else { "follower" }.to_owned()),
                // the stream started when the processor did, a while into the log
                records_read: Some(applied / 4),
                bytes_read: Some(applied / 4 * 100),
            });
        }
    }

    let cluster_state = ClusterState {
        nodes: (1..=NODES)
            .map(|id| {
                let state = if id == DEAD {
                    State::Dead(DeadNode {
                        last_seen_alive: Some(
                            (std::time::SystemTime::now() - std::time::Duration::from_secs(134))
                                .into(),
                        ),
                    })
                } else {
                    State::Alive(AliveNode {
                        generational_node_id: Some(common::GenerationalNodeId {
                            id,
                            generation: generation(id),
                        }),
                        partitions: processors
                            .remove(&id)
                            .unwrap_or_default()
                            .into_iter()
                            .collect(),
                        uptime_s: if id == RESTARTED {
                            41
                        } else {
                            260_000 + u64::from(id) * 1_000
                        },
                        ..Default::default()
                    })
                };
                (id, NodeState { state: Some(state) })
            })
            .collect(),
        ..Default::default()
    };

    // admins and ingresses on N1-N3; control isn't advertised in a node's report
    let servers = |id: u32, advertised: bool| {
        use restate_core::protobuf::node_ctl_svc::ident_response::{AddressKind, NetAddress};
        let address = |name: &str, address: String, kind: AddressKind| NetAddress {
            name: name.to_owned(),
            address,
            kind: kind.into(),
        };
        let mut servers = Vec::new();
        if id <= 3 {
            servers.push(if advertised {
                address(
                    "http-ingress-server",
                    format!("http://n{id}.eu-west-1.internal:8080/"),
                    AddressKind::Http,
                )
            } else {
                address(
                    "http-ingress-server",
                    "0.0.0.0:8080".to_owned(),
                    AddressKind::Tcp,
                )
            });
            servers.push(if advertised {
                address(
                    "admin-api-server",
                    format!("http://n{id}.eu-west-1.internal:9070/"),
                    AddressKind::Http,
                )
            } else {
                address(
                    "admin-api-server",
                    "0.0.0.0:9070".to_owned(),
                    AddressKind::Tcp,
                )
            });
        }
        if advertised {
            servers.push(address(
                "message-fabric-server",
                format!("http://10.0.1.{id}:5122/"),
                AddressKind::Http,
            ));
        } else {
            servers.push(address(
                "message-fabric-server",
                "0.0.0.0:5122".to_owned(),
                AddressKind::Tcp,
            ));
            servers.push(address(
                "message-fabric-server",
                format!("/var/lib/restate/restate-data/prod-eu-1-{id:02}/fabric.sock"),
                AddressKind::Unix,
            ));
            servers.push(address(
                "control-server",
                "0.0.0.0:5123".to_owned(),
                AddressKind::Tcp,
            ));
        }
        servers
    };
    let idents = (1..=NODES)
        .filter(|id| *id != DEAD)
        .map(|id| {
            (
                PlainNodeId::new(id),
                IdentResponse {
                    advertised_addresses: servers(id, true),
                    bound_addresses: servers(id, false),
                    restate_version: if id == OLD_VERSION { "1.8.1" } else { "1.8.2" }.to_owned(),
                    nodes_config_version: 42,
                    logs_version: 1_207,
                    partition_table_version: 3,
                    schema_version: 17,
                    ..Default::default()
                },
            )
        })
        .collect();
    let metadata_servers = (1..=5)
        .filter(|id| *id != DEAD)
        .map(|id| {
            (
                PlainNodeId::new(id),
                Ok(StatusResponse {
                    status: restate_types::protobuf::common::MetadataServerStatus::Member.into(),
                    configuration: Some(MetadataServerConfiguration {
                        version: Some(common::Version { value: 3 }),
                        members: (1..=5).map(|m| (m, 1)).collect(),
                    }),
                    leader: Some(2),
                    snapshot: Some(SnapshotSummary {
                        index: 118_000,
                        size: 2_400_000,
                    }),
                    raft: Some(RaftSummary {
                        term: 9,
                        applied: 120_431,
                        committed: 120_431,
                        first_index: 118_001,
                        last_index: 120_431,
                    }),
                }),
            )
        })
        .collect();

    let (tables, sampled) = tables(SqlData {
        memberships,
        loglet_workers,
        read_streams,
        starts: HashMap::new(),
    });
    Snapshot {
        nodes_config,
        partition_table: Some(partition_table),
        logs: Some(logs.build()),
        idents,
        metadata_servers,
        tables,
        nodes_probed: true,
        // restatectl runs in eu-west-1 outside the zones: the region-wide entries
        dialed: (1..=NODES)
            .map(|id| {
                (
                    PlainNodeId::new(id),
                    format!("https://prod-eu-1-{id:02}.restate.eu-west-1.compute.internal:5123/"),
                )
            })
            .collect(),
        warnings: Vec::new(),
        sample: Sample {
            captured_at: Utc::now(),
            cluster_state: Some(cluster_state),
            tables: sampled,
            warnings: Vec::new(),
        },
    }
}

/// Migration jobs and registries for `view`'s partition replicas: an index complete everywhere,
/// two backfilling at different paces, one held back on some replicas and failing on others, a
/// completed migration, and the entries an earlier build dropped.
pub(crate) fn migrations_of(view: &ClusterView) -> migrations::MigrationsView {
    use super::sql::{MigrationJobRow, RegistryRow};

    let now = view.captured_at;
    let minutes = chrono::Duration::minutes;
    let mut jobs = Vec::new();
    let mut registry = Vec::new();
    for p in &view.partitions {
        for r in &p.replicas {
            let node = r.node.as_plain();
            let row = |definition: &str, kind: &str, id: u32, status: &str| RegistryRow {
                plain_node_id: node.to_string(),
                partition_id: p.id,
                definition: definition.to_owned(),
                kind: kind.to_owned(),
                id,
                status: status.to_owned(),
                registered_at: Some(now - minutes(40)),
                registered_by_version: Some("1.8.2".to_owned()),
                ..Default::default()
            };
            registry.push(row("registry", "registry", 0, "present"));
            for (i, (name, kind)) in [
                ("entry_by_created/1", "secondary"),
                ("service_stats/1", "aggregate"),
                ("scope_stats/1", "aggregate"),
                ("jc_orphan_cleanup/1", "migration"),
            ]
            .into_iter()
            .enumerate()
            {
                let i = i as u32;
                let id = 70 + i;
                let progress = match i {
                    1 => (p.id * 7 + u32::from(node) * 13) % 100,
                    2 => (p.id * 3) % 40,
                    _ => 100,
                };
                let complete = progress >= 98;
                let migration = kind == "migration";
                let mut job = MigrationJobRow {
                    plain_node_id: node.to_string(),
                    partition_id: p.id,
                    job_id: id,
                    kind: if migration {
                        "migration"
                    } else {
                        "index_backfill"
                    }
                    .to_owned(),
                    name: name.to_owned(),
                    status: if complete { "completed" } else { "running" }.to_owned(),
                    mode: Some("active".to_owned()),
                    progress_percent: (!complete).then_some(progress),
                    eta: (!complete).then(|| now + minutes(i64::from(120 - progress))),
                    created_at: Some(now - minutes(40)),
                    started_at: Some(now - minutes(39)),
                    finished_at: complete.then(|| now - minutes(5)),
                    rows_examined: u64::from(progress) * 2_000,
                    rows_changed: u64::from(progress) * 1_000,
                    ..Default::default()
                };
                if i == 2 && p.id % 17 == 3 {
                    job.consecutive_failures = 2;
                    job.failures = 5;
                    job.last_error = Some("storage error: no space left on device".to_owned());
                    job.last_error_at = Some(now - minutes(1));
                } else if i == 2 && p.id % 11 == 0 {
                    job.blocked_by = Some("snapshot-export".to_owned());
                }
                jobs.push(job);
                let status = match (complete, migration) {
                    (true, _) => "complete",
                    (false, true) => "in_progress",
                    (false, false) => "backfilling",
                };
                registry.push(RegistryRow {
                    approx_size_bytes: (!migration).then_some(u64::from(progress) << 16),
                    completed_at: complete.then(|| now - minutes(5)),
                    ..row(name, kind, id, status)
                });
                if !migration {
                    registry.push(RegistryRow {
                        dropped_at: Some(now - minutes(41)),
                        drop_reason: Some("not-enabled".to_owned()),
                        approx_size_bytes: Some(4 << 20),
                        ..row(name, kind, 60 + i, "dropped")
                    });
                }
            }
        }
    }
    migrations::MigrationsView {
        jobs: Ok(jobs),
        registry: Ok(registry),
    }
}

/// A cluster of three nodes that is restored from the partition snapshots of another cluster,
/// with a partition in every stage and one that can't be restored:
///
/// - P0 has a leader and a snapshot of its own.
/// - P1 has a leader, from stores that all come from the other cluster's snapshot.
/// - P2: N2 replays the log, N3 is starting.
/// - P3: N1 downloads the snapshot, 40 of 100 MiB in 10 seconds; N3 opens its store.
/// - P4: N2 failed to start three times, N3 has received nothing of its snapshot for 2 minutes.
pub(crate) fn snapshot_of_a_cluster_being_restored() -> Snapshot {
    use restate_types::identifiers::{PartitionId, RestoreId, SnapshotId};
    use restate_types::partition_table::{
        Partition, PartitionTableBuilder, PinnedSnapshot, RestorePoint, SnapshotSource,
    };

    const MIB: u64 = 1024 * 1024;
    let captured_at = Utc::now();

    let mut nodes_config = NodesConfiguration::new(
        Version::MIN,
        "restored".to_owned(),
        ClusterFingerprint::generate(),
    );
    for id in 1..=3 {
        nodes_config.upsert_node(node(id));
    }

    let restore_id = RestoreId::new();
    let mut partition_table = PartitionTableBuilder::default();
    for (_, partition) in PartitionTable::with_equally_sized_partitions(Version::MIN, 5).iter() {
        let snapshot_id = SnapshotId::new();
        partition_table
            .add_partition(
                Partition::new(partition.partition_id, partition.key_range).with_restore_point(
                    RestorePoint {
                        restore_id,
                        source: SnapshotSource {
                            location: "s3://backups/prod".to_owned(),
                            cluster_name: "prod".to_owned(),
                            cluster_fingerprint: None,
                        },
                        snapshot: PinnedSnapshot {
                            snapshot_id,
                            path: format!("lsn_100-{snapshot_id}"),
                        },
                    },
                ),
            )
            .unwrap();
    }
    partition_table.set_partition_replication(PartitionReplication::Limit(
        ReplicationProperty::new_unchecked(2),
    ));
    let partition_table = partition_table.build();
    assert!(partition_table.get(&PartitionId::from(4)).is_some());

    let starting = || PartitionProcessorStatus {
        planned_mode: RunMode::Follower.into(),
        effective_mode: RunMode::Follower.into(),
        replay_status: ReplayStatus::Starting.into(),
        updated_at: Some(std::time::SystemTime::now().into()),
        ..Default::default()
    };
    let archived = |mut status: PartitionProcessorStatus| {
        status.last_archived_log_lsn = Some(common::Lsn { value: 120 });
        status
    };
    let cluster_state = ClusterState {
        nodes: BTreeMap::from([
            (
                1,
                alive(
                    1,
                    vec![
                        (
                            0,
                            archived(processor(RunMode::Leader, ReplayStatus::Active, 1)),
                        ),
                        (1, processor(RunMode::Leader, ReplayStatus::Active, 1)),
                        (3, starting()),
                    ],
                ),
            ),
            (
                2,
                alive(
                    2,
                    vec![
                        (0, processor(RunMode::Follower, ReplayStatus::Active, 1)),
                        (1, processor(RunMode::Follower, ReplayStatus::Active, 1)),
                        (2, processor(RunMode::Follower, ReplayStatus::CatchingUp, 0)),
                        (4, starting()),
                    ],
                ),
            ),
            (
                3,
                alive(3, vec![(2, starting()), (3, starting()), (4, starting())]),
            ),
        ]),
        ..Default::default()
    };

    let start = |partition_id: u32, node: u32, phase: &str, seconds_ago: i64| {
        (
            (partition_id, format!("N{node}")),
            StartRow {
                partition_id,
                plain_node_id: format!("N{node}"),
                start_phase: Some(phase.to_owned()),
                start_phase_since: Some(captured_at - chrono::TimeDelta::seconds(seconds_ago)),
                ..Default::default()
            },
        )
    };
    let downloading = |(key, row): (_, StartRow), downloaded: u64| {
        (
            key,
            StartRow {
                start_snapshot_id: Some("snap_1".to_owned()),
                start_snapshot_origin: Some("restore_source".to_owned()),
                start_snapshot_bytes: Some(100 * MIB),
                start_snapshot_downloaded_bytes: Some(downloaded),
                ..row
            },
        )
    };
    let (failing_key, failing) = start(4, 2, "waiting_to_retry", 1);
    let (tables, sampled) = tables(SqlData {
        memberships: HashMap::from([
            membership(0, "N1,N2", None),
            membership(1, "N1,N2", None),
            membership(2, "N2,N3", None),
            membership(3, "N1,N3", None),
            membership(4, "N2,N3", None),
        ]),
        loglet_workers: HashMap::new(),
        read_streams: HashMap::new(),
        starts: HashMap::from([
            downloading(start(3, 1, "downloading_snapshot", 10), 40 * MIB),
            start(3, 3, "opening_store", 2),
            (
                failing_key,
                StartRow {
                    start_failures: 3,
                    start_last_error: Some("snapshot is missing: 000024.sst not found".to_owned()),
                    ..failing
                },
            ),
            downloading(start(4, 3, "downloading_snapshot", 120), 0),
        ]),
    });
    Snapshot {
        nodes_config,
        partition_table: Some(partition_table),
        logs: None,
        idents: HashMap::new(),
        metadata_servers: BTreeMap::new(),
        tables,
        nodes_probed: false,
        dialed: HashMap::new(),
        warnings: Vec::new(),
        sample: Sample {
            captured_at,
            cluster_state: Some(cluster_state),
            tables: sampled,
            warnings: Vec::new(),
        },
    }
}

#[test]
fn restore_of_a_cluster_shows_how_far_every_partition_is() {
    let view = ClusterView::build(snapshot_of_a_cluster_being_restored());
    let now = view.captured_at;

    // every partition is in the stage that its replicas report
    let stages: Vec<_> = view.partitions.iter().map(|p| p.restore.unwrap()).collect();
    assert_eq!(
        stages,
        [
            RestoreStage::Independent,
            RestoreStage::Serving,
            RestoreStage::Replaying,
            RestoreStage::Downloading,
            RestoreStage::Downloading,
        ]
    );
    // a partition without a leader is being restored, unless a replica can't start
    let health: Vec<_> = view.partitions.iter().map(|p| p.health).collect();
    assert_eq!(
        health,
        [
            PartitionHealth::Healthy,
            PartitionHealth::Healthy,
            PartitionHealth::Restoring,
            PartitionHealth::Restoring,
            PartitionHealth::Unavailable,
        ]
    );
    let restore = view.restore.as_ref().unwrap();
    assert_eq!(
        (restore.source.as_str(), restore.source_cluster.as_str()),
        ("s3://backups/prod", "prod")
    );
    assert_eq!(restore.stages, [0, 2, 1, 1, 1]);
    assert_eq!(
        restore.stages_label(),
        "2 downloading, 1 replaying, 1 serving, 1 independent"
    );
    assert_eq!(restore.failing, 1);
    assert_eq!(
        (restore.downloaded_bytes, restore.download_bytes),
        (40 << 20, 200 << 20)
    );
    assert!(!restore.is_serving() && !restore.is_complete());
    assert!(restore.next_step().unwrap().contains("can't be restored"));

    // what the node of a starting replica does
    let label = |partition: usize, node: u32| {
        let replica = view.partitions[partition]
            .replica_on(PlainNodeId::new(node))
            .unwrap();
        start_label(replica, now)
    };
    assert_eq!(label(2, 3), "starting");
    assert_eq!(
        label(3, 1),
        "downloading snapshot 40% of 100.0 MiB, 15s left"
    );
    assert_eq!(label(3, 3), "opening store");
    assert_eq!(label(4, 2), "waiting to retry (failed 3×)");
    assert_eq!(label(4, 3), "downloading snapshot 0% of 100.0 MiB");
    assert_eq!(view.nodes[2].partitions.starting, 3);

    let findings = analyze(&view);
    let found = |code: &str, subject: Subject| {
        findings
            .iter()
            .find(|f| f.code == code && f.subject == subject)
            .map(|f| (f.severity, f.message.as_str()))
    };
    // a restore explains its partitions without a leader, and isn't critical
    let (severity, message) = found("partition-restoring", Subject::Partition(3)).unwrap();
    assert_eq!(severity, Severity::Info);
    assert!(
        message.contains("N1:1 downloading snapshot 40%"),
        "{message}"
    );
    assert_eq!(found("partition-unavailable", Subject::Partition(3)), None);
    assert_eq!(
        found("restore", Subject::Cluster).map(|f| f.0),
        Some(Severity::Info)
    );
    // a partition that can't be restored is unavailable, and says why
    assert_eq!(
        found("partition-unavailable", Subject::Partition(4)).map(|f| f.0),
        Some(Severity::Critical)
    );
    let (severity, message) = found("replica-start-failing", Subject::Partition(4)).unwrap();
    assert_eq!(severity, Severity::Warning);
    assert!(
        message.contains("N2:1 failed to start 3 times: snapshot is missing"),
        "{message}"
    );
    assert_eq!(
        found("download-stalled", Subject::Partition(4)).map(|f| f.0),
        Some(Severity::Warning)
    );

    // the JSON of the view has the restore, the stages and the starts
    let json = serde_json::to_value(&view).unwrap();
    assert_eq!(json["restore"]["source"], "s3://backups/prod");
    assert_eq!(json["partitions"][3]["health"], "restoring");
    assert_eq!(json["partitions"][3]["restore"], "downloading");
    assert_eq!(
        json["partitions"][3]["replicas"][0]["start"]["snapshot"]["downloaded_bytes"],
        40 << 20
    );

    // the pages show the restore and each starting replica
    let status = crate::tui::views::status(&view, &findings, false, 160)
        .into_lines()
        .join("\n");
    for expected in [
        "Restore",
        "from s3://backups/prod (cluster prod)",
        "2 downloading",
        "1 independent",
        "downloading 40.0 MiB of 200.0 MiB",
        "1 partition can't be restored",
    ] {
        assert!(
            status.contains(expected),
            "'{expected}' is missing in:\n{status}"
        );
    }
    let partitions: Vec<_> = view.partitions.iter().collect();
    let replicas = crate::tui::views::partitions(&view, &partitions, &[], None, true, false, 160)
        .into_lines()
        .join("\n");
    for expected in [
        "restoring",
        "downloading snapshot 40% of 100.0 MiB, 15s left",
        "waiting to retry (failed 3×)",
    ] {
        assert!(
            replicas.contains(expected),
            "'{expected}' is missing in:\n{replicas}"
        );
    }
}

/// Once every partition has a leader, the restore asks for snapshots; once every partition has
/// one of its own, it's over.
#[test]
fn restore_ends_with_a_snapshot_of_every_partition() {
    let mut snapshot = snapshot_of_a_cluster_being_restored();
    let leading = |archived: bool| {
        let mut status = processor(RunMode::Leader, ReplayStatus::Active, 1);
        status.last_archived_log_lsn = archived.then_some(common::Lsn { value: 120 });
        status
    };
    let mut serve = |archived: [bool; 5]| {
        snapshot.sample.tables.remove(STARTS);
        snapshot.sample.cluster_state = Some(ClusterState {
            nodes: BTreeMap::from([(
                1,
                alive(
                    1,
                    (0..5).map(|p| (p, leading(archived[p as usize]))).collect(),
                ),
            )]),
            ..Default::default()
        });
        ClusterView::build(snapshot.clone())
    };

    let view = serve([true, false, false, false, false]);
    let restore = view.restore.as_ref().unwrap();
    assert!(restore.is_serving() && !restore.is_complete());
    assert!(restore.next_step().unwrap().contains("create a snapshot"));
    let findings = analyze(&view);
    let finding = findings.iter().find(|f| f.code == "restore").unwrap();
    assert_eq!(finding.severity, Severity::Warning);
    assert!(finding.message.contains("4 of 5 restored partitions"));

    let view = serve([true; 5]);
    assert!(view.restore.as_ref().unwrap().is_complete());
    assert!(!analyze(&view).iter().any(|f| f.code == "restore"));
    let status = crate::tui::views::status(&view, &[], false, 160)
        .into_lines()
        .join("\n");
    assert!(!status.contains("Restore"), "{status}");
}
