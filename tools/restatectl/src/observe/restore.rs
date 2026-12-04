// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! How far replicas are with starting their processors, and how far a cluster that was restored
//! from the partition snapshots of another cluster is with its restore.

use chrono::{DateTime, Utc};
use serde::Serialize;

use restate_memory::ByteCount;
use restate_types::partition_table::PartitionTable;

use super::sql::StartRow;
use super::{PartitionView, Replay, short_duration};

/// A download that has received nothing for this long is reported.
pub const STALLED_DOWNLOAD_SECS: i64 = 60;

/// What a node does to start a replica's processor, until the processor replays or follows its
/// log.
#[derive(Serialize, Clone, Debug, PartialEq)]
pub struct StartView {
    /// `waiting_to_retry`, `opening_store`, `downloading_snapshot`, `importing_snapshot`,
    /// `migrating_store` or `starting_processor`; unset between two attempts
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<DateTime<Utc>>,
    /// how often the processor failed in a row
    pub failures: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// the snapshot that is downloaded or imported
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<StartSnapshotView>,
}

#[derive(Serialize, Clone, Debug, PartialEq)]
pub struct StartSnapshotView {
    pub id: String,
    /// `repository`, or `restore_source` for the repository of the cluster that this one was
    /// restored from
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    pub bytes: u64,
    pub downloaded_bytes: u64,
}

impl From<&StartRow> for StartView {
    fn from(row: &StartRow) -> Self {
        Self {
            phase: row.start_phase.clone(),
            since: row.start_phase_since,
            failures: row.start_failures,
            last_error: row.start_last_error.clone(),
            snapshot: row.start_snapshot_id.clone().map(|id| StartSnapshotView {
                id,
                origin: row.start_snapshot_origin.clone(),
                bytes: row.start_snapshot_bytes.unwrap_or_default(),
                downloaded_bytes: row.start_snapshot_downloaded_bytes.unwrap_or_default(),
            }),
        }
    }
}

impl StartView {
    pub fn is_failing(&self) -> bool {
        self.failures > 0
    }

    /// The snapshot, while it is downloaded.
    pub fn download(&self) -> Option<&StartSnapshotView> {
        self.snapshot
            .as_ref()
            .filter(|_| self.phase.as_deref() == Some("downloading_snapshot"))
    }

    /// How much of the snapshot is here, in percent, while it is downloaded.
    pub fn percent(&self) -> Option<u64> {
        let snapshot = self.download()?;
        Some(if snapshot.bytes == 0 {
            100
        } else {
            (u128::from(snapshot.downloaded_bytes) * 100 / u128::from(snapshot.bytes)) as u64
        })
    }

    /// The seconds that the download has left, at the rate it had on average so far.
    pub fn seconds_left(&self, now: DateTime<Utc>) -> Option<i64> {
        let snapshot = self.download()?;
        let elapsed = (now - self.since?).num_milliseconds();
        if elapsed <= 0 || snapshot.downloaded_bytes == 0 {
            return None;
        }
        let left = snapshot.bytes.saturating_sub(snapshot.downloaded_bytes);
        Some(
            (u128::from(left) * elapsed as u128 / u128::from(snapshot.downloaded_bytes) / 1000)
                as i64,
        )
    }

    /// Whether the download has received nothing for [`STALLED_DOWNLOAD_SECS`].
    pub fn is_stalled(&self, now: DateTime<Utc>) -> bool {
        self.download()
            .is_some_and(|s| s.downloaded_bytes == 0 && s.bytes > 0)
            && self
                .since
                .is_some_and(|since| (now - since).num_seconds() >= STALLED_DOWNLOAD_SECS)
    }

    /// What the node does, e.g. `downloading snapshot 41% of 2.9 GiB, 20s left`.
    pub fn label(&self, now: DateTime<Utc>) -> String {
        let mut label = match (self.phase.as_deref(), self.download()) {
            (_, Some(snapshot)) => {
                let mut label = format!(
                    "downloading snapshot {}% of {}",
                    self.percent().unwrap_or_default(),
                    ByteCount::from(snapshot.bytes)
                );
                if let Some(left) = self.seconds_left(now) {
                    label.push_str(&format!(", {} left", short_duration(left)));
                }
                label
            }
            (Some(phase), None) => phase.replace('_', " "),
            (None, None) => "starting".to_owned(),
        };
        if self.is_failing() {
            label.push_str(&format!(" (failed {}×)", self.failures));
        }
        label
    }
}

/// How far a partition of a restored cluster is, in the order in which it gets there.
#[derive(Serialize, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
#[serde(rename_all = "kebab-case")]
pub enum RestoreStage {
    /// no replica has begun to download the partition's snapshot
    Waiting,
    /// a replica downloads or imports the snapshot
    Downloading,
    /// a replica has its store and is at the partition's log, but none leads yet
    Replaying,
    /// led, from stores that all come from the snapshot of the other cluster
    Serving,
    /// has a snapshot in the cluster's own repository: it doesn't need the other cluster's
    /// repository any more
    Independent,
}

impl RestoreStage {
    pub const ALL: [RestoreStage; 5] = [
        RestoreStage::Waiting,
        RestoreStage::Downloading,
        RestoreStage::Replaying,
        RestoreStage::Serving,
        RestoreStage::Independent,
    ];

    pub fn label(self) -> &'static str {
        match self {
            RestoreStage::Waiting => "waiting",
            RestoreStage::Downloading => "downloading",
            RestoreStage::Replaying => "replaying",
            RestoreStage::Serving => "serving",
            RestoreStage::Independent => "independent",
        }
    }

    /// The stage of a partition that was restored, from what its replicas report.
    pub fn of(partition: &PartitionView) -> Self {
        let replicas = &partition.replicas;
        if replicas
            .iter()
            .any(|r| r.archived_lsn.is_some_and(|lsn| lsn > 0))
        {
            RestoreStage::Independent
        } else if partition.is_led() {
            RestoreStage::Serving
        } else if replicas
            .iter()
            .any(|r| matches!(r.replay, Replay::Active | Replay::CatchingUp))
        {
            RestoreStage::Replaying
        } else if replicas
            .iter()
            .any(|r| r.start.as_ref().is_some_and(|s| s.snapshot.is_some()))
        {
            RestoreStage::Downloading
        } else {
            RestoreStage::Waiting
        }
    }
}

/// The restore of a cluster from the partition snapshots of another cluster.
#[derive(Serialize, Clone, Debug, PartialEq)]
pub struct RestoreView {
    pub id: String,
    /// the snapshot repository of the other cluster
    pub source: String,
    /// the name of the other cluster
    pub source_cluster: String,
    /// the restored partitions in each stage, in the order of [`RestoreStage::ALL`]
    pub stages: [usize; 5],
    /// the partitions without a leader that have a replica whose start keeps failing
    pub failing: usize,
    /// what the replicas that download a snapshot right now have, of how much
    pub downloaded_bytes: u64,
    pub download_bytes: u64,
}

impl RestoreView {
    /// The restore that `table` records, with how far `partitions` are. `None` for a cluster
    /// that wasn't restored.
    pub fn new(table: &PartitionTable, partitions: &[PartitionView]) -> Option<Self> {
        let point = table.iter().find_map(|(_, p)| p.restore_point())?;
        let mut restore = RestoreView {
            id: point.restore_id.to_string(),
            source: point.source.location.clone(),
            source_cluster: point.source.cluster_name.clone(),
            stages: [0; 5],
            failing: 0,
            downloaded_bytes: 0,
            download_bytes: 0,
        };
        for partition in partitions {
            let Some(stage) = partition.restore else {
                continue;
            };
            restore.stages[stage as usize] += 1;
            let starts = || partition.replicas.iter().filter_map(|r| r.start.as_ref());
            if stage < RestoreStage::Serving && starts().any(StartView::is_failing) {
                restore.failing += 1;
            }
            for snapshot in starts().filter_map(StartView::download) {
                restore.downloaded_bytes += snapshot.downloaded_bytes;
                restore.download_bytes += snapshot.bytes;
            }
        }
        Some(restore)
    }

    pub fn partitions(&self) -> usize {
        self.stages.iter().sum()
    }

    pub fn count(&self, stage: RestoreStage) -> usize {
        self.stages[stage as usize]
    }

    /// Every partition has a leader.
    pub fn is_serving(&self) -> bool {
        self.count(RestoreStage::Serving) + self.count(RestoreStage::Independent)
            == self.partitions()
    }

    /// Every partition has a snapshot of its own: the cluster doesn't read the other cluster's
    /// repository any more.
    pub fn is_complete(&self) -> bool {
        self.count(RestoreStage::Independent) == self.partitions()
    }

    /// The stages that have partitions, e.g. `3 waiting, 9 downloading, 12 serving`.
    pub fn stages_label(&self) -> String {
        RestoreStage::ALL
            .iter()
            .filter(|stage| self.count(**stage) > 0)
            .map(|stage| format!("{} {}", self.count(*stage), stage.label()))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// What the operator has to do next, if anything.
    pub fn next_step(&self) -> Option<String> {
        if self.failing > 0 {
            Some(format!(
                "{} partition{} can't be restored: see the findings",
                self.failing,
                if self.failing == 1 { "" } else { "s" }
            ))
        } else if self.is_serving() && !self.is_complete() {
            Some(
                "create a snapshot of every partition (restatectl snapshots create-snapshot): \
                 until then the cluster needs the repository it was restored from"
                    .to_owned(),
            )
        } else {
            None
        }
    }
}
