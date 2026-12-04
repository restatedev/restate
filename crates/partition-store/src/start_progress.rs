// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! How far a node is with starting one of its partitions.
//!
//! Starting a partition can take long: its store may have to be created from a snapshot of
//! many gigabytes. Whoever starts the partition passes a [`StartProgress`] along, each step
//! notes in it what it does, and [`StartProgress::report`] tells an observer at any time.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use restate_platform::sync::Mutex;
use restate_types::identifiers::SnapshotId;
use restate_types::time::MillisSinceEpoch;

/// The steps of starting a partition, in the order in which they happen. A start skips the
/// ones it doesn't need.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum StartPhase {
    /// Waits before it tries again, after a start that failed.
    WaitingToRetry,
    /// Opens the local partition store, or looks for a snapshot to create it from.
    OpeningStore,
    /// Downloads the snapshot to create the partition store from.
    DownloadingSnapshot,
    /// Creates the partition store from the downloaded snapshot.
    ImportingSnapshot,
    /// Brings the partition store to the layout that this server uses.
    MigratingStore,
    /// Creates the partition processor and connects it to the partition's log.
    StartingProcessor,
}

/// Where a snapshot comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum SnapshotOrigin {
    /// The cluster's own snapshot repository.
    Repository,
    /// The repository of the cluster that this one was restored from.
    RestoreSource,
}

/// The snapshot that a start downloads or imports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotDownload {
    pub snapshot_id: SnapshotId,
    pub origin: SnapshotOrigin,
    /// The size of the snapshot's files.
    pub total_bytes: u64,
    /// How much of them is here.
    pub downloaded_bytes: u64,
}

/// What a start does at one point in time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartProgressReport {
    pub phase: StartPhase,
    /// When the phase began.
    pub since: MillisSinceEpoch,
    /// Set while downloading and importing a snapshot.
    pub snapshot: Option<SnapshotDownload>,
}

/// Written by the start of one partition, read by whoever observes it. Clones share their
/// state.
#[derive(Debug, Clone, Default)]
pub struct StartProgress(Arc<Inner>);

#[derive(Debug, Default)]
struct Inner {
    state: Mutex<Option<State>>,
    /// Apart from the state, because every chunk of a download adds to it.
    downloaded_bytes: AtomicU64,
}

#[derive(Debug)]
struct State {
    phase: StartPhase,
    since: MillisSinceEpoch,
    snapshot: Option<(SnapshotId, SnapshotOrigin, u64)>,
}

impl StartProgress {
    /// The start moved on to `phase`.
    pub fn enter(&self, phase: StartPhase) {
        let mut state = self.0.state.lock();
        // the import is about the snapshot that was downloaded before
        let snapshot = match (phase, state.as_ref()) {
            (StartPhase::ImportingSnapshot, Some(state)) => state.snapshot,
            _ => None,
        };
        *state = Some(State {
            phase,
            since: MillisSinceEpoch::now(),
            snapshot,
        });
    }

    /// The start begins to download a snapshot whose files have `total_bytes`. A start that
    /// falls back to another snapshot begins again.
    pub fn begin_download(
        &self,
        snapshot_id: SnapshotId,
        origin: SnapshotOrigin,
        total_bytes: u64,
    ) {
        let mut state = self.0.state.lock();
        self.0.downloaded_bytes.store(0, Ordering::Relaxed);
        *state = Some(State {
            phase: StartPhase::DownloadingSnapshot,
            since: MillisSinceEpoch::now(),
            snapshot: Some((snapshot_id, origin, total_bytes)),
        });
    }

    /// Another `bytes` of the snapshot arrived.
    pub fn add_downloaded(&self, bytes: u64) {
        self.0.downloaded_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// How much of the snapshot arrived so far.
    pub fn downloaded_bytes(&self) -> u64 {
        self.0.downloaded_bytes.load(Ordering::Relaxed)
    }

    /// What the start does now; `None` before its first step.
    pub fn report(&self) -> Option<StartProgressReport> {
        let state = self.0.state.lock();
        let state = state.as_ref()?;
        Some(StartProgressReport {
            phase: state.phase,
            since: state.since,
            snapshot: state
                .snapshot
                .map(|(snapshot_id, origin, total_bytes)| SnapshotDownload {
                    snapshot_id,
                    origin,
                    total_bytes,
                    // a file that is downloaded again after an error counts twice
                    downloaded_bytes: self.downloaded_bytes().min(total_bytes),
                }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_the_current_step() {
        let progress = StartProgress::default();
        // the observer has a clone
        let observer = progress.clone();
        assert_eq!(observer.report(), None);

        progress.enter(StartPhase::OpeningStore);
        let report = observer.report().unwrap();
        assert_eq!(report.phase, StartPhase::OpeningStore);
        assert_eq!(report.snapshot, None);

        let snapshot_id = SnapshotId::new();
        progress.begin_download(snapshot_id, SnapshotOrigin::RestoreSource, 100);
        progress.add_downloaded(40);
        let downloading = SnapshotDownload {
            snapshot_id,
            origin: SnapshotOrigin::RestoreSource,
            total_bytes: 100,
            downloaded_bytes: 40,
        };
        let report = observer.report().unwrap();
        assert_eq!(report.phase, StartPhase::DownloadingSnapshot);
        assert_eq!(report.snapshot, Some(downloading));

        // the import still names the snapshot, the steps after it don't
        progress.add_downloaded(70);
        progress.enter(StartPhase::ImportingSnapshot);
        let report = observer.report().unwrap();
        assert_eq!(report.phase, StartPhase::ImportingSnapshot);
        assert_eq!(
            report.snapshot,
            Some(SnapshotDownload {
                downloaded_bytes: 100,
                ..downloading
            })
        );
        progress.enter(StartPhase::MigratingStore);
        assert_eq!(observer.report().unwrap().snapshot, None);

        // another snapshot starts from zero
        progress.begin_download(SnapshotId::new(), SnapshotOrigin::Repository, 10);
        assert_eq!(
            progress
                .report()
                .unwrap()
                .snapshot
                .unwrap()
                .downloaded_bytes,
            0
        );
        assert_eq!(StartPhase::WaitingToRetry.to_string(), "waiting_to_retry");
        assert_eq!(SnapshotOrigin::RestoreSource.to_string(), "restore_source");
    }
}
