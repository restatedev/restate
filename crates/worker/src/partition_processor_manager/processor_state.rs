// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::{Duration, Instant};

use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tracing::debug;
use ulid::Ulid;

use restate_core::network::ShardSender;
use restate_partition_store::snapshots::CommitFenceRequest;
use restate_partition_store::start_progress::{StartProgress, StartProgressReport};
use restate_types::cluster::cluster_state::{
    BrokenReason, PartitionProcessorStatus, ReplayStatus, RunMode,
};
use restate_types::identifiers::LeaderEpoch;
use restate_types::net::partition_processor::PartitionLeaderService;
use restate_types::sharding::KeyRange;
use restate_types::time::MillisSinceEpoch;
use restate_worker_api::{PartitionReadError, PartitionReadRequest};

use crate::partition::{LeadershipInfo, QueryReadiness, TargetLeaderState};

pub type LeaderEpochToken = Ulid;

#[derive(Clone, Debug, PartialEq)]
pub enum LeaderState {
    Leader(LeaderEpoch),
    AwaitingLeaderEpoch(LeaderEpochToken),
    Follower,
}

#[derive(Debug)]
pub enum ProcessorState {
    Starting {
        target_run_mode: RunMode,
        start_time: Instant,
        delay: Option<Duration>,
    },
    Started {
        processor: Option<StartedProcessor>,
        leader_state: LeaderState,
        start_time: Instant,
        delay: Option<Duration>,
    },
    Stopping {
        processor: Option<StartedProcessor>,
    },
    /// The processor hit a failure that retrying cannot resolve, so this node gave up on
    /// running it. There is no runtime task backing this state; it is only cleared by an
    /// operator action (see `restatectl`) or by losing membership of the partition.
    Broken {
        reason: BrokenReason,
        since: MillisSinceEpoch,
    },
}

impl ProcessorState {
    /// Routes a query read to this partition's processor, without waiting: the
    /// processor admits it between two committed turns. A processor that can't
    /// take it answers at once: starting or not ready yet, stopping, broken, or
    /// with a full or closed admission queue.
    pub fn read_partition(&self, request: PartitionReadRequest) {
        let processor = match self {
            Self::Started {
                processor: Some(processor),
                ..
            } => {
                let readiness = *processor.query.ready.borrow();
                if processor.cancellation_token.is_cancelled()
                    || readiness == QueryReadiness::Stopping
                {
                    Err(PartitionReadError::Stopping(request.partition))
                } else if processor.query.requests.is_closed() {
                    Err(PartitionReadError::AdmissionClosed(request.partition))
                } else if readiness == QueryReadiness::Initializing {
                    Err(PartitionReadError::Initializing(request.partition))
                } else {
                    Ok(processor)
                }
            }
            Self::Starting { .. }
            | Self::Started {
                processor: None, ..
            } => Err(PartitionReadError::Initializing(request.partition)),
            Self::Stopping { .. } => Err(PartitionReadError::Stopping(request.partition)),
            Self::Broken { reason, .. } => Err(PartitionReadError::Broken {
                partition: request.partition,
                reason: format!("{reason:?}").into(),
            }),
        };
        let processor = match processor {
            Ok(processor) => processor,
            Err(error) => {
                let _ = request.response.send(Err(error));
                return;
            }
        };
        if let Err(error) = processor.query.requests.try_send(request) {
            let full = matches!(error, mpsc::error::TrySendError::Full(_));
            let request = error.into_inner();
            let error = if full {
                PartitionReadError::Busy(request.partition)
            } else {
                PartitionReadError::AdmissionClosed(request.partition)
            };
            let _ = request.response.send(Err(error));
        }
    }

    pub fn starting(target_run_mode: RunMode, delay: Option<Duration>) -> Self {
        Self::Starting {
            target_run_mode,
            start_time: Instant::now(),
            delay,
        }
    }

    pub fn broken(reason: BrokenReason) -> Self {
        Self::Broken {
            reason,
            since: MillisSinceEpoch::now(),
        }
    }

    pub fn is_broken(&self) -> bool {
        matches!(self, ProcessorState::Broken { .. })
    }

    pub fn stopping(processor: StartedProcessor) -> Self {
        Self::Stopping {
            processor: Some(processor),
        }
    }

    pub fn started(
        processor: StartedProcessor,
        start_time: Instant,
        delay: Option<Duration>,
    ) -> Self {
        Self::Started {
            processor: Some(processor),
            leader_state: LeaderState::Follower,
            start_time,
            delay,
        }
    }

    pub fn stop(&mut self) {
        match self {
            ProcessorState::Starting { .. } => {
                // let's see whether we can stop a starting PP eagerly
                *self = ProcessorState::Stopping { processor: None }
            }
            ProcessorState::Started { processor, .. } => {
                let processor = processor.take().expect("must be some");
                processor.cancel();
                *self = ProcessorState::Stopping {
                    processor: Some(processor),
                };
            }
            ProcessorState::Stopping { .. } => {
                // already stopping
            }
            ProcessorState::Broken { .. } => {
                // Nothing to stop; there is no runtime task that would report back a
                // `Stopped` event. Callers that want to get rid of a broken processor must
                // drop the state instead of waiting for it to terminate.
            }
        };
    }

    pub fn run_as_follower(&mut self) {
        match self {
            ProcessorState::Starting {
                target_run_mode, ..
            } => {
                *target_run_mode = RunMode::Follower;
            }
            ProcessorState::Started {
                processor,
                leader_state,
                ..
            } => {
                match leader_state {
                    LeaderState::Leader(_) => {
                        processor.as_ref().expect("must be some").step_down();
                        *leader_state = LeaderState::Follower;
                    }
                    LeaderState::AwaitingLeaderEpoch(_) => {
                        *leader_state = LeaderState::Follower;
                    }
                    LeaderState::Follower => {
                        // nothing to do
                    }
                }
            }
            ProcessorState::Stopping { .. } => {
                // we first need to stop before we check whether we should run again
            }
            ProcessorState::Broken { .. } => {
                // a broken processor cannot run in any mode
            }
        }
    }

    /// Returns a new [`LeaderEpochToken`] if a new leader epoch should be obtained.
    pub fn run_as_leader(&mut self) -> Option<LeaderEpochToken> {
        match self {
            ProcessorState::Starting {
                target_run_mode, ..
            } => {
                debug!("Starting partition processor as leader.");
                *target_run_mode = RunMode::Leader;
                None
            }
            ProcessorState::Started {
                processor,
                leader_state,
                ..
            } => {
                match leader_state {
                    LeaderState::Leader(leader_epoch) => {
                        if *leader_epoch
                            < processor
                                .as_ref()
                                .expect("must be some")
                                .last_observed_leader_epoch()
                                .unwrap_or(LeaderEpoch::INVALID)
                        {
                            // our processor, which is supposed to be the leader, has observed a newer leader epoch --> try to obtain a higher one
                            debug!(old_leader_epoch = %leader_epoch, "Need a higher leader epoch to retake leadership.");
                            let leader_epoch_token = LeaderEpochToken::generate();
                            *leader_state = LeaderState::AwaitingLeaderEpoch(leader_epoch_token);
                            Some(leader_epoch_token)
                        } else {
                            debug!(%leader_epoch, "Trying to become leader with the current leader epoch since I haven't seen a higher one.");
                            None
                        }
                    }
                    LeaderState::AwaitingLeaderEpoch(_) => {
                        debug!("Awaiting new leader epoch.");
                        // still waiting for pending leader epoch
                        None
                    }
                    LeaderState::Follower => {
                        debug!("Need a leader epoch to become a leader.");
                        let leader_epoch_token = LeaderEpochToken::generate();
                        *leader_state = LeaderState::AwaitingLeaderEpoch(leader_epoch_token);
                        Some(leader_epoch_token)
                    }
                }
            }
            ProcessorState::Stopping { .. } => {
                // we first need to stop before we check whether we should run again
                None
            }
            ProcessorState::Broken { .. } => {
                debug!("Ignoring leadership request for a broken partition processor.");
                None
            }
        }
    }

    pub fn on_leader_epoch_obtained(
        &mut self,
        leadership_info: Box<LeadershipInfo>,
        leader_epoch_token: LeaderEpochToken,
    ) {
        let leader_epoch = leadership_info.leader_epoch;
        match self {
            ProcessorState::Starting { .. } => {
                debug!(
                    "Received leader epoch while starting partition processor. Probably originated from a previous attempt."
                );
            }
            ProcessorState::Started {
                processor,
                leader_state,
                ..
            } => match leader_state {
                LeaderState::Leader(_) => {
                    debug!("Received leader epoch while already being leader. Ignoring.");
                }
                LeaderState::AwaitingLeaderEpoch(token) => {
                    if *token == leader_epoch_token {
                        if leader_epoch
                            > processor
                                .as_ref()
                                .expect("must be some")
                                .last_observed_leader_epoch()
                                .unwrap_or(LeaderEpoch::INVALID)
                        {
                            processor
                                .as_ref()
                                .expect("must be some")
                                .run_for_leader(leadership_info);
                            debug!(%leader_epoch, "Instruct partition processor to run as leader.");
                            *leader_state = LeaderState::Leader(leader_epoch);
                        } else {
                            debug!(%leader_epoch, "Ignoring leader epoch since there is already a newer known leader epoch.");
                            *leader_state = LeaderState::Follower;
                        }
                    } else {
                        debug!(
                            "Received leader epoch token does not match the expected token. Ignoring."
                        );
                    }
                }
                LeaderState::Follower => {
                    debug!("Received leader epoch while being in follower state. Ignoring.");
                }
            },
            ProcessorState::Stopping { .. } => {
                debug!("Received leader epoch while stopping partition processor. Ignoring.");
            }
            ProcessorState::Broken { .. } => {
                debug!("Received leader epoch for a broken partition processor. Ignoring.");
            }
        }
    }

    pub fn is_valid_leader_epoch_token(&self, leader_epoch_token: LeaderEpochToken) -> bool {
        match self {
            ProcessorState::Starting { .. } => false,
            ProcessorState::Started { leader_state, .. } => {
                matches!(leader_state, LeaderState::AwaitingLeaderEpoch(token) if *token == leader_epoch_token)
            }
            ProcessorState::Stopping { .. } | ProcessorState::Broken { .. } => false,
        }
    }

    pub fn partition_processor_status(&self) -> Option<PartitionProcessorStatus> {
        match self {
            ProcessorState::Starting {
                target_run_mode, ..
            } => {
                let status = PartitionProcessorStatus {
                    planned_mode: *target_run_mode,
                    ..Default::default()
                };

                Some(status)
            }
            ProcessorState::Started {
                processor,
                leader_state,
                ..
            } => {
                let mut status = processor
                    .as_ref()
                    .expect("must be some")
                    .watch_rx
                    .borrow()
                    .clone();

                // The reason why we override the planned mode here is that we want to report it as
                // soon as we start getting a leader epoch for a candidate. Once the leader epoch
                // is obtained, we want to keep reporting the planned mode as leader until the pp
                // tells us differently by reporting a higher observed leader epoch.
                status.planned_mode = match leader_state {
                    LeaderState::Leader(leader_epoch) => {
                        if *leader_epoch
                            >= status
                                .last_observed_leader_epoch
                                .unwrap_or(LeaderEpoch::INVALID)
                        {
                            // we still have a chance to become leader
                            RunMode::Leader
                        } else {
                            // with our current leader epoch, we can't become leader anymore
                            RunMode::Follower
                        }
                    }
                    // we don't know yet which leader epoch we will get from the metadata store -->
                    // assume it will be higher than the current one
                    LeaderState::AwaitingLeaderEpoch(_) => RunMode::Leader,
                    LeaderState::Follower => RunMode::Follower,
                };

                Some(status)
            }
            ProcessorState::Stopping { .. } => {
                // todo report stopping status back to the cluster controller
                None
            }
            ProcessorState::Broken { reason, since } => Some(PartitionProcessorStatus {
                broken_reason: *reason,
                // report when we gave up rather than "now", so that operators can see how
                // long the partition has been sitting broken.
                updated_at: *since,
                ..Default::default()
            }),
        }
    }

    /// What the start of the processor does, while the processor has not reached its log:
    /// `Some(None)` if the start has not taken its first step. `None` once the processor
    /// replays or follows its log, and when there is nothing to start.
    pub fn start_progress(&self) -> Option<Option<StartProgressReport>> {
        match self {
            ProcessorState::Starting { .. } => Some(None),
            ProcessorState::Started {
                processor: Some(processor),
                ..
            } if !processor.reached_log() => Some(processor.start_progress.report()),
            _ => None,
        }
    }

    /// The Partition Processor is in a state in which it is acceptable to create and publish
    /// snapshots. Since we generally don't want newer snapshots to move backwards in applied LSN,
    /// the current implementation checks whether the processor is fully caught up with the log.
    pub fn should_publish_snapshots(&self) -> bool {
        match self {
            ProcessorState::Started {
                processor: Some(started_processor),
                ..
            } if started_processor.watch_rx.borrow().replay_status == ReplayStatus::Active => {
                // At this point we don't care about leadership status, only that the processor is up to date
                true
            }
            _ => false,
        }
    }

    /// Reaches the started processor, which holds back its commits while a snapshot is exported.
    pub fn commit_fence_sender(&self) -> Option<mpsc::Sender<CommitFenceRequest>> {
        match self {
            ProcessorState::Started {
                processor: Some(started_processor),
                ..
            } => Some(started_processor.commit_fence_tx.clone()),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub struct StartedProcessor {
    cancellation_token: CancellationToken,
    key_range: KeyRange,
    control_tx: watch::Sender<TargetLeaderState>,
    rpc_shard_tx: ShardSender<PartitionLeaderService>,
    watch_rx: watch::Receiver<PartitionProcessorStatus>,
    commit_fence_tx: mpsc::Sender<CommitFenceRequest>,
    query: QueryAdmission,
    start_progress: StartProgress,
}

/// The manager's side of a processor's query admission: the bounded queue of
/// reads waiting for it, and whether it admits reads yet.
#[derive(Debug)]
pub struct QueryAdmission {
    pub requests: mpsc::Sender<PartitionReadRequest>,
    pub ready: watch::Receiver<QueryReadiness>,
}

impl StartedProcessor {
    pub fn new(
        cancellation_token: CancellationToken,
        key_range: KeyRange,
        control_tx: watch::Sender<TargetLeaderState>,
        rpc_shard_tx: ShardSender<PartitionLeaderService>,
        watch_rx: watch::Receiver<PartitionProcessorStatus>,
        commit_fence_tx: mpsc::Sender<CommitFenceRequest>,
        query: QueryAdmission,
    ) -> Self {
        Self {
            cancellation_token,
            key_range,
            control_tx,
            rpc_shard_tx,
            watch_rx,
            commit_fence_tx,
            query,
            start_progress: StartProgress::default(),
        }
    }

    /// The processor's start notes in `start_progress` what it does.
    pub fn with_start_progress(mut self, start_progress: StartProgress) -> Self {
        self.start_progress = start_progress;
        self
    }

    /// Whether the processor got as far as its log, which it replays or follows from then on.
    /// Until then it is still starting.
    pub fn reached_log(&self) -> bool {
        self.watch_rx.borrow().replay_status != ReplayStatus::Starting
    }

    /// Whether the processor admits query reads yet. Tests only.
    #[cfg(test)]
    pub(super) fn query_ready(&self) -> watch::Receiver<QueryReadiness> {
        self.query.ready.clone()
    }

    fn cancel(&self) {
        self.cancellation_token.cancel();
    }

    fn last_observed_leader_epoch(&self) -> Option<LeaderEpoch> {
        self.watch_rx.borrow().last_observed_leader_epoch
    }

    pub fn step_down(&self) {
        self.control_tx.send_if_modified(|target_state| {
            if !matches!(*target_state, TargetLeaderState::Follower) {
                *target_state = TargetLeaderState::Follower;
                true
            } else {
                false
            }
        });
    }

    pub fn run_for_leader(&self, leadership_info: Box<LeadershipInfo>) {
        self.control_tx.send_if_modified(|target_state| {
            // Compare by leader_epoch only for equality check
            let should_update = match target_state {
                TargetLeaderState::Leader(info) => {
                    info.leader_epoch != leadership_info.leader_epoch
                }
                TargetLeaderState::Follower => true,
            };
            if should_update {
                *target_state = TargetLeaderState::Leader(leadership_info);
                true
            } else {
                false
            }
        });
    }

    #[inline]
    pub fn key_range(&self) -> KeyRange {
        self.key_range
    }

    pub fn rpc_shard_sender(&self) -> ShardSender<PartitionLeaderService> {
        self.rpc_shard_tx.clone()
    }
}

#[cfg(test)]
mod query_tests {
    use std::sync::Arc;

    use tokio::sync::oneshot;

    use restate_clock::UniqueTimestamp;
    use restate_storage_query_api::QueryMetadata;
    use restate_types::identifiers::PartitionId;
    use restate_worker_api::PartitionCaptureRequirements;

    use super::*;

    /// The manager routes a read to the processor's queue without waiting, and
    /// answers itself when the processor can't take it: not ready, queue full or
    /// closed, stopping, or broken. The read keeps its original metadata.
    #[restate_core::test]
    async fn routing_rejects_unready_full_closed_stopping_and_broken_processors() {
        let metadata = Arc::new(QueryMetadata {
            session_id: "routing-test".into(),
            query_ts: UniqueTimestamp::MIN,
            headers: Default::default(),
            redacted_sql: "SELECT * FROM state".into(),
            planning_duration: Duration::ZERO,
        });
        let request = || {
            let (response, rx) = oneshot::channel();
            let read = PartitionReadRequest {
                partition: PartitionId::MIN,
                require_leader: false,
                metadata: Arc::clone(&metadata),
                capture: PartitionCaptureRequirements {
                    storage: true,
                    ..Default::default()
                },
                response,
            };
            (read, rx)
        };
        let route = async |state: &ProcessorState| {
            let (read, response) = request();
            state.read_partition(read);
            response.await.unwrap().map(|_| ())
        };

        let starting = ProcessorState::starting(RunMode::Follower, None);
        assert_eq!(
            route(&starting).await,
            Err(PartitionReadError::Initializing(PartitionId::MIN))
        );

        // Started, but its loop isn't ready yet.
        let (requests, mut queue) = mpsc::channel(1);
        let (ready_tx, ready) = watch::channel(QueryReadiness::Initializing);
        let processor = StartedProcessor::new(
            CancellationToken::new(),
            KeyRange::FULL,
            watch::channel(TargetLeaderState::Follower).0,
            ShardSender::new().0,
            watch::channel(PartitionProcessorStatus::default()).1,
            mpsc::channel(1).0,
            QueryAdmission { requests, ready },
        );
        let mut state = ProcessorState::started(processor, Instant::now(), None);
        assert_eq!(
            route(&state).await,
            Err(PartitionReadError::Initializing(PartitionId::MIN))
        );

        // Ready: the first read is queued as it is, the second finds the queue full.
        ready_tx.send_replace(QueryReadiness::Ready);
        let (read, _queued) = request();
        state.read_partition(read);
        assert_eq!(
            route(&state).await,
            Err(PartitionReadError::Busy(PartitionId::MIN))
        );
        assert!(Arc::ptr_eq(
            &queue.recv().await.unwrap().metadata,
            &metadata
        ));

        queue.close();
        assert_eq!(
            route(&state).await,
            Err(PartitionReadError::AdmissionClosed(PartitionId::MIN))
        );
        ready_tx.send_replace(QueryReadiness::Stopping);
        assert_eq!(
            route(&state).await,
            Err(PartitionReadError::Stopping(PartitionId::MIN))
        );
        state.stop();
        assert_eq!(
            route(&state).await,
            Err(PartitionReadError::Stopping(PartitionId::MIN))
        );
        let broken = ProcessorState::broken(BrokenReason::AheadOfLog);
        assert_eq!(
            route(&broken).await,
            Err(PartitionReadError::Broken {
                partition: PartitionId::MIN,
                reason: "AheadOfLog".into()
            })
        );
    }
}

#[cfg(test)]
mod start_progress_tests {
    use restate_partition_store::start_progress::StartPhase;

    use super::*;

    /// The start of a processor is reported from the first attempt until the processor
    /// replays or follows its log.
    #[test]
    fn start_is_reported_until_the_processor_reaches_its_log() {
        let starting = ProcessorState::starting(RunMode::Follower, None);
        assert_eq!(starting.start_progress(), Some(None));

        let start_progress = StartProgress::default();
        let (status_tx, status_rx) = watch::channel(PartitionProcessorStatus::default());
        let processor = StartedProcessor::new(
            CancellationToken::new(),
            KeyRange::FULL,
            watch::channel(TargetLeaderState::Follower).0,
            ShardSender::new().0,
            status_rx,
            mpsc::channel(1).0,
            QueryAdmission {
                requests: mpsc::channel(1).0,
                ready: watch::channel(QueryReadiness::Initializing).1,
            },
        )
        .with_start_progress(start_progress.clone());
        let mut state = ProcessorState::started(processor, Instant::now(), None);
        assert_eq!(state.start_progress(), Some(None));

        start_progress.enter(StartPhase::OpeningStore);
        let report = state
            .start_progress()
            .flatten()
            .expect("the start took a step");
        assert_eq!(report.phase, StartPhase::OpeningStore);

        for reached in [ReplayStatus::CatchingUp, ReplayStatus::Active] {
            status_tx.send_modify(|status| status.replay_status = reached);
            assert_eq!(state.start_progress(), None);
        }

        state.stop();
        assert_eq!(state.start_progress(), None);
        assert_eq!(
            ProcessorState::broken(BrokenReason::AheadOfLog).start_progress(),
            None
        );
    }
}
