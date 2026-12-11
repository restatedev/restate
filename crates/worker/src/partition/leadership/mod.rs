// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod congestion_control;
mod durability_tracker;
mod fencing;
mod leader_state;
mod rpc;
mod self_proposer;
mod self_proposer_scheduler;
pub mod trim_queue;

use std::cmp::Ordering;
use std::fmt::Debug;
use std::mem;
use std::str::FromStr;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tracing::{debug, info, instrument, warn};

use restate_core::network::{Oneshot, Reciprocal, TransportConnect};
use restate_core::{Metadata, ShutdownError, TaskCenter, TaskKind};
use restate_errors::NotRunningError;
use restate_ingestion_client::IngestionClient;
use restate_invoker_impl::Service as InvokerService;
use restate_memory::MemoryLease;
use restate_partition_store::PartitionStore;
use restate_storage_api::StorageError;
use restate_storage_api::deduplication_table::EpochSequenceNumber;
use restate_storage_api::outbox_table::{OutboxMessage, ReadOutboxTable};
use restate_storage_api::timer_table::{ReadTimerTable, TimerKey};
use restate_timer::TokioClock;
use restate_types::cluster::cluster_state::RunMode;
use restate_types::config::Configuration;
use restate_types::errors::GenericError;
use restate_types::identifiers::{LeaderEpoch, PartitionId};
use restate_types::live::LiveLoadExt;
use restate_types::logs::Keys;
use restate_types::message::MessageIndex;
use restate_types::net::ingest::IngestRecord;
use restate_types::net::partition_processor::{
    PartitionProcessorRpcError, PartitionProcessorWireRpc,
};
use restate_types::partitions::PartitionFeatureChange;
use restate_types::protobuf::cluster::DetailedRunMode;
use restate_types::schema::Schema;
use restate_types::storage::{StorageDecodeError, StorageEncodeError};
use restate_types::{
    GenerationalNodeId, RESTATE_VERSION_1_8_2, RESTATE_VERSION_1_9_0, SemanticRestateVersion,
};
use restate_util_string::format_restring;
use restate_util_time::DurationExt;
use restate_vqueues::context::{HasVQueues, HasVQueuesMut};
use restate_vqueues::{RefillMode, ResourceManager, SchedulerService, VQueueHandle, VQueuesMeta};
use restate_wal_protocol::control::{AnnounceLeaderCommand, VersionBarrierCommand};
use restate_wal_protocol::timer::TimerKeyValue;
use restate_wal_protocol::v2::{Envelope, ErasedCommand, Raw};
use restate_worker_api::invoker::InvokerHandle as _;
use restate_worker_api::{
    LeaderQueryCommand, LeaderQueryRequest, LeaderQueryResponse, LeaderQuerySender,
};

use self::durability_tracker::DurabilityTracker;
use self::rpc::PendingReply;
pub(crate) use self::rpc::{CommitCallback, FromRpcReply, RpcReciprocal};
use self::trim_queue::{HasTrimQueue, LogTrimmer};
use crate::partition::LeadershipInfo;
use crate::partition::cleaner::Cleaner;
use crate::partition::invoker_storage_reader::InvokerStorageReader;
use crate::partition::leadership::leader_state::LeaderState;
use crate::partition::leadership::self_proposer::SelfProposer;
use crate::partition::processor::FsmAccess;
use crate::partition::shuffle;
use crate::partition::shuffle::{OutboxReaderError, Shuffle, ShuffleMetadata};
use crate::partition::state_machine::{Action, LeaderContext};
use crate::partition::types::InvokerEffect;

use super::node::NodeContext;
use super::processor::*;
use super::rpc::RpcProposal;

type TimerService = restate_timer::TimerService<TimerKeyValue, TokioClock, TimerReader>;
type InvokerStream = ReceiverStream<InvokerEffect>;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("invoker is unreachable. This indicates a bug or the system is shutting down: {0}")]
    Invoker(NotRunningError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("failed writing to bifrost: {0}")]
    Bifrost(#[from] restate_bifrost::Error),
    #[error("failed serializing payload: {0}")]
    Encode(#[from] StorageEncodeError),
    #[error("failed deserializing payload: {0}")]
    Decode(#[from] StorageDecodeError),
    #[error(transparent)]
    Shutdown(#[from] ShutdownError),
    #[error(transparent)]
    InvokerBuild(#[from] restate_invoker_impl::BuildError),
    #[error("error when self proposing: {0}")]
    SelfProposer(String),
    #[error("task '{name}' failed: {cause}")]
    TaskFailed {
        name: &'static str,
        cause: TaskTermination,
    },
}

impl Error {
    fn task_terminated_unexpectedly(name: &'static str) -> Self {
        Error::TaskFailed {
            name,
            cause: TaskTermination::Unexpected,
        }
    }

    fn task_failed(name: &'static str, err: impl Into<GenericError>) -> Self {
        Error::TaskFailed {
            name,
            cause: TaskTermination::Failure(err.into()),
        }
    }
}

#[derive(Debug, derive_more::Display)]
pub(crate) enum TaskTermination {
    #[display("unexpected termination")]
    Unexpected,
    #[display("{}", _0)]
    Failure(GenericError),
}

#[derive(derive_more::Debug)]
pub(crate) enum NetworkServiceEvent {
    /// Propose a single command; `reply` decides when and how the caller is answered.
    RpcProposal {
        received_at: Instant,
        keys: Keys,
        cmd: ErasedCommand,
        reply: PendingReply,
        lease: MemoryLease,
    },
    /// Forward already-built records; the caller is answered on commit.
    IngestRecords {
        received_at: Instant,
        records: Vec<IngestRecord>,
        #[debug(skip)]
        on_commit: CommitCallback,
        lease: MemoryLease,
    },
}

impl NetworkServiceEvent {
    fn fail(self, error: PartitionProcessorRpcError) {
        match self {
            NetworkServiceEvent::RpcProposal { reply, .. } => reply.fail(error),
            NetworkServiceEvent::IngestRecords { on_commit, .. } => on_commit.call(Err(error)),
        }
    }

    /// Replies to the caller with a NotLeader error. Only valid for events that were never
    /// proposed, so the caller can safely retry against the new leader.
    fn reject_not_leader(self, partition_id: PartitionId) {
        self.fail(PartitionProcessorRpcError::NotLeader(partition_id))
    }
}

enum State {
    Follower,
    Candidate {
        campaign_started_at: Instant,
        leader_epoch: LeaderEpoch,
        // to be able to move out of it
        self_proposer: Option<SelfProposer>,
    },
    /// A leader that's performing migrations or other tasks before it can operate as a full leader.
    /// From the perspective of other nodes, it's the effective leader of the partition.
    BecomingLeader {
        at: Instant,
        campaign_started_at: Instant,
        leader_epoch: LeaderEpoch,
        // to be able to move out of it
        self_proposer: Option<SelfProposer>,
        leader_context: LeaderContext,
    },
    Leader(Box<LeaderState>),
}

impl State {
    fn leader_epoch(&self) -> Option<LeaderEpoch> {
        match self {
            State::Follower => None,
            State::Candidate { leader_epoch, .. } => Some(*leader_epoch),
            State::BecomingLeader { leader_epoch, .. } => Some(*leader_epoch),
            State::Leader(leader_state) => Some(leader_state.leader_epoch),
        }
    }
}

pub(crate) struct LeadershipState<T> {
    state: State,

    partition_id: PartitionId,
    ingestion_client: IngestionClient<T, Envelope<Raw>>,
    leader_query_tx: LeaderQuerySender,
}

impl<T> LeadershipState<T>
where
    T: TransportConnect,
{
    pub(crate) fn new(
        partition_id: PartitionId,
        ingestion_client: IngestionClient<T, Envelope<Raw>>,
        leader_query_tx: LeaderQuerySender,
    ) -> Self {
        Self {
            state: State::Follower,
            partition_id,
            ingestion_client,
            leader_query_tx,
        }
    }

    pub(crate) fn is_leader(&self) -> bool {
        matches!(self.state, State::Leader(_) | State::BecomingLeader { .. })
    }

    /// Whether query reads that need the leader can be admitted: only once this
    /// processor is the leader, since live state exists only then.
    pub(crate) fn query_leading(&self) -> crate::partition::query_reads::Leading {
        use crate::partition::query_reads::Leading;
        match self.state {
            State::Leader(_) => Leading::Yes,
            State::BecomingLeader { .. } => Leading::Becoming,
            State::Follower | State::Candidate { .. } => Leading::No,
        }
    }

    /// Returns the [`LeaderContext`] if this processor is the (becoming) leader.
    pub(crate) fn leader_context_mut(&mut self) -> Option<&mut LeaderContext> {
        match &mut self.state {
            State::Follower | State::Candidate { .. } => None,
            State::BecomingLeader { leader_context, .. } => Some(leader_context),
            State::Leader(leader_state) => Some(&mut leader_state.leader_context),
        }
    }

    pub(crate) fn partition_id(&self) -> PartitionId {
        self.partition_id
    }

    pub fn detailed_effective_mode(&self) -> DetailedRunMode {
        match self.state {
            State::Follower => DetailedRunMode::Follower,
            State::Candidate { .. } => DetailedRunMode::Candidate,
            State::BecomingLeader { .. } => DetailedRunMode::BecomingLeader,
            State::Leader(_) => DetailedRunMode::Leader,
        }
    }

    /// Returns `None` while in `BecomingLeader`, in which case RPC requests should be parked
    /// until we transition out of the current state.
    pub(super) fn rpc_proposal_sender(&self) -> Option<RpcProposalSender> {
        let tx = match &self.state {
            State::Leader(leader_state) => Some(leader_state.network_events_tx().clone()),
            State::Follower | State::Candidate { .. } => None,
            State::BecomingLeader { .. } => return None,
        };
        Some(RpcProposalSender {
            tx,
            partition_id: self.partition_id(),
        })
    }

    #[instrument(level = "debug", skip_all, fields(leader_epoch = %leadership_info.leader_epoch))]
    pub async fn run_for_leader(
        &mut self,
        mut ctx: impl Processor + HasStatusMut,
        node_ctx: &NodeContext,
        leadership_info: Box<LeadershipInfo>,
    ) -> Result<(), Error> {
        let max_leader_epoch = self
            .state
            .leader_epoch()
            .unwrap_or_else(|| ctx.current_leader_epoch());

        if max_leader_epoch < leadership_info.leader_epoch {
            ctx.status_mut().set_planned_run_mode(RunMode::Leader);
            self.become_follower().await;
            self.announce_leadership(leadership_info, ctx, node_ctx)
                .await?;
            debug!("Running for leadership.");
        } else {
            debug!(
                "Asked to run for leadership with an outdated leader epoch. Ignoring, since futile."
            )
        }

        Ok(())
    }

    async fn announce_leadership(
        &mut self,
        leadership_info: Box<LeadershipInfo>,
        ctx: impl Processor,
        node_ctx: &NodeContext,
    ) -> Result<(), Error> {
        let campaign_started_at = Instant::now();
        let leader_epoch = leadership_info.leader_epoch;

        let announce_leader = AnnounceLeaderCommand {
            node_id: node_ctx.my_node_id(),
            leader_epoch,
            epoch_version: Some(leadership_info.version),
            partition_key_range: ctx.key_range(),
            current_config: Some(leadership_info.current_config),
            next_config: leadership_info.next_config,
        };

        let mut self_proposer = SelfProposer::new(
            ctx.log_id(),
            EpochSequenceNumber::new(leader_epoch),
            &node_ctx.bifrost,
        )?;

        self_proposer.self_propose_unaccounted(announce_leader)?;

        self.state = State::Candidate {
            campaign_started_at,
            leader_epoch,
            self_proposer: Some(self_proposer),
        };

        Ok(())
    }

    pub async fn step_down(&mut self) {
        debug!("Stepping down. Being a role model for Joe.");
        self.become_follower().await
    }

    pub async fn maybe_step_down(
        &mut self,
        mut ctx: impl Processor + HasStatusMut,
        new_leader_epoch: LeaderEpoch,
        new_leader_node: GenerationalNodeId,
    ) {
        if ctx.status().last_observed_leader_epoch() < new_leader_epoch {
            ctx.status_mut()
                .set_last_observed_leader_epoch(new_leader_epoch);
            if new_leader_node.is_valid() {
                ctx.status_mut()
                    .set_last_observed_leader_node(new_leader_node);
            }
        }

        let planned_mode = match &self.state {
            State::Follower => RunMode::Follower,
            State::Candidate {
                campaign_started_at,
                leader_epoch,
                ..
            } => {
                match leader_epoch.cmp(&new_leader_epoch) {
                    Ordering::Less => {
                        info!(
                            campaign_duration = %campaign_started_at.elapsed().friendly(),
                            partition_id = %self.partition_id,
                            "Lost leadership campaign. Conceding to {new_leader_node} at epoch {new_leader_epoch}",
                        );
                        self.become_follower().await;
                        RunMode::Follower
                    }
                    _ => {
                        /* nothing do to, we are still candidates for leadership */
                        RunMode::Leader
                    }
                }
            }
            State::BecomingLeader {
                at, leader_epoch, ..
            } => {
                match leader_epoch.cmp(&new_leader_epoch) {
                    Ordering::Less => {
                        info!(
                            my_leadership_epoch = %leader_epoch,
                            partition_id = %self.partition_id,
                            "Every reign must end. Spent {} as {}. Conceding to {new_leader_node} at epoch {new_leader_epoch}",
                            at.elapsed().friendly(),
                            self.detailed_effective_mode(),
                        );
                        self.become_follower().await;
                        RunMode::Follower
                    }
                    _ => {
                        /* nothing do to, we are still leaders */
                        RunMode::Leader
                    }
                }
            }
            State::Leader(leader_state) => match leader_state.leader_epoch.cmp(&new_leader_epoch) {
                Ordering::Less => {
                    info!(
                        my_leadership_epoch = %leader_state.leader_epoch,
                        partition_id = %self.partition_id,
                        "Every reign must end. Spent {} as {}. Conceding to {new_leader_node} at epoch {new_leader_epoch}",
                        leader_state.at.elapsed().friendly(),
                        self.detailed_effective_mode(),
                    );
                    self.become_follower().await;
                    RunMode::Follower
                }
                _ => RunMode::Leader,
            },
        };

        ctx.status_mut().set_planned_run_mode(planned_mode);
    }

    #[instrument(level = "debug", skip_all, fields(leader_epoch = %leader_epoch))]
    pub async fn on_announce_leader(
        &mut self,
        node_ctx: &mut NodeContext,
        ctx: impl Processor + HasVQueuesMut + HasTrimQueue,
        partition_store: &mut PartitionStore,
        leader_epoch: LeaderEpoch,
    ) -> Result<(), Error> {
        match &self.state {
            State::Follower => {
                debug!("Observed new leader. Staying an obedient follower.");
            }
            State::Candidate {
                leader_epoch: my_leader_epoch,
                ..
            }
            | State::BecomingLeader {
                leader_epoch: my_leader_epoch,
                ..
            } => match my_leader_epoch.cmp(&leader_epoch) {
                Ordering::Less => {
                    debug!("Lost leadership campaign. Becoming an obedient follower.");
                    self.become_follower().await;
                }
                Ordering::Equal => {
                    debug!("Won the leadership campaign. Becoming the strong leader now.");
                    self.become_leader(node_ctx, ctx, partition_store).await?
                }
                Ordering::Greater => {
                    debug!(
                        "Observed an intermittent leader. Still believing to win the leadership campaign."
                    );
                }
            },
            State::Leader(leader_state) => match leader_state.leader_epoch.cmp(&leader_epoch) {
                Ordering::Less => {
                    debug!(
                        my_leadership_epoch = %leader_state.leader_epoch,
                        new_leader_epoch = %leader_epoch,
                        "Every reign must end. Stepping down and becoming an obedient follower."
                    );
                    self.become_follower().await;
                }
                Ordering::Equal => {
                    warn!(
                        "Observed another leadership announcement for my own leadership. This should never happen and indicates a bug!"
                    );
                }
                Ordering::Greater => {
                    warn!(
                        "Observed a leadership announcement for an outdated epoch. This should never happen and indicates a bug!"
                    );
                }
            },
        }
        Ok(())
    }

    pub async fn finish_becoming_leader(
        &mut self,
        node_ctx: &mut NodeContext,
        processor: impl Processor + HasTrimQueue + HasVQueuesMut,
        partition_store: &mut PartitionStore,
    ) -> Result<(), Error> {
        if !matches!(
            self.detailed_effective_mode(),
            DetailedRunMode::BecomingLeader
        ) {
            return Ok(());
        }

        // finish up becoming a leader.
        self.become_leader(node_ctx, processor, partition_store)
            .await
    }

    async fn become_leader(
        &mut self,
        node_ctx: &mut NodeContext,
        mut processor: impl Processor + HasTrimQueue + HasVQueuesMut,
        partition_store: &mut PartitionStore,
    ) -> Result<(), Error> {
        let prev_mode = self.detailed_effective_mode();

        if let State::Candidate {
            campaign_started_at,
            leader_epoch,
            ref mut self_proposer,
        }
        | State::BecomingLeader {
            campaign_started_at,
            leader_epoch,
            ref mut self_proposer,
            ..
        } = self.state
        {
            let live_config = &mut node_ctx.config;
            let config = live_config.live_load();
            let leader_context = LeaderContext::new(
                config
                    .worker
                    .quantized_action_size()
                    .map(|size| size.as_non_zero_usize()),
                config.worker.hot_key_threshold(),
            );

            let mut self_proposer = self_proposer.take().expect("must be present");
            self_proposer.mark_as_leader();

            // Collect feature changes to apply as a single VersionBarrierCommand.
            //
            // RESTATE_INTERNAL_STATE_MACHINE_FEATURES is a comma-separated list of
            // PartitionFeatureChange variant names (case-insensitive) used by internal
            // testing to enable specific features explicitly.
            let mut feature_changes: Vec<PartitionFeatureChange> =
                if let Ok(raw) = std::env::var("RESTATE_INTERNAL_STATE_MACHINE_FEATURES") {
                    raw.split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .filter_map(|name| match PartitionFeatureChange::from_str(name) {
                            Ok(change) => Some(change),
                            Err(_) => {
                                warn!(
                                    "Ignoring unknown state-machine feature \
                                     '{name}' from RESTATE_INTERNAL_STATE_MACHINE_FEATURES"
                                );
                                None
                            }
                        })
                        .filter(|change| !processor.fsm().features().has_feature(*change))
                        .collect()
                } else {
                    Vec::new()
                };

            // Since v1.7.0 we enable by default writing to the journal v2.
            if !processor.fsm().features().use_journal_v2_as_default() {
                feature_changes.push(PartitionFeatureChange::EnableJournalV2);
            }

            // Since v1.8.0 we're enabling unique random seeds by default
            if !processor.fsm().features().is_unique_random_seeds_enabled() {
                feature_changes.push(PartitionFeatureChange::EnableUniqueRandomSeeds);
            }

            // Since v1.8.0, vqueues are enabled by default. If this partition hasn't fully
            // migrated yet (including partitions that previously did a partial migration via
            // the removed skip-completed flag), propose the full migration. The FSM update
            // itself happens via `OnVersionBarrierCommand` once this proposed barrier is
            // applied; we do not touch the local FSM mirror here.
            if !processor.fsm().features().is_fully_migrated_to_vqueues() {
                feature_changes.push(PartitionFeatureChange::EnableVqueues);
            }

            if config
                .common
                .experimental
                .is_preflight_invocation_termination_retention_enabled()
                && !processor
                    .fsm()
                    .features()
                    .is_preflight_invocation_termination_retention_enabled()
            {
                feature_changes
                    .push(PartitionFeatureChange::EnablePreflightInvocationTerminationRetention);
            }

            if config
                .common
                .experimental
                .is_inconsistent_state_mutation_cleanup_enabled()
                && !processor
                    .fsm()
                    .features()
                    .is_inconsistent_state_mutation_cleanup_enabled()
            {
                feature_changes
                    .push(PartitionFeatureChange::EnableInconsistentStateMutationCleanup);
            }

            if config
                .common
                .experimental
                .is_preflight_signal_recording_enabled()
                && !processor
                    .fsm()
                    .features()
                    .is_preflight_signal_recording_enabled()
            {
                feature_changes.push(PartitionFeatureChange::EnablePreflightSignalRecording);
            }

            // On by default from v1.9.0, including development and release-candidate builds, once
            // every worker runs it: until then, the cluster can still roll back to any v1.8.x.
            let on_by_default_from_1_9 = SemanticRestateVersion::current()
                .release_is_equal_or_newer_than(&RESTATE_VERSION_1_9_0)
                && Metadata::with_current(|m| {
                    m.nodes_config_ref()
                        .all_workers_run_at_least(&RESTATE_VERSION_1_9_0)
                });
            if (on_by_default_from_1_9 || config.common.experimental.is_byte_offsets_enabled())
                && !processor.fsm().features().is_byte_offsets_enabled()
            {
                feature_changes.push(PartitionFeatureChange::EnableByteOffsets);
            }
            if (on_by_default_from_1_9
                || config.common.experimental.is_vq_lifecycle_refined_enabled())
                && !processor.fsm().features().is_vq_lifecycle_refined_enabled()
            {
                feature_changes.push(PartitionFeatureChange::EnableVqLifecycleRefined);
            }
            if config.common.experimental.is_write_blob_table_enabled()
                && !processor
                    .fsm()
                    .features()
                    .is_invocation_status_output_blob_enabled()
            {
                feature_changes.push(PartitionFeatureChange::EnableInvocationStatusOutputBlob);
            }

            // A leader elected before all workers run v1.8.2 proposes it later, see
            // LeaderState::maybe_enable_deployment_tags.
            if should_enable_deployment_tags(config, processor.fsm().features()) {
                feature_changes.push(PartitionFeatureChange::EnableDeploymentTags);
            }

            // Its barrier arm runs after the ones above, such as the vqueues migration.
            if (on_by_default_from_1_9 || config.common.experimental.is_retire_journal_v1_enabled())
                && !processor.fsm().features().is_journal_v1_retired()
            {
                feature_changes.push(PartitionFeatureChange::RetireJournalV1);
            }

            // Piggyback on the existing or proposed minimum, including a local storage feature
            // such as the index registry. Even with no other changes queued, propose a barrier
            // so every replica enables the riding features at the same log position.
            let riding = processor.fsm().features().riding_along(
                &feature_changes,
                Some(processor.fsm().min_restate_version()),
            );
            feature_changes.extend(riding);

            if !feature_changes.is_empty() {
                // Smallest version that supports every listed feature, but never below
                // the partition's current min_restate_version.
                let barrier_version = feature_changes
                    .iter()
                    .map(|c| c.min_required_version())
                    .max()
                    .expect("non-empty")
                    .max(processor.fsm().min_restate_version())
                    .clone();

                self_proposer.self_propose_unaccounted(VersionBarrierCommand {
                    version: barrier_version,
                    partition_key_range: Keys::RangeInclusive(processor.key_range().into()),
                    human_reason: Some("Apply state-machine feature changes".to_owned()),
                    feature_changes: feature_changes.iter().map(|c| c.id()).collect(),
                })?;

                // Switch to BecomingLeader state until we finish any pending tasks to enable the
                // new features. We will transition us to an effective leader when the state
                // machine applies the VersionBarrier command and perform any necessary migrations.
                //
                // This will happen by calling become_leader() again.
                //
                // Note that between us self proposing and transitioning to a full leader, we may
                // get preempted by a newer leader. Therefore, we don't perform any migration until
                // we actually observe the VersionBarrier command back from the log. But we also
                // don't expect any other commands other than AnnounceLeader (from preemptions) or
                // VersionBarrier (our own self-proposal) to be next in the log.
                info!(
                    partition_id = %processor.partition_id(),
                    leader_epoch = %leader_epoch,
                    campaign_duration = %campaign_started_at.elapsed().friendly(),
                    "Processor transitioned into {}. Will propose a `VersionBarrier` to enable [{}]",
                    DetailedRunMode::BecomingLeader,
                    feature_changes
                        .iter()
                        .map(|c| {
                            let name: &'static str = c.into();
                            name
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                );

                self.state = State::BecomingLeader {
                    at: Instant::now(),
                    campaign_started_at,
                    leader_epoch,
                    self_proposer: Some(self_proposer),
                    leader_context,
                };

                return Ok(());
            }

            let schema = Metadata::with_current(|m| m.updateable_schema());

            let (invoker_tx, invoker_rx) = mpsc::channel(config.worker.internal_queue_length());
            let invoker_rx = ReceiverStream::new(invoker_rx);

            let invoker: InvokerService<InvokerStorageReader, Schema> =
                InvokerService::from_options(
                    processor.partition_id(),
                    processor.key_range(),
                    InvokerStorageReader::new(
                        partition_store.clone(),
                        // Where the invoker's reads continue when they need the disk.
                        partition_store
                            .partition_db()
                            .rocksdb()
                            .executor()
                            .low_pri()
                            .clone(),
                    ),
                    invoker_tx,
                    &config.worker.invoker.service_client,
                    schema,
                    node_ctx.invoker_capacity.action_token_bucket.clone(),
                )?;

            let invoker_handle = invoker.handle();
            let suspension_demand = invoker.suspension_demand();

            // Register the direct invoker-status handle so DataFusion reads bypass
            // the partition processor's main select! loop. The guard is moved into
            // the invoker task's future below, binding the entry's lifetime to the
            // invoker task: cancel or panic drops the future, drops the guard, and
            // removes the entry.
            let invoker_status_guard = node_ctx.leader_handles_registry.register_invoker_status(
                processor.partition_id(),
                processor.key_range(),
                invoker.status_reader(),
            );

            // Register the leader-query channel separately so scheduler status (and
            // future user-limit counters) can be routed through the partition
            // processor's select! while we're leader. The guard is stored in
            // LeaderState so it drops exactly when we step down — independent of
            // the invoker task's lifetime. When the scheduler becomes its own task,
            // it will register its own status handle and own its own guard.
            let leader_query_guard = node_ctx.leader_handles_registry.register_leader_query(
                processor.partition_id(),
                processor.key_range(),
                self.leader_query_tx.clone(),
            );

            let invoker_name = format_restring!("invoker-{}", processor.partition_id());
            let invoker_config = Configuration::live().map(|c| &c.worker.invoker);
            let invoker_task_guard = TaskCenter::spawn_unmanaged_local(
                TaskKind::SystemService,
                invoker_name,
                async move {
                    let _invoker_status_guard = invoker_status_guard;
                    invoker.run(invoker_config).await
                },
            )?
            .into_guard();

            let scheduler_service = if config.worker.disable_scheduler {
                warn!(
                    leader_epoch = %leader_epoch,
                    "The VQueue scheduler is disabled on this partition processor. Unsetting \
                     worker.disable-scheduler and re-acquiring leadership is required to enable it."
                );
                SchedulerService::new_disabled()
            } else {
                let refill_mode = if config.common.experimental.is_vqueues_async_refill_enabled() {
                    RefillMode::Async
                } else {
                    RefillMode::Blocking
                };
                // This partition's invoker suspends waiting invocations that hold a permit
                // queues are blocked on: it reads how many suspensions they need, and is
                // told when one gets blocked. It suspends nothing while eager suspension is
                // disabled in its live configuration.
                let mut invoker_handle = invoker_handle.clone();
                let resource_manager = ResourceManager::create(
                    partition_store.partition_db().clone(),
                    node_ctx.invoker_capacity.concurrency.clone(),
                    node_ctx.invoker_capacity.invocation_token_bucket.clone(),
                    node_ctx.invoker_capacity.memory_pool.clone(),
                    node_ctx.invoker_capacity.initial_invocation_memory,
                )
                .await?
                .with_eager_suspension(
                    suspension_demand,
                    Box::new(move |resource| {
                        // The invoker only stops when leadership ends, and the scheduler goes
                        // away with it.
                        let _ = invoker_handle.check_suspension_demand(resource);
                    }),
                );
                SchedulerService::create(
                    resource_manager,
                    partition_store.partition_db().clone(),
                    processor.vqueues_mut(),
                    refill_mode,
                )
                .await?
            };

            // Seed the scheduler's UserLimiter with whatever rules
            // have already been applied to this partition.
            let initial_diff = processor.fsm().rule_book().diff_from_empty();
            if !initial_diff.is_empty() {
                scheduler_service.on_rules_updated(initial_diff);
            }

            assert!(processor.fsm().features().is_vqueues_enabled());
            let timer_service = TimerService::new(
                TokioClock,
                config.worker.num_timers_in_memory_limit(),
                TimerReader::from(partition_store.clone()),
            );

            let (shuffle_tx, shuffle_rx) = tokio::sync::watch::channel(None);

            let shuffle = Shuffle::new(
                ShuffleMetadata::new(processor.partition_id()),
                OutboxReader::from(partition_store.clone()),
                shuffle_tx,
                config.worker.internal_queue_length(),
                self.ingestion_client.clone(),
            );

            let shuffle_hint_tx = shuffle.create_hint_sender();

            let shuffle_task_handle =
                TaskCenter::spawn_unmanaged(TaskKind::Shuffle, "shuffle", shuffle.run())?;

            let cleaner = Cleaner::new(
                partition_store.clone(),
                processor.partition_id(),
                config.worker.cleanup_interval(),
            );

            let cleaner_handle = cleaner.start()?;

            let trimmer_task_id = LogTrimmer::spawn(
                node_ctx.bifrost.clone(),
                processor.log_id(),
                processor.trim_queue().clone(),
            )?;

            let last_reported_durable_lsn =
                processor.fsm().durable_point().map(|d| d.durable_point);

            let durability_tracker = DurabilityTracker::new(
                processor.partition_id(),
                last_reported_durable_lsn,
                node_ctx.replica_set_states.clone(),
                partition_store.partition_db().watch_archived_lsn(),
                Duration::from_secs(5).add_jitter(0.5),
            );

            match self.state {
                State::Candidate {
                    campaign_started_at,
                    ..
                } => {
                    info!(
                        campaign_duration = %campaign_started_at.elapsed().friendly(),
                        partition_id = %processor.partition_id(),
                        "Processor became {} of epoch {leader_epoch}",
                        DetailedRunMode::Leader,
                    );
                }
                State::BecomingLeader {
                    at,
                    campaign_started_at,
                    ..
                } => {
                    info!(
                        campaign_duration = %campaign_started_at.elapsed().friendly(),
                        partition_id = %processor.partition_id(),
                        "Processor became {} of epoch {leader_epoch}. Spent {} as {prev_mode}",
                        DetailedRunMode::Leader,
                        at.elapsed().friendly(),
                    );
                }
                _ => unreachable!(),
            }

            self.state = State::Leader(Box::new(LeaderState::new(
                processor.partition_id(),
                leader_epoch,
                processor.key_range(),
                shuffle_task_handle,
                cleaner_handle,
                trimmer_task_id,
                shuffle_hint_tx,
                timer_service,
                scheduler_service,
                invoker_handle,
                invoker_task_guard.into_handle(),
                self_proposer,
                invoker_rx,
                shuffle_rx,
                durability_tracker,
                leader_query_guard,
                node_ctx.rule_book_cache.subscribe(),
                leader_context,
            )));

            Ok(())
        } else {
            unreachable!("Can only become the leader if I was the candidate before!");
        }
    }

    async fn become_follower(&mut self) {
        let old_state = mem::replace(&mut self.state, State::Follower);

        match old_state {
            State::Follower | State::Candidate { .. } | State::BecomingLeader { .. } => {
                // nothing to do :-)
            }
            State::Leader(leader_state) => {
                // Registry entries are unregistered via RAII: the invoker-status
                // entry drops with the invoker task's future (after stop cancels it),
                // and the leader-query entry drops with LeaderState (via its
                // `_leader_query_guard` field).
                leader_state.stop().await;
            }
        }
    }

    pub fn handle_actions(
        &mut self,
        processor: impl Processor + HasVQueues,
        actions: impl Iterator<Item = Action>,
    ) -> Result<(), Error> {
        match &mut self.state {
            State::Follower | State::Candidate { .. } | State::BecomingLeader { .. } => {
                // nothing to do :-)
            }
            State::Leader(leader_state) => {
                leader_state.handle_actions(processor, actions)?;
            }
        }

        Ok(())
    }

    /// Lets a leader that was elected before every worker ran v1.8.2 propose that the partition
    /// records deployment tags, once they do.
    pub fn maybe_enable_deployment_tags(
        &mut self,
        processor: &impl Processor,
        config: &Configuration,
    ) -> Result<(), Error> {
        if let State::Leader(leader_state) = &mut self.state
            && should_enable_deployment_tags(config, processor.fsm().features())
        {
            leader_state.propose_deployment_tags(processor)?;
        }
        Ok(())
    }

    /// Runs the leadership state tasks. This depends on the current state value:
    ///
    /// * Follower: Nothing to do
    /// * Candidate: Monitor appender task
    /// * Leader: Await events and monitor appender task
    pub async fn run(
        &mut self,
        ctx: impl Processor + HasVQueues,
        config: &Configuration,
    ) -> Result<(), Error> {
        match &mut self.state {
            State::Follower => futures::future::pending().await,
            State::Candidate { self_proposer, .. }
            | State::BecomingLeader { self_proposer, .. } => Err(self_proposer
                .as_mut()
                .expect("must be present")
                .join_on_err()
                .await
                .expect_err("never should never be returned")),
            State::Leader(leader_state) => leader_state.run(ctx, config).await,
        }
    }
}

impl<T> LeadershipState<T> {
    /// Copies the processor's own live query state: the scheduler's and the user
    /// limits' rows, as requested. It reads them directly, without sending a
    /// request back into the processor's event loop, which is the caller. `None`
    /// unless this processor leads.
    pub fn capture_query_state(
        &self,
        metas: VQueuesMeta<'_>,
        requested: restate_worker_api::PartitionCaptureRequirements,
    ) -> Option<restate_worker_api::CapturedPartitionState> {
        let State::Leader(leader) = &self.state else {
            return None;
        };
        Some(restate_worker_api::CapturedPartitionState {
            scheduler: requested.scheduler.then(|| {
                let mut rows =
                    leader.read_scheduler_status(metas, restate_types::sharding::KeyRange::FULL);
                // Preserve the ordering of the direct scheduler query reader.
                rows.sort_by(|(a, _), (b, _)| a.cmp(b));
                rows.into()
            }),
            user_limits: requested.user_limits.then(|| {
                let mut rows =
                    leader.read_user_limit_counters(restate_types::sharding::KeyRange::FULL);
                // Preserve the ordering of the direct user-limit query reader.
                rows.sort_by_key(|row| row.partition_key);
                rows.into()
            }),
            most_active_targets: requested
                .most_active_targets
                .then(|| leader.leader_context.most_active_targets()),
            // Read by the manager's handle after admission.
            invoker: None,
        })
    }

    pub fn contains_vqueue(&self, handle: VQueueHandle) -> bool {
        match &self.state {
            State::Leader(leader_state) => leader_state.contains_vqueue(handle),
            State::Follower | State::Candidate { .. } | State::BecomingLeader { .. } => false,
        }
    }

    pub fn handle_leader_query(
        &self,
        metas: VQueuesMeta<'_>,
        leader_query_cmd: LeaderQueryCommand,
    ) {
        let (request, response_tx) = leader_query_cmd.into_inner();

        match (&self.state, request) {
            (State::Leader(leader_state), LeaderQueryRequest::SchedulerStatus { keys }) => {
                let _ = response_tx.send(LeaderQueryResponse::SchedulerStatus(
                    leader_state.read_scheduler_status(metas, keys),
                ));
            }
            (State::Leader(leader_state), LeaderQueryRequest::UserLimitCounters { keys }) => {
                let _ = response_tx.send(LeaderQueryResponse::UserLimitCounters(
                    leader_state.read_user_limit_counters(keys),
                ));
            }
            (State::Leader(leader_state), LeaderQueryRequest::MostActiveTargets) => {
                let _ = response_tx.send(LeaderQueryResponse::MostActiveTargets(
                    leader_state.leader_context.most_active_targets(),
                ));
            }
            (_, request) => {
                let _ = response_tx.send(LeaderQueryResponse::NotLeader(request.kind()));
            }
        }
    }
}

/// Whether a leader should propose that the partition records the deployment tag of new
/// invocations. Every replica must record it from the same log position on, and replicas may run
/// on any worker: with the option enabled, once every worker, disabled ones included, runs v1.8.2
/// or newer.
fn should_enable_deployment_tags(config: &Configuration, features: impl PartitionFeatures) -> bool {
    config.common.experimental.is_deployment_tags_enabled()
        && !features.is_deployment_tags_enabled()
        && Metadata::with_current(|m| {
            m.nodes_config_ref()
                .all_workers_including_disabled_run_at_least(&RESTATE_VERSION_1_8_2)
        })
}

#[derive(Debug, derive_more::From)]
struct TimerReader(PartitionStore);

impl restate_timer::TimerReader<TimerKeyValue> for TimerReader {
    async fn get_timers(
        &mut self,
        num_timers: usize,
        previous_timer_key: Option<TimerKey>,
    ) -> Vec<TimerKeyValue> {
        self.0
            .next_timers_greater_than(previous_timer_key.as_ref(), num_timers)
            .expect("timers should be read from storage successfully")
            .map(|result| result.map(|(timer_key, timer)| TimerKeyValue::new(timer_key, timer)))
            // TODO: Update timer service to maintain transaction while reading the timer stream: See https://github.com/restatedev/restate/issues/273
            // have to collect the stream because it depends on the local transaction
            .try_collect::<Vec<_>>()
            .await
            // TODO: Extend TimerReader to return errors: See https://github.com/restatedev/restate/issues/274
            .expect("timer deserialization should not fail")
    }
}

#[derive(Debug, derive_more::From)]
struct OutboxReader(PartitionStore);

impl shuffle::OutboxReader for OutboxReader {
    async fn get_next_message(
        &mut self,
        next_sequence_number: MessageIndex,
    ) -> Result<Option<(MessageIndex, OutboxMessage)>, OutboxReaderError> {
        let result = if let Some((message_index, outbox_message)) =
            self.0.get_next_outbox_message(next_sequence_number).await?
        {
            Some((message_index, outbox_message))
        } else {
            None
        };

        Ok(result)
    }
}

/// Forwards RPC proposals to the leader's self-proposer, or rejects them with NotLeader if
/// this partition processor isn't the leader.
pub(super) struct RpcProposalSender {
    // Note having a sender here indicates that this partition is not a leader.
    tx: Option<mpsc::UnboundedSender<NetworkServiceEvent>>,
    partition_id: PartitionId,
}

impl RpcProposalSender {
    pub fn send_rpc_proposal<W>(
        self,
        proposal: RpcProposal<W::Ok>,
        reciprocal: Reciprocal<Oneshot<W::Response>>,
        lease: MemoryLease,
        received_at: Instant,
    ) where
        W: PartitionProcessorWireRpc,
        W::Ok: FromRpcReply,
    {
        let (keys, cmd, reply_on) = proposal.into_parts();
        self.send(NetworkServiceEvent::RpcProposal {
            received_at,
            keys,
            cmd,
            reply: PendingReply::new::<W>(reply_on, reciprocal),
            lease,
        });
    }

    pub fn send_forwarded_records(
        self,
        records: Vec<IngestRecord>,
        on_commit: CommitCallback,
        lease: MemoryLease,
        received_at: Instant,
    ) {
        self.send(NetworkServiceEvent::IngestRecords {
            received_at,
            records,
            on_commit,
            lease,
        });
    }

    fn send(self, event: NetworkServiceEvent) {
        let Some(tx) = self.tx else {
            return event.reject_not_leader(self.partition_id);
        };
        if let Err(e) = tx.send(event) {
            e.0.reject_not_leader(self.partition_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use rstest::rstest;
    use test_log::test;
    use tokio_stream::StreamExt;

    use restate_bifrost::Bifrost;
    use restate_core::network::Reciprocal;
    use restate_core::partitions::PartitionRouting;
    use restate_core::{TaskCenter, TestCoreEnv, cancellation_token};
    use restate_ingestion_client::{IngestionClient, SessionOptions};
    use restate_partition_store::PartitionStoreManager;
    use restate_rocksdb::RocksDbManager;
    use restate_storage_api::Transaction;
    use restate_storage_api::fsm_table::{ReadFsmTable, WriteFsmTable};
    use restate_types::config::Configuration;
    use restate_types::deployment::PinnedDeployment;
    use restate_types::identifiers::{
        DeploymentId, InvocationId, LeaderEpoch, PartitionId, PartitionProcessorRpcRequestId,
    };
    use restate_types::invocation::FencingToken;
    use restate_types::logs::{KeyFilter, Lsn, SequenceNumber};
    use restate_types::net::partition_processor::PartitionProcessorRpcRequest;
    use restate_types::partitions::state::PartitionReplicaSetStates;
    use restate_types::partitions::{
        Partition, PartitionConfiguration, PartitionFeatureChange, PersistedFeatures,
    };
    use restate_types::service_protocol::ServiceProtocolVersion;
    use restate_types::sharding::KeyRange;
    use restate_types::{GenerationalNodeId, SemanticRestateVersion, Version};
    use restate_wal_protocol::control::{AnnounceLeaderCommand, VersionBarrierCommand};
    use restate_wal_protocol::invocation::PauseInvocationCommand;
    use restate_wal_protocol::v2::{CommandKind, Envelope, Raw, commands};
    use restate_worker_api::invoker::capacity::InvokerCapacity;
    use restate_worker_api::invoker::{Effect, EffectKind, FencedEffect};

    use crate::partition::leadership::{LeadershipState, RpcReciprocal, State};
    use crate::partition::processor::ProcessorRawContext;
    use crate::partition::types::InvokerEffect;
    use crate::partition::{LeadershipInfo, NodeContext};
    use crate::partition_processor_manager::PartitionLeaderHandlesRegistry;
    use crate::rule_book_cache::RuleBookCacheHandle;

    const PARTITION_ID: PartitionId = PartitionId::MIN;
    const NODE_ID: GenerationalNodeId = GenerationalNodeId::new(0, 0);
    const PARTITION_KEY_RANGE: KeyRange = KeyRange::FULL;
    const PARTITION: Partition = Partition::new(PARTITION_ID, PARTITION_KEY_RANGE);

    #[test(restate_core::test(flavor = "local"))]
    async fn become_leader_then_step_down() -> googletest::Result<()> {
        let env = TestCoreEnv::create_with_single_node(0, 0).await;

        RocksDbManager::init();
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;
        let replica_set_states = PartitionReplicaSetStates::default();

        let partition_store_manager = PartitionStoreManager::create(true).await?;

        let ingress = IngestionClient::new(
            "testing",
            env.networking.clone(),
            env.metadata.updateable_partition_table(),
            PartitionRouting::new(replica_set_states.clone(), TaskCenter::current()),
            NonZeroUsize::new(10 * 1024 * 1024).unwrap(),
            SessionOptions::default(),
        );

        // The per-partition state that used to be passed to `LeadershipState` and
        // its methods now lives in `NodeContext` (node-wide handles) and the
        // `Processor` context (per-partition caches).
        let mut node_ctx = NodeContext::new(
            NODE_ID,
            Configuration::live(),
            replica_set_states.clone(),
            RuleBookCacheHandle::detached(),
            bifrost.clone(),
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );

        let mut partition_store = partition_store_manager.open(&PARTITION, None).await?;
        // Drive leadership through an in-memory processor context; `become_leader`
        // still uses the real `partition_store` for the invoker/scheduler/cleaner.
        let mut ctx = ProcessorRawContext::new(Arc::new(PARTITION), PersistedFeatures::default());

        let (leader_query_tx, _leader_query_rx) = restate_worker_api::channel();
        let mut state = LeadershipState::new(PARTITION_ID, ingress, leader_query_tx);

        assert!(matches!(state.state, State::Follower));

        let leader_epoch = LeaderEpoch::from(1);
        let current_config = PartitionConfiguration::default();
        let leadership_info = LeadershipInfo {
            version: Version::MIN,
            leader_epoch,
            current_config: current_config.into(),
            next_config: None,
        };
        state
            .run_for_leader(&mut ctx, &node_ctx, Box::new(leadership_info))
            .await?;

        assert!(matches!(state.state, State::Candidate { .. }));

        let mut reader = bifrost
            .create_reader(PARTITION_ID.into(), KeyFilter::Any, Lsn::OLDEST, Lsn::MAX)
            .expect("valid reader");

        let record = reader.next().await.unwrap()?;
        let envelope = record
            .try_decode::<Envelope<Raw>>()
            .unwrap()?
            .into_typed::<AnnounceLeaderCommand>();

        let announce_leader = envelope.into_inner()?;
        assert_eq!(announce_leader.node_id, NODE_ID);
        assert_eq!(announce_leader.leader_epoch, leader_epoch);
        assert_eq!(announce_leader.partition_key_range, PARTITION_KEY_RANGE);
        assert!(announce_leader.current_config.is_some());
        assert!(announce_leader.next_config.is_none());

        state
            .on_announce_leader(
                &mut node_ctx,
                &mut ctx,
                &mut partition_store,
                announce_leader.leader_epoch,
            )
            .await?;

        // Winning the campaign first proposes a VersionBarrier to enable the default features;
        // the processor stays `BecomingLeader` until that barrier is applied.
        assert!(matches!(state.state, State::BecomingLeader { .. }));

        let record = reader.next().await.unwrap()?;
        let envelope = record
            .try_decode::<Envelope<Raw>>()
            .unwrap()?
            .into_typed::<commands::VersionBarrierCommand>();
        let barrier = envelope.into_inner()?;
        assert!(
            barrier
                .feature_changes
                .contains(&PartitionFeatureChange::EnableJournalV2.id())
        );
        assert!(
            barrier
                .feature_changes
                .contains(&PartitionFeatureChange::EnableUniqueRandomSeeds.id())
        );
        assert!(
            barrier
                .feature_changes
                .contains(&PartitionFeatureChange::EnableVqueues.id())
        );

        // Simulate the barrier being applied to the FSM, then complete the transition
        // into a full leader (no further feature changes remain to be proposed).
        ctx.set_enabled_features_in_memory(
            barrier
                .feature_changes
                .into_iter()
                .map(|id| PartitionFeatureChange::from_repr(id).expect("known feature change"))
                .collect(),
        );
        state
            .finish_becoming_leader(&mut node_ctx, &mut ctx, &mut partition_store)
            .await?;

        assert!(matches!(state.state, State::Leader(_)));

        state.step_down().await;

        assert!(matches!(state.state, State::Follower));

        TaskCenter::current()
            .shutdown_node("test_completed", 0)
            .await;
        Ok(())
    }

    /// A leader elected while a worker still runs v1.8.1 doesn't propose that the partition
    /// records deployment tags, but proposes it once every worker runs v1.8.2, and only once.
    #[test(restate_core::test(flavor = "local"))]
    async fn leader_proposes_deployment_tags_once_every_worker_is_upgraded()
    -> googletest::Result<()> {
        use restate_bifrost::LogReadStream;
        use restate_types::RestateVersion;
        use restate_types::nodes_config::{NodeConfig, Role};

        let mut config = Configuration::default();
        config.common.experimental.set_deployment_tags(true);
        restate_types::config::set_current_config(config);

        let env = TestCoreEnv::create_with_single_node(0, 0).await;
        let metadata = env.metadata.clone();
        let metadata_writer = env.metadata_writer.clone();
        let set_worker_version = async |version: &str| {
            let mut nodes = metadata.nodes_config_snapshot().as_ref().clone();
            nodes.upsert_node(
                NodeConfig::builder()
                    .name("worker".to_owned())
                    .current_generation(GenerationalNodeId::new(1, 1))
                    .address("unix:/run/f.sock".parse().unwrap())
                    .roles(Role::Worker.into())
                    .binary_version(RestateVersion::new(version.to_owned()))
                    .build(),
            );
            nodes.increment_version();
            metadata_writer.update(Arc::new(nodes)).await.unwrap();
        };
        set_worker_version("1.8.1").await;

        RocksDbManager::init();
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;
        let replica_set_states = PartitionReplicaSetStates::default();
        let partition_store_manager = PartitionStoreManager::create(true).await?;
        let ingress = IngestionClient::new(
            "testing",
            env.networking.clone(),
            env.metadata.updateable_partition_table(),
            PartitionRouting::new(replica_set_states.clone(), TaskCenter::current()),
            NonZeroUsize::new(10 * 1024 * 1024).unwrap(),
            SessionOptions::default(),
        );
        let mut node_ctx = NodeContext::new(
            NODE_ID,
            Configuration::live(),
            replica_set_states,
            RuleBookCacheHandle::detached(),
            bifrost.clone(),
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );
        let mut partition_store = partition_store_manager.open(&PARTITION, None).await?;
        let mut ctx = ProcessorRawContext::new(Arc::new(PARTITION), PersistedFeatures::default());
        let (leader_query_tx, _leader_query_rx) = restate_worker_api::channel();
        let mut state = LeadershipState::new(PARTITION_ID, ingress, leader_query_tx);
        state
            .run_for_leader(
                &mut ctx,
                &node_ctx,
                Box::new(LeadershipInfo {
                    version: Version::MIN,
                    leader_epoch: LeaderEpoch::from(1),
                    current_config: PartitionConfiguration::default().into(),
                    next_config: None,
                }),
            )
            .await?;

        let mut reader = bifrost
            .create_reader(PARTITION_ID.into(), KeyFilter::Any, Lsn::OLDEST, Lsn::MAX)
            .expect("valid reader");
        async fn next_barrier(reader: &mut LogReadStream) -> commands::VersionBarrierCommand {
            reader
                .next()
                .await
                .unwrap()
                .unwrap()
                .try_decode::<Envelope<Raw>>()
                .unwrap()
                .unwrap()
                .into_typed::<VersionBarrierCommand>()
                .into_inner()
                .unwrap()
        }
        let announce_leader: commands::AnnounceLeaderCommand = reader
            .next()
            .await
            .unwrap()?
            .try_decode::<Envelope<Raw>>()
            .unwrap()?
            .into_typed::<AnnounceLeaderCommand>()
            .into_inner()
            .unwrap();
        state
            .on_announce_leader(
                &mut node_ctx,
                &mut ctx,
                &mut partition_store,
                announce_leader.leader_epoch,
            )
            .await?;
        let barrier = next_barrier(&mut reader).await;
        let deployment_tags = PartitionFeatureChange::EnableDeploymentTags.id();
        assert!(!barrier.feature_changes.contains(&deployment_tags));
        ctx.set_enabled_features_in_memory(
            barrier
                .feature_changes
                .into_iter()
                .map(|id| PartitionFeatureChange::from_repr(id).expect("known feature change"))
                .collect(),
        );
        state
            .finish_becoming_leader(&mut node_ctx, &mut ctx, &mut partition_store)
            .await?;
        assert!(matches!(state.state, State::Leader(_)));
        state.maybe_enable_deployment_tags(&ctx, &Configuration::pinned())?;

        set_worker_version("1.8.2").await;
        state.maybe_enable_deployment_tags(&ctx, &Configuration::pinned())?;
        state.maybe_enable_deployment_tags(&ctx, &Configuration::pinned())?;
        let barrier = next_barrier(&mut reader).await;
        assert_eq!(barrier.feature_changes, vec![deployment_tags]);
        assert_eq!(barrier.version, *restate_types::RESTATE_VERSION_1_8_2);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), reader.next())
                .await
                .is_err()
        );

        state.step_down().await;
        TaskCenter::current()
            .shutdown_node("test_completed", 0)
            .await;
        Ok(())
    }

    /// Both an earlier partition feature and the index registry's local version floor cause
    /// the next leader to propose the riding features, even with no other changes queued.
    /// Byte offsets ride along with the index registry's floor.
    #[rstest]
    #[case::byte_offsets(false)]
    #[case::index_registry(true)]
    #[restate_core::test(flavor = "local")]
    async fn features_ride_along_with_existing_version_requirements(
        #[case] indexes: bool,
    ) -> googletest::Result<()> {
        let env = TestCoreEnv::create_with_single_node(0, 0).await;

        RocksDbManager::init();
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;
        let replica_set_states = PartitionReplicaSetStates::default();
        let partition_store_manager = PartitionStoreManager::create(true).await?;
        let ingress = IngestionClient::new(
            "testing",
            env.networking.clone(),
            env.metadata.updateable_partition_table(),
            PartitionRouting::new(replica_set_states.clone(), TaskCenter::current()),
            NonZeroUsize::new(10 * 1024 * 1024).unwrap(),
            SessionOptions::default(),
        );
        let mut node_ctx = NodeContext::new(
            NODE_ID,
            Configuration::live(),
            replica_set_states,
            RuleBookCacheHandle::detached(),
            bifrost.clone(),
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );
        let mut partition_store = partition_store_manager.open(&PARTITION, None).await?;
        let enabled_features = PersistedFeatures {
            journal_v2: true,
            vqueues: true,
            unique_random_seeds: true,
            byte_offsets: !indexes,
            ..PersistedFeatures::default()
        };
        let mut txn = partition_store.transaction();
        txn.put_state_machine_features(&enabled_features)?;
        txn.commit().await?;
        drop(txn);
        let mut config = Configuration::default();
        config.common.experimental.set_indexes(indexes);
        assert!(
            !config
                .common
                .experimental
                .is_preflight_invocation_termination_retention_enabled()
        );
        partition_store
            .verify_and_run_migrations(cancellation_token(), &config)
            .await?;
        if indexes {
            assert_eq!(
                partition_store.get_min_restate_version().await?,
                *restate_types::RESTATE_VERSION_1_8_2
            );
        }
        let mut ctx = ProcessorRawContext::create(
            SemanticRestateVersion::current(),
            &mut partition_store,
            10_000,
        )
        .await?;
        let (leader_query_tx, _leader_query_rx) = restate_worker_api::channel();
        let mut state = LeadershipState::new(PARTITION_ID, ingress, leader_query_tx);
        state
            .run_for_leader(
                &mut ctx,
                &node_ctx,
                Box::new(LeadershipInfo {
                    version: Version::MIN,
                    leader_epoch: LeaderEpoch::from(1),
                    current_config: PartitionConfiguration::default().into(),
                    next_config: None,
                }),
            )
            .await?;

        let mut reader = bifrost
            .create_reader(PARTITION_ID.into(), KeyFilter::Any, Lsn::OLDEST, Lsn::MAX)
            .expect("valid reader");
        let announce_leader: commands::AnnounceLeaderCommand = reader
            .next()
            .await
            .unwrap()?
            .try_decode::<Envelope<Raw>>()
            .unwrap()?
            .into_typed::<AnnounceLeaderCommand>()
            .into_inner()
            .unwrap();
        state
            .on_announce_leader(
                &mut node_ctx,
                &mut ctx,
                &mut partition_store,
                announce_leader.leader_epoch,
            )
            .await?;

        assert!(matches!(state.state, State::BecomingLeader { .. }));
        let barrier = reader
            .next()
            .await
            .unwrap()?
            .try_decode::<Envelope<Raw>>()
            .unwrap()?
            .into_typed::<VersionBarrierCommand>()
            .into_inner()
            .unwrap();
        let expected: &[PartitionFeatureChange] = if indexes {
            &[
                PartitionFeatureChange::EnablePreflightInvocationTerminationRetention,
                PartitionFeatureChange::EnableByteOffsets,
                PartitionFeatureChange::EnableVqLifecycleRefined,
            ]
        } else {
            &[
                PartitionFeatureChange::EnablePreflightInvocationTerminationRetention,
                PartitionFeatureChange::EnableVqLifecycleRefined,
            ]
        };
        assert_eq!(
            barrier.feature_changes,
            expected.iter().map(|c| c.id()).collect::<Vec<_>>()
        );
        assert_eq!(barrier.version, *restate_types::RESTATE_VERSION_1_8_2);
        // Proposing alone must not change the local FSM. Once the barrier is applied,
        // leadership completes without proposing these features a second time.
        assert_eq!(*ctx.enabled_features(), enabled_features);
        let mut updated = enabled_features;
        for id in barrier.feature_changes {
            PartitionFeatureChange::from_repr(id)
                .unwrap()
                .apply_to(&mut updated);
        }
        ctx.set_enabled_features_in_memory(updated);
        state
            .finish_becoming_leader(&mut node_ctx, &mut ctx, &mut partition_store)
            .await?;
        assert!(matches!(state.state, State::Leader(_)));
        state.step_down().await;
        TaskCenter::current()
            .shutdown_node("test_completed", 0)
            .await;
        Ok(())
    }

    /// Pausing a vqueue invocation fences invoker activity: after the leader appends the pause
    /// command and clears the fencing token, effects carrying the paused attempt's token are
    /// dropped at write time while the resumed attempt's effects are accepted.
    #[test(restate_core::test(flavor = "local"))]
    async fn pause_fences_stale_invoker_effects() -> googletest::Result<()> {
        let env = TestCoreEnv::create_with_single_node(0, 0).await;

        RocksDbManager::init();
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;
        let replica_set_states = PartitionReplicaSetStates::default();
        let partition_store_manager = PartitionStoreManager::create(true).await?;
        let ingress = IngestionClient::new(
            "testing",
            env.networking.clone(),
            env.metadata.updateable_partition_table(),
            PartitionRouting::new(replica_set_states.clone(), TaskCenter::current()),
            NonZeroUsize::new(10 * 1024 * 1024).unwrap(),
            SessionOptions::default(),
        );
        let mut node_ctx = NodeContext::new(
            NODE_ID,
            Configuration::live(),
            replica_set_states,
            RuleBookCacheHandle::detached(),
            bifrost.clone(),
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );

        let mut partition_store = partition_store_manager.open(&PARTITION, None).await?;
        let mut ctx = ProcessorRawContext::new(
            Arc::new(PARTITION),
            PersistedFeatures {
                journal_v2: true,
                vqueues: true,
                vqueues_skip_completed: true,
                unique_random_seeds: true,
                preflight_invocation_termination_retention: true,
                inconsistent_state_mutation_cleanup: true,
                preflight_signal_recording: true,
                byte_offsets: true,
                vq_lifecycle_refined: true,
                invocation_status_output_blob: true,
                journal_v1_retired: true,
                deployment_tags: true,
            },
        );
        let (leader_query_tx, _leader_query_rx) = restate_worker_api::channel();
        let mut state = LeadershipState::new(PARTITION_ID, ingress, leader_query_tx);

        let leader_epoch = LeaderEpoch::from(1);
        let leadership_info = LeadershipInfo {
            version: Version::MIN,
            leader_epoch,
            current_config: PartitionConfiguration::default().into(),
            next_config: None,
        };
        state
            .run_for_leader(&mut ctx, &node_ctx, Box::new(leadership_info))
            .await?;

        // The first record is the AnnounceLeader the candidate proposed; decode it to drive
        // on_announce_leader, then keep reading from the same stream to observe later appends.
        let mut reader = bifrost
            .create_reader(PARTITION_ID.into(), KeyFilter::Any, Lsn::OLDEST, Lsn::MAX)
            .expect("valid reader");
        let announce_leader = {
            let record = reader.next().await.unwrap()?;

            let announce_leader: commands::AnnounceLeaderCommand = record
                .try_decode::<Envelope<Raw>>()
                .unwrap()?
                .into_typed::<AnnounceLeaderCommand>()
                .into_inner()
                .unwrap();

            announce_leader
        };

        state
            .on_announce_leader(
                &mut node_ctx,
                &mut ctx,
                &mut partition_store,
                announce_leader.leader_epoch,
            )
            .await?;

        let State::Leader(leader_state) = &mut state.state else {
            panic!("expected to be leader");
        };
        let invocation_id = InvocationId::mock_random();
        // Four distinguishable effects so we can assert exactly which were appended.
        let dep_attempt1 = DeploymentId::from_parts(1, 1);
        let dep_paused = DeploymentId::from_parts(1, 2);
        let dep_resume_stale = DeploymentId::from_parts(1, 3);
        let dep_attempt2 = DeploymentId::from_parts(1, 4);

        // Attempt 1: its effect carries the current token, so it is accepted and appended.
        let t1 = leader_state.fencing_tokens_mut().mint(invocation_id);
        leader_state.handle_invoker_effect(pinned_deployment_effect(
            invocation_id,
            t1,
            dep_attempt1,
        ))?;

        // Pause: append the PauseInvocation command and clear the token (after the append).
        let request_id = PartitionProcessorRpcRequestId::new();
        let (reciprocal, _rx) = Reciprocal::mock();
        let pause_cmd = PauseInvocationCommand {
            invocation_id,
            request_id: Some(request_id),
        };

        leader_state.propose_pause_and_fence(
            request_id,
            RpcReciprocal::new::<PartitionProcessorRpcRequest>(reciprocal),
            invocation_id,
            pause_cmd,
        );
        // The pause cleared the token, so attempt 1's token is no longer accepted.
        assert!(
            !leader_state
                .fencing_tokens_mut()
                .accepts(&invocation_id, t1)
        );

        // A straggler from attempt 1 arriving after the pause is dropped (token cleared).
        leader_state.handle_invoker_effect(pinned_deployment_effect(
            invocation_id,
            t1,
            dep_paused,
        ))?;

        // Attempt 2 (resume): attempt 1's token is still fenced; attempt 2's effect is accepted.
        let t2 = leader_state.fencing_tokens_mut().mint(invocation_id);
        assert_ne!(t1, t2);
        leader_state.handle_invoker_effect(pinned_deployment_effect(
            invocation_id,
            t1,
            dep_resume_stale,
        ))?;
        leader_state.handle_invoker_effect(pinned_deployment_effect(
            invocation_id,
            t2,
            dep_attempt2,
        ))?;

        // The committed log after AnnounceLeader must be exactly: InvokerEffect(attempt1),
        // PauseInvocation, InvokerEffect(attempt2) -- the two stale stragglers were fenced.
        let mut invoker_effect_deployments = Vec::new();
        let mut saw_pause = false;
        for _ in 0..3 {
            let record = reader.next().await.unwrap()?;
            let envelope = record.try_decode::<Envelope<Raw>>().unwrap()?;
            match envelope.kind() {
                CommandKind::InvokerEffect => {
                    let effect = envelope
                        .into_typed::<commands::InvokerEffectCommand>()
                        .into_inner()?;
                    assert_eq!(effect.invocation_id, invocation_id);
                    let EffectKind::PinnedDeployment(pinned) = Effect::from(effect).kind else {
                        panic!("expected only PinnedDeployment effect kinds")
                    };
                    invoker_effect_deployments.push(pinned.deployment_id);
                }
                CommandKind::PauseInvocation => saw_pause = true,
                other => panic!("unexpected command appended: {other:?}"),
            }
        }
        assert!(saw_pause, "the pause command should have been appended");
        assert_eq!(
            invoker_effect_deployments,
            vec![dep_attempt1, dep_attempt2],
            "only the accepted attempts' effects should be appended; stale stragglers must be fenced",
        );

        state.step_down().await;
        TaskCenter::current()
            .shutdown_node("test_completed", 0)
            .await;
        Ok(())
    }

    fn pinned_deployment_effect(
        invocation_id: InvocationId,
        fencing_token: FencingToken,
        deployment_id: DeploymentId,
    ) -> InvokerEffect {
        FencedEffect {
            received_at: None,
            fencing_token,
            effect: Box::new(Effect {
                invocation_id,
                kind: EffectKind::PinnedDeployment(PinnedDeployment::new(
                    deployment_id,
                    ServiceProtocolVersion::V4,
                )),
            }),
        }
    }
}
