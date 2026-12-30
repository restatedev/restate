// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;

use tracing::{debug, info};

use restate_bifrost::DataRecord;
use restate_clock::UniqueTimestamp;
use restate_core::cancellation_token;
use restate_partition_store::migrations::MigrationContext;
use restate_partition_store::{PartitionDb, PartitionStoreTransaction};
use restate_storage_api::Transaction;
use restate_types::SemanticRestateVersion;
use restate_types::partitions::features::PartitionFeatureChange;
use restate_types::protobuf::cluster::DetailedRunMode;
use restate_vqueues::context::HasVQueuesMut;
use restate_vqueues::migrations::MigrationResult;
use restate_wal_protocol::control::VersionBarrierCommand;
use restate_wal_protocol::v2::{CommandScope, Envelope};

use super::{ApplyPartitionCommand, NextStep};
use crate::partition::processor::leadership::LeaderPromotion;
use crate::partition::processor::{
    FsmAccess, FsmMut, HasFsm, HasFsmMut, Processor, ProcessorRawContext,
};
use crate::partition::state_machine::{ActionCollector, StateMachine};
use crate::partition::{NodeContext, ProcessorError};

pub struct VersionBarrierContext<'a, 'b, L> {
    pub txn: &'a mut PartitionStoreTransaction<'b>,
    pub node_ctx: &'a mut NodeContext,
    pub partition_db: PartitionDb,
    pub processor: &'a mut ProcessorRawContext,
    pub action_collector: &'a mut ActionCollector,
    pub leadership: &'a mut L,
}

impl<L: LeaderPromotion> ApplyPartitionCommand<VersionBarrierCommand>
    for VersionBarrierContext<'_, '_, L>
{
    async fn apply(
        &mut self,
        command: DataRecord<Envelope<VersionBarrierCommand>>,
    ) -> Result<NextStep, ProcessorError> {
        // We have versions in play:
        // - Our binary's version (this process)
        // - `min_restate_version` coming from the FSM
        // - `barrier.version` from bifrost.
        //
        // If we can process this command, we update the FSM.
        //
        // We can process this command if our own version is at or higher than the barrier
        // version as indicated by the message. We'll apply the change to the FSM only
        // if the new barrier version is higher than what the FSM already has.
        //
        // If we can't, then what?
        //
        // In v1.4 we crash the PP but tell a good message. This is not the best solution
        // but it'll make clear what's going on. The issue with this approach is that we
        // will probably continue restarting PP on the same node leading to unavailability.
        //
        // [todo] What's the ideal scenario?
        // - Ideal scenario is that we inform the operator (flare).
        // - We mark this node *generational* as a bad candidate (not to take leadership
        //   or run follower again).
        // - Through gossip, this node broadcasts its partition block-list so it won't be
        //   considered for leadership until a new generation pops up.
        //   Noting that the blocklist for a generational node can only increase/grow until
        //   the daemon is restarted (higher generation).
        // - Controller attempts to reconfigure or selects a different leader
        //   that's not blocking this partition if such replacement exists.
        // - Peers will not pick this node as leader candidate when performing
        //   adhoc failovers.
        let lsn = command.seq();
        let created_at = command.created_at();
        let (header, barrier) = command.into_inner().split()?;

        if !SemanticRestateVersion::current().is_equal_or_newer_than(&barrier.version) {
            return Err(ProcessorError::VersionBarrier {
                required_min_version: barrier.version,
                barrier_reason: barrier.human_reason.unwrap_or_default(),
                feature_changes: barrier.feature_changes,
                storage_features: Vec::new(),
            });
        }

        // Defense-in-depth: every feature change ID carried by the barrier must be known to this
        // binary. A correctly behaving proposer also sets `barrier.version` >=
        // max(change.min_required_version()), so the version check at the dispatch site is the
        // primary gate; this check only fires if a proposer sent feature changes without bumping
        // the version accordingly.
        let mut unknown_ids = Vec::new();
        let mut known_changes = Vec::with_capacity(barrier.feature_changes.len());
        for id in barrier.feature_changes.iter() {
            match PartitionFeatureChange::from_repr(*id) {
                Some(change) => known_changes.push(change),
                None => unknown_ids.push(*id),
            }
        }
        if !unknown_ids.is_empty() {
            return Err(ProcessorError::UnknownFeatureFlags {
                unknown_ids,
                required_min_version: barrier.version,
                barrier_reason: barrier.human_reason.unwrap_or_default(),
            });
        }

        if self
            .processor
            .fsm_mut()
            .set_min_restate_version(self.txn, barrier.version)
        {
            debug!(
                "Update a new minimum restate-server version barrier to {}",
                self.processor.fsm().min_restate_version()
            );
            // todo: Migrate invocations from journal v1 to journal v2 once bumping the min Restate version to v1.6.0
            //  if it is not prohibitively expensive
        }

        // Per-feature migration gate. Atomicity: if any flip-on change requires
        // migration, the whole barrier fails and the transaction rolls back so no
        // partial state (incl. min_restate_version) is persisted.
        let mut updated = *self.processor.enabled_features();

        if !known_changes.is_empty() {
            // Commit all in-flight changes before running any migrations. The migrations write
            // outside this transaction, so this commit is also what keeps them out of an ongoing
            // snapshot export: it waits for the export to finish, even with nothing to commit.
            self.txn.commit().await?;
        }

        // let's enable feature by feature
        for change in known_changes.iter() {
            if change.apply_to(&mut updated) {
                // Turn on the feature.
                match change {
                    // Inbox entries (invocations and state mutations) and any non-Completed
                    // invocation status (which transitively covers held virtual-object locks
                    // and scheduled-invocation timers via the `InvocationStatus::Scheduled`
                    // source-of-truth) must be migrated to vqueue form before vqueues is
                    // enabled.
                    PartitionFeatureChange::EnableVqueues
                    | PartitionFeatureChange::EnableVqueuesSkipCompleted => {
                        // if we are in "Leader" mode, then something is wrong!
                        assert_matches!(
                            self.leadership.current_mode(),
                            DetailedRunMode::Follower
                                | DetailedRunMode::BecomingLeader
                                | DetailedRunMode::Candidate
                        );
                        let config = self.node_ctx.config.live_load();
                        let skip_completed =
                            matches!(change, PartitionFeatureChange::EnableVqueuesSkipCompleted);
                        let partition_db = &self.partition_db;
                        let mut ctx = MigrationContext::new(
                            config,
                            partition_db,
                            self.processor.key_range(),
                            cancellation_token(),
                        );

                        let res = restate_vqueues::migrations::migrate_to_vqueues(
                            &mut ctx,
                            self.processor.vqueues_mut(),
                            UniqueTimestamp::from_unix_millis_unchecked(created_at.into()),
                            skip_completed,
                        )
                        .await?;

                        if skip_completed && matches!(res, MigrationResult::FullyMigrated) {
                            // Our initial intention was skipping completed invocation, but the full scan
                            // found no completed invocations. We can safely consider it a full migration.
                            info!(
                                partition_id = %self.processor.partition_id(),
                                "Auto promoting the vqueue migration into a full migration as no completed invocations were found",
                            );
                            PartitionFeatureChange::EnableVqueues.apply_to(&mut updated);
                        }
                        // Fully migrated: the indexes over the vqueue entries can register. The
                        // background walk driver registers them once this batch is committed,
                        // so that its walk covers every entry the batch wrote.
                        if updated.vqueues {
                            self.partition_db.request_vqueue_indexes();
                        }
                    }
                    PartitionFeatureChange::EnableJournalV2 => {}
                    // Flipping unique-random-seeds on only affects invocations created after the apply
                    // point. Pre-existing invocations without a stored random seed keep working via the
                    // `to_random_seed()` fallback in `invoker_storage_reader.rs`.
                    PartitionFeatureChange::EnableUniqueRandomSeeds => {}
                    PartitionFeatureChange::EnablePreflightInvocationTerminationRetention => {}
                    // Only affects signals applied after this point.
                    PartitionFeatureChange::EnablePreflightSignalRecording => {}
                    // The byte offsets count the records after this one.
                    PartitionFeatureChange::EnableByteOffsets => {
                        self.processor.start_byte_offsets(self.txn, lsn)?;
                    }
                    // Only affects transitions applied after this point; entries keep what they
                    // recorded before.
                    PartitionFeatureChange::EnableVqLifecycleRefined => {}
                    // The counters count the entries that enter or end after this point; entries
                    // already in the partition end without having been counted as arrived.
                    PartitionFeatureChange::EnableScopeCounters => {}
                    // Moves the input of invocations not pinned to a deployment yet to journal
                    // v2, kills the other invocations whose journal is stored in journal v1, and
                    // deletes the journal v1 table.
                    PartitionFeatureChange::RetireJournalV1 => {
                        // The retirement runs the regular kill path, which depends on the
                        // features this barrier enabled before, such as vqueues. Their migrations
                        // are complete, so they can be stored already. Journal v1 itself only
                        // counts as retired once the retirement is complete: it commits in parts,
                        // and if it doesn't finish, the barrier is applied again and retires the
                        // rest.
                        let mut enabled_before = updated;
                        enabled_before.journal_v1_retired = false;
                        // Killing an invocation can start the next one in its inbox. With journal
                        // v2 as the default, that invocation stores its input in journal v2, so the
                        // retirement writes no journal v1 data that its scan could miss.
                        assert!(
                            enabled_before.journal_v2,
                            "retiring journal v1 requires journal v2 to be enabled"
                        );
                        self.processor
                            .fsm_mut()
                            .set_enabled_features(self.txn, enabled_before);
                        let retirement = StateMachine::retire_journal_v1(
                            &mut *self.processor,
                            self.txn,
                            &self.partition_db,
                            created_at.into(),
                            lsn,
                        )
                        .await?;
                        info!(
                            partition_id = %self.processor.partition_id(),
                            killed = retirement.killed,
                            migrated = retirement.migrated,
                            journals_dropped = retirement.journals_dropped,
                            "Retired journal v1",
                        );
                    }
                    // Replicas could store state mutations enqueued before v1.8.0 under different
                    // ids (#5416). Removing all pending ones at this log position leaves every
                    // replica with the same entries. The cleanup commits the removals itself; the
                    // feature flag below is only set once all of them are removed.
                    PartitionFeatureChange::EnableInconsistentStateMutationCleanup => {
                        let config = self.node_ctx.config.live_load();
                        let ctx = MigrationContext::new(
                            config,
                            &self.partition_db,
                            self.processor.key_range(),
                            cancellation_token(),
                        );
                        let removed = restate_vqueues::migrations::remove_pending_state_mutations(
                            &ctx,
                            self.processor.vqueues_mut(),
                            UniqueTimestamp::from_unix_millis_unchecked(created_at.into()),
                        )
                        .await?;
                        info!(
                            partition_id = %self.processor.partition_id(),
                            "Removed {removed} pending state mutations",
                        );
                    }
                    PartitionFeatureChange::EnableInvocationStatusOutputBlob => {}
                }
            }
        }

        if self
            .processor
            .fsm_mut()
            .set_enabled_features(self.txn, updated)
        {
            debug!(
                "Applied state-machine feature changes {:?}; new feature set: {:?}",
                known_changes,
                self.processor.enabled_features()
            );
        }

        // Make sure we commit all changes in case we are becoming a leader.
        self.txn.commit().await?;
        // if we are in (becoming leader). Time to switch into a full leader.
        if matches!(
            self.leadership.current_mode(),
            DetailedRunMode::BecomingLeader
        ) {
            // Like on `AnnounceLeader`, drop the actions collected so far in this batch: the new
            // leader instructs the actuators afresh from storage. Records between `AnnounceLeader`
            // and this barrier (e.g. forwarded outbox messages or ingress appends, which aren't
            // fenced by the leader epoch) may have collected actions that the barrier's
            // migrations made stale, such as a timer the vqueues migration deleted.
            self.action_collector.clear();
            self.leadership
                .on_barrier_applied(self.node_ctx, &mut self.processor)
                .await?;
            assert!(matches!(
                self.leadership.current_mode(),
                DetailedRunMode::Leader
            ));
        }

        Ok(NextStep::AdvanceLastAppliedLsn {
            lsn,
            dedup: header.into_dedup(),
            scope: CommandScope::PartitionScoped,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use googletest::prelude::*;
    use tokio_util::sync::CancellationToken;

    use restate_bifrost::{Bifrost, DataRecord};
    use restate_core::TestCoreEnv;
    use restate_partition_store::{PartitionStore, PartitionStoreManager};
    use restate_rocksdb::RocksDbManager;
    use restate_storage_api::Transaction;
    use restate_storage_api::fsm_table::ReadFsmTable;
    use restate_storage_api::inbox_table::{InboxEntry, WriteInboxTable};
    use restate_storage_api::invocation_status_table::{
        CompletedInvocation, InFlightInvocationMetadata, InboxedInvocation, InvocationStatus,
        PreFlightInvocationMetadata, ScheduledInvocation, WriteInvocationStatusTable,
    };
    use restate_types::cluster::cluster_state::PartitionProcessorStatus;
    use restate_types::config::Configuration;
    use restate_types::identifiers::{BaseEntryId, InvocationId, PartitionId, PartitionKey};
    use restate_types::invocation::{InvocationTarget, VirtualObjectHandlerType};
    use restate_types::journal_v2::{NotificationId, UnresolvedFuture};
    use restate_types::logs::{Keys, Lsn, SequenceNumber};
    use restate_types::partitions::Partition;
    use restate_types::partitions::features::{PartitionFeatureChange, PersistedFeatures};
    use restate_types::partitions::state::PartitionReplicaSetStates;
    use restate_types::protobuf::cluster::DetailedRunMode;
    use restate_types::sharding::KeyRange;
    use restate_types::time::{MillisSinceEpoch, NanosSinceEpoch};
    use restate_types::{GenerationalNodeId, SemanticRestateVersion};
    use restate_vqueues::context::HasVQueuesMut;
    use restate_wal_protocol::control::VersionBarrierCommand;
    use restate_wal_protocol::timer::TimerKeyValue;
    use restate_wal_protocol::v2::{self, Command, CommandScope};
    use restate_worker_api::invoker::capacity::InvokerCapacity;
    use restate_worker_api::processor::Processor;

    use super::{ApplyPartitionCommand, VersionBarrierContext};
    use crate::RuleBookCacheHandle;
    use crate::partition::leadership::trim_queue::HasTrimQueue;
    use crate::partition::processor::ProcessorRawContext;
    use crate::partition::processor::commands::NextStep;
    use crate::partition::processor::leadership::LeaderPromotion;
    use crate::partition::state_machine::{Action, ActionCollector};
    use crate::partition::{NodeContext, ProcessorError};
    use crate::partition_processor_manager::PartitionLeaderHandlesRegistry;

    /// [`LeaderPromotion`] that only tracks the mode: `on_barrier_applied` turns a
    /// `BecomingLeader` into a `Leader` without starting any leader tasks.
    struct TestLeadership(DetailedRunMode);

    impl LeaderPromotion for TestLeadership {
        async fn on_barrier_applied(
            &mut self,
            _node_ctx: &mut NodeContext,
            _processor: impl Processor + HasTrimQueue + HasVQueuesMut,
        ) -> std::result::Result<(), ProcessorError> {
            self.0 = DetailedRunMode::Leader;
            Ok(())
        }

        fn current_mode(&self) -> DetailedRunMode {
            self.0
        }
    }

    async fn open_store() -> PartitionStore {
        RocksDbManager::init();
        PartitionStoreManager::create(true)
            .await
            .unwrap()
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap()
    }

    fn processor(features: PersistedFeatures) -> ProcessorRawContext {
        ProcessorRawContext::new(
            Arc::new(Partition::new(PartitionId::MIN, KeyRange::FULL)),
            features,
        )
    }

    fn barrier(
        version: SemanticRestateVersion,
        feature_changes: Vec<u16>,
    ) -> VersionBarrierCommand {
        VersionBarrierCommand {
            version,
            human_reason: Some("testing".to_string()),
            partition_key_range: Keys::RangeInclusive(PartitionKey::MIN..=PartitionKey::MAX),
            feature_changes,
        }
    }

    /// Drives a `VersionBarrier` record through the partition-command handler.
    /// Mirrors the dispatcher: the transaction is committed on success and rolled
    /// back (dropped) on error.
    async fn apply_barrier(
        node_ctx: &mut NodeContext,
        processor: &mut ProcessorRawContext,
        storage: &mut PartitionStore,
        command: VersionBarrierCommand,
    ) -> std::result::Result<(), ProcessorError> {
        apply_barrier_at(node_ctx, processor, storage, command, Lsn::OLDEST).await
    }

    /// Like [`apply_barrier`], with the record at `lsn`.
    async fn apply_barrier_at(
        node_ctx: &mut NodeContext,
        processor: &mut ProcessorRawContext,
        storage: &mut PartitionStore,
        command: VersionBarrierCommand,
        lsn: Lsn,
    ) -> std::result::Result<(), ProcessorError> {
        apply_barrier_with(
            node_ctx,
            processor,
            storage,
            command,
            lsn,
            &mut ActionCollector::default(),
            &mut TestLeadership(DetailedRunMode::Follower),
        )
        .await
    }

    /// Like [`apply_barrier_at`], with the batch's actions collected so far and the leadership.
    async fn apply_barrier_with(
        node_ctx: &mut NodeContext,
        processor: &mut ProcessorRawContext,
        storage: &mut PartitionStore,
        command: VersionBarrierCommand,
        lsn: Lsn,
        action_collector: &mut ActionCollector,
        leadership: &mut TestLeadership,
    ) -> std::result::Result<(), ProcessorError> {
        let envelope = VersionBarrierCommand::test_envelope(command);
        let record = DataRecord::new(NanosSinceEpoch::RESTATE_EPOCH, Keys::None, lsn, envelope);

        let partition_db = storage.partition_db().clone();
        let mut txn = storage.transaction();
        txn.set_fsm_position(processor.fsm_position());
        let next_step = VersionBarrierContext {
            txn: &mut txn,
            partition_db,
            node_ctx,
            processor,
            action_collector,
            leadership,
        }
        .apply(record.map(v2::Envelope::into_typed))
        .await?;

        assert_that!(
            next_step,
            pat!(NextStep::AdvanceLastAppliedLsn {
                lsn: eq(lsn),
                dedup: eq(v2::Dedup::None),
                scope: pat!(CommandScope::PartitionScoped),
            })
        );

        txn.commit().await.unwrap();
        Ok(())
    }

    #[restate_core::test]
    async fn stop_at_version_barrier() {
        let env = TestCoreEnv::create_with_single_node(1, 0).await;
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;

        let mut storage = open_store().await;
        let mut processor = processor(PersistedFeatures::default());

        let unrealistic_future_version = SemanticRestateVersion::parse("99.0.0").unwrap();
        assert_that!(
            unrealistic_future_version.cmp_precedence(SemanticRestateVersion::current()),
            eq(std::cmp::Ordering::Greater)
        );

        let mut node_ctx = NodeContext::new(
            GenerationalNodeId::new(1, 0),
            Configuration::live(),
            PartitionReplicaSetStates::default(),
            RuleBookCacheHandle::detached(),
            bifrost,
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );

        let result = apply_barrier(
            &mut node_ctx,
            &mut processor,
            &mut storage,
            barrier(unrealistic_future_version.clone(), Vec::new()),
        )
        .await;

        assert_that!(
            result,
            err(pat!(ProcessorError::VersionBarrier {
                required_min_version: eq(unrealistic_future_version),
                barrier_reason: eq("testing"),
                storage_features: empty(),
            }))
        );
    }

    #[test]
    fn version_barrier_error_displays_unknown_storage_features() {
        let error = ProcessorError::VersionBarrier {
            required_min_version: SemanticRestateVersion::new(2, 0, 0),
            barrier_reason: "enabled storage features".to_owned(),
            feature_changes: Vec::new(),
            storage_features: vec!["future-a".into(), "future-b".into()],
        };

        let message = error.to_string();
        assert!(message.contains("future-a"));
        assert!(message.contains("future-b"));
        assert!(message.contains("2.0.0"));
    }

    #[restate_core::test]
    async fn update_at_version_barrier() {
        let env = TestCoreEnv::create_with_single_node(1, 0).await;
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;
        let mut storage = open_store().await;
        let mut processor = processor(PersistedFeatures::default());

        let mut node_ctx = NodeContext::new(
            GenerationalNodeId::new(1, 0),
            Configuration::live(),
            PartitionReplicaSetStates::default(),
            RuleBookCacheHandle::detached(),
            bifrost,
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );

        apply_barrier(
            &mut node_ctx,
            &mut processor,
            &mut storage,
            barrier(SemanticRestateVersion::current().clone(), Vec::new()),
        )
        .await
        .expect("current version applies");
        assert_that!(
            &storage.get_min_restate_version().await.unwrap(),
            eq(SemanticRestateVersion::current())
        );

        // Re-apply the same version: no-op.
        apply_barrier(
            &mut node_ctx,
            &mut processor,
            &mut storage,
            barrier(SemanticRestateVersion::current().clone(), Vec::new()),
        )
        .await
        .expect("re-apply is a no-op");
        assert_that!(
            &storage.get_min_restate_version().await.unwrap(),
            eq(SemanticRestateVersion::current())
        );

        // Apply an older version: succeeds but the min version doesn't regress.
        apply_barrier(
            &mut node_ctx,
            &mut processor,
            &mut storage,
            barrier(SemanticRestateVersion::parse("0.1.0").unwrap(), Vec::new()),
        )
        .await
        .expect("older version applies without effect");
        assert_that!(
            &storage.get_min_restate_version().await.unwrap(),
            eq(SemanticRestateVersion::current())
        );
    }

    /// Byte offsets count from the barrier that turns them on. Applying that barrier again, as
    /// after a crash, or a later barrier that lists the feature again, doesn't move their base.
    #[restate_core::test]
    async fn byte_offsets_start_at_the_enabling_barrier() {
        let env = TestCoreEnv::create_with_single_node(1, 0).await;
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;
        let mut storage = open_store().await;
        let mut processor = processor(PersistedFeatures::default());
        let mut node_ctx = NodeContext::new(
            GenerationalNodeId::new(1, 0),
            Configuration::live(),
            PartitionReplicaSetStates::default(),
            RuleBookCacheHandle::detached(),
            bifrost,
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );

        for lsn in [7, 7, 9] {
            apply_barrier_at(
                &mut node_ctx,
                &mut processor,
                &mut storage,
                barrier(
                    SemanticRestateVersion::current().clone(),
                    vec![PartitionFeatureChange::EnableByteOffsets.id()],
                ),
                Lsn::new(lsn),
            )
            .await
            .expect("enable byte offsets");
            let position = storage.get_fsm_position().await.unwrap();
            assert_that!(
                position.map(|p| (p.byte_offsets_base_lsn, p.log_byte_offset)),
                some(eq((Lsn::new(7), 0)))
            );
        }
    }

    /// The processor's status shows the log byte offset of the applied LSN it shows, also in the
    /// middle of a batch, before it's committed.
    #[restate_core::test]
    async fn status_shows_the_log_byte_offset_of_its_applied_lsn() {
        let env = TestCoreEnv::create_with_single_node(1, 0).await;
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;
        let mut storage = open_store().await;
        let mut processor = processor(PersistedFeatures::default());
        let mut node_ctx = NodeContext::new(
            GenerationalNodeId::new(1, 0),
            Configuration::live(),
            PartitionReplicaSetStates::default(),
            RuleBookCacheHandle::detached(),
            bifrost,
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );
        apply_barrier_at(
            &mut node_ctx,
            &mut processor,
            &mut storage,
            barrier(
                SemanticRestateVersion::current().clone(),
                vec![PartitionFeatureChange::EnableByteOffsets.id()],
            ),
            Lsn::new(7),
        )
        .await
        .expect("enable byte offsets");

        // the barrier itself, then two records, in a batch that isn't committed yet
        let mut txn = storage.transaction();
        txn.set_fsm_position(processor.fsm_position());
        for (lsn, bytes) in [(7, 30), (8, 100), (9, 50)] {
            processor
                .update_last_applied_lsn(&mut txn, Lsn::new(lsn), bytes)
                .unwrap();
        }
        let mut status = PartitionProcessorStatus::default();
        processor.merge_with_status(&mut status);
        assert_that!(status.last_applied_log_lsn, some(eq(Lsn::new(9))));
        assert_that!(status.byte_offsets_base_lsn, some(eq(Lsn::new(7))));
        assert_that!(status.log_byte_offset, some(eq(150)));
    }

    #[restate_core::test]
    async fn apply_known_feature_change() {
        let env = TestCoreEnv::create_with_single_node(1, 0).await;
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;
        let mut storage = open_store().await;
        let mut processor = processor(PersistedFeatures::default());

        let mut node_ctx = NodeContext::new(
            GenerationalNodeId::new(1, 0),
            Configuration::live(),
            PartitionReplicaSetStates::default(),
            RuleBookCacheHandle::detached(),
            bifrost,
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );

        // PSF starts empty.
        assert_that!(
            storage.get_state_machine_features().await.unwrap().vqueues,
            eq(false)
        );

        // Enable vqueues and byte offsets, then re-apply: idempotent.
        for _ in 0..2 {
            apply_barrier(
                &mut node_ctx,
                &mut processor,
                &mut storage,
                barrier(
                    SemanticRestateVersion::current().clone(),
                    vec![
                        PartitionFeatureChange::EnableVqueues.id(),
                        PartitionFeatureChange::EnableByteOffsets.id(),
                    ],
                ),
            )
            .await
            .expect("enable vqueues and byte offsets");
            let features = storage.get_state_machine_features().await.unwrap();
            assert_that!(features.vqueues, eq(true));
            assert_that!(features.byte_offsets, eq(true));
        }

        // Byte offsets count from the barrier that turned them on.
        let position = storage.get_fsm_position().await.unwrap();
        assert_that!(
            position.map(|p| (p.byte_offsets_base_lsn, p.log_byte_offset)),
            some(eq((Lsn::OLDEST, 0)))
        );
        assert_that!(
            processor.fsm_position().byte_offsets_base_lsn,
            eq(Lsn::OLDEST)
        );
    }

    /// A delayed send that lands between `AnnounceLeader` and the barrier that enables vqueues
    /// collects a `RegisterTimer` action. The migration deletes that timer, so the barrier that
    /// makes the node leader drops the action instead of passing it on to the new leader. A
    /// barrier applied by a node that is already leader keeps the actions of its batch.
    #[restate_core::test]
    async fn barrier_drops_stale_actions_when_becoming_leader() {
        let env = TestCoreEnv::create_with_single_node(1, 0).await;
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;
        let mut storage = open_store().await;
        let mut processor = processor(PersistedFeatures::default());
        let mut node_ctx = NodeContext::new(
            GenerationalNodeId::new(1, 0),
            Configuration::live(),
            PartitionReplicaSetStates::default(),
            RuleBookCacheHandle::detached(),
            bifrost,
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );

        // The delayed send, as the legacy path stores it.
        let wake_up_time = MillisSinceEpoch::new(1_744_000_060_000);
        let metadata = PreFlightInvocationMetadata {
            execution_time: Some(wake_up_time),
            ..PreFlightInvocationMetadata::mock()
        };
        let invocation_id = InvocationId::generate(&metadata.invocation_target, None);
        let mut txn = storage.transaction();
        txn.put_invocation_status(
            &invocation_id,
            &InvocationStatus::Scheduled(ScheduledInvocation { metadata }),
        )
        .unwrap();
        txn.commit().await.unwrap();
        let stale_timer = || Action::RegisterTimer {
            timer_value: TimerKeyValue::neo_invoke(wake_up_time, invocation_id),
        };

        let mut actions = vec![stale_timer()];
        let mut leadership = TestLeadership(DetailedRunMode::BecomingLeader);
        apply_barrier_with(
            &mut node_ctx,
            &mut processor,
            &mut storage,
            barrier(
                SemanticRestateVersion::current().clone(),
                vec![PartitionFeatureChange::EnableVqueues.id()],
            ),
            Lsn::OLDEST,
            &mut actions,
            &mut leadership,
        )
        .await
        .expect("enable vqueues");
        assert_that!(leadership.0, eq(DetailedRunMode::Leader));
        assert_that!(processor.enabled_features().vqueues, eq(true));
        assert_that!(actions, empty());

        let mut actions = vec![stale_timer()];
        apply_barrier_with(
            &mut node_ctx,
            &mut processor,
            &mut storage,
            barrier(SemanticRestateVersion::current().clone(), Vec::new()),
            Lsn::new(2),
            &mut actions,
            &mut leadership,
        )
        .await
        .expect("barrier as leader");
        assert_that!(actions, len(eq(1)));
    }

    /// Enabling vqueues gives every stored invocation its entry, so the partition,
    /// read through a snapshot, has fully migrated. The inputs are the legacy
    /// statuses: scheduled, inboxed (with its inbox entry), invoked, suspended,
    /// paused and completed.
    /// - Skipping completed invocations leaves the completed one without an entry,
    ///   and the partition doesn't count as fully migrated. Neither does one that
    ///   never stored its features.
    /// - Enabling the full migration afterwards migrates the completed invocation
    ///   and leaves the others' entries as they are.
    /// - Skipping completed invocations when there are none is a full migration.
    #[restate_core::test]
    async fn migration_gives_every_invocation_its_entry() {
        let env = TestCoreEnv::create_with_single_node(1, 0).await;
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;
        let mut node_ctx = NodeContext::new(
            GenerationalNodeId::new(1, 0),
            Configuration::live(),
            PartitionReplicaSetStates::default(),
            RuleBookCacheHandle::detached(),
            bifrost,
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );
        // One object per invocation, so each migrates into its own queue.
        let target = |key: &str| {
            InvocationTarget::virtual_object("svc", key, "run", VirtualObjectHandlerType::Exclusive)
        };
        let pre_flight = |key: &str| PreFlightInvocationMetadata {
            invocation_target: target(key),
            ..PreFlightInvocationMetadata::mock()
        };
        let in_flight = |key: &str| InFlightInvocationMetadata {
            invocation_target: target(key),
            ..InFlightInvocationMetadata::mock()
        };
        let legacy = || {
            [
                InvocationStatus::Scheduled(ScheduledInvocation {
                    metadata: PreFlightInvocationMetadata {
                        execution_time: Some(MillisSinceEpoch::new(1_744_000_060_000)),
                        ..pre_flight("scheduled")
                    },
                }),
                InvocationStatus::Inboxed(InboxedInvocation {
                    inbox_sequence_number: 1,
                    metadata: pre_flight("inboxed"),
                }),
                InvocationStatus::Invoked(in_flight("invoked")),
                InvocationStatus::Suspended {
                    metadata: in_flight("suspended"),
                    awaiting_on: UnresolvedFuture::unknown_from_iter([
                        NotificationId::for_completion(1),
                    ]),
                },
                InvocationStatus::Paused(in_flight("paused")),
                InvocationStatus::Completed(CompletedInvocation {
                    invocation_target: target("completed"),
                    ..CompletedInvocation::mock_neo()
                }),
            ]
        };
        let mut enable = async |processor: &mut ProcessorRawContext,
                                storage: &mut PartitionStore,
                                change: PartitionFeatureChange| {
            apply_barrier(
                &mut node_ctx,
                processor,
                storage,
                barrier(SemanticRestateVersion::current().clone(), vec![change.id()]),
            )
            .await
            .expect("enable vqueues");
            let (snapshot, _closed) = storage.query_read(CancellationToken::new()).unwrap();
            (
                storage.invocation_entry_mismatches().unwrap(),
                snapshot.fully_migrated_to_vqueues().unwrap(),
            )
        };

        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        for (id, with_completed) in [(0, true), (1, false)] {
            let partition = Partition::new(PartitionId::from(id), KeyRange::FULL);
            let mut storage = manager.open(&partition, None).await.unwrap();
            let mut processor =
                ProcessorRawContext::new(Arc::new(partition), PersistedFeatures::default());
            let mut completed = None;
            let mut txn = storage.transaction();
            for status in legacy() {
                let invocation_id =
                    InvocationId::generate(status.invocation_target().unwrap(), None);
                match &status {
                    InvocationStatus::Completed(_) if !with_completed => continue,
                    InvocationStatus::Completed(_) => completed = Some(invocation_id),
                    InvocationStatus::Inboxed(inboxed) => txn
                        .put_inbox_entry(
                            inboxed.inbox_sequence_number,
                            &InboxEntry::Invocation(
                                inboxed
                                    .metadata
                                    .invocation_target
                                    .as_keyed_service_id()
                                    .unwrap(),
                                invocation_id,
                            ),
                        )
                        .unwrap(),
                    _ => {}
                }
                txn.put_invocation_status(&invocation_id, &status).unwrap();
            }
            txn.commit().await.unwrap();
            let (snapshot, _closed) = storage.query_read(CancellationToken::new()).unwrap();
            assert!(!snapshot.fully_migrated_to_vqueues().unwrap());
            drop(snapshot);

            let (mismatches, fully) = enable(
                &mut processor,
                &mut storage,
                PartitionFeatureChange::EnableVqueuesSkipCompleted,
            )
            .await;
            let Some(completed) = completed else {
                assert!(mismatches.is_empty(), "{mismatches:?}");
                assert!(fully, "no completed invocations: a full migration");
                continue;
            };
            assert_eq!(
                mismatches.invocations_without_entry,
                vec![BaseEntryId::from(completed)]
            );
            assert!(mismatches.entries_without_invocation.is_empty());
            assert!(!fully);

            let (mismatches, fully) = enable(
                &mut processor,
                &mut storage,
                PartitionFeatureChange::EnableVqueues,
            )
            .await;
            assert!(mismatches.is_empty(), "{mismatches:?}");
            assert!(fully);
        }
    }

    /// The indexes over the vqueue entries register only after the full vqueues
    /// migration. A partition opened with indexes enabled before it registers
    /// nothing, and a migration that skipped completed invocations doesn't ask
    /// for them. The full migration asks the walk driver, whose next step
    /// registers them; the walk then covers the migrated entries to its end.
    #[restate_core::test(start_paused = true)]
    async fn full_vqueues_migration_registers_the_entry_indexes() {
        use restate_partition_store::registry::IndexKind;
        use restate_partition_store::stats::Stat;
        use restate_partition_store::stats::aggregated::ServiceStats;
        use restate_storage_query_api::schema::LogicalSchema;
        use restate_storage_query_api::tables::index::EntryByCreated;

        let mut config = Configuration::pinned().as_ref().clone();
        config.common.experimental.set_indexes(true);
        Configuration::set(config.clone());
        let env = TestCoreEnv::create_with_single_node(1, 0).await;
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;
        let mut node_ctx = NodeContext::new(
            GenerationalNodeId::new(1, 0),
            Configuration::live(),
            PartitionReplicaSetStates::default(),
            RuleBookCacheHandle::detached(),
            bifrost,
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );
        let mut storage = open_store().await;
        storage
            .verify_and_run_migrations(CancellationToken::new(), &config)
            .await
            .unwrap();
        let mut processor = processor(PersistedFeatures::default());
        // Invocations to migrate, one of them completed, which a skip-completed
        // migration leaves out.
        let mut txn = storage.transaction();
        for (key, status) in [
            (
                "a",
                InvocationStatus::Invoked(InFlightInvocationMetadata::mock()),
            ),
            (
                "b",
                InvocationStatus::Invoked(InFlightInvocationMetadata::mock()),
            ),
            (
                "c",
                InvocationStatus::Completed(CompletedInvocation::mock_neo()),
            ),
        ] {
            let target = InvocationTarget::virtual_object(
                "svc",
                key,
                "run",
                VirtualObjectHandlerType::Exclusive,
            );
            let status = match status {
                InvocationStatus::Invoked(metadata) => {
                    InvocationStatus::Invoked(InFlightInvocationMetadata {
                        invocation_target: target.clone(),
                        ..metadata
                    })
                }
                InvocationStatus::Completed(completed) => {
                    InvocationStatus::Completed(CompletedInvocation {
                        invocation_target: target.clone(),
                        ..completed
                    })
                }
                other => other,
            };
            txn.put_invocation_status(&InvocationId::generate(&target, None), &status)
                .unwrap();
        }
        txn.commit().await.unwrap();

        let mut writer = storage.clone();
        let mut tx = writer.transaction();
        let mut walks = storage.walk_driver(&config.worker.storage);
        let complete = |storage: &PartitionStore| {
            let (snapshot, _closed) = storage.query_read(CancellationToken::new()).unwrap();
            [
                (ServiceStats::DEFINITION, IndexKind::Aggregate),
                (EntryByCreated::NAME, IndexKind::Secondary),
            ]
            .map(|(definition, kind)| snapshot.complete_index(definition, kind).is_ok())
        };
        for (change, registers) in [
            (PartitionFeatureChange::EnableVqueuesSkipCompleted, false),
            (PartitionFeatureChange::EnableVqueues, true),
        ] {
            apply_barrier(
                &mut node_ctx,
                &mut processor,
                &mut storage,
                barrier(SemanticRestateVersion::current().clone(), vec![change.id()]),
            )
            .await
            .unwrap();
            if !registers {
                // Nothing asked for: the driver has nothing to do.
                walks.step(&mut tx, usize::MAX).await.unwrap();
                assert_eq!(complete(&storage), [false, false], "{change:?}");
                continue;
            }
            // Asked for: due at once, and the walk then runs to its end.
            for _ in 0..16 {
                walks.ready().await;
                walks.step(&mut tx, usize::MAX).await.unwrap();
                if complete(&storage) == [true, true] {
                    break;
                }
            }
            assert_eq!(complete(&storage), [true, true], "{change:?}");
        }
        assert!(storage.invocation_entry_mismatches().unwrap().is_empty());
    }

    #[restate_core::test]
    async fn reject_unknown_feature_change_id() {
        let env = TestCoreEnv::create_with_single_node(1, 0).await;
        let bifrost = Bifrost::init_in_memory(env.metadata_writer).await;

        let mut storage = open_store().await;
        let mut processor = processor(PersistedFeatures::default());

        let mut node_ctx = NodeContext::new(
            GenerationalNodeId::new(1, 0),
            Configuration::live(),
            PartitionReplicaSetStates::default(),
            RuleBookCacheHandle::detached(),
            bifrost,
            InvokerCapacity::new_unlimited(),
            PartitionLeaderHandlesRegistry::default(),
        );

        let result = apply_barrier(
            &mut node_ctx,
            &mut processor,
            &mut storage,
            barrier(
                SemanticRestateVersion::current().clone(),
                vec![PartitionFeatureChange::EnableVqueues.id(), 9999],
            ),
        )
        .await;

        assert_that!(
            result,
            err(pat!(ProcessorError::UnknownFeatureFlags {
                unknown_ids: eq(vec![9999u16]),
                barrier_reason: eq("testing"),
            }))
        );
        // Nothing should have been persisted — PSF remains at default.
        assert_that!(
            storage.get_state_machine_features().await.unwrap().vqueues,
            eq(false)
        );
    }
}
