// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use ahash::HashSet;

use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
use restate_storage_api::blob_table::{ReadBlobTable, WriteBlobTable};
use restate_storage_api::fsm_table::WriteFsmTable;
use restate_storage_api::inbox_table::WriteInboxTable;
use restate_storage_api::invocation_status_table::{
    InvocationStatus, JournalMetadata, PreFlightInvocationArgument, PreFlightInvocationJournal,
    PreFlightInvocationMetadata, ReadInvocationStatusTable, StatusTimestamps,
    WriteInvocationStatusTable,
};
use restate_storage_api::journal_table_v2::ReadJournalTable;
use restate_storage_api::lock_table::WriteLockTable;
use restate_storage_api::service_status_table::{
    ReadVirtualObjectStatusTable, WriteVirtualObjectStatusTable,
};
use restate_storage_api::timer_table::WriteTimerTable;
use restate_storage_api::vqueue_table::{ReadVQueueTable, WriteVQueueTable};
use restate_storage_api::{journal_table as journal_table_v1, journal_table_v2};
use restate_types::identifiers::{DeploymentId, EntryIndex, InvocationId, WithPartitionKey};
use restate_types::invocation::client::RestartAsNewInvocationResponse;
use restate_types::invocation::{
    InvocationMutationResponseSink, ServiceInvocationSpanContext, Source, SpanRelation,
};
use restate_types::journal_v2;
use restate_types::journal_v2::{CommandMetadata, EntryMetadata, EntryType, NotificationId};
use restate_vqueues::VQueue;

use crate::debug_if_leader;
use crate::partition::processor::*;
use crate::partition::state_machine::{
    Action, CommandHandler, Error, RpcReply, StateMachineApplyContext,
};

pub struct OnRestartAsNewInvocationCommand {
    pub invocation_id: InvocationId,
    pub new_invocation_id: InvocationId,
    pub copy_prefix_up_to_index_included: EntryIndex,
    pub patch_deployment_id: Option<DeploymentId>,
    pub response_sink: Option<InvocationMutationResponseSink>,
    pub span_context: Option<ServiceInvocationSpanContext>,
}

impl<'ctx, 's: 'ctx, S, P> StateMachineApplyContext<'s, S, P> {
    fn reply(
        &'ctx mut self,
        response_sink: Option<InvocationMutationResponseSink>,
        response: RestartAsNewInvocationResponse,
    ) {
        if let Some(InvocationMutationResponseSink::Ingress(sink)) = response_sink {
            debug_if_leader!(
                self.is_leader(),
                "Send restart as new response to request id '{:?}': {:?}",
                sink.request_id,
                response
            );
            self.action_collector.push(Action::ReplyRpc {
                request_id: sink.request_id,
                reply: RpcReply::RestartAsNewInvocation(response),
            })
        }
    }
}

impl<'ctx, 's: 'ctx, S, P> CommandHandler<&'ctx mut StateMachineApplyContext<'s, S, P>>
    for OnRestartAsNewInvocationCommand
where
    S: ReadJournalTable
        + ReadInvocationStatusTable
        + WriteInvocationStatusTable
        + WriteFsmTable
        + ReadVirtualObjectStatusTable
        + WriteVirtualObjectStatusTable
        + WriteTimerTable
        + WriteInboxTable
        + ReadVQueueTable
        + WriteVQueueTable
        + WriteLockTable
        + journal_table_v1::WriteJournalTable
        + journal_table_v2::WriteJournalTable
        + ReadVQueueTable
        + ReadBlobTable
        + WriteBlobTable,
    P: ProcessorContext,
{
    async fn apply(self, ctx: &'ctx mut StateMachineApplyContext<'s, S, P>) -> Result<(), Error> {
        let OnRestartAsNewInvocationCommand {
            invocation_id,
            new_invocation_id,
            copy_prefix_up_to_index_included,
            patch_deployment_id,
            response_sink,
            span_context,
        } = self;
        // Retrieve completed status
        let completed_invocation = match ctx.get_invocation_status(&invocation_id).await? {
            InvocationStatus::Completed(completed_invocation) => completed_invocation,
            InvocationStatus::Free => {
                ctx.reply(response_sink, RestartAsNewInvocationResponse::NotFound);
                return Ok(());
            }
            InvocationStatus::Scheduled(_) | InvocationStatus::Inboxed(_) => {
                ctx.reply(response_sink, RestartAsNewInvocationResponse::NotStarted);
                return Ok(());
            }
            InvocationStatus::Invoked { .. }
            | InvocationStatus::Suspended { .. }
            | InvocationStatus::Paused { .. } => {
                ctx.reply(response_sink, RestartAsNewInvocationResponse::StillRunning);
                return Ok(());
            }
        };

        if copy_prefix_up_to_index_included >= completed_invocation.journal_metadata.length {
            ctx.reply(
                response_sink,
                RestartAsNewInvocationResponse::JournalIndexOutOfRange,
            );
            return Ok(());
        }

        // -- NOTE: This command assumes few checks have been already executed
        //     in the respective RPC handler. Please check that out before reading this through.

        // Action plan
        // - Copy over the journal prefix we're interested into
        // - Prep a new PreFlightInvocationStatus, applying new pinned deployment and keep journal info
        // - Pass it over to the on_pre_flight_invocation function, which deals with the rest

        // --- Let's start copying the journal
        let mut new_journal_index = 0;
        let mut new_journal_commands = 0;
        let mut missing_completions = HashSet::default();
        // Scan up to the index we want to copy (included)
        for i in 0..(copy_prefix_up_to_index_included + 1) {
            let Some(entry) =
                ReadJournalTable::get_journal_entry(ctx.storage, invocation_id, i).await?
            else {
                break;
            };

            if let Some(leader) = ctx.leader.as_deref_mut() {
                leader.record_journal_entry_usage(
                    new_invocation_id.partition_key(),
                    &completed_invocation.invocation_target,
                    entry.ty().prometheus_label(),
                    entry.content_len(),
                );
            }

            match entry.ty() {
                EntryType::Command(_) => {
                    // If it's a command, figure out the completion ids and add them to the list of missing completions.
                    // The clone is cheap: the content is ref-counted `Bytes` (empty if stored in a blob).
                    let cmd = ctx
                        .storage
                        .hydrate_journal_entry(entry.clone())?
                        .decode::<ServiceProtocolV4Codec, journal_v2::Command>()?;
                    let related_completion_ids = cmd.related_completion_ids();
                    for completion_id in &related_completion_ids {
                        missing_completions.insert(*completion_id);
                    }
                    new_journal_commands += 1;

                    // Now copy to the new journal
                    journal_table_v2::WriteJournalTable::copy_journal_entry(
                        ctx.storage,
                        &new_invocation_id,
                        new_journal_index,
                        entry,
                        &related_completion_ids,
                    )?;
                }
                EntryType::Notification(_) => {
                    let id = entry.notification_id().expect("storage corruption");
                    // If it's a completion, remove it from the list of missing completions
                    if let NotificationId::CompletionId(completion_id) = id {
                        missing_completions.remove(&completion_id);
                    }

                    // Now copy to the new journal
                    journal_table_v2::WriteJournalTable::copy_journal_entry(
                        ctx.storage,
                        &new_invocation_id,
                        new_journal_index,
                        entry,
                        &[],
                    )?;
                }
            }

            // Increment journal index
            new_journal_index += 1;
        }

        // At this point, we need to continue iterating the journal
        // until we retrieve all the missing completions
        for i in
            (copy_prefix_up_to_index_included + 1)..completed_invocation.journal_metadata.length
        {
            if let Some(entry) =
                ReadJournalTable::get_journal_entry(ctx.storage, invocation_id, i).await?
                && let Some(NotificationId::CompletionId(completion_id)) = entry.notification_id()
                && missing_completions.remove(&completion_id)
            {
                if let Some(leader) = ctx.leader.as_deref_mut() {
                    leader.record_journal_entry_usage(
                        new_invocation_id.partition_key(),
                        &completed_invocation.invocation_target,
                        entry.ty().prometheus_label(),
                        entry.content_len(),
                    );
                }
                // Copy over this notification
                journal_table_v2::WriteJournalTable::copy_journal_entry(
                    ctx.storage,
                    &new_invocation_id,
                    new_journal_index,
                    entry,
                    &[],
                )?;

                // Increment journal index
                new_journal_index += 1;
            }
            if missing_completions.is_empty() {
                // We're good
                break;
            }
        }

        // --- Journal copied, let's roll

        // All the protocol version invariants should have been checked already by the RPC handler
        // so we just apply the new deployment here.
        let mut pinned_deployment = completed_invocation.pinned_deployment;
        if let Some(new_deployment_id) = patch_deployment_id
            && let Some(pinned_deployment) = &mut pinned_deployment
        {
            pinned_deployment.deployment_id = new_deployment_id;
        }

        // The span context is created by the leader when proposing the command. Commands proposed
        // by older leaders don't carry it, so we start a new trace linked to the original
        // invocation, which only depends on replicated state.
        let span_context = span_context.unwrap_or_else(|| {
            ServiceInvocationSpanContext::start(
                &new_invocation_id,
                SpanRelation::Linked(
                    completed_invocation
                        .journal_metadata
                        .span_context
                        .span_context()
                        .clone(),
                ),
            )
        });

        // Let's prep the PreFlightInvocationMetadata
        //
        // If the old invocation was already vqueue-enabled, we carry down the same vqueue id.
        // if not and we are now in vqueue-enabled mode, we assign a vqueue id to it.
        let qid = completed_invocation.vqueue_id.or_else(|| {
            ctx.processor
                .fsm()
                .features()
                .is_vqueues_enabled()
                .then_some(VQueue::infer_vqueue_id_from_invocation(
                    new_invocation_id.partition_key(),
                    &completed_invocation.invocation_target,
                    &completed_invocation.limit_key,
                ))
        });

        let random_seed = if copy_prefix_up_to_index_included > 0 {
            // We're restarting from prefix, we must retain the same random seed to ensure that decisions in the prefix that depend on the random seed are replayable (does not cause non-determinism problems).
            completed_invocation.random_seed
        } else {
            if ctx
                .processor
                .fsm()
                .features()
                .is_unique_random_seeds_enabled()
            {
                // Generate a new random seed for an invocation restarting from beginning
                Some(
                    new_invocation_id
                        .to_random_seed_with_wal_record_time(ctx.record_created_at.as_u64()),
                )
            } else {
                // We need to preserve old behavior of copying the random seed anyway
                completed_invocation.random_seed
            }
        };

        let pre_flight_invocation_metadata = PreFlightInvocationMetadata {
            timestamps: StatusTimestamps::init(ctx.record_created_at),
            invocation_target: completed_invocation.invocation_target,
            created_using_restate_version: completed_invocation.created_using_restate_version,
            input: PreFlightInvocationArgument::Journal(PreFlightInvocationJournal {
                journal_metadata: JournalMetadata::new(
                    new_journal_index,
                    new_journal_commands,
                    span_context,
                ),
                pinned_deployment,
            }),
            source: Source::RestartAsNew(invocation_id),
            vqueue_id: qid,
            limit_key: completed_invocation.limit_key,
            deployment_tag: completed_invocation.deployment_tag,
            tag_fallback: completed_invocation.tag_fallback,
            completion_retention_duration: completed_invocation.completion_retention_duration,
            journal_retention_duration: completed_invocation.journal_retention_duration,
            random_seed,
            // The new invocation is created by the record being applied
            creation_seq: Some(ctx.record_lsn.into()),

            // We don't set those
            idempotency_key: None,
            execution_time: None,
            response_sinks: Default::default(),
        };

        // --- Invocation metadata ready, now go through the usual flow
        ctx.on_pre_flight_invocation(&new_invocation_id, pre_flight_invocation_metadata, None)
            .await?;

        // --- Reply all good
        ctx.reply(
            response_sink,
            RestartAsNewInvocationResponse::Ok { new_invocation_id },
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use bytes::Bytes;
    use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};

    use futures::StreamExt;
    use restate_memory::{LendableMemoryPool, LocalMemoryPool};
    use restate_worker_api::invoker::invocation_reader::{
        InvocationReader, InvocationReaderTransaction, JournalEntry, JournalKind,
    };

    use crate::partition::invoker_storage_reader::InvokerStorageReader;
    use crate::partition::state_machine::lifecycle::manual_resume::resolve_pinned_deployment;
    use crate::partition::state_machine::tests::{TestEnv, fixtures, matchers};
    use googletest::prelude::*;
    use restate_storage_api::blob_table::RawParts;
    use restate_storage_api::invocation_status_table::{
        InFlightInvocationMetadata, InvocationStatusDiscriminants, ReadInvocationStatusTable,
    };
    use restate_storage_api::vqueue_table::{EntryStatusHeader, ReadVQueueTable, Stage};
    use restate_types::identifiers::{
        BaseEntryId, DeploymentId, InvocationId, InvocationUuid, PartitionProcessorRpcRequestId,
        WithPartitionKey,
    };
    use restate_types::invocation::client::PatchDeploymentId;
    use restate_types::invocation::client::RestartAsNewInvocationResponse;
    use restate_types::invocation::{
        IngressInvocationResponseSink, InvocationTarget, InvocationTermination,
        NotifySignalRequest, RestartAsNewInvocationRequest, ServiceInvocation, TerminationFlavor,
    };
    use restate_types::journal_v2::{
        CommandType, CompletionType, NotificationType, OutputCommand, OutputResult, Signal,
        SignalId, SignalResult, SleepCommand,
    };
    use restate_types::partitions::{PartitionFeatureChange, PersistedFeatures};
    use restate_types::schema::deployment::test_util::MockDeploymentMetadataRegistry;
    use restate_types::schema::deployment::{Deployment, TagFallback};
    use restate_types::service_protocol::ServiceProtocolVersion;
    use restate_types::time::MillisSinceEpoch;
    use restate_util_string::{ReString, ToReString};
    use restate_wal_protocol::timer::TimerKeyValue;
    use restate_wal_protocol::v2::{Command, commands};
    use std::time::Duration;

    #[restate_core::test]
    async fn restart_missing_journal() {
        let mut test_env = TestEnv::create().await;

        // Start and complete an invocation with only the input entry
        let invocation_target = InvocationTarget::mock_virtual_object();
        let original_invocation_id = InvocationId::generate(&invocation_target, None);
        let _ = test_env
            .apply_multiple([
                commands::InvokeCommand::test_envelope(ServiceInvocation {
                    invocation_id: original_invocation_id,
                    invocation_target: invocation_target.clone(),
                    completion_retention_duration: Duration::from_secs(120),
                    journal_retention_duration: Duration::ZERO,
                    ..ServiceInvocation::mock()
                }),
                fixtures::pinned_deployment(original_invocation_id, ServiceProtocolVersion::V6),
                fixtures::invoker_entry_effect(
                    original_invocation_id,
                    OutputCommand {
                        result: OutputResult::Success(Default::default()),
                        name: Default::default(),
                    },
                ),
                fixtures::invoker_end_effect(original_invocation_id),
            ])
            .await;

        // Sanity check, journal should not be available
        assert_that!(
            test_env
                .storage
                .get_invocation_status(&original_invocation_id)
                .await
                .unwrap(),
            all!(
                matchers::storage::is_variant(InvocationStatusDiscriminants::Completed),
                matchers::storage::has_journal_length(0),
                matchers::storage::has_commands(0)
            )
        );

        // Restart as new with copy_prefix_up_to_index_included = 0
        let new_id = InvocationId::mock_generate(&InvocationTarget::mock_virtual_object());
        let request_id = PartitionProcessorRpcRequestId::new();
        let actions = test_env
            .apply(commands::RestartAsNewInvocationCommand::test_envelope(
                RestartAsNewInvocationRequest {
                    invocation_id: original_invocation_id,
                    new_invocation_id: new_id,
                    copy_prefix_up_to_index_included: 0,
                    patch_deployment_id: None,
                    response_sink: Some(InvocationMutationResponseSink::Ingress(
                        IngressInvocationResponseSink { request_id },
                    )),
                    span_context: None,
                },
            ))
            .await;

        // Didn't happen, because previous invocation was not retained!
        assert_that!(
            actions,
            all!(contains(pat!(Action::ReplyRpc {
                request_id: eq(request_id),
                reply: pat!(RpcReply::RestartAsNewInvocation(eq(
                    RestartAsNewInvocationResponse::JournalIndexOutOfRange
                )))
            })))
        );

        test_env.shutdown().await;
    }

    #[restate_core::test]
    async fn restart_killed_invocation() {
        // This works only when using journal table v2 as default!
        // The corner case with journal table v1 is handled by the rpc handler instead.
        let mut test_env = TestEnv::create_with_features(PersistedFeatures::from_iter([
            PartitionFeatureChange::EnableJournalV2,
        ]))
        .await;

        // Start invocation, then kill it
        let invocation_target = InvocationTarget::mock_virtual_object();
        let original_invocation_id = InvocationId::generate(&invocation_target, None);
        let _ = test_env
            .apply_multiple([
                commands::InvokeCommand::test_envelope(ServiceInvocation {
                    invocation_id: original_invocation_id,
                    invocation_target: invocation_target.clone(),
                    completion_retention_duration: Duration::from_secs(120),
                    journal_retention_duration: Duration::from_secs(120),
                    ..ServiceInvocation::mock()
                }),
                commands::TerminateInvocationCommand::test_envelope(InvocationTermination {
                    invocation_id: original_invocation_id,
                    flavor: TerminationFlavor::Kill,
                    response_sink: None,
                }),
            ])
            .await;

        // Restart as new with copy_prefix_up_to_index_included = 0
        let new_id = InvocationId::mock_generate(&invocation_target);
        let request_id = PartitionProcessorRpcRequestId::new();
        let actions = test_env
            .apply(commands::RestartAsNewInvocationCommand::test_envelope(
                RestartAsNewInvocationRequest {
                    invocation_id: original_invocation_id,
                    new_invocation_id: new_id,
                    copy_prefix_up_to_index_included: 0,
                    patch_deployment_id: None,
                    response_sink: Some(InvocationMutationResponseSink::Ingress(
                        IngressInvocationResponseSink { request_id },
                    )),
                    span_context: None,
                },
            ))
            .await;

        // We should invoke the new invocation and send OK back
        assert_that!(
            actions,
            contains(pat!(Action::ReplyRpc {
                request_id: eq(request_id),
                reply: pat!(RpcReply::RestartAsNewInvocation(eq(
                    RestartAsNewInvocationResponse::Ok {
                        new_invocation_id: new_id
                    }
                )))
            }))
        );

        assert_that!(
            test_env
                .storage
                .get_invocation_status(&new_id)
                .await
                .unwrap(),
            all!(
                matchers::storage::is_variant(InvocationStatusDiscriminants::Invoked),
                matchers::storage::has_journal_length(1),
                matchers::storage::has_commands(1)
            )
        );

        test_env.shutdown().await;
    }

    #[restate_core::test]
    async fn restart_copy_input_only() {
        let mut test_env = TestEnv::create().await;
        test_env.enable_feature(PartitionFeatureChange::EnableDeploymentTags);
        let deployment_tag = Some(ReString::from_static("rc"));

        // Start and complete an invocation with only the input entry
        let invocation_target = InvocationTarget::mock_virtual_object();
        let original_invocation_id = InvocationId::generate(&invocation_target, None);
        let _ = test_env
            .apply_multiple([
                commands::InvokeCommand::test_envelope(ServiceInvocation {
                    invocation_id: original_invocation_id,
                    invocation_target: invocation_target.clone(),
                    completion_retention_duration: Duration::from_secs(120),
                    journal_retention_duration: Duration::from_secs(120),
                    deployment_tag: deployment_tag.clone(),
                    ..ServiceInvocation::mock()
                }),
                fixtures::pinned_deployment(original_invocation_id, ServiceProtocolVersion::V6),
                fixtures::invoker_entry_effect(
                    original_invocation_id,
                    OutputCommand {
                        result: OutputResult::Success(Default::default()),
                        name: Default::default(),
                    },
                ),
                fixtures::invoker_end_effect(original_invocation_id),
            ])
            .await;

        // Restart as new with copy_prefix_up_to_index_included = 0
        let new_id = InvocationId::mock_generate(&invocation_target);
        let request_id = PartitionProcessorRpcRequestId::new();
        // Span context created by the leader, which must be stored as is
        let span_context = ServiceInvocationSpanContext::start(
            &new_id,
            SpanRelation::parent(SpanContext::new(
                TraceId::from(1),
                SpanId::from(2),
                TraceFlags::SAMPLED,
                false,
                TraceState::default(),
            )),
        );
        let actions = test_env
            .apply(commands::RestartAsNewInvocationCommand::test_envelope(
                RestartAsNewInvocationRequest {
                    invocation_id: original_invocation_id,
                    new_invocation_id: new_id,
                    copy_prefix_up_to_index_included: 0,
                    patch_deployment_id: None,
                    response_sink: Some(InvocationMutationResponseSink::Ingress(
                        IngressInvocationResponseSink { request_id },
                    )),
                    span_context: Some(span_context.clone()),
                },
            ))
            .await;

        // We should invoke the new invocation and send OK back
        assert_that!(
            actions,
            contains(pat!(Action::ReplyRpc {
                request_id: eq(request_id),
                reply: pat!(RpcReply::RestartAsNewInvocation(eq(
                    RestartAsNewInvocationResponse::Ok {
                        new_invocation_id: new_id
                    }
                )))
            }))
        );

        let new_status = test_env
            .storage
            .get_invocation_status(&new_id)
            .await
            .unwrap();
        assert_that!(
            new_status,
            all!(
                matchers::storage::is_variant(InvocationStatusDiscriminants::Invoked),
                matchers::storage::has_journal_length(1),
                matchers::storage::has_commands(1)
            )
        );
        assert_eq!(
            new_status.get_journal_metadata().unwrap().span_context,
            span_context
        );
        // The new invocation keeps the deployment tag of the original one, a call. Like it, it
        // falls back to the routes without a tag where the tag doesn't route its service, also
        // when resumed on the latest deployment.
        let metadata = new_status.get_invocation_metadata().unwrap();
        assert_eq!(metadata.deployment_tag, deployment_tag);
        assert_eq!(metadata.tag_fallback, TagFallback::DefaultIfMissing);
        let untagged = Deployment::mock();
        let mut schemas = MockDeploymentMetadataRegistry::default();
        schemas.mock_deployment(untagged.clone());
        schemas.mock_latest_service(invocation_target.service_name(), untagged.id);
        assert_eq!(
            resolve_pinned_deployment(
                Some(&PatchDeploymentId::PinToLatest),
                None,
                metadata,
                Some(&schemas),
            ),
            Ok(Some(untagged.id))
        );

        test_env.shutdown().await;
    }

    #[restate_core::test]
    async fn restart_for_virtual_object_gets_inboxed() {
        let mut test_env = TestEnv::create().await;

        let invocation_target = InvocationTarget::mock_virtual_object();

        // Mock the first invocation for the same target that we will restart
        let original_invocation_id = InvocationId::generate(&invocation_target, None);
        let _ = test_env
            .apply_multiple([
                commands::InvokeCommand::test_envelope(ServiceInvocation {
                    invocation_id: original_invocation_id,
                    invocation_target: invocation_target.clone(),
                    completion_retention_duration: Duration::from_secs(120),
                    journal_retention_duration: Duration::from_secs(120),
                    ..ServiceInvocation::mock()
                }),
                fixtures::pinned_deployment(original_invocation_id, ServiceProtocolVersion::V6),
                fixtures::invoker_entry_effect(
                    original_invocation_id,
                    OutputCommand {
                        result: OutputResult::Success(Default::default()),
                        name: Default::default(),
                    },
                ),
                fixtures::invoker_end_effect(original_invocation_id),
            ])
            .await;

        // Now before restarting the invocation, lock the VO
        let locker_id = fixtures::mock_start_invocation_with_invocation_target(
            &mut test_env,
            invocation_target.clone(),
        )
        .await;

        // Now restart original into a new invocation while VO is locked by locker_id
        let new_id = InvocationId::mock_generate(&invocation_target);
        let _ = test_env
            .apply(commands::RestartAsNewInvocationCommand::test_envelope(
                RestartAsNewInvocationRequest {
                    invocation_id: original_invocation_id,
                    new_invocation_id: new_id,
                    copy_prefix_up_to_index_included: 0,
                    patch_deployment_id: None,
                    response_sink: None,
                    span_context: None,
                },
            ))
            .await;

        // New invocation should be inboxed due to VO lock
        assert_that!(
            test_env
                .storage
                .get_invocation_status(&new_id)
                .await
                .unwrap(),
            matchers::storage::is_variant(InvocationStatusDiscriminants::Inboxed)
        );

        // Keep the locker alive to ensure it's indeed running
        assert_that!(
            test_env
                .storage
                .get_invocation_status(&locker_id)
                .await
                .unwrap(),
            matchers::storage::is_variant(InvocationStatusDiscriminants::Invoked)
        );

        test_env.shutdown().await;
    }

    #[restate_core::test]
    async fn restart_copies_journal_prefix() {
        let mut test_env = TestEnv::create().await;

        let invocation_target = InvocationTarget::mock_service();
        let original_invocation_id = InvocationId::generate(&invocation_target, None);

        // Build journal: input(0 already) + command(1) + signal() + completion(2)
        let wake_up_time = MillisSinceEpoch::now();
        let completion_id = 1u32;
        let _ = test_env
            .apply_multiple([
                commands::InvokeCommand::test_envelope(ServiceInvocation {
                    invocation_id: original_invocation_id,
                    invocation_target: invocation_target.clone(),
                    completion_retention_duration: Duration::from_secs(120),
                    journal_retention_duration: Duration::from_secs(120),
                    ..ServiceInvocation::mock()
                }),
                fixtures::pinned_deployment(original_invocation_id, ServiceProtocolVersion::V6),
                fixtures::invoker_entry_effect(
                    original_invocation_id,
                    SleepCommand {
                        wake_up_time,
                        name: Default::default(),
                        completion_id,
                    },
                ),
                commands::NotifySignalCommand::test_envelope(NotifySignalRequest {
                    invocation_id: original_invocation_id,
                    signal: Signal::new(
                        SignalId::for_index(1),
                        SignalResult::Success(Default::default()),
                    ),
                }),
                fixtures::invoker_entry_effect(
                    original_invocation_id,
                    SleepCommand {
                        wake_up_time,
                        name: Default::default(),
                        completion_id: completion_id + 1,
                    },
                ),
                commands::TimerCommand::test_envelope(TimerKeyValue::complete_journal_entry(
                    wake_up_time,
                    original_invocation_id,
                    completion_id,
                )),
                fixtures::invoker_entry_effect(
                    original_invocation_id,
                    OutputCommand {
                        result: OutputResult::Success(Default::default()),
                        name: Default::default(),
                    },
                ),
                fixtures::invoker_end_effect(original_invocation_id),
            ])
            .await;

        // Capture original random seed to compare later
        let original_status = test_env
            .storage
            .get_invocation_status(&original_invocation_id)
            .await
            .unwrap()
            .try_as_completed()
            .unwrap();

        // Restart with copy_prefix_up_to_index_included = 1 and patch pinned deployment
        let new_invocation_id = InvocationId::from_parts(
            original_invocation_id.partition_key(),
            InvocationUuid::generate(&original_status.invocation_target, None),
        );
        let new_deployment_id = DeploymentId::new();
        let _ = test_env
            .apply(commands::RestartAsNewInvocationCommand::test_envelope(
                RestartAsNewInvocationRequest {
                    invocation_id: original_invocation_id,
                    new_invocation_id,
                    copy_prefix_up_to_index_included: 2,
                    patch_deployment_id: Some(new_deployment_id),
                    response_sink: None,
                    span_context: None,
                },
            ))
            .await;

        // Verify state of the new invocation
        assert_that!(
            test_env
                .storage
                .get_invocation_status(&new_invocation_id)
                .await
                .unwrap(),
            all!(
                matchers::storage::is_variant(InvocationStatusDiscriminants::Invoked),
                matchers::storage::has_journal_length(4),
                matchers::storage::has_commands(2),
                matchers::storage::pinned_deployment_id_eq(new_deployment_id),
                matchers::storage::in_flight_metadata(pat!(InFlightInvocationMetadata {
                    random_seed: eq(original_status.random_seed),
                    source: eq(Source::RestartAsNew(original_invocation_id))
                }))
            )
        );

        test_env
            .verify_journal_components(
                new_invocation_id,
                [
                    CommandType::Input.into(),
                    CommandType::Sleep.into(),
                    NotificationType::Signal.into(),
                    CompletionType::Sleep.into(),
                ],
            )
            .await;

        test_env.shutdown().await;
    }

    /// An entry storing its content in a blob is copied as is, the new journal shares the blob
    /// (its ref count is incremented). The invoker replays it with the content read back from the
    /// blob.
    ///
    /// The Output entry is used here because the completed status shares its blob too. It's never
    /// copied in practice: it marks the end of the invocation, so the restart-as-new RPC rejects
    /// prefixes including it. This tests the copying of blob-backed entries in general.
    #[restate_core::test]
    async fn restart_shares_content_blob() {
        let mut test_env = TestEnv::create_with_features(PersistedFeatures::from_iter([
            PartitionFeatureChange::EnableJournalV2,
            PartitionFeatureChange::EnableVqueues,
            PartitionFeatureChange::EnableInvocationStatusOutputBlob,
        ]))
        .await;

        let invocation_target = InvocationTarget::mock_service();
        let original_invocation_id = InvocationId::generate(&invocation_target, None);
        let output = OutputCommand {
            // Large enough to be stored in a blob
            result: OutputResult::Success(Bytes::from(vec![b'a'; 1024])),
            name: "my-output".into(),
        };
        let _ = test_env
            .apply(commands::InvokeCommand::test_envelope(ServiceInvocation {
                invocation_id: original_invocation_id,
                invocation_target: invocation_target.clone(),
                completion_retention_duration: Duration::from_secs(120),
                journal_retention_duration: Duration::from_secs(120),
                ..ServiceInvocation::mock()
            }))
            .await;
        test_env.run_invocation(original_invocation_id).await;
        test_env
            .apply_multiple([
                fixtures::pinned_deployment(original_invocation_id, ServiceProtocolVersion::V6),
                fixtures::invoker_entry_effect(original_invocation_id, output.clone()),
            ])
            .await;
        let original_output = journal_table_v2::ReadJournalTable::get_journal_entry(
            &mut test_env.storage,
            original_invocation_id,
            1,
        )
        .await
        .unwrap()
        .expect("output entry");
        let blob_id = original_output
            .content_blob()
            .expect("blob-backed output")
            .id;

        let new_invocation_id = InvocationId::from_parts(
            original_invocation_id.partition_key(),
            InvocationUuid::generate(&invocation_target, None),
        );
        let _ = test_env
            .apply(commands::RestartAsNewInvocationCommand::test_envelope(
                RestartAsNewInvocationRequest {
                    invocation_id: original_invocation_id,
                    new_invocation_id,
                    copy_prefix_up_to_index_included: 1,
                    patch_deployment_id: None,
                    response_sink: None,
                    span_context: None,
                },
            ))
            .await;

        let copied_output = journal_table_v2::ReadJournalTable::get_journal_entry(
            &mut test_env.storage,
            new_invocation_id,
            1,
        )
        .await
        .unwrap()
        .expect("copied output entry");
        assert_eq!(copied_output, original_output);
        // Referenced by the original status and journal, and the new journal
        let (_, ref_count, _) = test_env
            .storage
            .get_blob::<RawParts>(blob_id)
            .await
            .unwrap()
            .expect("output blob");
        assert_eq!(ref_count, 3);

        // The invoker reads the entry with its result, through both its read paths
        let executor = test_env
            .storage
            .partition_db()
            .rocksdb()
            .executor()
            .low_pri()
            .clone();
        let mut reader = InvokerStorageReader::new(test_env.storage.clone(), executor);
        let mut budget = LocalMemoryPool::unlimited();
        let (entry, lease) = reader
            .read_journal_entry_budgeted(&new_invocation_id, 1, JournalKind::V2, &mut budget)
            .await
            .unwrap()
            .expect("output entry");
        let JournalEntry::JournalV2(entry) = entry else {
            panic!("expected a v2 entry");
        };
        assert_eq!(
            entry
                .decode::<ServiceProtocolV4Codec, OutputCommand>()
                .unwrap(),
            output
        );
        // The lease covers the blob payload too
        assert!(lease.size() > entry.inner.serialized_length());

        let mut budget = LendableMemoryPool::new(budget);
        let txn = reader.transaction().unwrap();
        let replayed: Vec<_> = txn
            .read_journal_budgeted(&new_invocation_id, 2, JournalKind::V2, budget.claim().await)
            .unwrap()
            .map(|entry| match entry.unwrap().0 {
                JournalEntry::JournalV2(entry) => entry,
                _ => panic!("expected a v2 entry"),
            })
            .collect()
            .await;
        assert_eq!(
            replayed[1]
                .decode::<ServiceProtocolV4Codec, OutputCommand>()
                .unwrap(),
            output
        );
        drop(txn);

        test_env.shutdown().await;
    }

    #[restate_core::test]
    async fn restart_propagates_pinned_deployment_to_vqueue_entry() {
        let mut test_env = TestEnv::create_with_features(PersistedFeatures::from_iter([
            PartitionFeatureChange::EnableJournalV2,
        ]))
        .await;

        let invocation_target = InvocationTarget::mock_service();
        let original_invocation_id = InvocationId::generate(&invocation_target, None);
        let _ = test_env
            .apply_multiple([
                commands::InvokeCommand::test_envelope(ServiceInvocation {
                    invocation_id: original_invocation_id,
                    invocation_target: invocation_target.clone(),
                    completion_retention_duration: Duration::from_secs(120),
                    journal_retention_duration: Duration::from_secs(120),
                    ..ServiceInvocation::mock()
                }),
                fixtures::pinned_deployment(original_invocation_id, ServiceProtocolVersion::V6),
                fixtures::invoker_entry_effect(
                    original_invocation_id,
                    OutputCommand {
                        result: OutputResult::Success(Default::default()),
                        name: Default::default(),
                    },
                ),
                fixtures::invoker_end_effect(original_invocation_id),
            ])
            .await;

        test_env.set_enabled_features(PersistedFeatures::from_iter([
            PartitionFeatureChange::EnableJournalV2,
            PartitionFeatureChange::EnableVqueues,
        ]));

        let new_invocation_id = InvocationId::from_parts(
            original_invocation_id.partition_key(),
            InvocationUuid::generate(&invocation_target, None),
        );
        let new_deployment_id = DeploymentId::new();
        let _ = test_env
            .apply(commands::RestartAsNewInvocationCommand::test_envelope(
                RestartAsNewInvocationRequest {
                    invocation_id: original_invocation_id,
                    new_invocation_id,
                    copy_prefix_up_to_index_included: 0,
                    patch_deployment_id: Some(new_deployment_id),
                    response_sink: None,
                    span_context: None,
                },
            ))
            .await;

        let InvocationStatus::Inboxed(inboxed) = test_env
            .storage
            .get_invocation_status(&new_invocation_id)
            .await
            .unwrap()
        else {
            panic!("restarted invocation must be inboxed");
        };
        let vqueue_id = inboxed
            .metadata
            .vqueue_id
            .expect("restarted invocation must have a vqueue id");
        assert_eq!(
            inboxed
                .metadata
                .input
                .pinned_deployment()
                .map(|pinned| pinned.deployment_id),
            Some(new_deployment_id)
        );

        let entry_status = {
            let transaction = test_env.storage.transaction();
            transaction
                .get_vqueue_entry_status(&BaseEntryId::from(new_invocation_id))
                .await
                .unwrap()
                .expect("restarted invocation must have a vqueue entry")
        };
        assert_eq!(entry_status.vqueue_id(), &vqueue_id);
        assert_eq!(entry_status.stage(), Stage::Inbox);
        assert_eq!(
            entry_status.metadata().deployment,
            Some(new_deployment_id.to_restring())
        );

        test_env.shutdown().await;
    }

    #[restate_core::test]
    async fn restart_index_out_of_range_non_empty_journal() {
        let mut test_env = TestEnv::create().await;

        // Start and complete an invocation with the journal retained
        let invocation_target = InvocationTarget::mock_virtual_object();
        let original_invocation_id = InvocationId::generate(&invocation_target, None);
        let _ = test_env
            .apply_multiple([
                commands::InvokeCommand::test_envelope(ServiceInvocation {
                    invocation_id: original_invocation_id,
                    invocation_target: invocation_target.clone(),
                    completion_retention_duration: Duration::from_secs(120),
                    journal_retention_duration: Duration::from_secs(120),
                    ..ServiceInvocation::mock()
                }),
                fixtures::pinned_deployment(original_invocation_id, ServiceProtocolVersion::V6),
                // Complete with an output so the journal has at least input+output
                fixtures::invoker_entry_effect(
                    original_invocation_id,
                    OutputCommand {
                        result: OutputResult::Success(Default::default()),
                        name: Default::default(),
                    },
                ),
                fixtures::invoker_end_effect(original_invocation_id),
            ])
            .await;

        // Fetch completed status to get the exact journal length
        let original_status = test_env
            .storage
            .get_invocation_status(&original_invocation_id)
            .await
            .unwrap()
            .try_as_completed()
            .unwrap();
        let len = original_status.journal_metadata.length;
        assert!(len > 0, "expected non-empty journal for this test");

        // Using copy_prefix equal to the length must be out of range
        let new_invocation_id = InvocationId::mock_generate(&invocation_target);
        let request_id = PartitionProcessorRpcRequestId::new();
        let actions = test_env
            .apply(commands::RestartAsNewInvocationCommand::test_envelope(
                RestartAsNewInvocationRequest {
                    invocation_id: original_invocation_id,
                    new_invocation_id,
                    copy_prefix_up_to_index_included: len,
                    patch_deployment_id: None,
                    response_sink: Some(InvocationMutationResponseSink::Ingress(
                        IngressInvocationResponseSink { request_id },
                    )),
                    span_context: None,
                },
            ))
            .await;

        assert_that!(
            actions,
            contains(pat!(Action::ReplyRpc {
                request_id: eq(request_id),
                reply: pat!(RpcReply::RestartAsNewInvocation(eq(
                    RestartAsNewInvocationResponse::JournalIndexOutOfRange
                )))
            }))
        );

        test_env.shutdown().await;
    }
}
