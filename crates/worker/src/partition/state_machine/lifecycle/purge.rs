// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use metrics::histogram;
use tracing::trace;

use restate_clock::UniqueTimestamp;
use restate_clock::time::MillisSinceEpoch;
use restate_storage_api::blob_table::WriteBlobTable;
use restate_storage_api::invocation_status_table::{
    CompletedInvocation, CompletedResult, InvocationStatus, ReadInvocationStatusTable,
    ResponseResultRef, WriteInvocationStatusTable,
};
use restate_storage_api::journal_events::WriteJournalEventsTable;
use restate_storage_api::journal_table;
use restate_storage_api::journal_table_v2::{ReadJournalTable, WriteJournalTable};
use restate_storage_api::lock_table::WriteLockTable;
use restate_storage_api::promise_table::WritePromiseTable;
use restate_storage_api::state_table::WriteStateTable;
use restate_storage_api::timer_table::WriteTimerTable;
use restate_storage_api::vqueue_table::{
    EntryContext, EntryOrigin, EntryStatusHeader, ReadVQueueTable, Stage, StoredEntryRef,
    WriteVQueueTable,
};
use restate_types::identifiers::{BaseEntryId, InvocationId, InvocationUuid};
use restate_types::invocation::client::PurgeInvocationResponse;
use restate_types::invocation::{
    InvocationMutationResponseSink, InvocationTargetType, WorkflowHandlerType,
};
use restate_types::vqueues::EntryTargetExt;
use restate_vqueues::VQueue;

use crate::metric_definitions::PARTITION_CLEANER_PURGE_DELAY;
use crate::partition::processor::ProcessorContext;
use crate::partition::state_machine::{Action, CommandHandler, Error, StateMachineApplyContext};

pub struct OnPurgeCommand<'a> {
    pub invocation_id: &'a InvocationId,
    pub response_sink: Option<InvocationMutationResponseSink>,
    /// Whether this purge was proposed by the leader's cleaner. A purge is proposed by the cleaner
    /// if it's self-proposed and has no sink. Admin API uses ingestion client but uses
    /// Dedup::None, so it won't be considered a cleaner purge.
    pub is_cleaner_purge: bool,
}

impl<'ctx, 's: 'ctx, S, P> CommandHandler<&'ctx mut StateMachineApplyContext<'s, S, P>>
    for OnPurgeCommand<'_>
where
    S: WriteJournalTable
        + ReadJournalTable
        + WriteTimerTable
        + ReadInvocationStatusTable
        + ReadVQueueTable
        + WriteVQueueTable
        + WriteLockTable
        + WriteInvocationStatusTable
        + WriteStateTable
        + journal_table::ReadJournalTable
        + journal_table::WriteJournalTable
        + WritePromiseTable
        + WriteJournalEventsTable
        + WriteBlobTable,
    P: ProcessorContext,
{
    async fn apply(self, ctx: &'ctx mut StateMachineApplyContext<'s, S, P>) -> Result<(), Error> {
        let OnPurgeCommand {
            invocation_id,
            response_sink,
            is_cleaner_purge,
        } = self;

        if is_cleaner_purge {
            ctx.action_collector.push(Action::CleanerPurgeApplied);
        }

        match ctx.get_invocation_status(invocation_id).await? {
            InvocationStatus::Completed(completed) => {
                if is_cleaner_purge && let Some(expiry_time) = completed.completion_expiry_time() {
                    histogram!(PARTITION_CLEANER_PURGE_DELAY)
                        .record(MillisSinceEpoch::now().duration_since(expiry_time));
                }

                let CompletedInvocation {
                    ref vqueue_id,
                    ref source,
                    ref limit_key,
                    invocation_target,
                    journal_metadata,
                    pinned_deployment,
                    idempotency_key,
                    response_result,
                    ..
                } = completed;

                // delete the vqueue entry information.
                if let Some(vqueue_id) = vqueue_id {
                    let Some(header) = ctx
                        .storage
                        .get_vqueue_entry_status(&BaseEntryId::from(invocation_id))
                        .await?
                    else {
                        // This is equivalent to InvocationStatus::Free.
                        panic!(
                            "Trying to purge invocation {invocation_id} in {vqueue_id} which does not have a vqueue entry. Cannot proceed!"
                        );
                    };

                    assert!(matches!(header.stage(), Stage::Finished));

                    let at = UniqueTimestamp::from_unix_millis_unchecked(ctx.record_created_at);
                    VQueue::get(
                        vqueue_id,
                        ctx.storage,
                        ctx.processor.vqueues_mut(),
                        ctx.leader.is_some().then_some(ctx.action_collector),
                    )
                    .await?
                    .expect("purging in a non-existent vqueue")
                    .delete(
                        at,
                        &EntryContext {
                            qid: vqueue_id,
                            target: &invocation_target.entry_target_ref(),
                            origin: EntryOrigin::of(source, limit_key),
                        },
                        StoredEntryRef::from_header(&header),
                    );
                }

                let pinned_service_protocol_version = pinned_deployment
                    .as_ref()
                    .map(|pd| pd.service_protocol_version);

                let blob_id = match response_result {
                    ResponseResultRef::Completed(CompletedResult { blob_id, .. }) => Some(blob_id),
                    _ => None,
                };

                ctx.do_free_invocation(invocation_id, blob_id)?;

                // For workflow, we should also clean up the associated state and promises.
                if invocation_target.invocation_target_ty()
                    == InvocationTargetType::Workflow(WorkflowHandlerType::Workflow)
                {
                    let service_id = invocation_target
                        .as_keyed_service_id()
                        .expect("Workflow methods must have keyed service id");

                    ctx.do_clear_all_state(service_id.clone(), invocation_id)?;
                    ctx.do_clear_all_promises(service_id).await?;
                }

                // If journal is not empty, clean it up
                if journal_metadata.length != 0 {
                    ctx.do_drop_journal(
                        invocation_id,
                        journal_metadata.length,
                        pinned_service_protocol_version,
                        InvocationUuid::is_deterministic(
                            &invocation_target,
                            idempotency_key.as_deref(),
                        ),
                    )
                    .await?;
                }
                ctx.reply_to_purge_invocation(response_sink, PurgeInvocationResponse::Ok);
            }
            InvocationStatus::Free => {
                trace!("Received purge command for unknown invocation with id '{invocation_id}'.");
                ctx.reply_to_purge_invocation(response_sink, PurgeInvocationResponse::NotFound);
            }
            _ => {
                trace!(
                    "Ignoring purge command as the invocation '{invocation_id}' is still ongoing."
                );
                ctx.reply_to_purge_invocation(response_sink, PurgeInvocationResponse::NotCompleted);
            }
        };

        Ok(())
    }
}
