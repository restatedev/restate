// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Ends an invocation of the family with its output. A copy, for one case, of the durable
//! execution `EndInvocationCommand`: here the output is always given, as the handler never
//! journals an output entry.
//!
//! The runtime appends that Output entry itself (after the Input) whenever the journal is kept:
//! that is where the output shows, as in the durable family. With the output blob feature the
//! completed status shares the entry's content blob, if the result is large enough to have one,
//! and the entry is appended also when only the status is kept. Otherwise the status inlines the
//! result.

use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
use restate_storage_api::blob_table::WriteBlobTable;
use restate_storage_api::explicit_recovery_table::WriteExplicitRecoveryTable;
use restate_storage_api::fsm_table::WriteFsmTable;
use restate_storage_api::inbox_table::WriteInboxTable;
use restate_storage_api::invocation_status_table::{
    CompletedInvocation, CompletedResult, CompletionStatus, InFlightInvocationMetadata,
    JournalRetentionPolicy, ReadInvocationStatusTable, ResponseResultRef,
    WriteInvocationStatusTable,
};
use restate_storage_api::journal_events::WriteJournalEventsTable;
use restate_storage_api::journal_table;
use restate_storage_api::journal_table_v2;
use restate_storage_api::lock_table::WriteLockTable;
use restate_storage_api::outbox_table::WriteOutboxTable;
use restate_storage_api::service_status_table::WriteVirtualObjectStatusTable;
use restate_storage_api::state_table::{ReadStateTable, WriteStateTable};
use restate_storage_api::timer_table::WriteTimerTable;
use restate_storage_api::vqueue_table;
use restate_storage_api::vqueue_table::{EntryOrigin, ReadVQueueTable, WriteVQueueTable};
use restate_types::errors::codes;
use restate_types::identifiers::{BaseEntryId, InvocationId};
use restate_types::invocation::{ResponseResult, TerminationFlavor};
use restate_types::journal_v2::{self, OutputCommand};
use restate_types::storage::{StoredRawEntry, StoredRawEntryHeader};
use restate_types::vqueues::EntryTargetExt;
use restate_vqueues::VQueue;

use restate_worker_api::processor::PartitionFeatures;

use crate::partition::processor::{FsmAccess, ProcessorContext};
use crate::partition::state_machine::{Error, StateMachineApplyContext};

pub(crate) async fn end_invocation<S, P>(
    ctx: &mut StateMachineApplyContext<'_, S, P>,
    invocation_id: InvocationId,
    mut invocation_metadata: InFlightInvocationMetadata,
    flavor: Option<TerminationFlavor>,
    response_result: ResponseResult,
) -> Result<(), Error>
where
    S: WriteBlobTable
        + WriteExplicitRecoveryTable
        + WriteFsmTable
        + WriteInboxTable
        + ReadInvocationStatusTable
        + WriteInvocationStatusTable
        + WriteJournalEventsTable
        + journal_table::ReadJournalTable
        + journal_table::WriteJournalTable
        + journal_table_v2::ReadJournalTable
        + journal_table_v2::WriteJournalTable
        + WriteLockTable
        + WriteOutboxTable
        + WriteVirtualObjectStatusTable
        + ReadStateTable
        + WriteStateTable
        + WriteTimerTable
        + ReadVQueueTable
        + WriteVQueueTable,
    P: ProcessorContext,
{
    let invocation_target = invocation_metadata.invocation_target.clone();
    let completion_retention = invocation_metadata.completion_retention_duration;
    let journal_retention = invocation_metadata.journal_retention_duration;
    let vqueue_id = invocation_metadata.vqueue_id.clone();
    let (source, limit_key) = (
        invocation_metadata.source.clone(),
        invocation_metadata.limit_key.clone(),
    );
    let finished_at = ctx.vqueue_finished_at(&invocation_metadata.timestamps);

    let mut end_status = match &response_result {
        ResponseResult::Success(_) => vqueue_table::Status::Succeeded,
        ResponseResult::Failure(e) if e.code() == codes::ABORTED => vqueue_table::Status::Cancelled,
        ResponseResult::Failure(_) => vqueue_table::Status::Failed,
    };

    ctx.send_response_to_sinks(
        invocation_metadata.response_sinks.clone(),
        response_result.clone(),
        Some(invocation_id),
        None,
        Some(&invocation_metadata.invocation_target),
    )?;
    ctx.emit_invocation_end_span(
        &invocation_id,
        &invocation_metadata.invocation_target,
        &invocation_metadata.journal_metadata.span_context,
        match &response_result {
            ResponseResult::Success(_) => Ok(()),
            ResponseResult::Failure(err) => Err(err),
        },
    );

    // Unlike in `EndInvocationCommand`, the Output entry is appended without the output blob
    // feature too: no handler of the family journals one, so the journal would never show the
    // output. With the feature, as there, it is appended even if the journal is dropped right
    // after, if the status is kept: the blob outlives the journal. The family's journal (its
    // Input) is in journal v2: the family exists only on partitions that write journal v2 by
    // default.
    let output_blob_enabled = ctx
        .processor
        .fsm()
        .features()
        .is_invocation_status_output_blob_enabled();
    let append_output_entry = ctx.processor.fsm().features().use_journal_v2_as_default()
        && (!journal_retention.is_zero()
            || (output_blob_enabled && !completion_retention.is_zero()));
    let output_blob_id = if append_output_entry {
        let entry = journal_v2::Entry::from(OutputCommand {
            result: response_result.clone().into(),
            name: Default::default(),
        })
        .encode::<ServiceProtocolV4Codec>();
        let blob = ctx.journal_blob_origin(invocation_metadata.creation_seq);
        let journal_metadata = &mut invocation_metadata.journal_metadata;
        let blob_id = journal_table_v2::WriteJournalTable::put_journal_entry(
            ctx.storage,
            &invocation_id,
            journal_metadata.length,
            &StoredRawEntry::new(StoredRawEntryHeader::new(ctx.record_created_at), entry),
            &[],
            blob,
        )?;
        journal_metadata.length += 1;
        journal_metadata.commands += 1;
        blob_id
    } else {
        None
    };
    let journal_length = invocation_metadata.journal_metadata.length;

    if completion_retention.is_zero() {
        ctx.do_free_invocation(&invocation_id, None)?;
    } else {
        // Without the feature the status keeps its own copy: only the feature lets it refer to a
        // blob
        let response_result_ref = match output_blob_id.filter(|_| output_blob_enabled) {
            Some(blob_id) => {
                // The completed status shares the blob, released when it's purged
                ctx.storage.increment_ref_count(blob_id, 1);
                ResponseResultRef::Completed(CompletedResult {
                    blob_id,
                    status: match &response_result {
                        ResponseResult::Success(_) => CompletionStatus::Success,
                        ResponseResult::Failure(err) => CompletionStatus::failure(err),
                    },
                })
            }
            None => response_result.into(),
        };
        let completed_invocation = CompletedInvocation::from_in_flight_invocation_metadata(
            invocation_metadata,
            if journal_retention.is_zero() {
                JournalRetentionPolicy::Drop
            } else {
                JournalRetentionPolicy::Retain
            },
            response_result_ref,
            ctx.record_created_at,
        );
        ctx.do_store_completed_invocation(invocation_id, completed_invocation)?;
    }

    if journal_retention.is_zero() {
        // Drops the explicit recovery table's rows too: invocation state and signals (D28). The
        // family has no sleep timers to delete.
        ctx.do_drop_journal(&invocation_id, journal_length, None, false)
            .await?;
    }

    if let Some(vqueue_id) = vqueue_id {
        let Some(entry_status) = ctx
            .storage
            .get_vqueue_entry_status(&BaseEntryId::from(invocation_id))
            .await?
        else {
            return Ok(());
        };
        end_status = match flavor {
            Some(TerminationFlavor::Cancel) => vqueue_table::Status::Cancelled,
            Some(TerminationFlavor::Kill) => vqueue_table::Status::Killed,
            None => end_status,
        };
        VQueue::get(
            &vqueue_id,
            ctx.storage,
            ctx.processor.vqueues_mut(),
            ctx.leader.is_some().then_some(ctx.action_collector),
        )
        .await?
        .expect("ending in a non-existent vqueue")
        .end(
            finished_at,
            &entry_status,
            &invocation_target.entry_target_ref(),
            EntryOrigin::of(&source, &limit_key),
            end_status,
            completion_retention,
        );
    } else {
        ctx.consume_inbox(&invocation_target).await?;
    }

    Ok(())
}
