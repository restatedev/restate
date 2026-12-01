// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_storage_api::invocation_status_table::InvocationStatus;
use restate_storage_api::lock_table::WriteLockTable;
use restate_storage_api::vqueue_table::{ReadVQueueTable, WriteVQueueTable};
use restate_types::identifiers::InvocationId;
use restate_types::vqueues::EntryTargetExt;

use crate::debug_if_leader;
use crate::partition::processor::ProcessorContext;
use crate::partition::state_machine::{CommandHandler, Error, StateMachineApplyContext};

pub struct ResumeInvocationCommand<'e> {
    pub invocation_id: InvocationId,
    pub invocation_status: &'e mut InvocationStatus,
}

impl<'e, 'ctx: 'e, 's: 'ctx, S, P> CommandHandler<&'ctx mut StateMachineApplyContext<'s, S, P>>
    for ResumeInvocationCommand<'e>
where
    S: WriteVQueueTable + ReadVQueueTable + WriteLockTable,
    P: ProcessorContext,
{
    async fn apply(self, ctx: &'ctx mut StateMachineApplyContext<'s, S, P>) -> Result<(), Error> {
        let Some(metadata) = self.invocation_status.get_invocation_metadata_mut() else {
            return Ok(());
        };

        debug_if_leader!(
            ctx.is_leader(),
            restate.journal.length = metadata.journal_metadata.length,
            "Effect: Resume service"
        );

        metadata.timestamps.update(ctx.record_created_at);

        if metadata.vqueue_id.is_some() {
            let seq = ctx
                .vqueue_move_invocation_to_inbox_stage(
                    &self.invocation_id,
                    &metadata.invocation_target.entry_target_ref(),
                    metadata.entry_origin(),
                )
                .await?;
            // Backfill for invocations created before creation_seq was introduced
            metadata.creation_seq.get_or_insert(seq);
        }

        *self.invocation_status = InvocationStatus::Invoked(metadata.clone());

        Ok(())
    }
}
