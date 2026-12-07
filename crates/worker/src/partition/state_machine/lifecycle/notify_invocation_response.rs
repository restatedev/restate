// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::partition::processor::{FsmAccess, ProcessorContext};
use crate::partition::state_machine::{CommandHandler, Error, StateMachineApplyContext, entries};
use restate_storage_api::blob_table::WriteBlobTable;
use restate_storage_api::fsm_table::WriteFsmTable;
use restate_storage_api::inbox_table::WriteInboxTable;
use restate_storage_api::invocation_status_table::{
    InvocationStatus, ReadInvocationStatusTable, WriteInvocationStatusTable,
};
use restate_storage_api::journal_events::WriteJournalEventsTable;
use restate_storage_api::journal_table as journal_table_v1;
use restate_storage_api::journal_table_v2;
use restate_storage_api::lock_table::WriteLockTable;
use restate_storage_api::outbox_table::WriteOutboxTable;
use restate_storage_api::promise_table::{ReadPromiseTable, WritePromiseTable};
use restate_storage_api::service_status_table::WriteVirtualObjectStatusTable;
use restate_storage_api::state_table::{ReadStateTable, WriteStateTable};
use restate_storage_api::timer_table::WriteTimerTable;
use restate_storage_api::vqueue_table::{ReadVQueueTable, WriteVQueueTable};
use restate_types::errors::NOT_READY_INVOCATION_ERROR;
use restate_types::identifiers::InvocationId;
use restate_types::invocation::ResponseResult;
use restate_types::journal_v2;
use restate_types::journal_v2::{
    AttachInvocationCompletion, AttachInvocationResult, CallCompletion, CallResult, CommandType,
    CompletionId, GetInvocationOutputCompletion, GetInvocationOutputResult, GetPromiseCompletion,
    GetPromiseResult, SleepCompletion,
};
use tracing::{error, warn};

pub struct OnNotifyInvocationResponse {
    pub invocation_id: InvocationId,
    pub status: InvocationStatus,
    pub caller_completion_id: CompletionId,
    pub result: ResponseResult,
}

impl<'ctx, 's: 'ctx, S, P> CommandHandler<&'ctx mut StateMachineApplyContext<'s, S, P>>
    for OnNotifyInvocationResponse
where
    S: journal_table_v1::WriteJournalTable
        + journal_table_v1::ReadJournalTable
        + journal_table_v2::WriteJournalTable
        + journal_table_v2::ReadJournalTable
        + WriteInboxTable
        + WriteVirtualObjectStatusTable
        + WriteJournalEventsTable
        + WriteBlobTable
        + WriteTimerTable
        + ReadInvocationStatusTable
        + WriteInvocationStatusTable
        + WriteFsmTable
        + ReadPromiseTable
        + WritePromiseTable
        + ReadStateTable
        + WriteStateTable
        + WriteOutboxTable
        + WriteVQueueTable
        + WriteLockTable
        + ReadVQueueTable,
    P: ProcessorContext,
{
    async fn apply(self, ctx: &'ctx mut StateMachineApplyContext<'s, S, P>) -> Result<(), Error> {
        let OnNotifyInvocationResponse {
            invocation_id,
            status,
            caller_completion_id,
            result,
        } = self;

        // This code needs to be revisited once we remove Service Protocol <= V3, depending on what we still want to carry in InvocationResponse.
        //
        // For the time being we got the following completions carried using `InvocationResponse`:
        // * Promise completions: in theory we don't need another wal command at all, see comment in `ApplyCompletePromiseCommand` and https://github.com/restatedev/restate/pull/2656.
        // * Call and Attach completions: this is supposed to stay after we remove service protocol <= 3
        // * Sleep completions: we don't use it, it's there for defensive purpose.
        // * GetInvocationOutput completions: we have an ad-hoc command for this already, but we don't produce it yet. We can start producing it when removing service protocol <= 3

        let command_type = ctx
            .storage
            .get_command_by_completion_id(invocation_id, caller_completion_id)
            .await?
            .and_then(|entry| entry.command_type());

        if let Some(command_type) = command_type {
            let entry: journal_v2::Entry = match command_type {
                CommandType::GetPromise => GetPromiseCompletion {
                    completion_id: caller_completion_id,
                    result: match result {
                        ResponseResult::Success(s) => GetPromiseResult::Success(s),
                        ResponseResult::Failure(err) => GetPromiseResult::Failure(err.into()),
                    },
                }
                .into(),
                CommandType::Sleep => SleepCompletion {
                    completion_id: caller_completion_id,
                }
                .into(),
                CommandType::Call => CallCompletion {
                    completion_id: caller_completion_id,
                    result: match result {
                        ResponseResult::Success(s) => CallResult::Success(s),
                        ResponseResult::Failure(err) => CallResult::Failure(err.into()),
                    },
                }
                .into(),
                CommandType::AttachInvocation => AttachInvocationCompletion {
                    completion_id: caller_completion_id,
                    result: match result {
                        ResponseResult::Success(s) => AttachInvocationResult::Success(s),
                        ResponseResult::Failure(err) => AttachInvocationResult::Failure(err.into()),
                    },
                }
                .into(),
                CommandType::GetInvocationOutput => {
                    GetInvocationOutputCompletion {
                        completion_id: caller_completion_id,
                        result: match result {
                            ResponseResult::Success(s) => GetInvocationOutputResult::Success(s),
                            ResponseResult::Failure(err) if err == NOT_READY_INVOCATION_ERROR => {
                                // Corner case with old journal/state machine
                                GetInvocationOutputResult::Void
                            }
                            ResponseResult::Failure(err) => {
                                GetInvocationOutputResult::Failure(err.into())
                            }
                        },
                    }
                    .into()
                }
                cmd_ty => {
                    if drop_unmatched_response(ctx, &invocation_id, caller_completion_id) {
                        return Ok(());
                    }
                    error!(
                        "Got an invocation response, the command type {cmd_ty} is unexpected for completion index {}. This indicates storage corruption.",
                        caller_completion_id
                    );
                    return Err(Error::BadCommandTypeForInvocationResponse(
                        cmd_ty,
                        caller_completion_id,
                    ));
                }
            };

            entries::OnJournalEntryCommand::from_entry(invocation_id, status, entry)
                .apply(ctx)
                .await?;
        } else {
            if drop_unmatched_response(ctx, &invocation_id, caller_completion_id) {
                return Ok(());
            }
            error!(
                "Got an invocation response, but there is no corresponding command in the journal for completion index {}. This indicates storage corruption.",
                caller_completion_id
            );
            return Err(Error::MissingCommandForInvocationResponse(
                caller_completion_id,
            ));
        }

        Ok(())
    }
}

/// Whether a response that doesn't match the journal of its caller is dropped.
///
/// Such a response refers to a call that the caller's partition doesn't know of. In a cluster
/// that was restored from partition snapshots that is expected: this partition was restored
/// from a snapshot that was taken before the caller made the call, and the callee's partition
/// from a later one, which holds the callee. The response is dropped then. The caller's journal
/// ends before the call, so it makes the call again when it gets there. In any other partition
/// the response is evidence of a bug or of corrupted storage, and the processor stops.
///
/// todo: A restored partition drops every such response, also one for a call that it made
///  before its snapshot was taken or after it was restored, where it is as much evidence of a
///  bug as elsewhere. And a response from before the restore that happens to match the journal
///  is applied: the caller made the call again, or issued another command with the same
///  completion id. Both need the response to say which call it answers. The outbox index of the
///  call does that, see `restate_storage_api::fsm_table::OutboxGap`.
fn drop_unmatched_response<S, P: ProcessorContext>(
    ctx: &StateMachineApplyContext<'_, S, P>,
    invocation_id: &InvocationId,
    caller_completion_id: CompletionId,
) -> bool {
    let Some(restore_id) = ctx
        .processor
        .fsm()
        .restore_marker()
        .map(|marker| marker.restore_id)
    else {
        return false;
    };
    warn!(
        restate.invocation.id = %invocation_id,
        %restore_id,
        "Dropping an invocation response for completion index {caller_completion_id}, which \
        doesn't match the journal of its caller. This partition was restored from a snapshot \
        that was taken before the caller made the call.",
    );
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::partition::state_machine::tests::{TestEnv, fixtures, matchers};
    use bytes::Bytes;
    use googletest::prelude::*;
    use restate_storage_api::fsm_table::RestoreMarker;
    use restate_types::errors::InvocationError;
    use restate_types::identifiers::RestoreId;
    use restate_types::identifiers::ServiceId;
    use restate_types::invocation::{
        InvocationResponse, InvocationTarget, JournalCompletionTarget,
    };
    use restate_types::journal_v2::EntryMetadata;
    use restate_types::journal_v2::{
        CallCommand, CallInvocationIdCompletion, CallRequest, Entry, EntryType, NotificationId,
        RunCommand,
    };
    use restate_types::logs::{Lsn, SequenceNumber};
    use restate_wal_protocol::v2::{Command, commands};

    #[restate_core::test]
    async fn reply_to_call_with_failure_and_metadata() {
        let mut test_env = TestEnv::create().await;
        let invocation_id = fixtures::mock_start_invocation(&mut test_env).await;
        fixtures::mock_pinned_deployment_v5(&mut test_env, invocation_id).await;

        let invocation_id_completion_id = 1;
        let result_completion_id = 2;
        let callee_service_id = ServiceId::mock_random();
        let callee_invocation_target =
            InvocationTarget::mock_from_service_id(callee_service_id.clone());
        let callee_invocation_id = InvocationId::mock_generate(&callee_invocation_target);
        let expected_failure =
            InvocationError::new(512u16, "my custom error").with_metadata("mytype", "sometype");

        let call_command = CallCommand {
            request: CallRequest::mock(callee_invocation_id, callee_invocation_target.clone()),
            invocation_id_completion_id,
            result_completion_id,
            name: Default::default(),
        };
        let actions = test_env
            .apply_multiple([
                fixtures::invoker_entry_effect(invocation_id, call_command.clone()),
                commands::InvocationResponseCommand::test_envelope(InvocationResponse {
                    target: JournalCompletionTarget::from_parts(
                        invocation_id,
                        result_completion_id,
                    ),
                    result: ResponseResult::Failure(expected_failure.clone()),
                }),
            ])
            .await;

        let call_invocation_id_completion = CallInvocationIdCompletion {
            completion_id: invocation_id_completion_id,
            invocation_id: callee_invocation_id,
        };
        let call_completion = CallCompletion {
            completion_id: result_completion_id,
            result: CallResult::Failure(expected_failure.into()),
        };
        assert_that!(
            actions,
            all![
                contains(matchers::actions::forward_notification(
                    invocation_id,
                    2,
                    NotificationId::CompletionId(invocation_id_completion_id),
                )),
                contains(matchers::actions::forward_notification(
                    invocation_id,
                    3,
                    NotificationId::CompletionId(result_completion_id),
                ))
            ]
        );

        // Check journal
        assert_that!(
            test_env.read_journal_to_vec(invocation_id, 4).await,
            elements_are![
                property!(Entry.ty(), eq(EntryType::Command(CommandType::Input))),
                matchers::entry_eq(call_command),
                matchers::entry_eq(call_invocation_id_completion),
                matchers::entry_eq(call_completion),
            ]
        );

        test_env.shutdown().await;
    }

    /// A partition that was restored from a snapshot drops the responses that don't match the
    /// journal of their caller: its snapshot was taken before the caller made the call. Any
    /// other partition refuses them.
    #[restate_core::test]
    async fn response_to_a_call_that_a_restore_lost() {
        let mut test_env = TestEnv::create().await;
        let invocation_id = fixtures::mock_start_invocation(&mut test_env).await;
        fixtures::mock_pinned_deployment_v5(&mut test_env, invocation_id).await;

        let run_completion_id = 1;
        let invocation_id_completion_id = 2;
        let result_completion_id = 3;
        let response = |completion_id, value: &'static str| {
            commands::InvocationResponseCommand::test_envelope(InvocationResponse {
                target: JournalCompletionTarget::from_parts(invocation_id, completion_id),
                result: ResponseResult::Success(Bytes::from_static(value.as_bytes())),
            })
        };
        let run_command = RunCommand {
            completion_id: run_completion_id,
            name: Default::default(),
        };
        let _ = test_env
            .apply(fixtures::invoker_entry_effect(
                invocation_id,
                run_command.clone(),
            ))
            .await;

        // The journal holds no command for the completion id, or one that no response completes.
        assert_that!(
            test_env
                .try_apply(response(result_completion_id, "lost"))
                .await,
            err(pat!(Error::MissingCommandForInvocationResponse(eq(
                result_completion_id
            ))))
        );
        assert_that!(
            test_env
                .try_apply(response(run_completion_id, "lost"))
                .await,
            err(pat!(Error::BadCommandTypeForInvocationResponse(
                eq(CommandType::Run),
                eq(run_completion_id)
            )))
        );

        test_env.set_restore_marker(RestoreMarker {
            restore_id: RestoreId::new(),
            restore_lsn: Lsn::OLDEST,
            outbox_gaps: vec![],
        });
        for completion_id in [result_completion_id, run_completion_id] {
            let actions = test_env
                .try_apply(response(completion_id, "lost"))
                .await
                .unwrap();
            assert_that!(actions, empty());
        }

        // The caller makes the call again and gets the response of its new callee. The dropped
        // responses have left nothing in its journal.
        let callee_invocation_target = InvocationTarget::mock_service();
        let callee_invocation_id = InvocationId::mock_generate(&callee_invocation_target);
        let call_command = CallCommand {
            request: CallRequest::mock(callee_invocation_id, callee_invocation_target),
            invocation_id_completion_id,
            result_completion_id,
            name: Default::default(),
        };
        let _ = test_env
            .apply_multiple([
                fixtures::invoker_entry_effect(invocation_id, call_command.clone()),
                response(result_completion_id, "new"),
            ])
            .await;
        assert_that!(
            test_env.read_journal_to_vec(invocation_id, 5).await,
            elements_are![
                property!(Entry.ty(), eq(EntryType::Command(CommandType::Input))),
                matchers::entry_eq(run_command),
                matchers::entry_eq(call_command),
                matchers::entry_eq(CallInvocationIdCompletion {
                    completion_id: invocation_id_completion_id,
                    invocation_id: callee_invocation_id,
                }),
                matchers::entry_eq(CallCompletion {
                    completion_id: result_completion_id,
                    result: CallResult::Success(Bytes::from_static(b"new")),
                }),
            ]
        );

        test_env.shutdown().await;
    }
}
