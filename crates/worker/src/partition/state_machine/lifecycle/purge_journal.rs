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

use restate_clock::time::MillisSinceEpoch;
use restate_storage_api::explicit_recovery_table::WriteExplicitRecoveryTable;
use restate_storage_api::invocation_status_table::{
    InvocationStatus, ReadInvocationStatusTable, WriteInvocationStatusTable,
};
use restate_storage_api::journal_events::WriteJournalEventsTable;
use restate_storage_api::journal_table;
use restate_storage_api::journal_table_v2::{ReadJournalTable, WriteJournalTable};
use restate_storage_api::timer_table::WriteTimerTable;
use restate_types::identifiers::{InvocationId, InvocationUuid};
use restate_types::invocation::InvocationMutationResponseSink;
use restate_types::invocation::client::PurgeInvocationResponse;

use crate::metric_definitions::PARTITION_CLEANER_PURGE_DELAY;
use crate::partition::processor::ProcessorContext;
use crate::partition::state_machine::{CommandHandler, Error, StateMachineApplyContext};

pub struct OnPurgeJournalCommand<'a> {
    pub invocation_id: &'a InvocationId,
    pub response_sink: Option<InvocationMutationResponseSink>,
    /// Whether this purge was proposed by the leader's cleaner. A purge is proposed by the cleaner
    /// if it's self-proposed and has no sink. Admin API uses ingestion client but uses
    /// Dedup::None, so it won't be considered a cleaner purge.
    pub is_cleaner_purge: bool,
}

impl<'ctx, 's: 'ctx, S, P> CommandHandler<&'ctx mut StateMachineApplyContext<'s, S, P>>
    for OnPurgeJournalCommand<'_>
where
    S: WriteJournalTable
        + ReadJournalTable
        + WriteTimerTable
        + ReadInvocationStatusTable
        + WriteInvocationStatusTable
        + journal_table::ReadJournalTable
        + journal_table::WriteJournalTable
        + WriteJournalEventsTable
        + WriteExplicitRecoveryTable,
    P: ProcessorContext,
{
    async fn apply(self, ctx: &'ctx mut StateMachineApplyContext<'s, S, P>) -> Result<(), Error> {
        let OnPurgeJournalCommand {
            invocation_id,
            response_sink,
            is_cleaner_purge,
        } = self;

        match ctx.get_invocation_status(invocation_id).await? {
            InvocationStatus::Completed(mut completed) => {
                let pinned_service_protocol_version = completed
                    .pinned_deployment
                    .as_ref()
                    .map(|pd| pd.service_protocol_version);

                // If journal is not empty, clean it up
                if completed.journal_metadata.length != 0 {
                    if is_cleaner_purge && let Some(expiry_time) = completed.journal_expiry_time() {
                        histogram!(PARTITION_CLEANER_PURGE_DELAY)
                            .record(MillisSinceEpoch::now().duration_since(expiry_time));
                    }
                    ctx.do_drop_journal(
                        invocation_id,
                        completed.journal_metadata.length,
                        pinned_service_protocol_version,
                        InvocationUuid::is_deterministic(
                            &completed.invocation_target,
                            completed.idempotency_key.as_deref(),
                        ),
                    )
                    .await?;
                }

                // Reset the length and commands, so journal won't be cleaned up again later
                completed.journal_metadata.length = 0;
                completed.journal_metadata.commands = 0;

                // Update invocation status
                ctx.storage.put_invocation_status(
                    invocation_id,
                    &InvocationStatus::Completed(completed),
                )?;
                ctx.reply_to_purge_journal(response_sink, PurgeInvocationResponse::Ok);
            }
            InvocationStatus::Free => {
                trace!(
                    "Received purge journal command for unknown invocation with id '{invocation_id}'."
                );
                ctx.reply_to_purge_journal(response_sink, PurgeInvocationResponse::NotFound);
            }
            _ => {
                trace!(
                    "Ignoring purge journal command as the invocation '{invocation_id}' is still ongoing."
                );
                ctx.reply_to_purge_journal(response_sink, PurgeInvocationResponse::NotCompleted);
            }
        };

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::partition::state_machine::tests::TestEnv;
    use crate::partition::state_machine::tests::fixtures::{
        invoker_end_effect, invoker_entry_effect, pinned_deployment,
    };
    use crate::partition::state_machine::tests::matchers::storage::{
        has_commands, has_journal_length, is_variant,
    };
    use crate::partition::state_machine::{Action, RpcReply};
    use bytes::Bytes;
    use bytestring::ByteString;
    use googletest::prelude::{all, assert_that, contains, eq, none, ok, pat, some};
    use restate_storage_api::blob_table::{RawParts, ReadBlobTable};
    use restate_storage_api::invocation_status_table::{
        CompletedInvocation, CompletedResult, InvocationStatusDiscriminants,
        ReadInvocationStatusTable, ResponseResultRef,
    };
    use restate_storage_api::journal_table_v2::ReadJournalTable;
    use restate_types::blob::BlobId;
    use restate_types::identifiers::PartitionProcessorRpcRequestId;
    use restate_types::invocation::client::{InvocationOutput, InvocationOutputResponse};
    use restate_types::invocation::{
        InvocationTarget, PurgeInvocationRequest, ServiceInvocation, ServiceInvocationResponseSink,
    };
    use restate_types::journal_v2::{CommandType, OutputCommand, OutputResult};
    use restate_types::partitions::PersistedFeatures;
    use restate_types::service_protocol::ServiceProtocolVersion;
    use restate_wal_protocol::v2::{Command, commands};
    use rstest::rstest;
    use std::time::Duration;

    async fn blob_ref_count(test_env: &mut TestEnv, blob_id: BlobId) -> u64 {
        let (_, ref_count, _) = test_env
            .storage()
            .get_blob::<RawParts>(blob_id)
            .await
            .unwrap()
            .expect("blob exists");
        ref_count
    }

    #[rstest]
    #[restate_core::test]
    async fn purge_journal_then_invocation(
        #[values(false, true)] invocation_status_output_blob: bool,
    ) {
        let mut test_env = TestEnv::create_with_features(PersistedFeatures {
            invocation_status_output_blob,
            // Outputs are stored in blobs only once fully migrated to vqueues
            vqueues: invocation_status_output_blob,
            ..Default::default()
        })
        .await;

        let idempotency_key = ByteString::from_static("my-idempotency-key");
        let completion_retention = Duration::from_secs(60) * 60 * 24;
        let journal_retention = Duration::from_secs(60) * 60 * 2;
        let invocation_target = InvocationTarget::mock_virtual_object();
        let invocation_id = InvocationId::generate(&invocation_target, Some(&idempotency_key));
        let request_id = PartitionProcessorRpcRequestId::default();
        // Large enough to be stored in a blob
        let response_bytes = Bytes::from(vec![b'a'; 1024]);

        // Create and complete a fresh invocation
        let mut actions = test_env
            .apply(commands::InvokeCommand::test_envelope(ServiceInvocation {
                invocation_id,
                invocation_target: invocation_target.clone(),
                response_sink: Some(ServiceInvocationResponseSink::Ingress { request_id }),
                idempotency_key: Some(idempotency_key.clone()),
                completion_retention_duration: completion_retention,
                journal_retention_duration: journal_retention,
                ..ServiceInvocation::mock()
            }))
            .await;
        if invocation_status_output_blob {
            test_env.run_invocation(invocation_id).await;
        }
        actions.extend(
            test_env
                .apply_multiple([
                    pinned_deployment(invocation_id, ServiceProtocolVersion::V5),
                    invoker_entry_effect(
                        invocation_id,
                        OutputCommand {
                            result: OutputResult::Success(response_bytes.clone()),
                            name: Default::default(),
                        },
                    ),
                    invoker_end_effect(invocation_id),
                ])
                .await,
        );

        // Assert response
        assert_that!(
            actions,
            contains(pat!(Action::ReplyRpc {
                reply: pat!(RpcReply::Output(pat!(InvocationOutput {
                    request_id: eq(request_id),
                    invocation_id: some(eq(invocation_id)),
                    response: eq(InvocationOutputResponse::Success(
                        invocation_target.clone(),
                        response_bytes.clone()
                    ))
                })))
            }))
        );

        let expected_commands = [CommandType::Input.into(), CommandType::Output.into()];

        // InvocationStatus contains completed
        assert_that!(
            test_env
                .storage()
                .get_invocation_status(&invocation_id)
                .await,
            ok(all!(
                is_variant(InvocationStatusDiscriminants::Completed),
                has_commands(2),
                has_journal_length(2)
            ))
        );

        // We also retain the journal here
        test_env
            .verify_journal_components(invocation_id, expected_commands)
            .await;

        // With the blob table, both the completed status and the Output entry reference the blob
        let blob_id = match test_env
            .storage()
            .get_invocation_status(&invocation_id)
            .await
            .unwrap()
        {
            InvocationStatus::Completed(CompletedInvocation {
                response_result: ResponseResultRef::Completed(CompletedResult { blob_id, .. }),
                ..
            }) => Some(blob_id),
            _ => None,
        };
        assert_eq!(blob_id.is_some(), invocation_status_output_blob);
        if let Some(blob_id) = blob_id {
            assert_eq!(blob_ref_count(&mut test_env, blob_id).await, 2);
        }

        // Now let's purge the journal
        test_env
            .apply(commands::PurgeJournalCommand::test_envelope(
                PurgeInvocationRequest {
                    invocation_id,
                    response_sink: None,
                },
            ))
            .await;

        // At this point we should still be able to de-duplicate the invocation
        let request_id = PartitionProcessorRpcRequestId::default();
        let actions = test_env
            .apply(commands::InvokeCommand::test_envelope(ServiceInvocation {
                invocation_id,
                invocation_target: invocation_target.clone(),
                response_sink: Some(ServiceInvocationResponseSink::Ingress { request_id }),
                idempotency_key: Some(idempotency_key),
                ..ServiceInvocation::mock()
            }))
            .await;
        assert_that!(
            actions,
            contains(pat!(Action::ReplyRpc {
                reply: pat!(RpcReply::Output(pat!(InvocationOutput {
                    request_id: eq(request_id),
                    invocation_id: some(eq(invocation_id)),
                    response: eq(InvocationOutputResponse::Success(
                        invocation_target.clone(),
                        response_bytes.clone()
                    ))
                })))
            }))
        );

        // Dropping the journal released its reference to the blob
        if let Some(blob_id) = blob_id {
            assert_eq!(blob_ref_count(&mut test_env, blob_id).await, 1);
        }

        // And InvocationStatus still contains completed, but without commands and length
        assert_that!(
            test_env
                .storage()
                .get_invocation_status(&invocation_id)
                .await,
            ok(all!(
                is_variant(InvocationStatusDiscriminants::Completed),
                has_commands(0),
                has_journal_length(0)
            ))
        );

        // Now purge completely
        test_env
            .apply(commands::PurgeInvocationCommand::test_envelope(
                PurgeInvocationRequest {
                    invocation_id,
                    response_sink: None,
                },
            ))
            .await;

        // Nothing should be left
        assert_that!(
            test_env
                .storage()
                .get_invocation_status(&invocation_id)
                .await
                .unwrap(),
            pat!(InvocationStatus::Free)
        );
        assert_that!(
            test_env.storage().get_journal_entry(invocation_id, 0).await,
            ok(none())
        );

        test_env.shutdown().await;
    }
}
