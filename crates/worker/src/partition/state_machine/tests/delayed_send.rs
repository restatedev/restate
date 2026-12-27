// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use super::*;

use restate_storage_api::inbox_table::ReadInboxTable;
use restate_storage_api::vqueue_table::{EntryMetadata, EntryStatusHeader, ReadVQueueTable};
use restate_types::deployment::PinnedDeployment;
use restate_types::identifiers::{BaseEntryId, DeploymentId};
use restate_types::invocation::{
    DeploymentAffinity, DeploymentAffinityPolicy, SubmitNotificationSink,
};
use restate_types::partitions::{PartitionFeatureChange, PersistedFeatures};
use restate_types::time::MillisSinceEpoch;
use restate_util_string::ToReString;
use std::time::{Duration, SystemTime};
use test_log::test;

#[restate_core::test]
async fn send_with_delay() {
    run_send_with_delay(PersistedFeatures::default()).await
}

#[restate_core::test]
async fn send_with_delay_journal_v2_enabled() {
    run_send_with_delay(PersistedFeatures::from_iter([
        PartitionFeatureChange::EnableJournalV2,
    ]))
    .await
}

async fn run_send_with_delay(features: PersistedFeatures) {
    let mut test_env = TestEnv::create_with_features(features).await;

    let invocation_target = InvocationTarget::mock_service();
    let invocation_id = InvocationId::mock_random();

    let request_id = PartitionProcessorRpcRequestId::default();

    let wake_up_time = MillisSinceEpoch::from(SystemTime::now() + Duration::from_secs(60));
    let actions = test_env
        .apply(commands::InvokeCommand::test_envelope(ServiceInvocation {
            invocation_id,
            invocation_target: invocation_target.clone(),
            response_sink: None,
            submit_notification_sink: Some(SubmitNotificationSink::Ingress { request_id }),
            // Doesn't matter the execution time here, just needs to be filled
            execution_time: Some(wake_up_time),
            ..ServiceInvocation::mock()
        }))
        .await;
    assert_that!(
        actions,
        all!(
            contains(pat!(Action::RegisterTimer { .. })),
            contains(pat!(Action::ReplyRpc {
                reply: pat!(RpcReply::Submitted(pat!(SubmittedInvocationNotification {
                    request_id: eq(request_id),
                    execution_time: some(eq(wake_up_time)),
                    is_new_invocation: eq(true)
                })))
            }))
        )
    );

    // Now fire the timer
    let actions = test_env
        .apply(commands::TimerCommand::test_envelope(
            TimerKeyValue::neo_invoke(wake_up_time, invocation_id),
        ))
        .await;

    assert_that!(
        actions,
        not(contains(pat!(Action::ReplyRpc {
            reply: pat!(RpcReply::Submitted(pat!(SubmittedInvocationNotification {
                request_id: eq(request_id),
                execution_time: some(eq(wake_up_time)),
                is_new_invocation: eq(true),
            })))
        })))
    );
    assert_that!(
        test_env.storage.get_invocation_status(&invocation_id).await,
        ok(pat!(InvocationStatus::Invoked { .. }))
    );
    test_env.shutdown().await;
}

/// This tests the case where an invocation was enqueued, and then the runtime was later restarted with journal table v2 default on
#[restate_core::test]
async fn send_with_delay_where_experimental_feature_journal_table_v2_is_enabled_later() {
    let mut test_env = TestEnv::create().await;

    let invocation_target = InvocationTarget::mock_service();
    let invocation_id = InvocationId::mock_random();
    let argument = restate_test_util::rand::bytes();

    let request_id = PartitionProcessorRpcRequestId::default();

    let wake_up_time = MillisSinceEpoch::from(SystemTime::now() + Duration::from_secs(60));
    let actions = test_env
        .apply(commands::InvokeCommand::test_envelope(ServiceInvocation {
            invocation_id,
            invocation_target: invocation_target.clone(),
            response_sink: None,
            argument: argument.clone(),
            submit_notification_sink: Some(SubmitNotificationSink::Ingress { request_id }),
            // Doesn't matter the execution time here, just needs to be filled
            execution_time: Some(wake_up_time),
            ..ServiceInvocation::mock()
        }))
        .await;
    assert_that!(
        actions,
        all!(
            contains(pat!(Action::RegisterTimer { .. })),
            contains(pat!(Action::ReplyRpc {
                reply: pat!(RpcReply::Submitted(pat!(SubmittedInvocationNotification {
                    request_id: eq(request_id),
                    execution_time: some(eq(wake_up_time)),
                    is_new_invocation: eq(true)
                })))
            }))
        )
    );

    // Now let's update the features
    test_env.set_enabled_features(PersistedFeatures::from_iter([
        PartitionFeatureChange::EnableJournalV2,
    ]));

    // Now fire the timer
    let actions = test_env
        .apply(commands::TimerCommand::test_envelope(
            TimerKeyValue::neo_invoke(wake_up_time, invocation_id),
        ))
        .await;

    assert_that!(
        actions,
        not(contains(pat!(Action::ReplyRpc {
            reply: pat!(RpcReply::Submitted(pat!(SubmittedInvocationNotification {
                request_id: eq(request_id),
                execution_time: some(eq(wake_up_time)),
                is_new_invocation: eq(true),
            })))
        })))
    );
    assert_that!(
        test_env.storage.get_invocation_status(&invocation_id).await,
        ok(pat!(InvocationStatus::Invoked { .. }))
    );

    assert_eq!(
        test_env
            .read_journal_entry::<InputCommand>(invocation_id, 0)
            .await
            .payload,
        argument
    );

    test_env.shutdown().await;
}

#[test(restate_core::test)]
async fn send_with_delay_to_locked_virtual_object() {
    let mut test_env = TestEnv::create().await;

    let invocation_target = InvocationTarget::mock_virtual_object();
    let invocation_id = InvocationId::mock_generate(&invocation_target);

    let request_id = PartitionProcessorRpcRequestId::default();

    let wake_up_time = MillisSinceEpoch::from(SystemTime::now() + Duration::from_secs(60));
    let actions = test_env
        .apply(commands::InvokeCommand::test_envelope(ServiceInvocation {
            invocation_id,
            invocation_target: invocation_target.clone(),
            response_sink: None,
            submit_notification_sink: Some(SubmitNotificationSink::Ingress { request_id }),
            // Doesn't matter the execution time here, just needs to be filled
            execution_time: Some(wake_up_time),
            ..ServiceInvocation::mock()
        }))
        .await;
    assert_that!(
        actions,
        all!(
            contains(pat!(Action::RegisterTimer { .. })),
            contains(pat!(Action::ReplyRpc {
                reply: pat!(RpcReply::Submitted(pat!(SubmittedInvocationNotification {
                    request_id: eq(request_id),
                    execution_time: some(eq(wake_up_time)),
                    is_new_invocation: eq(true),
                })))
            }))
        )
    );

    // Now lock the service_id
    let mut tx = test_env.storage.transaction();
    tx.put_virtual_object_status(
        &invocation_target.as_keyed_service_id().unwrap(),
        &VirtualObjectStatus::Locked(InvocationId::mock_generate(&invocation_target)),
    )
    .unwrap();
    tx.commit().await.unwrap();
    drop(tx);

    // Now fire the timer
    let actions = test_env
        .apply(commands::TimerCommand::test_envelope(
            TimerKeyValue::neo_invoke(wake_up_time, invocation_id),
        ))
        .await;

    assert_that!(
        actions,
        not(contains(pat!(Action::ReplyRpc {
            reply: pat!(RpcReply::Submitted(pat!(SubmittedInvocationNotification {
                request_id: eq(request_id),
                execution_time: some(eq(wake_up_time)),
                is_new_invocation: eq(true),
            })))
        })))
    );
    assert_that!(
        test_env.storage.get_invocation_status(&invocation_id).await,
        ok(pat!(InvocationStatus::Inboxed { .. }))
    );
    assert_that!(
        test_env
            .storage
            .inbox(&invocation_target.as_keyed_service_id().unwrap())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await,
        ok(contains(matchers::storage::invocation_inbox_entry(
            invocation_id,
            &invocation_target
        )))
    );
    test_env.shutdown().await;
}

#[test(restate_core::test)]
async fn send_with_delay_and_idempotency_key() {
    let mut test_env = TestEnv::create().await;

    let idempotency_key = ByteString::from_static("my-idempotency-key");
    let retention = Duration::from_secs(60) * 60 * 24;
    let invocation_target = InvocationTarget::mock_virtual_object();
    let invocation_id = InvocationId::generate(&invocation_target, Some(&idempotency_key));

    let request_id_1 = PartitionProcessorRpcRequestId::default();
    let execution_time = Some(MillisSinceEpoch::from(
        SystemTime::now() + Duration::from_secs(60),
    ));

    let actions = test_env
        .apply(commands::InvokeCommand::test_envelope(ServiceInvocation {
            invocation_id,
            invocation_target: invocation_target.clone(),
            idempotency_key: Some(idempotency_key.clone()),
            submit_notification_sink: Some(SubmitNotificationSink::Ingress {
                request_id: request_id_1,
            }),
            completion_retention_duration: retention,
            // Doesn't matter the execution time here, just needs to be filled
            execution_time,
            source: Source::Ingress(request_id_1),
            ..ServiceInvocation::mock()
        }))
        .await;
    assert_that!(
        actions,
        all!(
            contains(pat!(Action::RegisterTimer { .. })),
            contains(pat!(Action::ReplyRpc {
                reply: pat!(RpcReply::Submitted(pat!(SubmittedInvocationNotification {
                    request_id: eq(request_id_1),
                    execution_time: eq(execution_time),
                    is_new_invocation: eq(true),
                })))
            }))
        )
    );

    // Send another invocation which reattaches to the original one
    let request_id_2 = PartitionProcessorRpcRequestId::default();
    let actions = test_env
        .apply(commands::InvokeCommand::test_envelope(ServiceInvocation {
            invocation_id,
            invocation_target: invocation_target.clone(),
            idempotency_key: Some(idempotency_key),
            submit_notification_sink: Some(SubmitNotificationSink::Ingress {
                request_id: request_id_2,
            }),
            completion_retention_duration: retention,
            // Needs to be different from the original one!
            execution_time: execution_time.map(|m| m + Duration::from_secs(10)),
            source: Source::Ingress(request_id_2),
            ..ServiceInvocation::mock()
        }))
        .await;
    assert_that!(
        actions,
        contains(pat!(Action::ReplyRpc {
            reply: pat!(RpcReply::Submitted(pat!(SubmittedInvocationNotification {
                request_id: eq(request_id_2),
                execution_time: eq(execution_time),
                is_new_invocation: eq(false),
            })))
        }))
    );
    test_env.shutdown().await;
}

/// When the stale timer of a scheduled invocation fires, relative to its vqueue entry.
#[derive(Debug, Clone, Copy, PartialEq)]
enum StaleTimer {
    BeforeRun,
    AfterRun,
    AfterCompletion,
}

/// A timer of a scheduled invocation that fires after the invocation moved to a vqueue, as a
/// leader can register it before the barrier that enables vqueues, changes nothing: the vqueue
/// entry starts the invocation, whether the timer fires before it runs, while it runs or after
/// it completed.
#[rstest::rstest]
#[case::before_run(StaleTimer::BeforeRun)]
#[case::after_run(StaleTimer::AfterRun)]
#[case::after_completion(StaleTimer::AfterCompletion)]
#[restate_core::test]
async fn stale_timer_after_vqueues_migration(#[case] stale_timer_at: StaleTimer) {
    use restate_partition_store::migrations::MigrationContext;
    use restate_vqueues::context::HasVQueuesMut;

    use crate::partition::processor::{FsmMut, HasFsmMut};

    let mut env = TestEnv::create_with_features(
        [PartitionFeatureChange::EnableJournalV2]
            .into_iter()
            .collect(),
    )
    .await;
    let invocation_target = InvocationTarget::mock_virtual_object();
    let invocation_id = InvocationId::generate(&invocation_target, None);
    let affinity_id = DeploymentId::new();
    let wake_up_time = MillisSinceEpoch::from(SystemTime::now() + Duration::from_secs(60));

    // The delayed send, applied before vqueues are enabled.
    let stale_timer = env
        .apply(commands::InvokeCommand::test_envelope(ServiceInvocation {
            invocation_id,
            invocation_target,
            execution_time: Some(wake_up_time),
            deployment_affinity: Some(DeploymentAffinity {
                deployment_id: affinity_id,
                policy: DeploymentAffinityPolicy::Required,
            }),
            // Keeps the completed invocation around for the stale timer to find it.
            completion_retention_duration: Duration::from_secs(60),
            ..ServiceInvocation::mock()
        }))
        .await
        .into_iter()
        .find_map(|action| match action {
            Action::RegisterTimer { timer_value } => Some(timer_value),
            _ => None,
        })
        .expect("RegisterTimer action");

    // The migration that the barrier enabling vqueues runs. It deletes the stored timer.
    let db = env.storage.partition_db().clone();
    let config = Configuration::pinned().as_ref().clone();
    let mut ctx = MigrationContext::new(&config, &db, KeyRange::FULL, Default::default());
    restate_vqueues::migrations::migrate_to_vqueues(
        &mut ctx,
        env.processor.vqueues_mut(),
        restate_clock::UniqueTimestamp::from_unix_millis_unchecked(MillisSinceEpoch::now()),
        false,
    )
    .await
    .unwrap();
    let mut txn = env.storage.transaction();
    env.processor.fsm_mut().set_enabled_features(
        &mut txn,
        [
            PartitionFeatureChange::EnableJournalV2,
            PartitionFeatureChange::EnableVqueues,
        ]
        .into_iter()
        .collect(),
    );
    txn.commit().await.unwrap();
    drop(txn);

    let mut stale_timer = Some(commands::TimerCommand::test_envelope(stale_timer));
    let mut fire_stale_timer_at = async |env: &mut TestEnv, at: StaleTimer| {
        if at == stale_timer_at {
            let actions = env.apply(stale_timer.take().unwrap()).await;
            assert_that!(actions, each(pat!(Action::DeleteTimer { .. })));
        }
    };

    fire_stale_timer_at(&mut env, StaleTimer::BeforeRun).await;
    env.run_invocation(invocation_id).await;
    fire_stale_timer_at(&mut env, StaleTimer::AfterRun).await;
    let entry = env
        .storage
        .transaction()
        .get_vqueue_entry_status(&BaseEntryId::from(invocation_id))
        .await
        .unwrap()
        .expect("vqueue entry");
    assert_that!(entry.stats().num_attempts, eq(1));
    // The migration carries the affinity over to the entry.
    assert_eq!(
        entry.metadata().affinity_deployment,
        Some(affinity_id.to_restring())
    );
    assert_that!(
        env.storage
            .get_invocation_status(&invocation_id)
            .await
            .unwrap(),
        pat!(InvocationStatus::Invoked(pat!(
            InFlightInvocationMetadata {
                vqueue_id: some(anything()),
            }
        )))
    );

    env.apply_multiple([
        fixtures::pinned_deployment(invocation_id, ServiceProtocolVersion::V6),
        fixtures::invoker_entry_effect(
            invocation_id,
            OutputCommand {
                result: OutputResult::Success(Default::default()),
                name: Default::default(),
            },
        ),
        fixtures::invoker_end_effect(invocation_id),
    ])
    .await;
    fire_stale_timer_at(&mut env, StaleTimer::AfterCompletion).await;
    assert_that!(
        env.storage
            .get_invocation_status(&invocation_id)
            .await
            .unwrap(),
        pat!(InvocationStatus::Completed(_))
    );
    env.shutdown().await;
}

/// The vqueue entry of an invocation holds its deployment affinity from the start, also once the
/// invocation is pinned to a deployment.
#[restate_core::test]
async fn vqueue_entry_records_deployment_affinity() {
    let mut env = TestEnv::create_with_features(PersistedFeatures::from_iter([
        PartitionFeatureChange::EnableJournalV2,
        PartitionFeatureChange::EnableVqueues,
    ]))
    .await;
    let affinity_id = DeploymentId::new();
    let invocation_target = InvocationTarget::mock_service();
    let invocation_id = InvocationId::generate(&invocation_target, None);

    env.apply(commands::InvokeCommand::test_envelope(ServiceInvocation {
        invocation_id,
        invocation_target,
        deployment_affinity: Some(DeploymentAffinity {
            deployment_id: affinity_id,
            policy: DeploymentAffinityPolicy::Preferred,
        }),
        ..ServiceInvocation::mock()
    }))
    .await;
    let metadata = vqueue_entry_metadata(&mut env, invocation_id).await;
    assert_eq!(metadata.deployment, None);
    assert_eq!(
        metadata.affinity_deployment,
        Some(affinity_id.to_restring())
    );

    env.run_invocation(invocation_id).await;
    let pinned_id = DeploymentId::new();
    env.apply(commands::InvokerEffectCommand::test_envelope(Effect {
        invocation_id,
        kind: InvokerEffectKind::PinnedDeployment(PinnedDeployment {
            deployment_id: pinned_id,
            service_protocol_version: ServiceProtocolVersion::V6,
        }),
    }))
    .await;
    let metadata = vqueue_entry_metadata(&mut env, invocation_id).await;
    assert_eq!(metadata.deployment, Some(pinned_id.to_restring()));
    assert_eq!(
        metadata.affinity_deployment,
        Some(affinity_id.to_restring())
    );
    env.shutdown().await;
}

async fn vqueue_entry_metadata(env: &mut TestEnv, invocation_id: InvocationId) -> EntryMetadata {
    env.storage
        .transaction()
        .get_vqueue_entry_status(&BaseEntryId::from(invocation_id))
        .await
        .unwrap()
        .expect("vqueue entry")
        .metadata()
        .clone()
}
