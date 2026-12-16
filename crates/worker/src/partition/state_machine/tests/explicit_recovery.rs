// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The partition processor side of the explicit recovery protocol, through the state machine.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use googletest::prelude::*;

use restate_clock::RoughTimestamp;
use restate_storage_api::blob_table::{RawParts, ReadBlobTable};
use restate_storage_api::explicit_recovery_table::{ErStateOwner, ReadExplicitRecoveryTable};
use restate_storage_api::invocation_status_table::{
    CompletedInvocation, CompletedResult, ExplicitRecoveryAttemptStatus, ExplicitRecoveryStatus,
    InvocationStatus, ReadInvocationStatusTable, ResponseResultRef,
};
use restate_storage_api::journal_table_v2::ReadJournalTable;
use restate_storage_api::outbox_table::OutboxMessage;
use restate_storage_api::state_table::ReadStateTable;
use restate_storage_api::vqueue_table::scheduler::{
    SchedulerAction, SchedulerDecisionsCommand, YieldAction, YieldReason,
};
use restate_storage_api::vqueue_table::{EntryKey, EntryStatusHeader, ReadVQueueTable, Stage};
use restate_types::errors::{InvocationError, KILLED_INVOCATION_ERROR};
use restate_types::identifiers::{
    BaseEntryId, DeploymentId, InvocationId, PartitionProcessorRpcRequestId,
};
use restate_types::invocation::client::InvocationOutputResponse;
use restate_types::invocation::{
    InvocationResponse, InvocationTarget, InvocationTermination, JournalCompletionTarget,
    NotifySignalRequest, PurgeInvocationRequest, ResponseResult, ResumeInvocationRequest,
    ServiceInvocation, ServiceInvocationResponseSink, Source, TerminationFlavor,
};
use restate_types::journal_events::raw::RawEvent;
use restate_types::journal_events::{
    ActionRecordedEvent, AttemptCause, AttemptEndedEvent, AttemptOutcome, AttemptStartedEvent,
    Event, PausedEvent, Payload, RecordLevel, RecordedAction, RecordedResult, RecordedScope,
    ResultReceivedEvent, TransientErrorEvent, WokenBy,
};
use restate_types::journal_v2::{
    BuiltInSignal, CallRequest, CommandType, OutputCommand, Signal, SignalId, SignalResult,
};
use restate_types::logs::Lsn;
use restate_types::partitions::{PartitionFeatureChange, PersistedFeatures};
use restate_types::service_protocol::ProtocolFamily;
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::VQueueId;
use restate_wal_protocol::v2::{Command, Envelope, Raw, commands};
use restate_worker_api::invoker::{Effect, ErAction, ErStateScope};

use super::{TestEnv, run_decision};
use crate::ResolveResponseResult;
use crate::partition::state_machine::{Action, RpcReply};
use crate::partition::types::InvokerEffectKind;

struct ErInvocation {
    id: InvocationId,
    target: InvocationTarget,
    request_id: PartitionProcessorRpcRequestId,
}

/// The state machine with a log: each record is applied at its own position, created one
/// millisecond after the previous one, so that every journal event has its own key and the
/// events read back in the order they were written.
struct Env {
    inner: TestEnv,
    lsn: u64,
}

const T0: u64 = 1_700_000_000_000;

impl Env {
    async fn new(features: impl IntoIterator<Item = PartitionFeatureChange>) -> Self {
        Self {
            inner: TestEnv::create_with_features(PersistedFeatures::from_iter(features)).await,
            lsn: 0,
        }
    }

    async fn with_vqueues() -> Self {
        Self::new([
            PartitionFeatureChange::EnableJournalV2,
            PartitionFeatureChange::EnableVqueues,
        ])
        .await
    }

    /// When the record at `lsn` was created.
    fn created_at(lsn: u64) -> MillisSinceEpoch {
        MillisSinceEpoch::new(T0 + lsn)
    }

    async fn apply(&mut self, envelope: Envelope<Raw>) -> Vec<Action> {
        self.lsn += 1;
        self.inner
            .apply_at(envelope, Self::created_at(self.lsn), Lsn::new(self.lsn))
            .await
    }

    async fn effect(&mut self, id: InvocationId, kind: InvokerEffectKind) -> Vec<Action> {
        self.apply(commands::InvokerEffectCommand::test_envelope(Effect {
            invocation_id: id,
            kind,
        }))
        .await
    }

    /// Invokes an exclusive handler of a virtual object on the family, from the ingress.
    async fn invoke(&mut self, journal_retention: Duration) -> ErInvocation {
        let target = InvocationTarget::mock_virtual_object();
        let id = InvocationId::mock_generate(&target);
        let request_id = PartitionProcessorRpcRequestId::new();
        self.apply(commands::InvokeCommand::test_envelope(ServiceInvocation {
            argument: Bytes::from_static(b"input"),
            response_sink: Some(ServiceInvocationResponseSink::Ingress { request_id }),
            completion_retention_duration: Duration::from_secs(3600),
            journal_retention_duration: journal_retention,
            protocol_family: ProtocolFamily::ExplicitRecovery,
            ..ServiceInvocation::initialize(id, target.clone(), Source::Ingress(request_id))
        }))
        .await;
        ErInvocation {
            id,
            target,
            request_id,
        }
    }

    /// The vqueue, the key and the stage of the invocation's entry.
    async fn entry(&mut self, id: InvocationId) -> (VQueueId, EntryKey, Stage) {
        let header = self
            .inner
            .storage()
            .transaction()
            .get_vqueue_entry_status(&BaseEntryId::from(id))
            .await
            .unwrap()
            .expect("entry exists");
        (
            header.vqueue_id().clone(),
            *header.entry_key(),
            header.stage(),
        )
    }

    /// Applies the scheduler's decision to run the invocation's entry, and checks that it
    /// starts the attempt `attempt`.
    async fn run(&mut self, id: InvocationId, attempt: u32) {
        let (qid, key, stage) = self.entry(id).await;
        assert_eq!(stage, Stage::Inbox, "only an entry in the inbox runs");
        let actions = self.apply(run_decision(&qid, key)).await;
        assert_that!(
            actions,
            contains(pat!(Action::VQInvoke {
                explicit_recovery_attempt: eq(NonZeroU32::new(attempt))
            }))
        );
    }

    async fn status(&mut self, id: InvocationId) -> InvocationStatus {
        self.inner
            .storage()
            .get_invocation_status(&id)
            .await
            .unwrap()
    }

    async fn er_status(&mut self, id: InvocationId) -> ExplicitRecoveryStatus {
        self.status(id)
            .await
            .explicit_recovery()
            .cloned()
            .expect("explicit recovery status")
    }

    async fn stage(&mut self, id: InvocationId) -> Stage {
        self.entry(id).await.2
    }

    /// The journal events written since the record at `lsn`, in order.
    async fn events_after(&mut self, id: InvocationId, lsn: u64) -> Vec<Event> {
        self.inner
            .read_journal_events_with_lsn(&id)
            .await
            .into_iter()
            .filter(|(event_lsn, _)| *event_lsn > lsn)
            .map(|(_, event)| event)
            .collect()
    }

    async fn resume(&mut self, id: InvocationId) {
        self.apply(commands::ResumeInvocationCommand::test_envelope(
            ResumeInvocationRequest {
                invocation_id: id,
                update_deployment_id: None,
                update_pinned_deployment_id: None,
                run_at: None,
                response_sink: None,
            },
        ))
        .await;
    }
}

fn started(deployment_id: DeploymentId) -> InvokerEffectKind {
    InvokerEffectKind::ErAttemptStarted {
        deployment_id,
        protocol_version: 1,
    }
}

fn set_state(
    scope: ErStateScope,
    key: &'static str,
    value: &'static str,
    record: Option<RecordLevel>,
) -> ErAction {
    ErAction::SetState {
        scope,
        key: ByteString::from_static(key),
        value: Bytes::from_static(value.as_bytes()),
        name: String::new(),
        parent_span_id: None,
        record,
    }
}

fn action(action: ErAction) -> InvokerEffectKind {
    InvokerEffectKind::ErAction { action }
}

fn restart() -> InvokerEffectKind {
    InvokerEffectKind::Yield {
        reason: YieldReason::ExplicitRecoveryRestart,
        error_event: None,
        resume_at: None,
    }
}

fn suspend(received_notifications: u32) -> InvokerEffectKind {
    InvokerEffectKind::ErSuspend {
        received_notifications,
    }
}

/// No attempt runs, and the next one will start for `next_cause`.
fn not_running(next_cause: AttemptCause) -> ExplicitRecoveryAttemptStatus {
    ExplicitRecoveryAttemptStatus::NotRunning {
        next_cause: Some(next_cause),
    }
}

fn ended(attempt: u32, outcome: AttemptOutcome) -> Event {
    Event::AttemptEnded(AttemptEndedEvent { attempt, outcome })
}

fn response(id: InvocationId, result_id: u32, result: ResponseResult) -> Envelope<Raw> {
    commands::InvocationResponseCommand::test_envelope(InvocationResponse {
        target: JournalCompletionTarget::from_parts(id, result_id),
        result,
    })
}

fn named_signal(id: InvocationId, name: &str) -> Envelope<Raw> {
    commands::NotifySignalCommand::test_envelope(NotifySignalRequest {
        invocation_id: id,
        signal: Signal::new(
            SignalId::for_name(name.into()),
            SignalResult::Success(Bytes::from_static(b"payload")),
        ),
    })
}

fn cancel(id: InvocationId) -> Envelope<Raw> {
    commands::NotifySignalCommand::test_envelope(NotifySignalRequest {
        invocation_id: id,
        signal: Signal::new(
            SignalId::for_builtin_signal(BuiltInSignal::Cancel),
            SignalResult::Void,
        ),
    })
}

fn transient_error() -> TransientErrorEvent {
    TransientErrorEvent {
        error_code: 500u16.into(),
        error_message: "boom".to_owned(),
        error_stacktrace: Some("at line 1".to_owned()),
        restate_doc_error_code: None,
        related_command_index: None,
        related_command_name: None,
        related_command_type: None,
    }
}

fn boom() -> InvocationError {
    InvocationError::new(500u16, "boom").with_stacktrace("at line 1")
}

/// Actions are applied, acked, and recorded from the action itself at its record level; the
/// results of recorded calls and attaches are recorded when they arrive; what arrives while the
/// attempt runs is forwarded and counted.
#[restate_core::test]
async fn actions_are_applied_acked_and_recorded() {
    let mut env = Env::with_vqueues().await;
    let inv = env.invoke(Duration::from_secs(3600)).await;
    assert_that!(env.status(inv.id).await, pat!(InvocationStatus::Inboxed(_)));
    env.run(inv.id, 1).await;
    let run_lsn = env.lsn;

    // The attempt starts: the deployment is pinned, the start is recorded, nothing is acked.
    let deployment_id = DeploymentId::new();
    let actions = env.effect(inv.id, started(deployment_id)).await;
    assert_that!(actions, not(contains(pat!(Action::ErAckApplied { .. }))));
    assert_eq!(
        env.er_status(inv.id).await.pinned_deployment_id,
        Some(deployment_id)
    );

    // A single action, recorded in full.
    let actions = env
        .effect(
            inv.id,
            action(set_state(
                ErStateScope::UserInvocation,
                "single",
                "value",
                Some(RecordLevel::Full),
            )),
        )
        .await;
    assert_that!(
        actions,
        contains(pat!(Action::ErAckApplied {
            invocation_id: eq(inv.id)
        }))
    );

    // An action that is not recorded: applied and acked, no event.
    let actions = env
        .effect(
            inv.id,
            action(set_state(
                ErStateScope::UserInvocation,
                "quiet",
                "value",
                None,
            )),
        )
        .await;
    assert_that!(actions, contains(pat!(Action::ErAckApplied { .. })));

    // An atomic group across the four state scopes, with a recorded call that wants its result,
    // a call that is not recorded, and a recorded attach.
    let callee_target = InvocationTarget::mock_service();
    let callee_id = InvocationId::mock_generate(&callee_target);
    let attached_id = InvocationId::mock_random();
    let call = |result_id, record| ErAction::Call {
        request: Box::new(CallRequest {
            parameter: Bytes::from_static(b"parameter"),
            protocol_family: ProtocolFamily::ExplicitRecovery,
            ..CallRequest::mock(callee_id, callee_target.clone())
        }),
        execution_time: None,
        result_id: NonZeroU32::new(result_id),
        invocation_id_result_id: NonZeroU32::new(result_id - 1),
        name: "the call".to_owned(),
        parent_span_id: NonZeroU32::new(3),
        record,
    };
    let group = ErAction::Group {
        actions: vec![
            set_state(
                ErStateScope::UserObject,
                "k",
                "object",
                Some(RecordLevel::Summary),
            ),
            set_state(ErStateScope::SystemObject, "k", "system object", None),
            set_state(ErStateScope::UserInvocation, "k", "invocation", None),
            set_state(
                ErStateScope::SystemInvocation,
                "k",
                "system invocation",
                None,
            ),
            call(7, Some(RecordLevel::Full)),
            call(9, None),
            ErAction::Attach {
                target: attached_id,
                result_id: NonZeroU32::new(10).unwrap(),
                name: String::new(),
                parent_span_id: None,
                record: Some(RecordLevel::Summary),
            },
        ],
        name: "commit".to_owned(),
        parent_span_id: None,
        record: Some(RecordLevel::Summary),
    };
    let actions = env.effect(inv.id, action(group)).await;
    assert_that!(
        actions,
        all!(
            contains(pat!(Action::NewOutboxMessage {
                message: pat!(OutboxMessage::ServiceInvocation(pat!(ServiceInvocation {
                    invocation_id: eq(callee_id),
                    response_sink: some(eq(ServiceInvocationResponseSink::partition_processor(
                        inv.id, 7
                    ))),
                    protocol_family: eq(ProtocolFamily::ExplicitRecovery)
                })))
            })),
            contains(pat!(Action::ErAckApplied { .. }))
        )
    );
    let service_id = inv.target.as_keyed_service_id().unwrap();
    let key = Bytes::from_static(b"k");
    assert_eq!(
        env.inner
            .storage()
            .get_user_state(&service_id, &key)
            .await
            .unwrap(),
        Some(Bytes::from_static(b"object"))
    );
    // The same key in four scopes: four values.
    for (owner, value) in [
        (
            ErStateOwner::SystemObject(service_id.clone()),
            "system object",
        ),
        (ErStateOwner::UserInvocation(inv.id), "invocation"),
        (ErStateOwner::SystemInvocation(inv.id), "system invocation"),
    ] {
        assert_eq!(
            env.inner
                .storage()
                .get_er_state(&owner, &key)
                .await
                .unwrap(),
            Some(Bytes::from(value))
        );
    }
    let explicit_recovery_status = env.er_status(inv.id).await;
    assert_eq!(explicit_recovery_status.next_result_id.get(), 10 + 1);
    assert_eq!(
        explicit_recovery_status.awaited_recorded_results,
        BTreeMap::from([
            (NonZeroU32::new(7).unwrap(), RecordLevel::Full),
            (NonZeroU32::new(10).unwrap(), RecordLevel::Summary)
        ])
    );

    // Results arrive: each is forwarded and counted; only those of recorded actions are
    // recorded, at the level of their action, and a failure whole.
    let answer = ResponseResult::Success(Bytes::from_static(b"answer"));
    for (result_id, result) in [
        (7, answer.clone()),
        (9, answer.clone()),
        (10, ResponseResult::Failure(boom())),
    ] {
        let actions = env.apply(response(inv.id, result_id, result.clone())).await;
        assert_that!(
            actions,
            contains(pat!(Action::ErForwardResult {
                invocation_id: eq(inv.id),
                result_id: eq(result_id),
                result: eq(result)
            }))
        );
    }

    // A signal by name is stored and announced without its value; so is the cancel signal.
    let actions = env.apply(named_signal(inv.id, "approval")).await;
    assert_that!(
        actions,
        contains(pat!(Action::ErForwardSignal {
            signal_id: eq(SignalId::for_name("approval".into())),
            index: eq(0)
        }))
    );
    assert!(
        env.inner
            .storage()
            .get_signal(&inv.id, "approval", 0)
            .await
            .unwrap()
            .is_some()
    );
    let actions = env.apply(cancel(inv.id)).await;
    assert_that!(
        actions,
        contains(pat!(Action::ErForwardSignal {
            signal_id: eq(SignalId::for_builtin_signal(BuiltInSignal::Cancel))
        }))
    );
    let explicit_recovery_status = env.er_status(inv.id).await;
    assert_eq!(explicit_recovery_status.forwarded_notifications, 5);
    assert!(
        explicit_recovery_status.cancelled
            && explicit_recovery_status.awaited_recorded_results.is_empty()
    );
    // Nothing of this was written to the journal.
    assert_that!(
        env.status(inv.id).await,
        crate::partition::state_machine::tests::matchers::storage::has_journal_length(1)
    );

    let summary = |length| Payload::Summary { length };
    let full = |payload: &'static [u8]| Payload::Full {
        payload: Bytes::from_static(payload),
    };
    assert_eq!(
        env.events_after(inv.id, run_lsn).await,
        vec![
            Event::AttemptStarted(AttemptStartedEvent {
                attempt: 1,
                deployment_id: deployment_id.to_string(),
                protocol_version: 1,
                cause: AttemptCause::First,
                scheduled_at: Env::created_at(run_lsn),
            }),
            Event::ActionRecorded(ActionRecordedEvent {
                attempt: 1,
                action: RecordedAction::SetState {
                    scope: RecordedScope::UserInvocation,
                    key: "single".to_owned(),
                    value: full(b"value"),
                    name: String::new(),
                    parent_span_id: None,
                },
            }),
            Event::ActionRecorded(ActionRecordedEvent {
                attempt: 1,
                action: RecordedAction::AtomicGroup {
                    members: vec![
                        RecordedAction::SetState {
                            scope: RecordedScope::UserObject,
                            key: "k".to_owned(),
                            value: summary(6),
                            name: String::new(),
                            parent_span_id: None,
                        },
                        RecordedAction::Call {
                            target: restate_types::journal_events::RecordedTarget {
                                service: callee_target.service_name().to_string(),
                                handler: callee_target.handler_name().to_string(),
                                key: None,
                            },
                            invocation_id: callee_id,
                            result_id: Some(7),
                            invocation_id_result_id: Some(6),
                            parameter: full(b"parameter"),
                            name: "the call".to_owned(),
                            parent_span_id: Some(3),
                        },
                        RecordedAction::AttachInvocation {
                            invocation_id: attached_id,
                            result_id: 10,
                            name: String::new(),
                            parent_span_id: None,
                        },
                    ],
                    name: "commit".to_owned(),
                    parent_span_id: None,
                },
            }),
            Event::ResultReceived(ResultReceivedEvent {
                attempt: 1,
                result_id: 7,
                result: RecordedResult::Value(full(b"answer")),
            }),
            Event::ResultReceived(ResultReceivedEvent {
                attempt: 1,
                result_id: 10,
                result: RecordedResult::Failure(boom()),
            }),
        ]
    );
    env.inner.shutdown().await;
}

/// An attempt that fails and is retried, restarts or suspends: its end is recorded once, with
/// why the next attempt starts.
#[restate_core::test]
async fn failed_restarted_and_suspended_attempts_are_recorded() {
    let mut env = Env::with_vqueues().await;
    let inv = env.invoke(Duration::from_secs(3600)).await;
    let deployment_id = DeploymentId::new();

    // 1. Fails and is retried: the shared `Yield`, with the invoker's error event.
    env.run(inv.id, 1).await;
    env.effect(inv.id, started(deployment_id)).await;
    let resume_at = RoughTimestamp::from_unix_millis_ceil(MillisSinceEpoch::new(T0 + 60_000));
    let lsn = env.lsn;
    env.effect(
        inv.id,
        InvokerEffectKind::Yield {
            reason: YieldReason::TransientError {
                retry_attempts: 1,
                retry_count_since_last_stored_command: 0,
            },
            error_event: Some(RawEvent::from(Event::TransientError(transient_error()))),
            resume_at: Some(resume_at),
        },
    )
    .await;
    assert_that!(
        env.events_after(inv.id, lsn).await,
        unordered_elements_are![
            eq(ended(
                1,
                AttemptOutcome::Failed {
                    failure: Some(boom()),
                    retry_at: Some(resume_at.into()),
                }
            )),
            eq(Event::TransientError(transient_error()))
        ]
    );
    assert_eq!(env.stage(inv.id).await, Stage::Inbox);

    // 2. Starts with why, on the pinned deployment, and writes no status. Then a restart.
    env.run(inv.id, 2).await;
    let run_lsn = env.lsn;
    let before = env.status(inv.id).await;
    let reported = DeploymentId::new();
    env.effect(inv.id, started(reported)).await;
    assert_eq!(env.status(inv.id).await, before);
    assert_eq!(
        env.events_after(inv.id, run_lsn).await,
        vec![Event::AttemptStarted(AttemptStartedEvent {
            attempt: 2,
            // What the attempt reports; the pin is the first attempt's.
            deployment_id: reported.to_string(),
            protocol_version: 1,
            cause: AttemptCause::Retry,
            scheduled_at: Env::created_at(run_lsn),
        })]
    );
    assert_eq!(
        env.er_status(inv.id).await.pinned_deployment_id,
        Some(deployment_id)
    );
    let lsn = env.lsn;
    env.effect(inv.id, restart()).await;
    assert_eq!(
        env.events_after(inv.id, lsn).await,
        vec![ended(2, AttemptOutcome::Restarted)]
    );
    assert_eq!(
        env.er_status(inv.id).await.attempt_status,
        not_running(AttemptCause::Restart)
    );

    // 3. Shut down while waiting, but a forwarded notification did not reach it (D34): a
    // restart, not a suspension.
    env.run(inv.id, 3).await;
    env.apply(named_signal(inv.id, "approval")).await;
    let lsn = env.lsn;
    env.effect(inv.id, suspend(0)).await;
    assert_eq!(
        env.events_after(inv.id, lsn).await,
        vec![ended(3, AttemptOutcome::Restarted)]
    );
    assert_eq!(env.stage(inv.id).await, Stage::Inbox);

    // 4. A restart after an applied action.
    env.run(inv.id, 4).await;
    env.effect(
        inv.id,
        action(set_state(ErStateScope::UserInvocation, "k", "v", None)),
    )
    .await;
    env.effect(inv.id, restart()).await;

    // 5. Suspends with matching counts, and a signal wakes it.
    env.run(inv.id, 5).await;
    let lsn = env.lsn;
    env.effect(inv.id, suspend(0)).await;
    assert_eq!(
        env.events_after(inv.id, lsn).await,
        vec![ended(5, AttemptOutcome::Suspended)]
    );
    assert_that!(
        env.status(inv.id).await,
        pat!(InvocationStatus::Suspended { .. })
    );
    assert_eq!(env.stage(inv.id).await, Stage::Suspended);
    env.apply(named_signal(inv.id, "approval")).await;
    assert_eq!(
        env.er_status(inv.id).await.attempt_status,
        not_running(AttemptCause::WakeUp {
            woken_by: WokenBy::Signal {
                signal_name: "approval".to_owned()
            }
        })
    );
    env.inner.shutdown().await;
}

/// An attempt that a failure or a person pauses, that is lost, or that fails for good: its end
/// is recorded once, through the effects the family shares with durable execution too.
#[restate_core::test]
async fn paused_lost_and_failed_attempts_are_recorded() {
    let mut env = Env::with_vqueues().await;
    let inv = env.invoke(Duration::from_secs(3600)).await;
    let deployment_id = DeploymentId::new();

    // 1. Suspends, and a signal wakes it.
    env.run(inv.id, 1).await;
    env.effect(inv.id, suspend(0)).await;
    env.apply(named_signal(inv.id, "approval")).await;

    // 2. Starts as woken by the signal. A failure pauses it: the shared `Paused`.
    env.run(inv.id, 2).await;
    let lsn = env.lsn;
    env.effect(inv.id, started(deployment_id)).await;
    assert_that!(
        env.events_after(inv.id, lsn).await,
        elements_are![pat!(Event::AttemptStarted(pat!(AttemptStartedEvent {
            cause: eq(AttemptCause::WakeUp {
                woken_by: WokenBy::Signal {
                    signal_name: "approval".to_owned()
                }
            })
        })))]
    );
    let lsn = env.lsn;
    let paused = Event::Paused(PausedEvent {
        last_failure: Some(transient_error()),
    });
    env.effect(
        inv.id,
        InvokerEffectKind::Paused {
            paused_event: RawEvent::from(paused.clone()),
        },
    )
    .await;
    assert_that!(
        env.events_after(inv.id, lsn).await,
        unordered_elements_are![
            eq(ended(
                2,
                AttemptOutcome::Paused {
                    failure: Some(boom())
                }
            )),
            eq(paused)
        ]
    );
    assert_that!(env.status(inv.id).await, pat!(InvocationStatus::Paused(_)));
    env.resume(inv.id).await;

    // 3. Paused by hand while it runs: the partition processor ends the attempt.
    env.run(inv.id, 3).await;
    let lsn = env.lsn;
    let actions = env
        .apply(commands::PauseInvocationCommand::test_envelope(
            commands::PauseInvocationCommand {
                invocation_id: inv.id,
                request_id: None,
            },
        ))
        .await;
    assert_that!(
        actions,
        contains(pat!(Action::AbortInvocation {
            invocation_id: eq(inv.id)
        }))
    );
    assert_that!(
        env.events_after(inv.id, lsn).await,
        contains(eq(ended(3, AttemptOutcome::Paused { failure: None })))
    );
    env.resume(inv.id).await;

    // 4. Taken off its slot by the scheduler, with no end reported: lost, found at the next run.
    env.run(inv.id, 4).await;
    let (qid, key, _) = env.entry(inv.id).await;
    env.apply(commands::SchedulerDecisionsCommand::test_envelope(
        SchedulerDecisionsCommand {
            qids: vec![(
                qid,
                vec![SchedulerAction::Yield(YieldAction {
                    key,
                    next_run_at: None,
                    reason: YieldReason::PartitionLeaderChange,
                })],
            )],
        },
    ))
    .await;
    let lsn = env.lsn;
    env.run(inv.id, 5).await;
    assert_eq!(
        env.events_after(inv.id, lsn).await,
        vec![ended(4, AttemptOutcome::Lost)]
    );

    // 5. Fails for good: the shared `Failed` completes the invocation with the failure.
    let lsn = env.lsn;
    let actions = env.effect(inv.id, InvokerEffectKind::Failed(boom())).await;
    assert_that!(
        actions,
        contains(pat!(Action::ReplyRpc {
            request_id: eq(inv.request_id),
            reply: pat!(RpcReply::Output(pat!(
                restate_types::invocation::client::InvocationOutput {
                    response: eq(InvocationOutputResponse::Failure(boom()))
                }
            )))
        }))
    );
    assert_eq!(
        env.events_after(inv.id, lsn).await,
        vec![ended(
            5,
            AttemptOutcome::Failed {
                failure: Some(boom()),
                retry_at: None
            }
        )]
    );
    assert_that!(
        env.status(inv.id).await,
        pat!(InvocationStatus::Completed(pat!(CompletedInvocation {
            // The stored result keeps the code and the message.
            response_result: eq(ResponseResultRef::Failure(InvocationError::new(
                500u16, "boom"
            ))),
            explicit_recovery: some(anything())
        })))
    );
    env.inner.shutdown().await;
}

/// The handler returns, with a value or with a failure: the attempt is recorded as returned, and
/// the invocation completes. Without the output blob feature, the journal ends with the output
/// too, and the status keeps its own copy.
#[restate_core::test]
async fn returned_attempts_are_recorded() {
    let mut env = Env::with_vqueues().await;
    for output in [
        ResponseResult::Success(Bytes::from_static(b"output")),
        ResponseResult::Failure(boom()),
    ] {
        let inv = env.invoke(Duration::from_secs(3600)).await;
        env.run(inv.id, 1).await;
        let lsn = env.lsn;
        let actions = env
            .effect(
                inv.id,
                InvokerEffectKind::ErEnd {
                    output: output.clone(),
                },
            )
            .await;
        assert_that!(
            actions,
            contains(pat!(Action::ReplyRpc {
                request_id: eq(inv.request_id)
            }))
        );
        assert_eq!(
            env.events_after(inv.id, lsn).await,
            vec![ended(
                1,
                AttemptOutcome::Returned {
                    failure: match &output {
                        ResponseResult::Success(_) => None,
                        ResponseResult::Failure(error) => Some(error.clone()),
                    }
                }
            )]
        );
        assert_eq!(
            env.inner
                .read_journal_entry::<OutputCommand>(inv.id, 1)
                .await,
            OutputCommand {
                result: output.clone().into(),
                name: Default::default(),
            }
        );
        assert_that!(
            env.status(inv.id).await,
            pat!(InvocationStatus::Completed(pat!(CompletedInvocation {
                response_result: eq(match output {
                    ResponseResult::Success(value) => ResponseResultRef::Success(value),
                    // The stored result keeps the code and the message.
                    ResponseResult::Failure(_) =>
                        ResponseResultRef::Failure(InvocationError::new(500u16, "boom")),
                })
            })))
        );
    }
    env.inner.shutdown().await;
}

/// With the output blob feature, the output is stored like the durable family's: an Output entry
/// after the Input, whose blob, for a large output, the completed status shares. The blob
/// outlives a journal that is dropped right away.
#[restate_core::test]
async fn end_stores_the_output_like_the_durable_family() {
    let mut env = Env::new([
        PartitionFeatureChange::EnableJournalV2,
        PartitionFeatureChange::EnableVqueues,
        PartitionFeatureChange::EnableInvocationStatusOutputBlob,
    ])
    .await;
    async fn end(env: &mut Env, id: InvocationId, output: Bytes) {
        env.run(id, 1).await;
        env.effect(
            id,
            InvokerEffectKind::ErEnd {
                output: ResponseResult::Success(output),
            },
        )
        .await;
    }
    async fn response_result(env: &mut Env, id: InvocationId) -> ResponseResultRef {
        let InvocationStatus::Completed(CompletedInvocation {
            response_result, ..
        }) = env.status(id).await
        else {
            panic!("expected a completed invocation");
        };
        response_result
    }

    // A small output, journal retained: inlined, and the journal ends with the Output.
    let small = env.invoke(Duration::from_secs(3600)).await;
    end(&mut env, small.id, Bytes::from_static(b"small")).await;
    assert_eq!(
        response_result(&mut env, small.id).await,
        ResponseResultRef::Success(Bytes::from_static(b"small"))
    );
    let output_entry = env
        .inner
        .storage
        .get_journal_entry(small.id, 1)
        .await
        .unwrap()
        .expect("output entry");
    assert_eq!(output_entry.command_type(), Some(CommandType::Output));

    // A large output, journal dropped: in the blob, which only the status references.
    let large_output = Bytes::from(vec![7; 5000]);
    let large = env.invoke(Duration::ZERO).await;
    end(&mut env, large.id, large_output.clone()).await;
    let response_result = response_result(&mut env, large.id).await;
    let ResponseResultRef::Completed(CompletedResult { blob_id, .. }) = &response_result else {
        panic!("expected the output in a blob, got {response_result:?}");
    };
    assert_eq!(
        env.inner
            .storage
            .get_journal_entry(large.id, 0)
            .await
            .unwrap(),
        None
    );
    let (_, ref_count, _) = env
        .inner
        .storage
        .get_blob::<RawParts>(*blob_id)
        .await
        .unwrap()
        .expect("output blob");
    assert_eq!(ref_count, 1);
    assert_eq!(
        response_result
            .resolve(&mut env.inner.storage)
            .await
            .unwrap(),
        Some(ResponseResult::Success(large_output))
    );
    env.inner.shutdown().await;
}

/// A suspended invocation wakes on anything that arrives, and records what woke it; the cancel
/// signal wakes it once.
#[restate_core::test]
async fn suspended_wakes_on_anything() {
    let mut env = Env::with_vqueues().await;
    let inv = env.invoke(Duration::ZERO).await;

    // A result for an id nobody waits for wakes it, and is not written anywhere.
    env.run(inv.id, 1).await;
    env.effect(inv.id, suspend(0)).await;
    env.apply(response(inv.id, 999, ResponseResult::Success(Bytes::new())))
        .await;
    assert_that!(
        env.status(inv.id).await,
        all!(
            pat!(InvocationStatus::Invoked(_)),
            crate::partition::state_machine::tests::matchers::storage::has_journal_length(1)
        )
    );
    assert_eq!(
        env.er_status(inv.id).await.attempt_status,
        not_running(AttemptCause::WakeUp {
            woken_by: WokenBy::Result { result_id: 999 }
        })
    );

    // A named signal is stored at the next index, and wakes it.
    for (attempt, index) in [(2, 0), (3, 1)] {
        env.run(inv.id, attempt).await;
        env.effect(inv.id, suspend(0)).await;
        env.apply(named_signal(inv.id, "approval")).await;
        assert_that!(env.status(inv.id).await, pat!(InvocationStatus::Invoked(_)));
        assert!(
            env.inner
                .storage()
                .get_signal(&inv.id, "approval", index)
                .await
                .unwrap()
                .is_some()
        );
    }

    // The cancel signal wakes it once; a second one wakes nothing.
    env.run(inv.id, 4).await;
    env.effect(inv.id, suspend(0)).await;
    env.apply(cancel(inv.id)).await;
    let explicit_recovery_status = env.er_status(inv.id).await;
    assert!(explicit_recovery_status.cancelled);
    assert_eq!(
        explicit_recovery_status.attempt_status,
        not_running(AttemptCause::WakeUp {
            woken_by: WokenBy::Cancel
        })
    );
    env.run(inv.id, 5).await;
    env.effect(inv.id, suspend(0)).await;
    env.apply(cancel(inv.id)).await;
    assert_that!(
        env.status(inv.id).await,
        pat!(InvocationStatus::Suspended { .. })
    );

    // A signal by index, other than the cancel signal, is dropped (D61).
    env.apply(commands::NotifySignalCommand::test_envelope(
        NotifySignalRequest {
            invocation_id: inv.id,
            signal: Signal::new(SignalId::for_index(17), SignalResult::Void),
        },
    ))
    .await;
    assert_that!(
        env.status(inv.id).await,
        pat!(InvocationStatus::Suspended { .. })
    );
    env.inner.shutdown().await;
}

#[restate_core::test]
async fn kill_and_purge() {
    let mut env = Env::with_vqueues().await;

    // Write invocation state while running; then kill the running attempt.
    let inv = env.invoke(Duration::from_secs(3600)).await;
    env.run(inv.id, 1).await;
    env.effect(
        inv.id,
        action(set_state(ErStateScope::UserInvocation, "k", "v", None)),
    )
    .await;
    env.effect(
        inv.id,
        action(set_state(ErStateScope::SystemInvocation, "k", "sys", None)),
    )
    .await;
    let lsn = env.lsn;
    let kill = |id| {
        commands::TerminateInvocationCommand::test_envelope(InvocationTermination {
            invocation_id: id,
            flavor: TerminationFlavor::Kill,
            response_sink: None,
        })
    };
    let actions = env.apply(kill(inv.id)).await;
    // Completed with the killed error, and the attempt is aborted.
    assert_that!(
        actions,
        all!(
            contains(pat!(Action::ReplyRpc {
                request_id: eq(inv.request_id),
                reply: pat!(RpcReply::Output(pat!(
                    restate_types::invocation::client::InvocationOutput {
                        response: eq(InvocationOutputResponse::Failure(KILLED_INVOCATION_ERROR))
                    }
                )))
            })),
            contains(pat!(Action::AbortInvocation {
                invocation_id: eq(inv.id)
            })),
            not(contains(pat!(Action::NewOutboxMessage { .. })))
        )
    );
    assert_eq!(
        env.events_after(inv.id, lsn).await,
        vec![ended(1, AttemptOutcome::Killed)]
    );
    assert_that!(
        env.status(inv.id).await,
        pat!(InvocationStatus::Completed(pat!(CompletedInvocation {
            response_result: eq(ResponseResultRef::Failure(KILLED_INVOCATION_ERROR))
        })))
    );
    // An effect of the killed attempt that was already on its way is dropped.
    let actions = env
        .effect(
            inv.id,
            action(set_state(ErStateScope::UserInvocation, "k", "late", None)),
        )
        .await;
    assert_that!(actions, not(contains(pat!(Action::ErAckApplied { .. }))));

    // The journal is retained, and so is the invocation state, until the purge.
    let key = Bytes::from_static(b"k");
    let (user, system) = (
        ErStateOwner::UserInvocation(inv.id),
        ErStateOwner::SystemInvocation(inv.id),
    );
    assert_eq!(
        env.inner.storage().get_er_state(&user, &key).await.unwrap(),
        Some(Bytes::from_static(b"v"))
    );
    assert_eq!(
        env.inner
            .storage()
            .get_er_state(&system, &key)
            .await
            .unwrap(),
        Some(Bytes::from_static(b"sys"))
    );
    env.apply(commands::PurgeInvocationCommand::test_envelope(
        PurgeInvocationRequest {
            invocation_id: inv.id,
            response_sink: None,
        },
    ))
    .await;
    assert_that!(env.status(inv.id).await, pat!(InvocationStatus::Free));
    for owner in [&user, &system] {
        assert!(
            env.inner
                .storage()
                .get_all_er_state(owner)
                .await
                .unwrap()
                .is_empty()
        );
    }

    // A suspended invocation is killed without an attempt to end.
    let inv = env.invoke(Duration::from_secs(3600)).await;
    env.run(inv.id, 1).await;
    env.effect(inv.id, suspend(0)).await;
    let lsn = env.lsn;
    env.apply(kill(inv.id)).await;
    assert!(env.events_after(inv.id, lsn).await.is_empty());
    assert_that!(
        env.status(inv.id).await,
        pat!(InvocationStatus::Completed(_))
    );
    env.inner.shutdown().await;
}
