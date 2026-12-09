// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod error;
mod explicit_recovery;
mod fair_channel;
mod input_command;
mod invocation_state_machine;
mod invocation_task;
mod metric_definitions;
mod state_machine_manager;
mod status_store;

use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::ops::RangeBounds;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use std::{cmp, panic};

use bytes::Bytes;
use futures::StreamExt;
use metrics::counter;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, JoinSet};
use tokio_util::time::DelayQueue;
use tokio_util::time::delay_queue::Key as RetryTimerKey;
use tracing::instrument;
use tracing::{debug, trace, warn};

use restate_core::TaskCenterFutureExt;
use restate_core::cancellation_token;
use restate_errors::warn_it;
use restate_memory::{ByteCount, LocalMemoryPool, MemoryLease, OutOfMemoryKind};
use restate_service_client::{AssumeRoleCacheMode, ServiceClient};
use restate_types::clock::RoughTimestamp;
use restate_types::config::{Configuration, InvokerOptions, ServiceClientOptions};
use restate_types::deployment::PinnedDeployment;
use restate_types::identifiers::PartitionId;
use restate_types::identifiers::{DeploymentId, InvocationId, ServiceId, WithPartitionKey};
use restate_types::invocation::{
    FencingToken, InvocationTarget, ResponseResult, VirtualObjectHandlerType,
};
use restate_types::journal::EntryIndex;
use restate_types::journal_events::raw::RawEvent;
use restate_types::journal_events::{Event, PausedEvent, TransientErrorEvent};
use restate_types::journal_v2::raw::{RawCommand, RawNotification};
use restate_types::journal_v2::{
    CommandIndex, CompletionId, CompletionType, EntryMetadata, NotificationId, NotificationType,
    UnresolvedFuture,
};
use restate_types::live::{Live, LiveLoad};
use restate_types::net::partition_processor::QuerySessionObjectRpcResponse;
use restate_types::schema::deployment::DeploymentResolver;
use restate_types::schema::invocation_target::InvocationTargetResolver;
use restate_types::sharding::KeyRange;
use restate_types::time::MillisSinceEpoch;
use restate_util_time::DurationExt;
use restate_worker_api::invoker::capacity::{InvokerCapacity, TokenBucket};
use restate_worker_api::invoker::invocation_reader::InvocationReader;
use restate_worker_api::invoker::{
    Effect, EffectKind, ErAction, FencedEffect, InvocationStatusReport, SuspensionDemand,
    SuspensionResource, YieldReason,
};

use crate::explicit_recovery::{
    ER_QUERY_HANDLER, EffectSink, ErInvocationStateMachine, ErNotification, ErQuery,
    ErQueryCapacity, ErTask, ErTaskEffect, ErTaskMessage, ErTaskOutput, FailureOutcome,
};

use crate::error::InvocationMemoryExhausted;
use crate::error::InvokerError;
use crate::error::SdkInvocationErrorV2;
use crate::input_command::InputCommand;
use crate::invocation_state_machine::InvocationStateMachine;
use crate::invocation_state_machine::OnTaskError;
use crate::invocation_task::InvocationTask;
use crate::invocation_task::{InvocationTaskOutput, InvocationTaskOutputInner};
use crate::metric_definitions::{
    EAGER_SUSPENSION_INVOCATION_AWAITING, EAGER_SUSPENSION_PREVIOUS_FAILED,
    EAGER_SUSPENSION_QUEUE_BLOCKED, INVOKER_EAGER_SUSPENSION, INVOKER_ENQUEUE,
    INVOKER_INVOCATION_TASKS, TASK_OP_COMPLETED, TASK_OP_FAILED, TASK_OP_STARTED,
    TASK_OP_SUSPENDED,
};
use crate::status_store::InvocationStatusStore;

use self::input_command::VQueueInvokeCommand;
use self::state_machine_manager::{InvocationStateMachineManager, MarkSuspendableOutcome};
pub use input_command::ChannelStatusReader;
pub use input_command::InvokerHandle;
use restate_types::LimitKey;
use restate_util_string::ReString;

/// Tags an [`Effect`] with the fencing token of the attempt that produced it (`ism.fencing_token`).
///
/// The partition processor checks the token against its in-memory `fencing_tokens` map before
/// self-proposing the effect and then strips it, so the token never reaches Bifrost.
///
/// `received_at` is when the invocation task produced the output the effect comes from, `None` for
/// effects that don't come from a task output.
fn fence(
    token: FencingToken,
    received_at: Option<tokio::time::Instant>,
    effect: Effect,
) -> FencedEffect {
    FencedEffect {
        fencing_token: token,
        effect: Box::new(effect),
        received_at,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Notification {
    /// V2 notification signal: entry index.
    Entry(EntryIndex),
    /// V2 command ack: already signal-only.
    CommandAck(CommandIndex),
    /// Propose run completion ack (protocol >= v7).
    ProposeRunCompletionAck(CompletionId),
}

// -- InvocationTask factory: we use this to mock the state machine in tests

trait InvocationTaskRunner<SR> {
    #[allow(clippy::too_many_arguments)]
    fn start_invocation_task(
        &self,
        options: &InvokerOptions,
        invocation_id: InvocationId,
        fencing_token: FencingToken,
        invocation_target: InvocationTarget,
        limit_key: LimitKey<ReString>,
        idempotency_key: Option<ReString>,
        retry_count_since_last_stored_entry: u32,
        storage_reader: SR,
        invoker_tx: fair_channel::Sender<InvocationTaskOutput>,
        invoker_rx: mpsc::UnboundedReceiver<Notification>,
        task_pool: &mut JoinSet<()>,
        budget: LocalMemoryPool,
    ) -> AbortHandle;

    /// Starts the task of one attempt of the explicit recovery protocol family.
    #[allow(clippy::too_many_arguments)]
    fn start_er_task(
        &self,
        options: &InvokerOptions,
        invocation_id: InvocationId,
        invocation_target: InvocationTarget,
        attempt: NonZeroU32,
        limit_key: LimitKey<ReString>,
        idempotency_key: Option<ReString>,
        storage_reader: SR,
        effects: EffectSink,
        notifications: mpsc::UnboundedReceiver<ErNotification>,
        task_pool: &mut JoinSet<()>,
        budget: LocalMemoryPool,
        // `Some` for a query of a session object: the input of `__query`.
        query: Option<Bytes>,
    ) -> AbortHandle;
}

/// Invocation tasks run on the invoker's thread, sharing their output channel with it.
///
/// `JoinSet` does not propagate TaskCenter task-locals; preserve the spawner's context for
/// invocation code that needs it, including GCP credential construction.
fn spawn_invocation_task<F>(
    task_pool: &mut JoinSet<()>,
    name: &'static str,
    future: F,
) -> AbortHandle
where
    F: Future<Output = ()> + 'static,
{
    task_pool
        .build_task()
        .name(name)
        // Box before adding task-local scopes so spawning moves a pointer rather
        // than repeatedly moving the large invocation future through the wrappers.
        .spawn_local(Box::pin(future).in_current_tc())
        .expect("to spawn invocation task")
}

struct DefaultInvocationTaskRunner<Schemas> {
    client: ServiceClient,
    schemas: Live<Schemas>,
    action_token_bucket: Option<TokenBucket>,
    allow_protocol_v8: bool,
}

impl<IR, Schemas> InvocationTaskRunner<IR> for DefaultInvocationTaskRunner<Schemas>
where
    IR: InvocationReader + Clone + Send + Sync + 'static,
    Schemas: DeploymentResolver + InvocationTargetResolver + Clone + Send + Sync + 'static,
{
    fn start_invocation_task(
        &self,
        opts: &InvokerOptions,
        invocation_id: InvocationId,
        fencing_token: FencingToken,
        invocation_target: InvocationTarget,
        limit_key: LimitKey<ReString>,
        idempotency_key: Option<ReString>,
        retry_count_since_last_stored_entry: u32,
        storage_reader: IR,
        invoker_tx: fair_channel::Sender<InvocationTaskOutput>,
        invoker_rx: mpsc::UnboundedReceiver<Notification>,
        task_pool: &mut JoinSet<()>,
        budget: LocalMemoryPool,
    ) -> AbortHandle {
        spawn_invocation_task(
            task_pool,
            "invocation-task",
            InvocationTask::new(
                self.client.clone(),
                invocation_id,
                fencing_token,
                invocation_target,
                opts.inactivity_timeout.into(),
                opts.abort_timeout.into(),
                opts.replay_timeout.into(),
                opts.eager_state_size_limit(),
                opts.message_size_warning.as_non_zero_usize(),
                opts.message_size_limit(),
                retry_count_since_last_stored_entry,
                self.schemas.clone(),
                invoker_tx,
                invoker_rx,
                self.action_token_bucket.clone(),
                limit_key,
                idempotency_key,
                opts.max_awaited_future_depth,
                self.allow_protocol_v8,
            )
            .run(storage_reader, budget),
        )
    }

    fn start_er_task(
        &self,
        opts: &InvokerOptions,
        invocation_id: InvocationId,
        invocation_target: InvocationTarget,
        attempt: NonZeroU32,
        limit_key: LimitKey<ReString>,
        idempotency_key: Option<ReString>,
        storage_reader: IR,
        effects: EffectSink,
        notifications: mpsc::UnboundedReceiver<ErNotification>,
        task_pool: &mut JoinSet<()>,
        budget: LocalMemoryPool,
        query: Option<Bytes>,
    ) -> AbortHandle {
        let task = ErTask::new(
            self.client.clone(),
            self.schemas.clone(),
            invocation_id,
            invocation_target,
            attempt.get(),
            (!limit_key.is_none()).then(|| limit_key.to_string().into()),
            idempotency_key,
            opts.inactivity_timeout.into(),
            opts.explicit_recovery_shutdown_timeout.into(),
            opts.eager_state_size_limit(),
            opts.message_size_limit().get(),
            effects,
            notifications,
        );
        let task = match query {
            Some(input) => task.query(input),
            None => task,
        };
        spawn_invocation_task(
            task_pool,
            "explicit-recovery-task",
            task.run(storage_reader, budget),
        )
    }
}

/// Currently the invoker id is mainly used with invoker specific
/// metrics (not related to a particular partition)
///
/// Right now it exactly matches the partition id since
/// we have one invoker per partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvokerId(u16);

impl From<PartitionId> for InvokerId {
    fn from(value: PartitionId) -> Self {
        Self(value.into())
    }
}

impl From<InvokerId> for PartitionId {
    fn from(value: InvokerId) -> PartitionId {
        PartitionId::from(value.0)
    }
}

impl From<u16> for InvokerId {
    fn from(value: u16) -> Self {
        Self(value)
    }
}

impl From<InvokerId> for u16 {
    fn from(value: InvokerId) -> Self {
        value.0
    }
}

// -- Service implementation
pub struct Service<StorageReader, Schemas> {
    // Used for constructing the invoker sender and status reader
    input_tx: mpsc::UnboundedSender<InputCommand>,
    status_tx: mpsc::UnboundedSender<
        restate_futures_util::command::Command<KeyRange, Vec<InvocationStatusReport>>,
    >,
    // We have this level of indirection to hide the InvocationTaskRunner,
    // which is a rather internal thing we have only for mocking.
    inner: ServiceInner<DefaultInvocationTaskRunner<Schemas>, Schemas, StorageReader>,
}

impl<StorageReader, Schemas> Service<StorageReader, Schemas> {
    /// The suspensions needed by the vqueues blocked on each resource, that the partition's
    /// scheduler must keep up to date for this invoker to suspend waiting invocations eagerly.
    pub fn suspension_demand(&self) -> SuspensionDemand
    where
        StorageReader: InvocationReader + Clone + Send + Sync + 'static,
    {
        self.inner
            .invocation_state_machine_manager
            .suspension_demand()
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        invoker_id: impl Into<InvokerId>,
        key_range: KeyRange,
        storage_reader: StorageReader,
        sender: mpsc::Sender<FencedEffect>,
        schemas: Live<Schemas>,
        client: ServiceClient,
        capacity: &InvokerCapacity,
    ) -> Service<StorageReader, Schemas>
    where
        StorageReader: InvocationReader + Clone + Send + Sync + 'static,
        Schemas: DeploymentResolver + InvocationTargetResolver + Clone,
    {
        let invoker_id = invoker_id.into();
        let invoker_id_label: Arc<str> = Arc::from(invoker_id.0.to_string());

        let (input_tx, input_rx) = mpsc::unbounded_channel();
        let (status_tx, status_rx) = mpsc::unbounded_channel();

        Self {
            input_tx,
            status_tx,
            inner: ServiceInner {
                er_state_machines: Default::default(),
                er_task_outputs: Default::default(),
                er_queries: Default::default(),
                er_query_capacity: ErQueryCapacity::new(capacity),
                input_rx,
                status_rx,
                task_outputs: Default::default(),
                invocation_task_runner: DefaultInvocationTaskRunner {
                    client,
                    schemas: Live::clone(&schemas),
                    action_token_bucket: capacity.action_token_bucket.clone(),
                    allow_protocol_v8: Configuration::pinned()
                        .common
                        .experimental
                        .is_protocol_v8_enabled(),
                },
                schemas,
                invocation_tasks: Default::default(),
                retry_timers: Default::default(),
                last_retry_timer_compact: Instant::now(),
                invoker_id_label,
                status_store: Default::default(),
                invocation_state_machine_manager: InvocationStateMachineManager::new(
                    key_range,
                    storage_reader,
                    sender,
                ),
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_options(
        invoker_id: impl Into<InvokerId>,
        key_range: KeyRange,
        storage_reader: StorageReader,
        sender: mpsc::Sender<FencedEffect>,
        service_client_options: &ServiceClientOptions,
        schemas: Live<Schemas>,
        capacity: &InvokerCapacity,
    ) -> Result<Service<StorageReader, Schemas>, BuildError>
    where
        StorageReader: InvocationReader + Clone + Send + Sync + 'static,
        Schemas: DeploymentResolver + InvocationTargetResolver + Clone,
    {
        metric_definitions::describe_metrics();
        let client =
            ServiceClient::from_options(service_client_options, AssumeRoleCacheMode::Unbounded)?;

        Ok(Service::new(
            invoker_id,
            key_range,
            storage_reader,
            sender,
            schemas,
            client,
            capacity,
        ))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("failed building the invoker service: {0}")]
pub enum BuildError {
    ServiceClient(#[from] restate_service_client::BuildError),
}

impl<IR, Schemas> Service<IR, Schemas>
where
    IR: InvocationReader + Clone + Send + Sync + 'static,
    Schemas: DeploymentResolver + InvocationTargetResolver + Clone + Send + Sync + 'static,
{
    pub fn handle(&self) -> InvokerHandle {
        InvokerHandle {
            input: self.input_tx.clone(),
        }
    }

    pub fn status_reader(&self) -> ChannelStatusReader {
        ChannelStatusReader(self.status_tx.clone())
    }

    pub async fn run(self, mut updateable_options: impl LiveLoad<Live = InvokerOptions>) {
        debug!("Starting the invoker");
        let Service {
            inner: mut service, ..
        } = self;

        let cancel = cancellation_token();
        loop {
            let options = updateable_options.live_load();
            if cancel
                .run_until_cancelled(service.step(options))
                .await
                .is_none()
            {
                debug!("Shutting down the invoker");
                service.handle_shutdown();
                break;
            }
        }

        // Wait for all the tasks to shutdown
        service.invocation_tasks.shutdown().await;
    }
}

struct ServiceInner<InvocationTaskRunner, Schemas, StorageReader> {
    input_rx: mpsc::UnboundedReceiver<InputCommand>,
    status_rx: mpsc::UnboundedReceiver<
        restate_futures_util::command::Command<KeyRange, Vec<InvocationStatusReport>>,
    >,

    // Output of the invocation tasks
    task_outputs: fair_channel::Receiver<InvocationTaskOutput>,

    // Invocation task factory
    invocation_task_runner: InvocationTaskRunner,

    schemas: Live<Schemas>,

    // Invoker state machine
    invocation_tasks: JoinSet<()>,
    retry_timers: DelayQueue<InvocationId>,
    last_retry_timer_compact: Instant,
    invoker_id_label: Arc<str>,
    status_store: InvocationStatusStore,
    invocation_state_machine_manager:
        state_machine_manager::InvocationStateMachineManager<StorageReader>,

    // -- The explicit recovery protocol family: its own state machines and task channel.
    // Its attempts are never in the suspendable index of `invocation_state_machine_manager`, so
    // eager suspension (preemption on concurrency exhaustion) never stops them.
    er_state_machines: HashMap<InvocationId, ErInvocationStateMachine>,
    // Output of the explicit recovery tasks, one bounded queue per attempt
    er_task_outputs: fair_channel::Receiver<ErTaskMessage>,
    // The running queries of session objects, by the invocation id made up for each. They share
    // the task channel; nothing of them reaches the partition processor.
    er_queries: HashMap<InvocationId, ErQuery>,
    er_query_capacity: ErQueryCapacity,
}

impl<ITR, Schemas, IR> ServiceInner<ITR, Schemas, IR>
where
    ITR: InvocationTaskRunner<IR>,
    IR: InvocationReader + Clone + Send + Sync + 'static,
    Schemas: DeploymentResolver + InvocationTargetResolver + Clone + Send + Sync + 'static,
{
    // Returns true if we should execute another step, false if we should stop executing steps
    async fn step(&mut self, options: &InvokerOptions) {
        tokio::select! {
            Some(cmd) = self.status_rx.recv() => {
                let keys = *cmd.payload();
                let statuses =
                    self.status_store.status()
                    .filter(|status| keys.contains(&status.invocation_id().partition_key()))
                    .collect();

                let _ = cmd.reply(statuses);
            },

            Some(input_message) = self.input_rx.recv() => {
                match input_message {
                    InputCommand::VQInvoke(command) => {
                        counter!(
                            INVOKER_ENQUEUE,
                            "status" => TASK_OP_COMPLETED,
                            "partition_id" => self.invoker_id_label.clone()
                        )
                        .increment(1);
                        if let Some(attempt) = command.explicit_recovery_attempt {
                            self.handle_er_invoke(options, *command, attempt);
                        } else {
                            self.handle_vqueue_invoke(options, *command);
                        }
                    },
                    // --- Other commands
                    InputCommand::Abort { ref invocation_id } => {
                        self.handle_abort_invocation(invocation_id);
                    }
                    InputCommand::Pause { invocation_id } => {
                        self.handle_pause_invocation(invocation_id).await;
                    }
                    InputCommand::AbortAll => {
                        self.handle_abort_all();
                    }
                    InputCommand::Notification {invocation_id, entry_index, notification_id } => {
                        self.handle_notification(options, invocation_id, entry_index, notification_id);
                    },
                    InputCommand::StoredCommandAck { invocation_id, command_index } => {
                        self.handle_stored_command_ack(options, invocation_id, command_index);
                    }
                    InputCommand::CheckSuspensionDemand(resource) => {
                        self.handle_suspension_demand(options, &resource, EAGER_SUSPENSION_QUEUE_BLOCKED);
                    }
                    InputCommand::ErNotification { invocation_id, notification } => {
                        self.handle_er_notification(invocation_id, notification);
                    }
                    InputCommand::ErQuery { service_id, input, reply } => {
                        self.handle_er_query(options, service_id, input, reply);
                    }
                }
            },
            invocation_task_msg = self.task_outputs.recv() => {
                let InvocationTaskOutput {
                    invocation_id,
                    fencing_token,
                    inner,
                    received_at,
                } = invocation_task_msg;
                // Fence stale task output: if the invocation was aborted and restarted, the
                // in-flight state machine has moved to a newer epoch. Output from the old task
                // still queued in the output channel must be dropped so it neither mutates the new
                // attempt's state machine nor gets emitted as an effect stamped with the new epoch.
                if self.invocation_state_machine_manager.is_stale_fencing_token(&invocation_id, fencing_token) {
                    trace!(restate.invocation.id = %invocation_id, "Dropping stale invoker task output from a previous attempt");
                } else {
                match inner {
                    InvocationTaskOutputInner::PinnedDeployment(deployment_metadata, has_changed) => {
                        self.handle_pinned_deployment(
                            invocation_id,
                            deployment_metadata,
                            has_changed,
                        )
                    }
                    InvocationTaskOutputInner::ServerHeaderReceived(x_restate_server_header) => {
                        self.handle_server_header_received(
                            invocation_id,
                            x_restate_server_header
                        )
                    }
                    InvocationTaskOutputInner::NewNotificationProposal { notification, requested_ack } => {
                        self.handle_new_notification_proposal(
                            invocation_id,
                            notification,
                            requested_ack,
                            received_at,
                        ).await
                    },
                    InvocationTaskOutputInner::AwaitingOn { unresolved_future, suspendable, .. } => {
                        self.handle_awaiting_on(
                            options,
                            invocation_id,
                            unresolved_future,
                            suspendable,
                        )
                    },
                    InvocationTaskOutputInner::Closed => {
                        self.handle_invocation_task_closed(invocation_id, received_at).await
                    },
                    InvocationTaskOutputInner::Failed(e, returned_budget) => {
                        let requested_eager_suspension = self
                            .invocation_state_machine_manager
                            .requested_eager_suspension(&invocation_id);
                        self.handle_invocation_task_failed(invocation_id, e, returned_budget, received_at).await;
                        if requested_eager_suspension {
                            self.handle_failed_eager_suspension(options, &invocation_id);
                        }
                    },
                    InvocationTaskOutputInner::NewCommand { command, command_index, requested_ack } => {
                        self.handle_new_command(
                            invocation_id,
                            command_index,
                            command,
                            requested_ack,
                            received_at,
                        ).await
                    }
                    InvocationTaskOutputInner::SuspendedV2(future) => {
                        self.handle_invocation_task_suspended_v2(invocation_id, future, received_at).await
                    }
                    InvocationTaskOutputInner::SuspendedV3(future) => {
                        self.handle_invocation_task_suspended_v3(invocation_id, future, received_at).await
                    }
                    InvocationTaskOutputInner::ShouldYield { oom, budget } => {
                        self.handle_invocation_task_should_yield(invocation_id, oom, budget, received_at).await
                    }
                };
                }
            },
            () = self.invocation_state_machine_manager.eager_suspension_timer_fired() => {
                self.handle_eager_suspension_timer(options);
            },
            er_task_msg = self.er_task_outputs.recv() => {
                let ErTaskMessage {
                    invocation_id,
                    fencing_token,
                    effect
                } = er_task_msg;
                if self.er_queries.contains_key(&invocation_id) {
                    // A query: only how it ended leaves the invoker, as the answer.
                    if let ErTaskEffect::Ended(output) = effect {
                        self.handle_er_query_end(invocation_id, output);
                    }
                // Fence stale task output, as above: no attempt runs for the invocation, or a
                // newer one does.
                } else if self.er_state_machines.get(&invocation_id).is_none_or(|sm| sm.fencing_token != fencing_token) {
                    trace!(restate.invocation.id = %invocation_id, "Dropping stale explicit recovery task output from a previous attempt");
                } else {
                match effect {
                    ErTaskEffect::AttemptStarted { deployment_id, protocol_version } => {
                        self.handle_er_attempt_started(
                            invocation_id,
                            fencing_token,
                            deployment_id,
                            protocol_version,
                        ).await
                    }
                    ErTaskEffect::Action(action) => {
                        self.handle_er_action(invocation_id, fencing_token, action).await
                    }
                    ErTaskEffect::JournalEvent(event) => {
                        self.handle_er_journal_event(invocation_id, fencing_token, *event).await
                    }
                    ErTaskEffect::Ended(ErTaskOutput::End(output)) => {
                        self.handle_er_task_end(invocation_id, fencing_token, output).await
                    }
                    ErTaskEffect::Ended(ErTaskOutput::Restart) => {
                        self.handle_er_task_restart(invocation_id, fencing_token).await
                    }
                    ErTaskEffect::Ended(ErTaskOutput::Suspend { received_notifications }) => {
                        self.handle_er_task_suspend(
                            invocation_id,
                            fencing_token,
                            received_notifications,
                        ).await
                    }
                    ErTaskEffect::Ended(ErTaskOutput::Failed(error)) => {
                        self.handle_er_task_failed(invocation_id, fencing_token, error).await
                    }
                };
                }
            },
            Some(expired) = self.retry_timers.next() => {
                let timer_key = expired.key();
                let invocation_id = expired.into_inner();
                self.handle_retry_timer_fired(options, invocation_id, timer_key);
            },
            Some(invocation_task_result) = self.invocation_tasks.join_next() => {
                if let Err(err) = invocation_task_result {
                    // Propagate panics coming from invocation tasks.
                    if err.is_panic() {
                        panic::resume_unwind(err.into_panic());
                    }
                }
                // Other errors are cancellations caused by us (e.g. after AbortAll),
                // hence we can ignore them.
            }
        }

        // Periodically compact the retry timers to reclaim memory
        if self.last_retry_timer_compact.elapsed() >= Duration::from_secs(10) {
            self.retry_timers.compact();
            self.last_retry_timer_compact = Instant::now();
        }
    }

    // --- Event handlers

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            rpc.service = %command.invocation_target.service_name(),
            rpc.method = %command.invocation_target.handler_name(),
            restate.invocation.id = %command.invocation_id,
            restate.invocation.target = %command.invocation_target,
        )
    )]
    fn handle_vqueue_invoke(&mut self, options: &InvokerOptions, mut command: VQueueInvokeCommand) {
        let (mut retry_iter, on_max_attempts) =
            self.schemas.live_load().resolve_invocation_retry_policy(
                None,
                command.invocation_target.service_name(),
                command.invocation_target.handler_name(),
            );

        // Adjust the retry_iter so it picks up the next retry period given the number of retry
        // attempts we have already done prior to the creation of this task.
        retry_iter.fast_forward(command.permit.metadata.retry_attempts as usize);
        trace!(
            "Invoking with retry policy {retry_iter:?}, next: {:?}",
            retry_iter.peek_next()
        );

        let storage_reader = self.invocation_state_machine_manager.storage_reader();

        // VQueue path: the vqueue scheduler supplies a pre-acquired MemoryLease
        // used as the initial memory for the outbound budget.
        let budget = self.create_outbound_budget(options, command.permit.take_memory_budget());
        self.start_invocation_task(
            options,
            storage_reader.clone(),
            command.invocation_id,
            InvocationStateMachine::create(
                command.qid,
                command.permit,
                command.fencing_token,
                command.invocation_target,
                command.limit_key,
                command.idempotency_key,
                retry_iter,
                on_max_attempts,
            ),
            budget,
        )
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
        )
    )]
    fn handle_retry_timer_fired(
        &mut self,
        options: &InvokerOptions,
        invocation_id: InvocationId,
        timer_key: RetryTimerKey,
    ) {
        trace!("Retry timeout fired");
        self.handle_retry_event(options, invocation_id, |sm| {
            sm.notify_retry_timer_fired(timer_key)
        });
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
            restate.journal.command.index = command_index,
        )
    )]
    fn handle_stored_command_ack(
        &mut self,
        options: &InvokerOptions,
        invocation_id: InvocationId,
        command_index: CommandIndex,
    ) {
        trace!("Received a new stored command entry acknowledgement");
        self.handle_retry_event(options, invocation_id, |sm| {
            sm.notify_stored_ack(command_index)
        });
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
            restate.deployment.id = %pinned_deployment.deployment_id,
        )
    )]
    fn handle_pinned_deployment(
        &mut self,
        invocation_id: InvocationId,
        pinned_deployment: PinnedDeployment,
        has_changed: bool,
    ) {
        self.invocation_state_machine_manager
            .handle_for_invocation(&invocation_id, |_, ism| {
                trace!(
                    restate.invocation.target = %ism.invocation_target,
                    "Pinned deployment '{:?}'. Invocation state: {:?}",
                    pinned_deployment,
                    ism.invocation_state_debug()
                );

                self.status_store.on_deployment_chosen(
                    &invocation_id,
                    pinned_deployment.deployment_id,
                    pinned_deployment.service_protocol_version,
                );

                ism.update_retry_policy_if_needed(
                    pinned_deployment.deployment_id,
                    self.schemas.live_load(),
                );

                ism.notify_pinned_deployment(pinned_deployment, has_changed);
            });
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
        )
    )]
    fn handle_server_header_received(
        &mut self,
        invocation_id: InvocationId,
        x_restate_server_header: String,
    ) {
        self.invocation_state_machine_manager
            .handle_for_invocation(&invocation_id, |_, ism| {
                trace!(
                    restate.invocation.target = %ism.invocation_target,
                    "x-restate-server header {}. Invocation state: {:?}",
                    x_restate_server_header,
                    ism.invocation_state_debug()
                );

                self.status_store
                    .on_server_header_receiver(&invocation_id, x_restate_server_header);
            });
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
            restate.journal.entry.ty = %notification.ty(),
            restate.journal.notification.id = ?notification.id(),
        )
    )]
    async fn handle_new_notification_proposal(
        &mut self,
        invocation_id: InvocationId,
        notification: RawNotification,
        requested_ack: bool,
        received_at: tokio::time::Instant,
    ) {
        // The SDK made progress, its last reported await point is outdated.
        self.invocation_state_machine_manager
            .clear_suspendable(&invocation_id);
        if let Some((output_tx, ism)) = self
            .invocation_state_machine_manager
            .resolve_invocation(&invocation_id)
        {
            ism.notify_new_notification_proposal(
                notification.ty(),
                notification.id(),
                requested_ack,
            );
            trace!(
                restate.invocation.target = %ism.invocation_target,
                "Received a new notification. Invocation state: {:?}",
                ism.invocation_state_debug()
            );
            self.status_store.on_progress_made(&invocation_id);
            if let Some(pinned_deployment) = ism.pinned_deployment_to_notify() {
                let _ = output_tx
                    .send(fence(
                        ism.fencing_token,
                        Some(received_at),
                        Effect {
                            invocation_id,
                            kind: EffectKind::PinnedDeployment(pinned_deployment),
                        },
                    ))
                    .await;
            }
            let _ = output_tx
                .send(fence(
                    ism.fencing_token,
                    Some(received_at),
                    Effect {
                        invocation_id,
                        kind: EffectKind::journal_entry(notification, None),
                    },
                ))
                .await;
        } else {
            // If no state machine, this might be an entry for an aborted invocation.
            trace!("No state machine found for given notification");
        }
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
            restate.journal.command.index = command_index,
            restate.journal.entry.ty = %command.ty(),
        )
    )]
    async fn handle_new_command(
        &mut self,
        invocation_id: InvocationId,
        command_index: CommandIndex,
        command: RawCommand,
        requested_ack: bool,
        received_at: tokio::time::Instant,
    ) {
        // The SDK made progress, its last reported await point is outdated.
        self.invocation_state_machine_manager
            .clear_suspendable(&invocation_id);
        if let Some((output_tx, ism)) = self
            .invocation_state_machine_manager
            .resolve_invocation(&invocation_id)
        {
            ism.notify_new_command(command_index, requested_ack);
            trace!(
                restate.invocation.target = %ism.invocation_target,
                "Received a new command. Invocation state: {:?}",
                ism.invocation_state_debug()
            );
            self.status_store.on_progress_made(&invocation_id);
            if let Some(pinned_deployment) = ism.pinned_deployment_to_notify() {
                let _ = output_tx
                    .send(fence(
                        ism.fencing_token,
                        Some(received_at),
                        Effect {
                            invocation_id,
                            kind: EffectKind::PinnedDeployment(pinned_deployment),
                        },
                    ))
                    .await;
            }
            let _ = output_tx
                .send(fence(
                    ism.fencing_token,
                    Some(received_at),
                    Effect {
                        invocation_id,
                        kind: EffectKind::journal_entry(command, Some(command_index)),
                    },
                ))
                .await;
        } else {
            // If no state machine, this might be an entry for an aborted invocation.
            trace!("No state machine found for given entry");
        }
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
        )
    )]
    fn handle_notification(
        &mut self,
        options: &InvokerOptions,
        invocation_id: InvocationId,
        entry_index: EntryIndex,
        notification_id: NotificationId,
    ) {
        self.handle_retry_event(options, invocation_id, |ism| {
            trace!(
                restate.invocation.target = %ism.invocation_target,
                restate.journal.index = entry_index,
                "Sending notification signal"
            );

            ism.notify_entry(entry_index, notification_id);
        });
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
        )
    )]
    fn handle_awaiting_on(
        &mut self,
        options: &InvokerOptions,
        invocation_id: InvocationId,
        unresolved_future: UnresolvedFuture,
        suspendable: bool,
    ) {
        self.invocation_state_machine_manager
            .handle_for_invocation(&invocation_id, |_, ism| {
                trace!(
                    restate.invocation.target = %ism.invocation_target,
                    "awaiting on received {:?}. Invocation state: {:?}",
                    unresolved_future,
                    ism.invocation_state_debug()
                );

                self.status_store
                    .on_awaiting_on(&invocation_id, unresolved_future);
            });

        // Trust the SDK's latest report: it is blocked on this await point and, unless it says
        // otherwise, not executing side effects. Suspending it is then as safe as the
        // inactivity timeout, unless the service or handler opted out of eager suspension.
        // A report that says otherwise outdates an earlier one.
        if suspendable && !options.disable_eager_suspension {
            // Suspensions that blocked queues still need are served now, or once the
            // invocation has been idle long enough.
            if self
                .invocation_state_machine_manager
                .mark_suspendable(&invocation_id)
                == MarkSuspendableOutcome::SuspensionRequested
            {
                self.on_eager_suspension(&invocation_id, EAGER_SUSPENSION_INVOCATION_AWAITING);
            }
        } else {
            self.invocation_state_machine_manager
                .clear_suspendable(&invocation_id);
        }
    }

    /// For each suspension that the vqueues blocked on `resource` need, suspend the invocation
    /// that has been waiting the longest among those whose suspension releases `resource`. The
    /// released permits reach the scheduler through the usual permit release path.
    ///
    /// Only invocations idle for long enough are suspended. If fewer invocations can be
    /// suspended now, those that start waiting later are suspended in
    /// [`Self::handle_awaiting_on`], and those that become idle long enough in
    /// [`Self::handle_eager_suspension_timer`], as long as vqueues are still blocked.
    #[instrument(level = "trace", skip_all, fields(?resource, trigger))]
    fn handle_suspension_demand(
        &mut self,
        options: &InvokerOptions,
        resource: &SuspensionResource,
        trigger: &'static str,
    ) {
        if options.disable_eager_suspension {
            return;
        }
        while let Some(invocation_id) = self
            .invocation_state_machine_manager
            .eager_suspend(resource)
        {
            self.on_eager_suspension(&invocation_id, trigger);
        }
    }

    /// Marked invocations may have been idle long enough by now: serve the suspensions that
    /// blocked queues still need.
    fn handle_eager_suspension_timer(&mut self, options: &InvokerOptions) {
        for resource in self
            .invocation_state_machine_manager
            .resources_needing_suspension()
        {
            self.handle_suspension_demand(options, &resource, EAGER_SUSPENSION_INVOCATION_AWAITING);
        }
    }

    /// An attempt that was told to suspend eagerly failed instead. If the invocation is still
    /// registered, it waits to be retried and keeps its permit: the vqueues waiting for the
    /// permit need another suspension.
    fn handle_failed_eager_suspension(
        &mut self,
        options: &InvokerOptions,
        invocation_id: &InvocationId,
    ) {
        let resources = self
            .invocation_state_machine_manager
            .restore_suspension_demand(invocation_id);
        for resource in resources.iter().flatten() {
            self.handle_suspension_demand(options, resource, EAGER_SUSPENSION_PREVIOUS_FAILED);
        }
    }

    fn on_eager_suspension(&self, invocation_id: &InvocationId, trigger: &'static str) {
        counter!(
            INVOKER_EAGER_SUSPENSION,
            "trigger" => trigger,
            "partition_id" => self.invoker_id_label.clone()
        )
        .increment(1);
        debug!(
            restate.invocation.id = %invocation_id,
            trigger,
            "Suspending waiting invocation eagerly, a queue is blocked on its permit"
        );
    }

    #[instrument(
        level = "debug",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
        )
    )]
    async fn handle_invocation_task_closed(
        &mut self,
        invocation_id: InvocationId,
        received_at: tokio::time::Instant,
    ) {
        if let Some((sender, _, ism)) = self
            .invocation_state_machine_manager
            .remove_invocation(&invocation_id)
        {
            counter!(
                INVOKER_INVOCATION_TASKS,
                "status" => TASK_OP_COMPLETED,
                "partition_id" => self.invoker_id_label.clone()
            )
            .increment(1);
            trace!(
                restate.invocation.target = %ism.invocation_target,
                "Invocation task closed correctly");

            self.status_store.on_end(&invocation_id);
            // todo(azmy): Once write-blob-table is on by default
            // it should be safe (eventually) stop writing the End
            // effect altogether (at least 1 version after)
            // this also means Output effect must Close the runner
            // and not wait for further messages.
            let _ = sender
                .send(fence(
                    ism.fencing_token,
                    Some(received_at),
                    Effect {
                        invocation_id,
                        kind: EffectKind::End,
                    },
                ))
                .await;
        } else {
            // If no state machine, this might be a result for an aborted invocation.
            trace!("No state machine found for invocation task closed signal");
        }
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
        )
    )]
    async fn handle_invocation_task_suspended_v2(
        &mut self,
        invocation_id: InvocationId,
        waiting_for_notifications: HashSet<NotificationId>,
        received_at: tokio::time::Instant,
    ) {
        if let Some((sender, _, ism)) = self
            .invocation_state_machine_manager
            .remove_invocation(&invocation_id)
        {
            counter!(
                INVOKER_INVOCATION_TASKS,
                "status" => TASK_OP_SUSPENDED,
                "partition_id" => self.invoker_id_label.clone()
            )
            .increment(1);
            self.status_store.on_end(&invocation_id);

            if ism.requested_pause {
                // We should send pause instead
                trace!(
                    restate.invocation.target = %ism.invocation_target,
                    "Pausing invocation after suspension"
                );

                let _ = sender
                    .send(fence(
                        ism.fencing_token,
                        Some(received_at),
                        Effect {
                            invocation_id,
                            kind: EffectKind::Paused {
                                paused_event: RawEvent::from(Event::Paused(PausedEvent {
                                    last_failure: None,
                                })),
                            },
                        },
                    ))
                    .await;
            } else {
                trace!(
                    restate.invocation.target = %ism.invocation_target,
                    "Suspending invocation"
                );

                let _ = sender
                    .send(fence(
                        ism.fencing_token,
                        Some(received_at),
                        Effect {
                            invocation_id,
                            kind: EffectKind::SuspendedV2 {
                                waiting_for_notifications,
                            },
                        },
                    ))
                    .await;
            }
        } else {
            // If no state machine, this might be a result for an aborted invocation.
            trace!("No state machine found for invocation task suspended signal");
        }
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
        )
    )]
    async fn handle_invocation_task_suspended_v3(
        &mut self,
        invocation_id: InvocationId,
        future: UnresolvedFuture,
        received_at: tokio::time::Instant,
    ) {
        if let Some((sender, _, ism)) = self
            .invocation_state_machine_manager
            .remove_invocation(&invocation_id)
        {
            counter!(
                INVOKER_INVOCATION_TASKS,
                "status" => TASK_OP_SUSPENDED,
                "partition_id" => self.invoker_id_label.clone()
            )
            .increment(1);
            self.status_store.on_end(&invocation_id);

            if ism.requested_pause {
                // We should send pause instead
                trace!(
                    restate.invocation.target = %ism.invocation_target,
                    "Pausing invocation after suspension"
                );

                let _ = sender
                    .send(fence(
                        ism.fencing_token,
                        Some(received_at),
                        Effect {
                            invocation_id,
                            kind: EffectKind::Paused {
                                paused_event: RawEvent::from(Event::Paused(PausedEvent {
                                    last_failure: None,
                                })),
                            },
                        },
                    ))
                    .await;
            } else {
                trace!(
                    restate.invocation.target = %ism.invocation_target,
                    "Suspending invocation: {future:?}"
                );

                let _ = sender
                    .send(fence(
                        ism.fencing_token,
                        Some(received_at),
                        Effect {
                            invocation_id,
                            kind: EffectKind::SuspendedV3 {
                                awaiting_on: future,
                            },
                        },
                    ))
                    .await;
            }
        } else {
            // If no state machine, this might be a result for an aborted invocation.
            trace!("No state machine found for invocation task suspended signal");
        }
    }

    #[instrument(
        level = "debug",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
        )
    )]
    async fn handle_invocation_task_failed(
        &mut self,
        invocation_id: InvocationId,
        error: InvokerError,
        returned_budget: LocalMemoryPool,
        received_at: tokio::time::Instant,
    ) {
        if let Some((_, _, mut ism)) = self
            .invocation_state_machine_manager
            .remove_invocation(&invocation_id)
        {
            // Stash the budget on the ISM so it can be reused if we retry.
            ism.budget = Some(returned_budget);
            self.handle_error_event(invocation_id, error, ism, received_at)
                .await;
        } else {
            // If no state machine, this might be a result for an aborted invocation.
            trace!("No state machine found for invocation task error signal");
        }
    }

    #[instrument(
        level = "debug",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
        )
    )]
    async fn handle_invocation_task_should_yield(
        &mut self,
        invocation_id: InvocationId,
        oom: InvocationMemoryExhausted,
        mut budget: LocalMemoryPool,
        received_at: tokio::time::Instant,
    ) {
        if let Some((sender, _, mut ism)) = self
            .invocation_state_machine_manager
            .remove_invocation(&invocation_id)
        {
            match oom.kind {
                OutOfMemoryKind::UpperBoundExceeded => {
                    // Per-invocation upper bound exceeded — yielding or retrying
                    // will never help. Route through the error handler which will
                    // immediately go to the terminal action (pause or kill) because
                    // this error is classified as non-transient.
                    budget.release_excess();
                    ism.budget = Some(budget);
                    self.handle_error_event(
                        invocation_id,
                        InvokerError::OutOfMemory(oom),
                        ism,
                        received_at,
                    )
                    .await;
                }
                OutOfMemoryKind::PoolExhausted => {
                    // Global pool exhausted — yielding may help because freeing
                    // the execution slot lets other invocations finish and return
                    // their memory.
                    debug!(
                        restate.invocation.target = %ism.invocation_target,
                        needed = %oom.needed,
                        "Invocation yielding due to global memory pool exhaustion while {}",
                        oom.context,
                    );
                    ism.abort();
                    self.status_store.on_end(&invocation_id);
                    let _ = sender
                        .send(fence(
                            ism.fencing_token,
                            Some(received_at),
                            Effect {
                                invocation_id,
                                kind: EffectKind::Yield {
                                    reason: YieldReason::ExhaustedMemoryBudget {
                                        needed_memory: oom.needed,
                                    },
                                    error_event: None,
                                    resume_at: None,
                                },
                            },
                        ))
                        .await;
                }
            }
        } else {
            trace!("No state machine found for invocation task yield signal");
        }
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
        )
    )]
    fn handle_abort_invocation(&mut self, invocation_id: &InvocationId) {
        if self.abort_er(invocation_id) {
            return;
        }
        if let Some((_, _, mut ism)) = self
            .invocation_state_machine_manager
            .remove_invocation(invocation_id)
        {
            // Cancel retry timer if ISM was in WaitingRetry state
            if let Some(timer_key) = ism.take_retry_timer_key() {
                self.retry_timers.try_remove(&timer_key);
            }

            trace!(
                restate.invocation.target = %ism.invocation_target,
                "Aborting invocation"
            );
            ism.abort();
            self.status_store.on_end(invocation_id);
        } else {
            trace!("Ignoring Abort command because there is no matching invocation");
        }
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
        )
    )]
    async fn handle_pause_invocation(&mut self, invocation_id: InvocationId) {
        // The partition processor pauses an explicit recovery invocation itself: the running
        // attempt only has to stop.
        if self.abort_er(&invocation_id) {
            return;
        }
        if let Some((sender, _, mut ism)) = self
            .invocation_state_machine_manager
            .remove_invocation(&invocation_id)
        {
            // Cancel retry timer if ISM was in WaitingRetry state
            if let Some(timer_key) = ism.take_retry_timer_key() {
                self.retry_timers.try_remove(&timer_key);
            }

            if ism.notify_pause() {
                // If returns true, we need to pause now
                let _ = sender
                    .send(fence(
                        ism.fencing_token,
                        None,
                        Effect {
                            invocation_id,
                            kind: EffectKind::Paused {
                                paused_event: RawEvent::from(Event::Paused(PausedEvent {
                                    last_failure: ism.last_transient_error_event,
                                })),
                            },
                        },
                    ))
                    .await;
            } else {
                // Invocation still in flight, pause will happen later on
                self.invocation_state_machine_manager
                    .register_invocation(invocation_id, ism);
            }
        } else {
            // If no state machine, this might pause for an aborted invocation.
            trace!("No state machine found for pause");
        }
    }

    #[instrument(level = "trace", skip_all)]
    fn handle_abort_all(&mut self) {
        for (invocation_id, sm) in self.er_state_machines.drain() {
            sm.abort_handle.abort();
            self.status_store.on_end(&invocation_id);
        }
        // Their replies are dropped: the partition processor answers that it lost leadership.
        for (_, query) in self.er_queries.drain() {
            query.abort_handle.abort();
        }
        let invocation_state_machines = self.invocation_state_machine_manager.remove_all();

        for (fid, mut ism) in invocation_state_machines.into_iter() {
            // Cancel retry timer if ISM was in WaitingRetry state
            if let Some(timer_key) = ism.take_retry_timer_key() {
                self.retry_timers.try_remove(&timer_key);
            }

            trace!(
                restate.invocation.id = %fid,
                restate.invocation.target = %ism.invocation_target,
                "Aborting invocation"
            );
            ism.abort();
            self.status_store.on_end(&fid);
        }
    }

    #[instrument(level = "trace", skip_all)]
    fn handle_shutdown(&mut self) {
        self.handle_abort_all();
    }

    // --- The explicit recovery protocol family

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            rpc.service = %command.invocation_target.service_name(),
            rpc.method = %command.invocation_target.handler_name(),
            restate.invocation.id = %command.invocation_id,
            restate.invocation.target = %command.invocation_target,
        )
    )]
    fn handle_er_invoke(
        &mut self,
        options: &InvokerOptions,
        mut command: VQueueInvokeCommand,
        attempt: NonZeroU32,
    ) {
        let invocation_id = command.invocation_id;
        // A new attempt replaces the one that ran for the invocation, if any.
        self.abort_er(&invocation_id);
        let (mut retry_iter, on_max_attempts) =
            self.schemas.live_load().resolve_invocation_retry_policy(
                None,
                command.invocation_target.service_name(),
                command.invocation_target.handler_name(),
            );
        retry_iter.fast_forward(command.permit.metadata.retry_attempts as usize);

        let (notifications_tx, notifications_rx) = mpsc::unbounded_channel();
        let effects = EffectSink {
            tx: Rc::new(
                self.er_task_outputs
                    .sender(options.per_invocation_initial_memory.as_non_zero_usize()),
            ),
            invocation_id,
            fencing_token: command.fencing_token,
        };
        let reader = self
            .invocation_state_machine_manager
            .storage_reader()
            .clone();
        // The scheduler supplies a pre-acquired lease, the initial memory of what the attempt
        // reads from storage and sends to the SDK.
        let budget = self.create_outbound_budget(options, command.permit.take_memory_budget());
        let abort_handle = self.invocation_task_runner.start_er_task(
            options,
            invocation_id,
            command.invocation_target.clone(),
            attempt,
            command.limit_key.clone(),
            command.idempotency_key.clone(),
            reader,
            effects,
            notifications_rx,
            &mut self.invocation_tasks,
            budget,
            None,
        );
        debug!(
            restate.invocation.id = %invocation_id,
            "Started explicit recovery attempt {attempt}"
        );
        self.status_store.on_start(invocation_id);
        self.er_state_machines.insert(
            invocation_id,
            ErInvocationStateMachine {
                _permit: command.permit,
                fencing_token: command.fencing_token,
                invocation_target: command.invocation_target,
                attempt: attempt.get(),
                retry_iter,
                on_max_attempts,
                notifications_tx,
                abort_handle,
            },
        );
    }

    /// Forwards to the running attempt of the invocation. Dropped when none runs.
    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id
        )
    )]
    fn handle_er_notification(
        &mut self,
        invocation_id: InvocationId,
        notification: ErNotification,
    ) {
        match self.er_state_machines.get(&invocation_id) {
            Some(sm) => {
                let _ = sm.notifications_tx.send(notification);
            }
            None => {
                trace!(restate.invocation.id = %invocation_id, ?notification, "Dropping explicit recovery notification: no attempt runs");
            }
        }
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id,
            restate.deployment.id = %deployment_id
        )
    )]
    async fn handle_er_attempt_started(
        &mut self,
        invocation_id: InvocationId,
        fencing_token: FencingToken,
        deployment_id: DeploymentId,
        protocol_version: u16,
    ) {
        let _ = self
            .invocation_state_machine_manager
            .partition_sender()
            .send(FencedEffect {
                fencing_token,
                effect: Box::new(Effect {
                    invocation_id,
                    kind: EffectKind::ErAttemptStarted {
                        deployment_id,
                        protocol_version,
                    },
                }),
                received_at: None,
            })
            .await;
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id
        )
    )]
    async fn handle_er_action(
        &mut self,
        invocation_id: InvocationId,
        fencing_token: FencingToken,
        action: ErAction,
    ) {
        let _ = self
            .invocation_state_machine_manager
            .partition_sender()
            .send(FencedEffect {
                fencing_token,
                effect: Box::new(Effect {
                    invocation_id,
                    kind: EffectKind::ErAction { action },
                }),
                received_at: None,
            })
            .await;
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id
        )
    )]
    async fn handle_er_journal_event(
        &mut self,
        invocation_id: InvocationId,
        fencing_token: FencingToken,
        event: Event,
    ) {
        let _ = self
            .invocation_state_machine_manager
            .partition_sender()
            .send(FencedEffect {
                fencing_token,
                effect: Box::new(Effect {
                    invocation_id,
                    kind: EffectKind::JournalEvent {
                        event: RawEvent::from(event),
                    },
                }),
                received_at: None,
            })
            .await;
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id
        )
    )]
    async fn handle_er_task_end(
        &mut self,
        invocation_id: InvocationId,
        fencing_token: FencingToken,
        output: ResponseResult,
    ) {
        self.er_state_machines.remove(&invocation_id);
        self.status_store.on_end(&invocation_id);
        let _ = self
            .invocation_state_machine_manager
            .partition_sender()
            .send(FencedEffect {
                fencing_token,
                effect: Box::new(Effect {
                    invocation_id,
                    kind: EffectKind::ErEnd { output },
                }),
                received_at: None,
            })
            .await;
    }

    /// Not a failure: the invocation runs again, through the scheduler.
    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id
        )
    )]
    async fn handle_er_task_restart(
        &mut self,
        invocation_id: InvocationId,
        fencing_token: FencingToken,
    ) {
        self.er_state_machines.remove(&invocation_id);
        self.status_store.on_end(&invocation_id);
        let _ = self
            .invocation_state_machine_manager
            .partition_sender()
            .send(FencedEffect {
                fencing_token,
                effect: Box::new(Effect {
                    invocation_id,
                    kind: EffectKind::Yield {
                        reason: YieldReason::ExplicitRecoveryRestart,
                        error_event: None,
                        resume_at: None,
                    },
                }),
                received_at: None,
            })
            .await;
    }

    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id
        )
    )]
    async fn handle_er_task_suspend(
        &mut self,
        invocation_id: InvocationId,
        fencing_token: FencingToken,
        received_notifications: u32,
    ) {
        self.er_state_machines.remove(&invocation_id);
        self.status_store.on_end(&invocation_id);
        let _ = self
            .invocation_state_machine_manager
            .partition_sender()
            .send(FencedEffect {
                fencing_token,
                effect: Box::new(Effect {
                    invocation_id,
                    kind: EffectKind::ErSuspend {
                        received_notifications,
                    },
                }),
                received_at: None,
            })
            .await;
    }

    /// A failed attempt is reported with the effects of the durable execution family. Every
    /// retry goes through the scheduler.
    #[instrument(
        level = "trace",
        skip_all,
        fields(
            restate.invocation.id = %invocation_id
        )
    )]
    async fn handle_er_task_failed(
        &mut self,
        invocation_id: InvocationId,
        fencing_token: FencingToken,
        error: InvokerError,
    ) {
        let Some(mut sm) = self.er_state_machines.remove(&invocation_id) else {
            return;
        };
        self.status_store.on_end(&invocation_id);
        let outcome = sm.on_task_error(&error);
        warn_it!(
            error,
            restate.invocation.id = %invocation_id,
            restate.invocation.target = %sm.invocation_target,
            "Explicit recovery attempt {} failed: {outcome:?}", sm.attempt
        );
        let kind = match outcome {
            FailureOutcome::YieldForMemory { needed } => EffectKind::Yield {
                reason: YieldReason::ExhaustedMemoryBudget {
                    needed_memory: needed,
                },
                error_event: None,
                resume_at: None,
            },
            FailureOutcome::Retry {
                resume_at,
                retry_attempts,
            } => EffectKind::Yield {
                reason: YieldReason::TransientError {
                    retry_attempts,
                    retry_count_since_last_stored_command: 0,
                },
                error_event: Some(RawEvent::from(Event::TransientError(
                    error.into_transient_error_event(),
                ))),
                resume_at,
            },
            FailureOutcome::Pause => EffectKind::Paused {
                paused_event: RawEvent::from(Event::Paused(PausedEvent {
                    last_failure: Some(error.into_transient_error_event()),
                })),
            },
            FailureOutcome::Fail(error) => EffectKind::Failed(error),
        };
        let _ = self
            .invocation_state_machine_manager
            .partition_sender()
            .send(FencedEffect {
                fencing_token,
                effect: Box::new(Effect {
                    invocation_id,
                    kind,
                }),
                received_at: None,
            })
            .await;
    }

    /// Starts a query of the session object `service_id`: an attempt of its `__query` handler
    /// under an invocation id made up for it, as a shared handler. It takes an invoker
    /// concurrency slot and its initial memory now, or is answered `Busy`.
    #[instrument(
        level = "trace",
        skip_all,
        fields(
            rpc.service = %service_id.service_name,
            restate.invocation.target = %service_id,
        )
    )]
    fn handle_er_query(
        &mut self,
        options: &InvokerOptions,
        service_id: ServiceId,
        input: Bytes,
        reply: oneshot::Sender<QuerySessionObjectRpcResponse>,
    ) {
        let Some((concurrency, memory)) = self.er_query_capacity.try_reserve() else {
            trace!("No invoker capacity for a query of {service_id}");
            let _ = reply.send(QuerySessionObjectRpcResponse::Busy);
            return;
        };
        let invocation_target = InvocationTarget::VirtualObject {
            name: service_id.service_name,
            key: service_id.key,
            handler: ER_QUERY_HANDLER.into(),
            handler_ty: VirtualObjectHandlerType::Shared,
            scope: service_id.scope,
        };
        let invocation_id = InvocationId::generate(&invocation_target, None);
        let effects = EffectSink {
            tx: Rc::new(
                self.er_task_outputs
                    .sender(options.per_invocation_initial_memory.as_non_zero_usize()),
            ),
            invocation_id,
            // Queries are found by their invocation id alone.
            fencing_token: 0,
        };
        // Nothing is ever forwarded to a query; the sender only keeps the channel open.
        let (notifications_tx, notifications_rx) = mpsc::unbounded_channel();
        let reader = self
            .invocation_state_machine_manager
            .storage_reader()
            .clone();
        let budget = self.create_outbound_budget(options, memory);
        let abort_handle = self.invocation_task_runner.start_er_task(
            options,
            invocation_id,
            invocation_target,
            NonZeroU32::MIN,
            LimitKey::None,
            None,
            reader,
            effects,
            notifications_rx,
            &mut self.invocation_tasks,
            budget,
            Some(input),
        );
        debug!(restate.invocation.id = %invocation_id, "Started a query");
        self.er_queries.insert(
            invocation_id,
            ErQuery {
                reply,
                abort_handle,
                _notifications: notifications_tx,
                _concurrency: concurrency,
            },
        );
    }

    /// Answers a query with how its attempt ended, and releases what it held.
    fn handle_er_query_end(&mut self, invocation_id: InvocationId, output: ErTaskOutput) {
        let Some(query) = self.er_queries.remove(&invocation_id) else {
            return;
        };
        let response = match output {
            ErTaskOutput::End(ResponseResult::Success(body)) => {
                QuerySessionObjectRpcResponse::Output { body }
            }
            ErTaskOutput::End(ResponseResult::Failure(error)) => {
                QuerySessionObjectRpcResponse::Failure {
                    code: u16::from(error.code()).into(),
                    message: error.message().to_owned(),
                }
            }
            ErTaskOutput::Restart | ErTaskOutput::Suspend { .. } => {
                QuerySessionObjectRpcResponse::Failed {
                    message: "the query was shut down before it returned".to_owned(),
                }
            }
            ErTaskOutput::Failed(InvokerError::NoDeploymentForService) => {
                QuerySessionObjectRpcResponse::NotSessionObject
            }
            ErTaskOutput::Failed(InvokerError::OutOfMemory(_)) => {
                QuerySessionObjectRpcResponse::Busy
            }
            ErTaskOutput::Failed(error) => {
                debug!(restate.invocation.id = %invocation_id, %error, "Query failed");
                QuerySessionObjectRpcResponse::Failed {
                    message: error.to_string(),
                }
            }
        };
        let _ = query.reply.send(response);
    }

    // --- Helpers

    /// Aborts the running explicit recovery attempt of the invocation, if any.
    fn abort_er(&mut self, invocation_id: &InvocationId) -> bool {
        if let Some(sm) = self.er_state_machines.remove(invocation_id) {
            trace!(restate.invocation.id = %invocation_id, "Aborting explicit recovery attempt {}", sm.attempt);
            sm.abort_handle.abort();
            self.status_store.on_end(invocation_id);
            true
        } else {
            false
        }
    }

    async fn handle_error_event(
        &mut self,
        invocation_id: InvocationId,
        error: InvokerError,
        mut ism: InvocationStateMachine,
        received_at: tokio::time::Instant,
    ) {
        let attempt_deployment_id = ism.attempt_deployment_id();

        // Call handle_task_error with a closure that registers the timer.
        // We need to capture the duration for logging and status updates.
        let result = ism.handle_task_error(
            error.is_transient(),
            error.requested_error_behavior(),
            error.should_bump_start_message_retry_count_since_last_stored_entry(),
            |duration| self.retry_timers.insert(invocation_id, duration),
        );

        match result {
            OnTaskError::Retrying(next_retry_timer_duration) => {
                counter!(INVOKER_INVOCATION_TASKS,
                    "status" => TASK_OP_FAILED,
                    "transient" => "true",
                    "partition_id" => self.invoker_id_label.clone()
                )
                .increment(1);
                if let Some(error_stacktrace) = error.error_stacktrace() {
                    // The error details is treated differently from the pretty printer,
                    // makes sure it prints at the end of the log the spammy exception
                    warn_it!(
                        error,
                        restate.invocation.id = %invocation_id,
                        restate.invocation.target = %ism.invocation_target,
                        restate.invocation.error.stacktrace = %error_stacktrace,
                        restate.deployment.id = %attempt_deployment_id,
                        "Invocation error, retrying in {}.",
                        next_retry_timer_duration.friendly());
                } else {
                    warn_it!(
                        error,
                        restate.invocation.id = %invocation_id,
                        restate.invocation.target = %ism.invocation_target,
                        restate.deployment.id = %attempt_deployment_id,
                        "Invocation error, retrying in {}.",
                        next_retry_timer_duration.friendly());
                }
                trace!("Invocation state: {:?}.", ism.invocation_state_debug());
                let next_retry_at = SystemTime::now() + next_retry_timer_duration;

                let journal_v2_related_command_type =
                    if let InvokerError::SdkV2(SdkInvocationErrorV2 {
                        related_command: Some(ref related_entry),
                        ..
                    }) = error
                    {
                        related_entry
                            .related_entry_type
                            .and_then(|e| e.try_as_command_ref().copied())
                    } else {
                        None
                    };
                let invocation_error_report = error.into_invocation_error_report();
                let event = TransientErrorEvent {
                    error_code: invocation_error_report.err.code(),
                    error_message: invocation_error_report.err.message().to_owned(),
                    // Note from the review:
                    //  The stacktrace might be very long, but trimming it is not a piece of cake.
                    //  That's because some languages (Python!) have the stacktrace in reverse,
                    //  so it's hard here to decide whether to just drop the suffix or the prefix.
                    error_stacktrace: invocation_error_report
                        .err
                        .stacktrace()
                        .map(|s| s.to_owned()),
                    restate_doc_error_code: invocation_error_report
                        .doc_error_code
                        .map(|c| c.code().to_owned()),
                    related_command_index: invocation_error_report.related_entry_index,
                    related_command_name: invocation_error_report.related_entry_name.clone(),
                    related_command_type: journal_v2_related_command_type,
                };

                // Some trivial deduplication here: if we already sent this transient error in the previous retry, don't send it again
                if ism.should_emit_transient_error_event(&event) {
                    let _ = self
                        .invocation_state_machine_manager
                        .partition_sender()
                        .send(fence(
                            ism.fencing_token,
                            Some(received_at),
                            Effect {
                                invocation_id,
                                kind: EffectKind::JournalEvent {
                                    event: RawEvent::from(Event::TransientError(event)),
                                },
                            },
                        ))
                        .await;
                }

                self.status_store.on_failure(
                    invocation_id,
                    invocation_error_report,
                    Some(next_retry_at),
                );

                // Timer was already registered inside handle_task_error via the closure
                self.invocation_state_machine_manager
                    .register_invocation(invocation_id, ism);
            }
            OnTaskError::RetryViaScheduler {
                retry_after,
                retry_attempts,
                retry_count_since_last_stored_command,
            } => {
                counter!(INVOKER_INVOCATION_TASKS,
                    "status" => TASK_OP_FAILED,
                    "transient" => "true",
                    "partition_id" => self.invoker_id_label.clone()
                )
                .increment(1);
                warn_it!(
                        error,
                        restate.invocation.id = %invocation_id,
                        restate.invocation.target = %ism.invocation_target,
                        restate.deployment.id = %attempt_deployment_id,
                        "[{}] Invocation error, retrying via the scheduler after at least {}.",
                        ism.retry_attempts(),
                        retry_after.friendly());
                trace!("Invocation state: {:?}.", ism.invocation_state_debug());

                let journal_v2_related_command_type =
                    if let InvokerError::SdkV2(SdkInvocationErrorV2 {
                        related_command: Some(ref related_entry),
                        ..
                    }) = error
                    {
                        related_entry
                            .related_entry_type
                            .and_then(|e| e.try_as_command_ref().copied())
                    } else {
                        None
                    };
                let invocation_error_report = error.into_invocation_error_report();
                let error_event = TransientErrorEvent {
                    error_code: invocation_error_report.err.code(),
                    error_message: invocation_error_report.err.message().to_owned(),
                    error_stacktrace: invocation_error_report
                        .err
                        .stacktrace()
                        .map(|s| s.to_owned()),
                    restate_doc_error_code: invocation_error_report
                        .doc_error_code
                        .map(|c| c.code().to_owned()),
                    related_command_index: invocation_error_report.related_entry_index,
                    related_command_name: invocation_error_report.related_entry_name.clone(),
                    related_command_type: journal_v2_related_command_type,
                };

                // Some trivial deduplication here: if we already sent this transient error in the previous retry, don't send it again
                let error_event = ism
                    .should_emit_transient_error_event(&error_event)
                    .then(|| RawEvent::from(Event::TransientError(error_event)));

                self.status_store.on_end(&invocation_id);

                let _ = self
                    .invocation_state_machine_manager
                    .partition_sender()
                    .send(fence(
                        ism.fencing_token,
                        Some(received_at),
                        Effect {
                            invocation_id,
                            kind: EffectKind::Yield {
                                reason: YieldReason::TransientError {
                                    retry_attempts,
                                    retry_count_since_last_stored_command,
                                },
                                error_event,
                                resume_at: Some(RoughTimestamp::from_unix_millis_ceil(
                                    MillisSinceEpoch::now() + retry_after,
                                )),
                            },
                        },
                    ))
                    .await;
            }
            OnTaskError::Pause => {
                counter!(INVOKER_INVOCATION_TASKS,
                    "status" => TASK_OP_FAILED,
                    "transient" => "false",
                    "partition_id" => self.invoker_id_label.clone()
                )
                .increment(1);
                warn_it!(
                    error,
                    restate.invocation.id = %invocation_id,
                    restate.invocation.target = %ism.invocation_target,
                    restate.deployment.id = %attempt_deployment_id,
                    "Error when executing the invocation, pausing the invocation.");
                self.status_store.on_end(&invocation_id);

                let journal_v2_related_command_type =
                    if let InvokerError::SdkV2(SdkInvocationErrorV2 {
                        related_command: Some(ref related_entry),
                        ..
                    }) = error
                    {
                        related_entry
                            .related_entry_type
                            .and_then(|e| e.try_as_command_ref().copied())
                    } else {
                        None
                    };
                let invocation_error_report = error.into_invocation_error_report();
                let paused_event = PausedEvent {
                    last_failure: Some(TransientErrorEvent {
                        error_code: invocation_error_report.err.code(),
                        error_message: invocation_error_report.err.message().to_owned(),
                        // Note from the review:
                        //  The stacktrace might be very long, but trimming it is not a piece of cake.
                        //  That's because some languages (Python!) have the stacktrace in reverse,
                        //  so it's hard here to decide whether to just drop the suffix or the prefix.
                        error_stacktrace: invocation_error_report
                            .err
                            .stacktrace()
                            .map(|s| s.to_owned()),
                        restate_doc_error_code: invocation_error_report
                            .doc_error_code
                            .map(|c| c.code().to_owned()),
                        related_command_index: invocation_error_report.related_entry_index,
                        related_command_name: invocation_error_report.related_entry_name.clone(),
                        related_command_type: journal_v2_related_command_type,
                    }),
                };

                let _ = self
                    .invocation_state_machine_manager
                    .partition_sender()
                    .send(fence(
                        ism.fencing_token,
                        Some(received_at),
                        Effect {
                            invocation_id,
                            kind: EffectKind::Paused {
                                paused_event: RawEvent::from(Event::Paused(paused_event)),
                            },
                        },
                    ))
                    .await;
            }
            OnTaskError::Fail => {
                counter!(INVOKER_INVOCATION_TASKS,
                    "status" => TASK_OP_FAILED,
                    "transient" => "false",
                    "partition_id" => self.invoker_id_label.clone()
                )
                .increment(1);
                warn_it!(
                    error,
                    restate.invocation.id = %invocation_id,
                    restate.invocation.target = %ism.invocation_target,
                    restate.deployment.id = %attempt_deployment_id,
                    "Error when executing the invocation, not going to retry.");
                self.status_store.on_end(&invocation_id);

                let _ = self
                    .invocation_state_machine_manager
                    .partition_sender()
                    .send(fence(
                        ism.fencing_token,
                        Some(received_at),
                        Effect {
                            invocation_id,
                            kind: EffectKind::Failed(error.into_invocation_error()),
                        },
                    ))
                    .await;
            }
        }
    }

    /// Create a per-invocation memory budget from the given initial memory leases.
    ///
    /// Creates the outbound memory budget for an invocation.
    ///
    /// The upper bound caps how much memory a single invocation may use. It is
    /// `per_invocation_memory_limit`, which always covers the largest entry the invoker
    /// accepts from a service.
    fn create_outbound_budget(
        &self,
        options: &InvokerOptions,
        initial_memory_lease: MemoryLease,
    ) -> LocalMemoryPool {
        let upper_bound = options.per_invocation_memory_limit();
        let min_reserved = ByteCount::from(initial_memory_lease.size().as_usize());
        LocalMemoryPool::new(
            initial_memory_lease.budget().clone(),
            initial_memory_lease,
            min_reserved,
            upper_bound,
        )
    }

    fn start_invocation_task(
        &mut self,
        options: &InvokerOptions,
        storage_reader: IR,
        invocation_id: InvocationId,
        mut ism: InvocationStateMachine,
        budget: LocalMemoryPool,
    ) {
        // If an in-flight state machine for this invocation already exists, abort it before
        // starting the new task. This happens when a fresh Invoke/VQInvoke races a previous
        // attempt that hasn't been removed yet (e.g. its abort is still in flight). Without this,
        // `register_invocation` would silently overwrite the old ISM, leaking its task — which
        // would keep running and could still emit now-stale effects. (No-op on the retry path,
        // which removes the ISM before re-starting it.)
        if let Some((_, _, mut old_ism)) = self
            .invocation_state_machine_manager
            .remove_invocation(&invocation_id)
        {
            if let Some(timer_key) = old_ism.take_retry_timer_key() {
                self.retry_timers.try_remove(&timer_key);
            }
            trace!(
                restate.invocation.id = %invocation_id,
                "Aborting previous in-flight state machine before starting a new attempt"
            );
            old_ism.abort();
        }

        // Start the InvocationTask
        let (completions_tx, completions_rx) = mpsc::unbounded_channel();
        let abort_handle = self.invocation_task_runner.start_invocation_task(
            options,
            invocation_id,
            ism.fencing_token,
            ism.invocation_target.clone(),
            ism.limit_key.clone(),
            ism.idempotency_key.clone(),
            ism.start_message_retry_count_since_last_stored_command,
            storage_reader,
            self.task_outputs
                .sender(options.per_invocation_initial_memory.as_non_zero_usize()),
            completions_rx,
            &mut self.invocation_tasks,
            budget,
        );

        // Transition the state machine, and store it
        self.status_store.on_start(invocation_id);
        ism.start(abort_handle, completions_tx);
        trace!(
            restate.invocation.target = %ism.invocation_target,
            "Invocation task started state. Invocation state: {:?}",
            ism.invocation_state_debug()
        );
        counter!(
            INVOKER_INVOCATION_TASKS,
            "status" => TASK_OP_STARTED,
            "partition_id" => self.invoker_id_label.clone()
        )
        .increment(1);
        self.invocation_state_machine_manager
            .register_invocation(invocation_id, ism);
    }

    fn handle_retry_event<FN>(
        &mut self,
        options: &InvokerOptions,
        invocation_id: InvocationId,
        f: FN,
    ) where
        FN: FnOnce(&mut InvocationStateMachine),
    {
        if let Some((_, storage_reader, mut ism)) = self
            .invocation_state_machine_manager
            .remove_invocation(&invocation_id)
        {
            f(&mut ism);
            if ism.is_ready_to_retry() {
                trace!(
                    restate.invocation.target = %ism.invocation_target,
                    "Going to retry now");
                let storage_reader = storage_reader.clone();
                // Reuse the budget stashed on the ISM from the previous attempt
                let budget = ism
                    .budget
                    .take()
                    .expect("Invocation budget must be present when retrying");
                self.start_invocation_task(options, storage_reader, invocation_id, ism, budget);
            } else {
                trace!(
                    restate.invocation.target = %ism.invocation_target,
                    "Not going to retry. Invocation state: {:?}",
                    ism.invocation_state_debug()
                );
                // Not ready for retrying yet
                self.invocation_state_machine_manager
                    .register_invocation(invocation_id, ism);
            }
        } else {
            // If no state machine is registered, the PP will send a new invoke
            trace!("No state machine found for given retry event");
        }
    }
}

// Test helpers and mocks
#[cfg(test)]
pub mod test_util;

#[cfg(test)]
mod tests {
    use super::*;

    use std::future::pending;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use googletest::prelude::*;
    use test_log::test;
    use tokio::sync::mpsc;

    use restate_core::{TaskCenter, TaskKind};
    use restate_memory::OutOfMemoryKind;
    use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
    use restate_test_util::check;
    use restate_types::config::InvokerOptionsBuilder;
    use restate_types::deployment::{DeploymentAddress, Headers};
    use restate_types::errors::{InvocationError, codes};
    use restate_types::identifiers::ServiceRevision;
    use restate_types::invocation::ServiceType;
    use restate_types::journal_events::EventType;
    use restate_types::journal_v2::{Command, Encoder, Entry, OutputCommand, OutputResult};
    use restate_types::live::Constant;
    use restate_types::retries::{RetryIter, RetryPolicy};
    use restate_types::schema::deployment::Deployment;
    use restate_types::schema::invocation_target::{
        InvocationAttemptOptions, InvocationTargetMetadata, OnMaxAttempts,
    };
    use restate_types::schema::service::ServiceMetadata;
    use restate_types::service_protocol::ServiceProtocolVersion;
    use restate_types::vqueues::VQueueId;
    use restate_util_bytecount::NonZeroByteCount;
    use restate_util_time::FriendlyDuration;
    use restate_worker_api::invoker::InvokerHandle;
    use restate_worker_api::resources::ReservedResources;

    use crate::error::{
        InvocationMemoryExhausted, InvokerError, RequestedErrorBehavior, SdkInvocationErrorV2,
    };
    use crate::test_util::EmptyStorageReader;

    // -- Mocks

    impl<ITR, Schemas, IR> ServiceInner<ITR, Schemas, IR>
    where
        IR: InvocationReader + Clone + Send + Sync + 'static,
        Schemas: DeploymentResolver + InvocationTargetResolver + Clone + Send + Sync + 'static,
    {
        #[allow(clippy::type_complexity)]
        fn mock(
            invocation_task_runner: ITR,
            schemas: Schemas,
            storage_reader: IR,
        ) -> (
            mpsc::UnboundedSender<InputCommand>,
            mpsc::UnboundedSender<
                restate_futures_util::command::Command<KeyRange, Vec<InvocationStatusReport>>,
            >,
            mpsc::Receiver<FencedEffect>,
            Self,
        ) {
            let (input_tx, input_rx) = mpsc::unbounded_channel();
            let (status_tx, status_rx) = mpsc::unbounded_channel();
            let (output_tx, output_rx) = mpsc::channel(1024);

            let mut service_inner = Self {
                input_rx,
                status_rx,
                task_outputs: Default::default(),
                invocation_task_runner,
                schemas: Live::from_value(schemas),
                invocation_tasks: Default::default(),
                retry_timers: Default::default(),
                last_retry_timer_compact: Instant::now(),
                invoker_id_label: Arc::from("0"),
                status_store: Default::default(),
                invocation_state_machine_manager: InvocationStateMachineManager::new(
                    KeyRange::new(0, 0),
                    storage_reader,
                    output_tx,
                ),
                er_state_machines: Default::default(),
                er_task_outputs: Default::default(),
                er_queries: Default::default(),
                er_query_capacity: ErQueryCapacity::new(&InvokerCapacity::new_unlimited()),
            };
            service_inner
                .invocation_state_machine_manager
                .set_eager_suspension_min_idle(Duration::ZERO);
            (input_tx, status_tx, output_rx, service_inner)
        }

        /// Helper for tests: Start an invocation through the vqueue path with an empty permit.
        fn handle_invoke(
            &mut self,
            options: &InvokerOptions,
            invocation_id: InvocationId,
            fencing_token: FencingToken,
            invocation_target: InvocationTarget,
        ) where
            ITR: InvocationTaskRunner<IR>,
        {
            self.handle_vqueue_invoke(
                options,
                VQueueInvokeCommand {
                    qid: VQueueId::custom(invocation_id.partition_key(), invocation_id.to_string()),
                    permit: ReservedResources::new_empty(),
                    invocation_id,
                    fencing_token,
                    invocation_target,
                    limit_key: LimitKey::None,
                    idempotency_key: None,
                    explicit_recovery_attempt: None,
                },
            )
        }

        /// Helper for tests: Process the registered retry timers until all timers have fired.
        async fn process_retry_timers(&mut self, options: &InvokerOptions)
        where
            ITR: InvocationTaskRunner<IR>,
        {
            while let Some(expired) = self.retry_timers.next().await {
                let timer_key = expired.key();
                let invocation_id = expired.into_inner();
                self.handle_retry_timer_fired(options, invocation_id, timer_key);
            }
        }

        /// Helper for tests: checks if an invocation is marked suspendable.
        fn is_suspendable(&mut self, invocation_id: &InvocationId) -> bool {
            self.invocation_state_machine_manager
                .resolve_invocation(invocation_id)
                .is_some_and(|(_, ism)| ism.suspendable_seq().is_some())
        }

        /// Helper for tests: checks if an invocation was told to suspend eagerly.
        fn requested_eager_suspension(&self, invocation_id: &InvocationId) -> bool {
            self.invocation_state_machine_manager
                .requested_eager_suspension(invocation_id)
        }

        /// Helper for tests: checks if an invocation's ISM is in WaitingRetry state.
        fn is_invocation_waiting_retry(&mut self, invocation_id: &InvocationId) -> bool {
            self.invocation_state_machine_manager
                .resolve_invocation(invocation_id)
                .is_some_and(|(_, ism)| ism.take_retry_timer_key().is_some())
        }
    }

    impl<IR, F, Fut> InvocationTaskRunner<IR> for F
    where
        F: Fn(
            InvocationId,
            InvocationTarget,
            IR,
            fair_channel::Sender<InvocationTaskOutput>,
            mpsc::UnboundedReceiver<Notification>,
        ) -> Fut,
        IR: InvocationReader + Clone + Send + Sync + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        fn start_invocation_task(
            &self,
            _options: &InvokerOptions,
            invocation_id: InvocationId,
            _fencing_token: FencingToken,
            invocation_target: InvocationTarget,
            _limit_key: LimitKey<ReString>,
            _idempotency_key: Option<ReString>,
            _retry_count_since_last_stored_entry: u32,
            storage_reader: IR,
            invoker_tx: fair_channel::Sender<InvocationTaskOutput>,
            invoker_rx: mpsc::UnboundedReceiver<Notification>,
            task_pool: &mut JoinSet<()>,
            _budget: LocalMemoryPool,
        ) -> AbortHandle {
            spawn_invocation_task(
                task_pool,
                "invocation-task-fn",
                (*self)(
                    invocation_id,
                    invocation_target,
                    storage_reader,
                    invoker_tx,
                    invoker_rx,
                ),
            )
        }

        fn start_er_task(
            &self,
            _options: &InvokerOptions,
            _invocation_id: InvocationId,
            _invocation_target: InvocationTarget,
            _attempt: NonZeroU32,
            _limit_key: LimitKey<ReString>,
            _idempotency_key: Option<ReString>,
            _storage_reader: IR,
            _effects: EffectSink,
            _notifications: mpsc::UnboundedReceiver<ErNotification>,
            task_pool: &mut JoinSet<()>,
            _budget: LocalMemoryPool,
            _query: Option<Bytes>,
        ) -> AbortHandle {
            // Explicit recovery attempts are not mocked: just pending.
            task_pool.spawn(pending())
        }
    }

    // Just pending
    impl<SR> InvocationTaskRunner<SR> for ()
    where
        SR: InvocationReader + Clone + Send + Sync + 'static,
    {
        fn start_invocation_task(
            &self,
            _options: &InvokerOptions,
            _invocation_id: InvocationId,
            _fencing_token: FencingToken,
            _invocation_target: InvocationTarget,
            _limit_key: LimitKey<ReString>,
            _idempotency_key: Option<ReString>,
            _retry_count_since_last_stored_entry: u32,
            _storage_reader: SR,
            _invoker_tx: fair_channel::Sender<InvocationTaskOutput>,
            _invoker_rx: mpsc::UnboundedReceiver<Notification>,
            task_pool: &mut JoinSet<()>,
            _budget: LocalMemoryPool,
        ) -> AbortHandle {
            task_pool.spawn(pending())
        }

        fn start_er_task(
            &self,
            _options: &InvokerOptions,
            _invocation_id: InvocationId,
            _invocation_target: InvocationTarget,
            _attempt: NonZeroU32,
            _limit_key: LimitKey<ReString>,
            _idempotency_key: Option<ReString>,
            _storage_reader: SR,
            _effects: EffectSink,
            _notifications: mpsc::UnboundedReceiver<ErNotification>,
            task_pool: &mut JoinSet<()>,
            _budget: LocalMemoryPool,
            _query: Option<Bytes>,
        ) -> AbortHandle {
            // Explicit recovery attempts are not mocked: just pending.
            task_pool.spawn(pending())
        }
    }

    impl<SR> InvocationTaskRunner<SR> for Arc<AtomicUsize>
    where
        SR: InvocationReader + Clone + Send + Sync + 'static,
    {
        fn start_invocation_task(
            &self,
            _options: &InvokerOptions,
            _invocation_id: InvocationId,
            _fencing_token: FencingToken,
            _invocation_target: InvocationTarget,
            _limit_key: LimitKey<ReString>,
            _idempotency_key: Option<ReString>,
            _retry_count_since_last_stored_entry: u32,
            _storage_reader: SR,
            _invoker_tx: fair_channel::Sender<InvocationTaskOutput>,
            _invoker_rx: mpsc::UnboundedReceiver<Notification>,
            task_pool: &mut JoinSet<()>,
            _budget: LocalMemoryPool,
        ) -> AbortHandle {
            self.fetch_add(1, Ordering::SeqCst);
            task_pool.spawn(pending())
        }

        fn start_er_task(
            &self,
            _options: &InvokerOptions,
            _invocation_id: InvocationId,
            _invocation_target: InvocationTarget,
            _attempt: NonZeroU32,
            _limit_key: LimitKey<ReString>,
            _idempotency_key: Option<ReString>,
            _storage_reader: SR,
            _effects: EffectSink,
            _notifications: mpsc::UnboundedReceiver<ErNotification>,
            task_pool: &mut JoinSet<()>,
            _budget: LocalMemoryPool,
            _query: Option<Bytes>,
        ) -> AbortHandle {
            // Explicit recovery attempts are not mocked: just pending.
            task_pool.spawn(pending())
        }
    }

    #[derive(Debug, Clone, Default)]
    pub(crate) struct MockSchemas(Option<RetryPolicy>, Option<OnMaxAttempts>);

    impl DeploymentResolver for MockSchemas {
        fn resolve_latest_deployment_for_service(&self, _: impl AsRef<str>) -> Option<Deployment> {
            None
        }

        fn find_deployment(
            &self,
            _: &DeploymentAddress,
            _: &Headers,
        ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
            None
        }

        fn get_deployment(&self, _: &DeploymentId) -> Option<Deployment> {
            None
        }

        fn get_deployment_and_services(
            &self,
            _: &DeploymentId,
        ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
            None
        }

        fn get_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)> {
            vec![]
        }
    }

    impl InvocationTargetResolver for MockSchemas {
        fn resolve_latest_invocation_target(
            &self,
            _service_name: impl AsRef<str>,
            _handler_name: impl AsRef<str>,
        ) -> Option<InvocationTargetMetadata> {
            None
        }

        fn resolve_invocation_attempt_options(
            &self,
            _: &DeploymentId,
            _: impl AsRef<str>,
            _: impl AsRef<str>,
        ) -> Option<InvocationAttemptOptions> {
            None
        }

        fn resolve_latest_service_type(&self, _: impl AsRef<str>) -> Option<ServiceType> {
            None
        }

        fn resolve_invocation_retry_policy(
            &self,
            _: Option<&DeploymentId>,
            _: impl AsRef<str>,
            _: impl AsRef<str>,
        ) -> (RetryIter<'static>, OnMaxAttempts) {
            (
                self.0
                    .clone()
                    .unwrap_or_else(|| {
                        RetryPolicy::exponential(Duration::from_millis(100), 2.0, None, None)
                    })
                    .into_iter(),
                self.1.unwrap_or(OnMaxAttempts::Kill),
            )
        }
    }

    #[test(restate_core::test(flavor = "local"))]
    async fn spawn_invocation_task_carries_task_center_context() {
        let mut task_pool: JoinSet<()> = JoinSet::new();
        let (tx, rx) = tokio::sync::oneshot::channel();
        spawn_invocation_task(&mut task_pool, "test-invocation-task", async move {
            let _ = TaskCenter::current();
            let _ = tx.send(());
        });

        rx.await.expect("task ran with TaskCenter context");
        task_pool
            .join_next()
            .await
            .expect("task completes")
            .expect("task doesn't panic");
    }

    #[test(restate_core::test(flavor = "local"))]
    async fn input_order_is_maintained() {
        let invoker_options = InvokerOptionsBuilder::default()
            .inactivity_timeout(FriendlyDuration::ZERO)
            .abort_timeout(FriendlyDuration::ZERO)
            .disable_eager_state(false)
            .message_size_warning(NonZeroUsize::new(1024).unwrap().into())
            .message_size_limit(None)
            .build()
            .unwrap();

        let (output_tx, mut output_rx) = mpsc::channel(1);

        let service = Service::new(
            0,
            KeyRange::new(0, 0),
            EmptyStorageReader,
            output_tx,
            // all invocations are unknown leading to immediate retries
            Live::from_value(MockSchemas(
                // fixed amount of retries so that an invocation eventually completes with a failure
                Some(RetryPolicy::fixed_delay(Duration::ZERO, Some(1))),
                Some(OnMaxAttempts::Kill),
            )),
            ServiceClient::from_options(
                &ServiceClientOptions::default(),
                AssumeRoleCacheMode::None,
            )
            .unwrap(),
            &InvokerCapacity::new_unlimited(),
        );

        let mut handle = service.handle();

        let invoker_task = TaskCenter::spawn_unmanaged_local(
            TaskKind::SystemService,
            "invoker",
            service.run(Constant::new(invoker_options)),
        )
        .unwrap()
        .into_guard();

        let invocation_target = InvocationTarget::mock_service();
        let invocation_id = InvocationId::mock_generate(&invocation_target);

        handle
            .vqueue_invoke(
                VQueueId::custom(invocation_id.partition_key(), invocation_id.to_string()),
                ReservedResources::new_empty(),
                invocation_id,
                0,
                invocation_target,
                LimitKey::None,
                None,
                None,
            )
            .unwrap();

        // Make sure invocation inputs are processed in order and produce an output effect.
        check!(let Some(_) = output_rx.recv().await);

        invoker_task.cancel_and_wait().await.unwrap();
    }

    #[test(restate_core::test(flavor = "local", start_paused = true))]
    async fn notification_triggers_retry() {
        let invoker_options = InvokerOptionsBuilder::default()
            .inactivity_timeout(FriendlyDuration::ZERO)
            .abort_timeout(FriendlyDuration::ZERO)
            .disable_eager_state(false)
            .message_size_warning(NonZeroUsize::new(1024).unwrap().into())
            .message_size_limit(None)
            .build()
            .unwrap();

        let invocation_id = InvocationId::mock_random();
        let invocation_target = InvocationTarget::mock_virtual_object();

        // Create a mock ServiceInner that tracks when an invocation task is started
        let (task_started_tx, mut task_started_rx) = mpsc::channel(1);
        let (_, _status_tx, _effects_rx, mut service_inner) = ServiceInner::mock(
            move |invocation_id, invocation_target, _storage_reader, _invoker_tx, _invoker_rx| {
                let task_started_tx = task_started_tx.clone();
                async move {
                    // Signal that the task has started
                    let _ = task_started_tx
                        .send((invocation_id, invocation_target))
                        .await;
                    // Never end
                    pending::<()>().await
                }
            },
            MockSchemas(
                // fixed amount of retries so that an invocation eventually completes with a failure
                Some(RetryPolicy::fixed_delay(Duration::ZERO, Some(1))),
                Some(OnMaxAttempts::Kill),
            ),
            EmptyStorageReader,
        );

        // Create an invocation state machine and register it with an in-flight notification proposal
        let mut ism = InvocationStateMachine::create(
            VQueueId::custom(invocation_id.partition_key(), invocation_id.to_string()),
            ReservedResources::new_empty(),
            0,
            invocation_target.clone(),
            LimitKey::None,
            None,
            RetryPolicy::fixed_delay(Duration::from_millis(100), None).into_iter(),
            OnMaxAttempts::Kill,
        );
        let (tx, _rx) = mpsc::unbounded_channel();
        ism.start(tokio::spawn(async {}).abort_handle(), tx);

        // Add a notification proposal
        ism.notify_new_notification_proposal(
            NotificationType::Completion(CompletionType::Run),
            NotificationId::CompletionId(1),
            false,
        );

        // Register the ISM and use handle_invocation_task_failed to put it in WaitingRetry state.
        // This will register the timer in the real DelayQueue.
        service_inner
            .invocation_state_machine_manager
            .register_invocation(invocation_id, ism);
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                InvokerError::SdkV2(SdkInvocationErrorV2::unknown()),
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;

        // Fire the retry timer using the helper that retrieves the key from the ISM
        service_inner.process_retry_timers(&invoker_options).await;

        // Send the notification with completion id 1
        service_inner.handle_notification(
            &invoker_options,
            invocation_id,
            0, // entry index does not matter as we are not reading this notification
            NotificationId::CompletionId(1),
        );

        let (id, target) = task_started_rx.recv().await.unwrap();
        assert_eq!(id, invocation_id);
        assert_eq!(target, invocation_target);
    }

    #[test(restate_core::test(flavor = "local", start_paused = true))]
    async fn status_store_clears_last_failure_on_new_command() {
        let invocation_id = InvocationId::mock_random();

        let (_, _status_tx, _effects_rx, mut service_inner) =
            ServiceInner::mock((), MockSchemas::default(), EmptyStorageReader);

        // Start an invocation with epoch 0
        service_inner.handle_invoke(
            &InvokerOptions::default(),
            invocation_id,
            0,
            InvocationTarget::mock_virtual_object(),
        );

        // Simulate a transient failure to populate last_retry_attempt_failure
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                InvokerError::SdkV2(SdkInvocationErrorV2::unknown()),
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;

        // After failure, the status store should record the last failure
        let report = service_inner
            .status_store
            .resolve_invocation(&invocation_id)
            .expect("status report exists after failure");
        assert!(
            report.last_retry_attempt_failure().is_some(),
            "expected last_retry_attempt_failure to be set"
        );

        // Trigger the retry
        service_inner
            .process_retry_timers(&InvokerOptions::default())
            .await;

        // Now a new command proposal should clear the last failure (progress made)
        service_inner
            .handle_new_command(
                invocation_id,
                1,
                ServiceProtocolV4Codec::encode_entry(Entry::Command(Command::Output(
                    OutputCommand {
                        result: OutputResult::Success(Bytes::default()),
                        name: Default::default(),
                    },
                )))
                .try_as_command()
                .unwrap(),
                false,
                tokio::time::Instant::now(),
            )
            .await;

        let report_after = service_inner
            .status_store
            .resolve_invocation(&invocation_id)
            .expect("status report exists after new command");
        assert!(
            report_after.last_retry_attempt_failure().is_none(),
            "expected last_retry_attempt_failure to be cleared after new command"
        );
    }

    #[test(restate_core::test(flavor = "local", start_paused = true))]
    async fn transient_error_event_deduplication() {
        // Enable proposing events and keep timers short for the test
        let invoker_options = InvokerOptionsBuilder::default()
            .inactivity_timeout(FriendlyDuration::ZERO)
            .abort_timeout(FriendlyDuration::ZERO)
            .disable_eager_state(false)
            .build()
            .unwrap();

        let invocation_id = InvocationId::mock_random();

        // Mock service
        let (_, _status_tx, mut effects_rx, mut service_inner) = ServiceInner::mock(
            (),
            MockSchemas(
                // fixed amount of retries so that an invocation eventually completes with a failure
                Some(RetryPolicy::fixed_delay(Duration::ZERO, Some(3))),
                Some(OnMaxAttempts::Kill),
            ),
            EmptyStorageReader,
        );

        // Start invocation epoch 0
        service_inner.handle_invoke(
            &invoker_options,
            invocation_id,
            0,
            InvocationTarget::mock_virtual_object(),
        );

        // Select protocol V4 to allow proposing events
        service_inner.handle_pinned_deployment(
            invocation_id,
            PinnedDeployment::new(DeploymentId::new(), ServiceProtocolVersion::V4),
            false, // has_changed = false -> directly selects protocol without emitting effect
        );

        // First transient error (A) -> should propose a TransientError event
        let error_a = InvokerError::SdkV2(SdkInvocationErrorV2 {
            related_command: None,
            requested_error_behavior: RequestedErrorBehavior::RetryWithIntervalOverride(
                Duration::from_millis(1),
            ),
            error: InvocationError::new(codes::INTERNAL, "boom").into(),
        });
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                error_a,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;
        assert_that!(
            *effects_rx
                .try_recv()
                .expect("expected a proposed transient error event")
                .effect,
            pat!(Effect {
                invocation_id: eq(invocation_id),
                kind: pat!(EffectKind::JournalEvent {
                    event: predicate(|e: &RawEvent| e.ty() == EventType::TransientError)
                })
            })
        );

        // Fire the timer to let the invocation go back to in flight
        service_inner.process_retry_timers(&invoker_options).await;

        // Same transient error (A again) -> should NOT propose a new event
        let error_a_same = InvokerError::SdkV2(SdkInvocationErrorV2 {
            related_command: None,
            requested_error_behavior: RequestedErrorBehavior::RetryWithIntervalOverride(
                Duration::from_millis(1),
            ),
            error: InvocationError::new(codes::INTERNAL, "boom").into(),
        });
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                error_a_same,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;
        assert!(
            effects_rx.try_recv().is_err(),
            "duplicate transient error event should not be proposed"
        );

        // Fire the timer to let the invocation go back to in flight
        service_inner.process_retry_timers(&invoker_options).await;

        // Different transient error (B: different message) -> should propose a new event
        let error_b = InvokerError::SdkV2(SdkInvocationErrorV2 {
            related_command: None,
            requested_error_behavior: RequestedErrorBehavior::RetryWithIntervalOverride(
                Duration::from_millis(1),
            ),
            error: InvocationError::new(codes::INTERNAL, "boom-2").into(),
        });
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                error_b,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;
        assert_that!(
            *effects_rx
                .try_recv()
                .expect("expected a newly proposed transient error event for different content")
                .effect,
            pat!(Effect {
                invocation_id: eq(invocation_id),
                kind: pat!(EffectKind::JournalEvent {
                    event: predicate(|e: &RawEvent| e.ty() == EventType::TransientError)
                })
            })
        );
    }

    #[test(restate_core::test(flavor = "local", start_paused = true))]
    async fn error_message_should_pause() {
        // Enable proposing events and keep timers short for the test
        let invoker_options = InvokerOptionsBuilder::default()
            .inactivity_timeout(FriendlyDuration::ZERO)
            .abort_timeout(FriendlyDuration::ZERO)
            .disable_eager_state(false)
            .build()
            .unwrap();

        let invocation_id = InvocationId::mock_random();

        // Mock service
        let (_, _status_tx, mut effects_rx, mut service_inner) = ServiceInner::mock(
            (),
            MockSchemas(
                // fixed amount of retries so that an invocation eventually completes with a failure
                Some(RetryPolicy::fixed_delay(Duration::ZERO, Some(3))),
                Some(OnMaxAttempts::Kill),
            ),
            EmptyStorageReader,
        );

        // Start invocation epoch 0
        service_inner.handle_invoke(
            &invoker_options,
            invocation_id,
            0,
            InvocationTarget::mock_virtual_object(),
        );

        // Select protocol V4 to allow proposing events
        service_inner.handle_pinned_deployment(
            invocation_id,
            PinnedDeployment::new(DeploymentId::new(), ServiceProtocolVersion::V4),
            false, // has_changed = false -> directly selects protocol without emitting effect
        );

        // Transient error requesting a pause
        let error = InvokerError::SdkV2(SdkInvocationErrorV2 {
            related_command: None,
            requested_error_behavior: RequestedErrorBehavior::Pause,
            error: InvocationError::new(codes::INTERNAL, "boom").into(),
        });
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                error,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;
        assert_that!(
            *effects_rx
                .try_recv()
                .expect("expected a proposed transient error event")
                .effect,
            pat!(Effect {
                invocation_id: eq(invocation_id),
                kind: pat!(EffectKind::Paused {
                    paused_event: predicate(|e: &RawEvent| e.ty() == EventType::Paused)
                })
            })
        );
    }

    #[test(restate_core::test(flavor = "local", start_paused = true))]
    async fn error_message_should_fail() {
        // Enable proposing events and keep timers short for the test
        let invoker_options = InvokerOptionsBuilder::default()
            .inactivity_timeout(FriendlyDuration::ZERO)
            .abort_timeout(FriendlyDuration::ZERO)
            .disable_eager_state(false)
            .build()
            .unwrap();

        let invocation_id = InvocationId::mock_random();

        // Mock service. The retry policy would allow retries and on-max-attempts would pause,
        // but the SDK-requested Fail behavior takes precedence over both.
        let (_, _status_tx, mut effects_rx, mut service_inner) = ServiceInner::mock(
            (),
            MockSchemas(
                Some(RetryPolicy::fixed_delay(Duration::ZERO, Some(3))),
                Some(OnMaxAttempts::Pause),
            ),
            EmptyStorageReader,
        );

        // Start invocation epoch 0
        service_inner.handle_invoke(
            &invoker_options,
            invocation_id,
            FencingToken::default(),
            InvocationTarget::mock_virtual_object(),
        );

        // Select protocol V4 to allow proposing events
        service_inner.handle_pinned_deployment(
            invocation_id,
            PinnedDeployment::new(DeploymentId::new(), ServiceProtocolVersion::V4),
            false, // has_changed = false -> directly selects protocol without emitting effect
        );

        // Transient error requesting to fail without retrying
        let error = InvokerError::SdkV2(SdkInvocationErrorV2 {
            related_command: None,
            requested_error_behavior: RequestedErrorBehavior::Fail,
            error: InvocationError::new(codes::INTERNAL, "boom").into(),
        });
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                error,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;
        assert_that!(
            effects_rx.try_recv().expect("expected a Failed effect"),
            pat!(FencedEffect {
                effect: pat!(Effect {
                    invocation_id: eq(invocation_id),
                    kind: pat!(EffectKind::Failed(predicate(|e: &InvocationError| e
                        .code()
                        == codes::INTERNAL)))
                })
            })
        );
    }

    #[test(restate_core::test(flavor = "local"))]
    async fn abort_error_counts_towards_retry_policy() {
        // Enable proposing events and keep timers short for the test
        let invocation_id = InvocationId::mock_random();

        // Mock service
        let (_, _status_tx, _effects_rx, mut service_inner) =
            ServiceInner::mock((), MockSchemas::default(), EmptyStorageReader);

        // Start invocation epoch 0
        service_inner.handle_invoke(
            &InvokerOptions::default(),
            invocation_id,
            0,
            InvocationTarget::mock_virtual_object(),
        );

        // Abort error
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                InvokerError::AbortTimeoutFired(Duration::from_secs(10).into()),
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;

        // Check the ISM is in WaitingRetry state and retry count is 1
        assert!(service_inner.is_invocation_waiting_retry(&invocation_id));
        let (_, ism) = service_inner
            .invocation_state_machine_manager
            .resolve_invocation(&invocation_id)
            .unwrap();
        assert_that!(
            ism.start_message_retry_count_since_last_stored_command,
            eq(1)
        );
    }

    #[test(restate_core::test(flavor = "local", start_paused = true))]
    async fn pause_effect_emitted_when_pause_on_max_attempts_and_max_attempts_one() {
        // Configure invoker to propose events to flush transient error event (not strictly needed for pause)
        let invoker_options = InvokerOptionsBuilder::default()
            .inactivity_timeout(FriendlyDuration::ZERO)
            .abort_timeout(FriendlyDuration::ZERO)
            .build()
            .unwrap();

        let invocation_id = InvocationId::mock_random();

        // Mock schemas: max attempts = 1, on max attempts Pause
        let (_, _status_tx, mut effects_rx, mut service_inner) = ServiceInner::mock(
            (),
            MockSchemas(
                Some(RetryPolicy::fixed_delay(Duration::from_millis(1), Some(1))),
                Some(OnMaxAttempts::Pause),
            ),
            EmptyStorageReader,
        );

        // Start invocation
        service_inner.handle_invoke(
            &invoker_options,
            invocation_id,
            0,
            InvocationTarget::mock_virtual_object(),
        );

        // First transient error -> schedules retry (because 1 attempt available)
        let error_a = InvokerError::SdkV2(SdkInvocationErrorV2::unknown());
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                error_a,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;
        // There might be an extra transient error event proposed; drain if present
        let _ = effects_rx.try_recv();

        // Fire timer to go back in flight
        service_inner.process_retry_timers(&invoker_options).await;

        // Second transient error -> retries exhausted and Pause behavior -> expect Paused effect
        let error_b = InvokerError::SdkV2(SdkInvocationErrorV2::unknown());
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                error_b,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;

        let effect = effects_rx
            .try_recv()
            .expect("expected an effect to be emitted after pause");
        assert_that!(
            *effect.effect,
            pat!(Effect {
                invocation_id: eq(invocation_id),
                kind: pat!(EffectKind::Paused {
                    paused_event: predicate(|e: &RawEvent| e.ty() == EventType::Paused)
                })
            })
        );
    }

    #[test(restate_core::test(flavor = "local", start_paused = true))]
    async fn retry_iter_updates_on_pinned_deployment_and_not_reset_on_same_dp() {
        use restate_types::service_protocol::ServiceProtocolVersion;

        // Create custom resolver that switches behavior based on presence of deployment id
        #[derive(Clone)]
        struct SwitchingResolver;
        impl DeploymentResolver for SwitchingResolver {
            fn resolve_latest_deployment_for_service(
                &self,
                _: impl AsRef<str>,
            ) -> Option<Deployment> {
                None
            }
            fn find_deployment(
                &self,
                _: &DeploymentAddress,
                _: &Headers,
            ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
                None
            }
            fn get_deployment(&self, _: &DeploymentId) -> Option<Deployment> {
                None
            }
            fn get_deployment_and_services(
                &self,
                _: &DeploymentId,
            ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
                None
            }
            fn get_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)> {
                vec![]
            }
        }
        impl InvocationTargetResolver for SwitchingResolver {
            fn resolve_latest_invocation_target(
                &self,
                _service_name: impl AsRef<str>,
                _handler_name: impl AsRef<str>,
            ) -> Option<InvocationTargetMetadata> {
                None
            }
            fn resolve_latest_service_type(
                &self,
                _service_name: impl AsRef<str>,
            ) -> Option<ServiceType> {
                None
            }
            fn resolve_invocation_attempt_options(
                &self,
                _deployment_id: &DeploymentId,
                _service_name: impl AsRef<str>,
                _handler_name: impl AsRef<str>,
            ) -> Option<InvocationAttemptOptions> {
                None
            }
            fn resolve_invocation_retry_policy(
                &self,
                deployment_id: Option<&DeploymentId>,
                _service_name: impl AsRef<str>,
                _handler_name: impl AsRef<str>,
            ) -> (RetryIter<'static>, OnMaxAttempts) {
                // Both cases max attempts = 2, but OnMaxAttempts switches
                let iter = RetryPolicy::fixed_delay(std::time::Duration::from_millis(1), Some(2))
                    .into_iter();
                match deployment_id {
                    None => (iter, OnMaxAttempts::Pause),
                    Some(_) => (iter, OnMaxAttempts::Kill),
                }
            }
        }

        let invoker_options = InvokerOptionsBuilder::default()
            .inactivity_timeout(FriendlyDuration::ZERO)
            .abort_timeout(FriendlyDuration::ZERO)
            .build()
            .unwrap();

        let invocation_id = InvocationId::mock_random();
        let (_, _status_tx, mut effects_rx, mut service_inner) =
            ServiceInner::mock((), SwitchingResolver, EmptyStorageReader);

        // Start invocation
        service_inner.handle_invoke(
            &invoker_options,
            invocation_id,
            0,
            InvocationTarget::mock_virtual_object(),
        );

        // Pin deployment (switches policy to Kill and resets attempts)
        let dp = PinnedDeployment::new(DeploymentId::new(), ServiceProtocolVersion::V4);
        service_inner.handle_pinned_deployment(invocation_id, dp.clone(), true);

        // First transient failure after pin -> schedules retry
        let err1 = InvokerError::SdkV2(SdkInvocationErrorV2::unknown());
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                err1,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;
        // Drain any proposed event
        effects_rx.try_recv().unwrap();
        service_inner.process_retry_timers(&invoker_options).await;

        // Second transient failure after pin -> schedules retry (attempts now exhausted)
        let err2 = InvokerError::SdkV2(SdkInvocationErrorV2::unknown());
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                err2,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;
        effects_rx.try_recv().unwrap_err();
        service_inner.process_retry_timers(&invoker_options).await;

        // Send the same pinned deployment again -> must NOT reset the retry iterator
        let same_dp = PinnedDeployment::new(dp.deployment_id, ServiceProtocolVersion::V4);
        service_inner.handle_pinned_deployment(invocation_id, same_dp, false);

        // Next failure should hit OnMaxAttempts::Kill immediately (no more retries)
        let err3 = InvokerError::SdkV2(SdkInvocationErrorV2::unknown());
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                err3,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;

        let effect = effects_rx
            .try_recv()
            .expect("expected an effect to be emitted after kill");
        assert_that!(
            *effect.effect,
            pat!(Effect {
                invocation_id: eq(invocation_id),
                kind: pat!(EffectKind::Failed(_))
            })
        );
    }

    #[test(restate_core::test(flavor = "local"))]
    async fn manual_pause_while_waiting_retry() {
        let invoker_options = InvokerOptionsBuilder::default()
            .inactivity_timeout(FriendlyDuration::ZERO)
            .abort_timeout(FriendlyDuration::ZERO)
            .build()
            .unwrap();

        let invocation_id = InvocationId::mock_random();

        // Use OnMaxAttempts::Kill to ensure pause is from manual request
        let (_, _status_tx, mut effects_rx, mut service_inner) = ServiceInner::mock(
            (),
            MockSchemas(None, Some(OnMaxAttempts::Kill)),
            EmptyStorageReader,
        );

        // Start invocation
        service_inner.handle_invoke(
            &invoker_options,
            invocation_id,
            0,
            InvocationTarget::mock_virtual_object(),
        );

        // Simulate a transient error to put invocation in WaitingRetry state
        let error = InvokerError::SdkV2(SdkInvocationErrorV2::unknown());
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                error,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;
        // Drain any proposed event
        let _ = effects_rx.try_recv();

        // Verify invocation is in WaitingRetry state
        assert!(service_inner.is_invocation_waiting_retry(&invocation_id));
        assert!(!service_inner.retry_timers.is_empty());

        // Call manual pause while waiting for retry
        service_inner.handle_pause_invocation(invocation_id).await;

        // Should emit Paused effect immediately with no last_failure
        let effect = effects_rx
            .try_recv()
            .expect("expected Paused effect to be emitted");
        assert_that!(
            *effect.effect,
            pat!(Effect {
                invocation_id: eq(invocation_id),
                kind: pat!(EffectKind::Paused {
                    paused_event: predicate(|e: &RawEvent| e.ty() == EventType::Paused)
                })
            })
        );

        // Verify the retry timer was cancelled from the queue
        assert!(
            service_inner.retry_timers.is_empty(),
            "retry timer should be cancelled after pause"
        );
    }

    #[test(restate_core::test(flavor = "local"))]
    async fn manual_pause_while_in_flight_then_suspended() {
        let invoker_options = InvokerOptionsBuilder::default()
            .inactivity_timeout(FriendlyDuration::ZERO)
            .abort_timeout(FriendlyDuration::ZERO)
            .build()
            .unwrap();

        let invocation_id = InvocationId::mock_random();

        // Use OnMaxAttempts::Kill to ensure pause is from manual request
        let (_, _status_tx, mut effects_rx, mut service_inner) = ServiceInner::mock(
            (),
            MockSchemas(None, Some(OnMaxAttempts::Kill)),
            EmptyStorageReader,
        );

        // Start invocation (goes to InFlight state with pending task)
        service_inner.handle_invoke(
            &invoker_options,
            invocation_id,
            0,
            InvocationTarget::mock_virtual_object(),
        );

        // Call manual pause while in flight
        service_inner.handle_pause_invocation(invocation_id).await;

        // State machine should still be registered with requested_pause = true
        let (_, ism) = service_inner
            .invocation_state_machine_manager
            .resolve_invocation(&invocation_id)
            .unwrap();
        assert!(ism.requested_pause);

        // Simulate the invocation task suspending
        service_inner
            .handle_invocation_task_suspended_v2(
                invocation_id,
                HashSet::new(), // No pending entries
                tokio::time::Instant::now(),
            )
            .await;

        // Should emit Paused effect (not Suspended) with no last_failure
        let effect = effects_rx
            .try_recv()
            .expect("expected Paused effect to be emitted");
        assert_that!(
            *effect.effect,
            pat!(Effect {
                invocation_id: eq(invocation_id),
                kind: pat!(EffectKind::Paused {
                    paused_event: predicate(|e: &RawEvent| e.ty() == EventType::Paused)
                })
            })
        );
    }

    #[test(restate_core::test(flavor = "local"))]
    async fn manual_pause_while_in_flight_then_error() {
        let invoker_options = InvokerOptionsBuilder::default()
            .inactivity_timeout(FriendlyDuration::ZERO)
            .abort_timeout(FriendlyDuration::ZERO)
            .build()
            .unwrap();

        let invocation_id = InvocationId::mock_random();

        // Use OnMaxAttempts::Kill to ensure pause is from manual request
        let (_, _status_tx, mut effects_rx, mut service_inner) = ServiceInner::mock(
            (),
            MockSchemas(None, Some(OnMaxAttempts::Kill)),
            EmptyStorageReader,
        );

        // Start invocation (goes to InFlight state with pending task)
        service_inner.handle_invoke(
            &invoker_options,
            invocation_id,
            0,
            InvocationTarget::mock_virtual_object(),
        );

        // Call manual pause while in flight
        service_inner.handle_pause_invocation(invocation_id).await;

        // State machine should still be registered with requested_pause = true
        let (_, ism) = service_inner
            .invocation_state_machine_manager
            .resolve_invocation(&invocation_id)
            .unwrap();
        assert!(ism.requested_pause);

        // Simulate the invocation task failing with a transient error
        let error = InvokerError::SdkV2(SdkInvocationErrorV2::unknown());
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                error,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;

        // Should emit Paused effect (not Kill or ScheduleRetry) with last_failure set
        let effect = effects_rx
            .try_recv()
            .expect("expected Paused effect to be emitted");
        assert_that!(
            *effect.effect,
            pat!(Effect {
                invocation_id: eq(invocation_id),
                kind: pat!(EffectKind::Paused {
                    paused_event: predicate(|e: &RawEvent| {
                        e.ty() == EventType::Paused &&
                        // Verify last_failure is present by checking the event contains error info
                        e.clone().into_event_or_unknown().try_as_paused().unwrap().last_failure.is_some()
                    })
                })
            })
        );
    }

    #[test(restate_core::test(flavor = "local"))]
    async fn manual_pause_while_waiting_retry_with_previous_failure() {
        let invoker_options = InvokerOptionsBuilder::default()
            .inactivity_timeout(FriendlyDuration::ZERO)
            .abort_timeout(FriendlyDuration::ZERO)
            .build()
            .unwrap();

        let invocation_id = InvocationId::mock_random();

        // Use OnMaxAttempts::Kill to ensure pause is from manual request
        let (_, _status_tx, mut effects_rx, mut service_inner) = ServiceInner::mock(
            (),
            MockSchemas(None, Some(OnMaxAttempts::Kill)),
            EmptyStorageReader,
        );

        // Start invocation
        service_inner.handle_invoke(
            &invoker_options,
            invocation_id,
            0,
            InvocationTarget::mock_virtual_object(),
        );

        // Simulate a transient error to put invocation in WaitingRetry state
        let error = InvokerError::SdkV2(SdkInvocationErrorV2::unknown());
        service_inner
            .handle_invocation_task_failed(
                invocation_id,
                error,
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;
        // Drain any proposed event
        let _ = effects_rx.try_recv();

        // Verify invocation is in WaitingRetry state
        assert!(service_inner.is_invocation_waiting_retry(&invocation_id));

        // Call manual pause while waiting for retry (after error was notified)
        service_inner.handle_pause_invocation(invocation_id).await;

        // Should emit Paused effect immediately with last_failure populated from the error
        let effect = effects_rx
            .try_recv()
            .expect("expected Paused effect to be emitted");
        assert_that!(
            *effect.effect,
            pat!(Effect {
                invocation_id: eq(invocation_id),
                kind: pat!(EffectKind::Paused {
                    paused_event: predicate(|e: &RawEvent| {
                        e.ty() == EventType::Paused &&
                        // Verify last_failure is present since we paused while waiting retry after error
                        e.clone().into_event_or_unknown().try_as_paused().unwrap().last_failure.is_some()
                    })
                })
            })
        );
    }

    /// On global memory pool exhaustion, the invoker sends EffectKind::Yield and
    /// releases the invocation slot.
    #[test(restate_core::test(flavor = "local", start_paused = true))]
    async fn pool_exhaustion_sends_yield_effect() {
        let invoker_options = InvokerOptionsBuilder::default()
            .inactivity_timeout(FriendlyDuration::ZERO)
            .abort_timeout(FriendlyDuration::ZERO)
            .disable_eager_state(false)
            .message_size_warning(NonZeroUsize::new(1024).unwrap().into())
            .message_size_limit(None)
            .build()
            .unwrap();
        let invocation_id = InvocationId::mock_random();

        let (_, _status_tx, mut effects_rx, mut service_inner) = ServiceInner::mock(
            (),
            MockSchemas(
                Some(RetryPolicy::fixed_delay(Duration::from_millis(100), None)),
                None,
            ),
            EmptyStorageReader,
        );

        service_inner.handle_invoke(
            &invoker_options,
            invocation_id,
            0,
            InvocationTarget::mock_virtual_object(),
        );

        // Simulate yield from invocation task
        service_inner
            .handle_invocation_task_should_yield(
                invocation_id,
                InvocationMemoryExhausted {
                    needed: NonZeroByteCount::new(NonZeroUsize::new(32768).unwrap()),
                    kind: OutOfMemoryKind::PoolExhausted,
                    context: "test",
                },
                LocalMemoryPool::unlimited(),
                tokio::time::Instant::now(),
            )
            .await;

        // Should emit EffectKind::Yield
        let effect = effects_rx
            .try_recv()
            .expect("expected Yield effect to be emitted");
        assert_that!(
            *effect.effect,
            pat!(Effect {
                invocation_id: eq(invocation_id),
                kind: pat!(EffectKind::Yield {
                    reason: pat!(YieldReason::ExhaustedMemoryBudget {
                        needed_memory: eq(NonZeroByteCount::new(NonZeroUsize::new(32768).unwrap())),
                    })
                })
            })
        );

        // The invocation should no longer be tracked
        assert!(
            service_inner
                .invocation_state_machine_manager
                .resolve_invocation(&invocation_id)
                .is_none()
        );
    }

    #[test(restate_core::test(flavor = "local"))]
    async fn eager_suspension_marks_and_suspends_waiting_invocations() {
        use restate_types::Scope;
        use restate_worker_api::resources::{SystemPermit, UserPermitKind};

        let options = InvokerOptions::default();

        // Each invocation task reports when its notification channel gets closed.
        let (closed_tx, mut closed_rx) = mpsc::unbounded_channel();
        let runner =
            move |invocation_id: InvocationId,
                  _: InvocationTarget,
                  _: EmptyStorageReader,
                  _: fair_channel::Sender<InvocationTaskOutput>,
                  mut notifications: mpsc::UnboundedReceiver<Notification>| {
                let closed_tx = closed_tx.clone();
                async move {
                    while notifications.recv().await.is_some() {}
                    let _ = closed_tx.send(invocation_id);
                }
            };
        let (_, _status_tx, _effects_rx, mut service_inner) =
            ServiceInner::mock(runner, MockSchemas::default(), EmptyStorageReader);

        let demand = service_inner
            .invocation_state_machine_manager
            .suspension_demand();

        let scope = Scope::try_non_interned("tenants").unwrap();
        let mut start = |invocation_id: InvocationId, limit_key: Option<&str>| {
            let (permit, limit_key) = match limit_key {
                None => (ReservedResources::new_empty(), LimitKey::None),
                Some(limit_key) => {
                    let limit_key: LimitKey<ReString> = limit_key.parse().unwrap();
                    let (manager_tx, _) = mpsc::unbounded_channel();
                    let permit = ReservedResources::new(
                        Default::default(),
                        vec![UserPermitKind::LimitKeyConcurrency(
                            scope.clone(),
                            limit_key.clone(),
                        )]
                        .into(),
                        SystemPermit::default(),
                        manager_tx,
                    );
                    (permit, limit_key)
                }
            };
            service_inner.handle_vqueue_invoke(
                &options,
                VQueueInvokeCommand {
                    qid: VQueueId::custom(invocation_id.partition_key(), invocation_id.to_string()),
                    permit,
                    invocation_id,
                    fencing_token: 0,
                    invocation_target: InvocationTarget::mock_service(),
                    limit_key,
                    idempotency_key: None,
                    explicit_recovery_attempt: None,
                },
            );
        };
        let unscoped = InvocationId::mock_random();
        let tenant1 = InvocationId::mock_random();
        let tenant2 = InvocationId::mock_random();
        start(unscoped, None);
        start(tenant1, Some("t1/x"));
        start(tenant2, Some("t2"));

        let awaiting = |id: u32| UnresolvedFuture::Single(NotificationId::CompletionId(id));

        // AwaitingOn marks the invocation, unless it is not suspendable (the SDK reports running
        // side effects or the handler is non-preemptable). Such a report also clears the mark
        // of an earlier one.
        service_inner.handle_awaiting_on(&options, unscoped, awaiting(1), true);
        service_inner.handle_awaiting_on(&options, tenant2, awaiting(1), false);
        assert!(service_inner.is_suspendable(&unscoped));
        assert!(!service_inner.is_suspendable(&tenant2));
        service_inner.handle_awaiting_on(&options, tenant2, awaiting(1), true);
        assert!(service_inner.is_suspendable(&tenant2));
        service_inner.handle_awaiting_on(&options, tenant2, awaiting(1), false);
        assert!(!service_inner.is_suspendable(&tenant2));
        service_inner.handle_awaiting_on(&options, tenant2, awaiting(1), true);
        assert!(service_inner.is_suspendable(&tenant2));

        // An ack that isn't forwarded to the SDK leaves the mark in place. Any notification sent
        // to the SDK clears it, awaited or not, until the SDK reports again that it is blocked.
        service_inner.handle_stored_command_ack(&options, unscoped, 1);
        assert!(service_inner.is_suspendable(&unscoped));
        service_inner.handle_notification(&options, unscoped, 2, NotificationId::CompletionId(2));
        assert!(!service_inner.is_suspendable(&unscoped));
        service_inner.handle_awaiting_on(&options, unscoped, awaiting(1), true);
        assert!(service_inner.is_suspendable(&unscoped));

        // A queue blocked on a limit key is only served by holders under the blocked prefix.
        // It keeps needing a suspension while none of them waits, and gets it once one does.
        let t1 = SuspensionResource::LimitKeyConcurrency {
            scope: scope.clone(),
            limit_key: "t1".parse().unwrap(),
        };
        demand.set_waiters(&t1, 1);
        service_inner.handle_suspension_demand(&options, &t1, EAGER_SUSPENSION_QUEUE_BLOCKED);
        assert!(service_inner.is_suspendable(&unscoped));
        assert!(service_inner.is_suspendable(&tenant2));
        service_inner.handle_awaiting_on(&options, tenant1, awaiting(1), true);
        assert!(service_inner.requested_eager_suspension(&tenant1));
        assert!(!service_inner.is_suspendable(&tenant1));

        // A queue that blocks on a node slot needs a suspension of its own: the invocation
        // marked the longest ago is suspended. Asking again suspends nothing, as a queue needs
        // one suspension only.
        let node = SuspensionResource::InvokerConcurrency;
        demand.set_waiters(&node, 1);
        service_inner.handle_suspension_demand(&options, &node, EAGER_SUSPENSION_QUEUE_BLOCKED);
        assert!(service_inner.requested_eager_suspension(&tenant2));
        assert_eq!(demand.suspensions_needed(&node), 0);
        service_inner.handle_suspension_demand(&options, &node, EAGER_SUSPENSION_QUEUE_BLOCKED);
        assert!(service_inner.is_suspendable(&unscoped));

        // The suspended invocations get their notification channel closed, as with the
        // inactivity timeout.
        let mut closed = Vec::new();
        for _ in 0..2 {
            closed.push(
                tokio::time::timeout(Duration::from_secs(10), closed_rx.recv())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        closed.sort();
        let mut expected = vec![tenant1, tenant2];
        expected.sort();
        assert_eq!(closed, expected);

        // A new command clears the mark: nothing is left to suspend.
        service_inner
            .handle_new_command(
                unscoped,
                1,
                ServiceProtocolV4Codec::encode_entry(Entry::Command(Command::Output(
                    OutputCommand {
                        result: OutputResult::Success(Bytes::default()),
                        name: Default::default(),
                    },
                )))
                .try_as_command()
                .unwrap(),
                false,
                tokio::time::Instant::now(),
            )
            .await;
        demand.set_waiters(&node, 2);
        service_inner.handle_suspension_demand(&options, &node, EAGER_SUSPENSION_QUEUE_BLOCKED);
        assert!(!service_inner.requested_eager_suspension(&unscoped));
        assert_eq!(demand.suspensions_needed(&node), 1);

        // With eager suspension disabled, AwaitingOn marks nothing and invocations marked
        // before stay running.
        let mut disabled = InvokerOptions::default();
        disabled.disable_eager_suspension = true;
        service_inner.handle_awaiting_on(&disabled, unscoped, awaiting(1), true);
        assert!(!service_inner.is_suspendable(&unscoped));
        demand.set_waiters(&node, 0);
        service_inner.handle_awaiting_on(&options, unscoped, awaiting(1), true);
        demand.set_waiters(&node, 3);
        service_inner.handle_suspension_demand(&disabled, &node, EAGER_SUSPENSION_QUEUE_BLOCKED);
        assert!(service_inner.is_suspendable(&unscoped));
        assert!(closed_rx.try_recv().is_err());

        // Once enabled again, the next report of an await point serves the queues still blocked.
        service_inner.handle_awaiting_on(&options, unscoped, awaiting(1), true);
        assert!(service_inner.requested_eager_suspension(&unscoped));
        assert_eq!(demand.suspensions_needed(&node), 2);
        // After a queue stops waiting, the suspension in progress serves one of those that
        // still wait.
        demand.set_waiters(&node, 2);
        assert_eq!(demand.suspensions_needed(&node), 1);
        demand.set_waiters(&node, 1);
        assert_eq!(demand.suspensions_needed(&node), 0);
    }

    #[test(restate_core::test(flavor = "local", start_paused = true))]
    async fn eager_suspension_waits_until_invocation_is_idle_long_enough() {
        let options = InvokerOptions::default();
        let runner =
            |_: InvocationId,
             _: InvocationTarget,
             _: EmptyStorageReader,
             _: fair_channel::Sender<InvocationTaskOutput>,
             mut notifications: mpsc::UnboundedReceiver<Notification>| async move {
                while notifications.recv().await.is_some() {}
            };
        let (_input_tx, _status_tx, _effects_rx, mut service_inner) =
            ServiceInner::mock(runner, MockSchemas::default(), EmptyStorageReader);
        service_inner
            .invocation_state_machine_manager
            .set_eager_suspension_min_idle(Duration::from_millis(200));
        let demand = service_inner
            .invocation_state_machine_manager
            .suspension_demand();

        let id = InvocationId::mock_random();
        service_inner.handle_vqueue_invoke(
            &options,
            VQueueInvokeCommand {
                qid: VQueueId::custom(id.partition_key(), id.to_string()),
                permit: ReservedResources::new_empty(),
                invocation_id: id,
                fencing_token: 0,
                invocation_target: InvocationTarget::mock_service(),
                limit_key: LimitKey::None,
                idempotency_key: None,
                explicit_recovery_attempt: None,
            },
        );
        let awaiting = || UnresolvedFuture::Single(NotificationId::CompletionId(1));
        let node = SuspensionResource::InvokerConcurrency;

        // A queue blocks while the invocation has been idle for less than the threshold:
        // nothing is suspended yet.
        service_inner.handle_awaiting_on(&options, id, awaiting(), true);
        demand.set_waiters(&node, 1);
        service_inner.handle_suspension_demand(&options, &node, EAGER_SUSPENSION_QUEUE_BLOCKED);
        tokio::time::advance(Duration::from_millis(150)).await;

        // A notification restarts the idle clock.
        service_inner.handle_notification(&options, id, 2, NotificationId::CompletionId(2));
        service_inner.handle_awaiting_on(&options, id, awaiting(), true);
        tokio::time::advance(Duration::from_millis(150)).await;
        assert!(!service_inner.requested_eager_suspension(&id));
        assert_eq!(demand.suspensions_needed(&node), 1);

        // The invoker loop suspends it once it has been idle long enough since its last report.
        // The timer is still armed for the first report, so the first step only re-arms it.
        let started = tokio::time::Instant::now();
        for _ in 0..2 {
            service_inner.step(&options).await;
        }
        assert!(service_inner.requested_eager_suspension(&id));
        assert_eq!(demand.suspensions_needed(&node), 0);
        assert_eq!(started.elapsed(), Duration::from_millis(50));
    }
}
