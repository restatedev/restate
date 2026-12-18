// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use restate_memory::LocalMemoryPool;
use restate_types::Scope;
use restate_types::identifiers::EntryIndex;
use restate_types::invocation::FencingToken;
use restate_types::retries;
use restate_types::schema::invocation_target::OnMaxAttempts;
use restate_types::service_protocol::ServiceProtocolVersion;
use restate_types::vqueues::VQueueId;
use restate_worker_api::resources::ReservedResources;

use crate::error::RequestedErrorBehavior;
use crate::state_machine_manager::SuspensionInProgress;

use super::*;

/// Trait alias for types that can be used as retry timer keys.
/// This allows tests to use a simple mock key type instead of requiring a real `DelayQueue`.
pub(super) trait TimerKey: Copy + PartialEq + Eq + fmt::Debug + Send + 'static {}

// Blanket implementation for any type that satisfies the bounds
impl<T: Copy + PartialEq + Eq + fmt::Debug + Send + 'static> TimerKey for T {}

/// Component encapsulating the business logic of the invocation state machine.
///
/// The type parameter `K` represents the timer key type used for retry timers.
/// In production, this is `tokio_util::time::delay_queue::Key`.
/// In tests, this can be a simple mock type to avoid needing a real `DelayQueue`.
#[derive(derive_more::Debug)]
pub(super) struct InvocationStateMachine<K: TimerKey = tokio_util::time::delay_queue::Key> {
    #[allow(dead_code)]
    pub(super) qid: VQueueId,
    #[debug(skip)]
    pub(super) permit: ReservedResources,
    /// The invoker-task generation this state machine represents. Stamped onto
    /// every effect this ISM emits so the partition processor can fence stale
    /// effects from a previous attempt.
    pub(super) fencing_token: FencingToken,
    pub(super) invocation_target: InvocationTarget,
    pub(super) limit_key: LimitKey<ReString>,
    pub(super) idempotency_key: Option<ReString>,
    pub(super) last_transient_error_event: Option<TransientErrorEvent>,
    invocation_state: AttemptState<K>,
    retry_policy_state: RetryPolicyState,
    /// This retry count is passed in the StartMessage.
    /// For more details of when we bump it, see [`InvokerError::should_bump_start_message_retry_count_since_last_stored_entry`].
    pub(super) start_message_retry_count_since_last_stored_command: u32,
    pub(super) requested_pause: bool,
    /// Per-invocation memory budget, preserved across retries to avoid
    /// re-acquiring from the global pool. `None` before the first task
    /// starts and after the ISM is finally cleaned up.
    #[debug(skip)]
    pub(super) budget: Option<LocalMemoryPool>,
}

/// This struct tracks which commands the invocation task generates,
/// and which ones have been already stored and acked by the partition processor.
/// This information is used to decide when it's safe to retry.
///
/// Every time the invocation task generates a new command, the index is notified to this struct with
/// [`JournalTracker::notify_command_sent_to_partition_processor`], and every time the invoker receives
/// [`InputCommand::StoredCommandAck`], the index is notified to this struct with [`JournalTracker::notify_acked_command_from_partition_processor`].
/// Similar story applies to notifications, because we need to wait for the self-proposed notifications from the SDK to be propagated to the
/// partition processor before retrying.
///
/// After the retry timer is fired, we can check whether we can retry immediately or not with [`JournalTracker::can_retry`].
///
/// **Note**: For Journal V1 Command == Entry
#[derive(Default, Debug, Clone)]
struct JournalTracker {
    last_acked_command_from_partition_processor: Option<CommandIndex>,
    last_command_sent_to_partition_processor: Option<CommandIndex>,
    last_acked_notifications_from_partition_processor: HashSet<NotificationId>,
    unacked_notification_proposals: HashSet<NotificationId>,
}

impl JournalTracker {
    fn notify_acked_command_from_partition_processor(&mut self, idx: CommandIndex) {
        self.last_acked_command_from_partition_processor =
            cmp::max(Some(idx), self.last_acked_command_from_partition_processor)
    }

    fn notify_command_sent_to_partition_processor(&mut self, idx: CommandIndex) {
        self.last_command_sent_to_partition_processor =
            cmp::max(Some(idx), self.last_command_sent_to_partition_processor)
    }

    fn notify_acked_notification_from_partition_processor(&mut self, id: NotificationId) {
        self.unacked_notification_proposals.remove(&id);
        self.last_acked_notifications_from_partition_processor
            .insert(id);
    }

    /// A single matching notification makes the report outdated, even if the SDK
    /// still needs other results to resolve the whole future.
    fn acked_any_notification_in(&self, future: &UnresolvedFuture) -> bool {
        let acked = &self.last_acked_notifications_from_partition_processor;
        if acked.is_empty() {
            return false;
        }

        match future {
            UnresolvedFuture::Single(id) => acked.contains(id),
            UnresolvedFuture::FirstCompleted(futures)
            | UnresolvedFuture::AllCompleted(futures)
            | UnresolvedFuture::FirstSucceededOrAllFailed(futures)
            | UnresolvedFuture::AllSucceededOrFirstFailed(futures)
            | UnresolvedFuture::Unknown(futures) => futures
                .iter()
                .any(|future| self.acked_any_notification_in(future)),
        }
    }

    fn notify_notification_proposed_to_partition_processor(&mut self, id: NotificationId) {
        if !self
            .last_acked_notifications_from_partition_processor
            .contains(&id)
        {
            self.unacked_notification_proposals.insert(id);
        }
    }

    #[inline]
    fn has_unacked_notifications(&self) -> bool {
        !self.unacked_notification_proposals.is_empty()
    }

    fn can_retry(&self) -> bool {
        let commands_condition = match (
            self.last_acked_command_from_partition_processor,
            self.last_command_sent_to_partition_processor,
        ) {
            (_, None) => {
                // The invocation task didn't generate new commands.
                // We're always good to retry in this case.
                true
            }
            (Some(last_acked_command), Some(last_proposed_command)) => {
                // Last acked must be higher than last sent,
                // otherwise we'll end up retrying when not all the commands have been stored.
                last_acked_command >= last_proposed_command
            }
            _ => false,
        };
        if !commands_condition {
            return false;
        }

        // If the notifications sent from PP to invoker contains all the ones sent from Invoker to PP, we're good to retry.
        let notifications_condition = !self.has_unacked_notifications();

        commands_condition && notifications_condition
    }
}

/// Marks an in-flight attempt as eagerly suspendable.
///
/// Set when the SDK reports that user code is blocked on an await point and not executing side
/// effects. Cleared as soon as a notification or ack is sent to the SDK, as it may unblock it,
/// or the SDK sends a new command or run proposal, or reports that it now executes side
/// effects. SDKs report again where they are blocked after every message they receive, so a
/// mark cleared by a notification the SDK doesn't await (e.g. the invocation id of a call) is
/// restored right away. We don't retain the tree with the mark. Instead, we check each
/// incoming report against the notifications already forwarded in this attempt.
///
/// Ephemeral state requests are the exception: the invocation task answers them without
/// involving the invoker, so neither the request nor its reply clears the mark. A marked
/// attempt isn't expected to make such requests: SDKs make them from run closures only, and by
/// default don't report an await point while a run executes.
///
/// The mark only changes while the state machine is removed from the
/// [`InvocationStateMachineManager`](crate::state_machine_manager::InvocationStateMachineManager),
/// or through the manager's methods, so the manager's suspendable index stays in sync.
#[derive(Debug, Clone, Copy)]
pub(super) struct SuspendableMark {
    /// Monotonic sequence number assigned by the suspendable index; lower means marked earlier.
    pub(super) seq: u64,
    /// When the attempt was marked, i.e. since when it has been idle.
    pub(super) since: tokio::time::Instant,
}

enum AttemptState<K: TimerKey> {
    New,

    InFlight {
        // If there is no completions_tx,
        // then the stream is open in request/response mode
        notifications_tx: Option<mpsc::UnboundedSender<Notification>>,
        journal_tracker: JournalTracker,
        abort_handle: AbortHandle,

        // Acks that should be propagated back to the SDK
        command_acks_to_propagate: HashSet<CommandIndex>,

        // Run completions the SDK proposed during this attempt. When the partition
        // processor echoes the stored notification back via [`Self::notify_entry`],
        // we swap [`Notification::Entry`] for [`Notification::ProposeRunCompletionAck`]
        // so the SDK gets the ack message on the wire (only protocol >= v7).
        //
        // The SDK will replace the ack message with the full notification, kept around locally.
        //
        // This mechanism is used only in PROCESSING, for run completions proposed during the current attempt,
        // and not when the invocation is REPLAYING.
        run_completion_proposals_to_ack: HashSet<CompletionId>,

        // Deployment being used during this attempt
        using_deployment: Option<PinnedDeployment>,
        // If true, we need to notify the deployment id to the partition processor
        should_notify_pinned_deployment: bool,

        // Set while the SDK reports (via AwaitingOnMessage) that user code is blocked on an
        // await point, so the invocation can be suspended eagerly. See [`SuspendableMark`].
        suspendable_mark: Option<SuspendableMark>,
        // Set once the attempt was told to suspend eagerly. The suspension counts as in progress
        // until the attempt ends. If it fails instead and keeps its permit for a retry, the
        // queues waiting for the permit need another suspension.
        // Boxed to keep the state machine small: few attempts ever get one.
        requested_eager_suspension: Option<Box<SuspensionInProgress>>,
        // Set while this invocation's per-scope/limit-key concurrency permit is parked back with
        // the scheduler's `UserLimiter` because the SDK is blocked on an await point with its
        // stream kept warm. Must be re-acquired before the SDK resumes executing user code.
        // Boxed (like `requested_eager_suspension`) to keep `AttemptState` compact.
        parked_limit_key_permit: Option<Box<(Scope, LimitKey<ReString>)>>,
    },

    WaitingRetry {
        timer_fired: bool,
        journal_tracker: JournalTracker,
        // used to guard against orphaned retry timers
        retry_timer_key: K,
    },
}

impl<K: TimerKey> fmt::Debug for AttemptState<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AttemptState::New => f.write_str("New"),
            AttemptState::InFlight {
                journal_tracker,
                abort_handle,
                notifications_tx,
                ..
            } => f
                .debug_struct("InFlight")
                .field("journal_tracker", journal_tracker)
                .field("abort_handle", abort_handle)
                .field(
                    "notifications_tx_open",
                    &notifications_tx
                        .as_ref()
                        .map(|s| !s.is_closed())
                        .unwrap_or(false),
                )
                .finish(),
            AttemptState::WaitingRetry {
                journal_tracker,
                timer_fired,
                retry_timer_key,
            } => f
                .debug_struct("WaitingRetry")
                .field("journal_tracker", journal_tracker)
                .field("timer_fired", timer_fired)
                .field("retry_timer_key", retry_timer_key)
                .finish(),
        }
    }
}

#[derive(Debug)]
struct RetryPolicyState {
    selected_from_deployment_id: Option<DeploymentId>,
    retry_iter: retries::RetryIter<'static>,
    on_max_attempts: OnMaxAttempts,
}

impl<K: TimerKey> InvocationStateMachine<K> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn create(
        qid: VQueueId,
        permit: ReservedResources,
        fencing_token: FencingToken,
        invocation_target: InvocationTarget,
        limit_key: LimitKey<ReString>,
        idempotency_key: Option<ReString>,
        retry_iter: retries::RetryIter<'static>,
        on_max_attempts: OnMaxAttempts,
    ) -> InvocationStateMachine<K> {
        let start_message_retry_count_since_last_stored_command =
            permit.metadata.retry_count_since_last_stored_command;

        Self {
            qid,
            permit,
            fencing_token,
            invocation_target,
            limit_key,
            idempotency_key,
            last_transient_error_event: None,
            invocation_state: AttemptState::New,
            retry_policy_state: RetryPolicyState {
                selected_from_deployment_id: None,
                retry_iter,
                on_max_attempts,
            },
            start_message_retry_count_since_last_stored_command,
            requested_pause: false,
            budget: None,
        }
    }

    pub(super) fn start(
        &mut self,
        abort_handle: AbortHandle,
        notifications_tx: mpsc::UnboundedSender<Notification>,
    ) {
        debug_assert!(matches!(
            &self.invocation_state,
            AttemptState::New | AttemptState::WaitingRetry { .. }
        ));

        self.invocation_state = AttemptState::InFlight {
            notifications_tx: Some(notifications_tx),
            journal_tracker: Default::default(),
            abort_handle,
            command_acks_to_propagate: Default::default(),
            run_completion_proposals_to_ack: Default::default(),
            using_deployment: None,
            should_notify_pinned_deployment: false,
            suspendable_mark: None,
            requested_eager_suspension: None,
            parked_limit_key_permit: None,
        };
    }

    /// The cumulative number of retry attempts this invocation has made so far
    pub(super) fn retry_attempts(&self) -> usize {
        self.retry_policy_state.retry_iter.attempts()
    }

    pub(super) fn abort(&mut self) {
        if let AttemptState::InFlight { abort_handle, .. } = &mut self.invocation_state {
            abort_handle.abort();
        }
    }

    pub(super) fn update_retry_policy_if_needed(
        &mut self,
        selected_deployment_id: DeploymentId,
        target_resolver: &impl InvocationTargetResolver,
    ) {
        if self
            .retry_policy_state
            .selected_from_deployment_id
            .is_some_and(|dp| dp == selected_deployment_id)
        {
            // No need to update, the retry is on the same deployment as before
            return;
        }

        let (mut retry_iter, on_max_attempts) = target_resolver.resolve_invocation_retry_policy(
            Some(&selected_deployment_id),
            self.invocation_target.service_name(),
            self.invocation_target.handler_name(),
        );
        // We advance the retry iterator to continue the same retry journey as previous
        // incarinations.
        retry_iter.fast_forward(self.retry_policy_state.retry_iter.attempts());
        self.retry_policy_state = RetryPolicyState {
            selected_from_deployment_id: Some(selected_deployment_id),
            retry_iter,
            on_max_attempts,
        }
    }

    pub(super) fn notify_pinned_deployment(
        &mut self,
        deployment: PinnedDeployment,
        has_changed: bool,
    ) {
        debug_assert!(matches!(
            &self.invocation_state,
            AttemptState::InFlight {
                using_deployment: None,
                ..
            }
        ));

        if let AttemptState::InFlight {
            using_deployment: pinned_deployment,
            should_notify_pinned_deployment,
            ..
        } = &mut self.invocation_state
        {
            *pinned_deployment = Some(deployment);
            // If the deployment has changed, we should notify the pinned deployment on the next entry produced.
            // See call sites of pinned_deployment_to_notify() for more details on when this happens.
            *should_notify_pinned_deployment = has_changed;
        }
    }

    pub(super) fn pinned_deployment_to_notify(&mut self) -> Option<PinnedDeployment> {
        debug_assert!(matches!(
            &self.invocation_state,
            AttemptState::InFlight { .. }
        ));

        if let AttemptState::InFlight {
            using_deployment: ref using_deployment_id,
            ref mut should_notify_pinned_deployment,
            ..
        } = self.invocation_state
        {
            if *should_notify_pinned_deployment && let Some(pinned_deployment) = using_deployment_id
            {
                // When notifying the pinned deployment, we also set the protocol version
                *should_notify_pinned_deployment = false;
                Some(pinned_deployment.clone())
            } else {
                None
            }
        } else {
            None
        }
    }

    pub(super) fn notify_new_command(&mut self, command_index: CommandIndex, requested_ack: bool) {
        debug_assert!(matches!(
            &self.invocation_state,
            AttemptState::InFlight { .. }
        ));

        // Invocation made some progress, reset the retry count and reset the last_transient_error_event
        self.start_message_retry_count_since_last_stored_command = 0;
        self.last_transient_error_event = None;

        if let AttemptState::InFlight {
            journal_tracker,
            command_acks_to_propagate: entries_to_ack,
            ..
        } = &mut self.invocation_state
        {
            if requested_ack {
                entries_to_ack.insert(command_index);
            }
            journal_tracker.notify_command_sent_to_partition_processor(command_index);
        }
    }

    pub(super) fn notify_new_notification_proposal(
        &mut self,
        notification_type: NotificationType,
        notification_id: NotificationId,
        requested_ack: bool,
    ) {
        debug_assert!(matches!(
            &self.invocation_state,
            AttemptState::InFlight { .. }
        ));

        // The only notification proposal currently defined in the protocol is
        // ProposeRunCompletionMessage. We assert the invariant explicitly so that
        // if/when new proposal-like messages are added, this code is forced to be
        // revisited rather than silently mistreating them as run completions.
        assert_eq!(
            notification_type,
            NotificationType::Completion(CompletionType::Run),
            "the only notification proposal currently defined in the protocol is ProposeRunCompletionMessage",
        );
        let completion_id = *notification_id
            .try_as_completion_id_ref()
            .expect("RunCompletion notification id must be a CompletionId");

        if let AttemptState::InFlight {
            journal_tracker,
            run_completion_proposals_to_ack,
            using_deployment,
            ..
        } = &mut self.invocation_state
        {
            // We track the run completion proposal to ack only if the SDK asked for
            // an ack (header flag) AND the negotiated protocol supports it (>= v7).
            // If either condition is missing, the proposal flows through the normal
            // `notify_entry` → `Notification::Entry` path and the SDK receives the
            // full `RunCompletionNotificationMessage` like on older protocols.
            if requested_ack
                && let Some(pinned_deployment) = using_deployment
                && pinned_deployment.service_protocol_version >= ServiceProtocolVersion::V7
            {
                run_completion_proposals_to_ack.insert(completion_id);
            }
            journal_tracker.notify_notification_proposed_to_partition_processor(notification_id);
        }
    }

    pub(super) fn notify_stored_ack(&mut self, command_index: CommandIndex) {
        match &mut self.invocation_state {
            AttemptState::InFlight {
                journal_tracker,
                command_acks_to_propagate,
                notifications_tx,
                suspendable_mark,
                ..
            } => {
                if command_acks_to_propagate.remove(&command_index) {
                    Self::try_send_notification(
                        notifications_tx,
                        suspendable_mark,
                        Notification::CommandAck(command_index),
                    );
                }
                journal_tracker.notify_acked_command_from_partition_processor(command_index);
            }
            AttemptState::WaitingRetry {
                journal_tracker, ..
            } => {
                journal_tracker.notify_acked_command_from_partition_processor(command_index);
            }
            _ => {}
        }
    }

    pub(super) fn notify_entry(
        &mut self,
        entry_index: EntryIndex,
        notification_id: NotificationId,
    ) {
        match &mut self.invocation_state {
            AttemptState::InFlight {
                journal_tracker,
                notifications_tx,
                run_completion_proposals_to_ack,
                suspendable_mark,
                ..
            } => {
                let to_send = match &notification_id {
                    // We send RunCompletionAck only if we're tracking this specific run completion.
                    NotificationId::CompletionId(c)
                        if run_completion_proposals_to_ack.remove(c) =>
                    {
                        Notification::ProposeRunCompletionAck(*c)
                    }
                    _ => Notification::Entry(entry_index),
                };
                journal_tracker.notify_acked_notification_from_partition_processor(notification_id);
                Self::try_send_notification(notifications_tx, suspendable_mark, to_send);
            }
            AttemptState::WaitingRetry {
                journal_tracker, ..
            } => {
                journal_tracker.notify_acked_notification_from_partition_processor(notification_id);
            }
            _ => {}
        }
    }

    /// Sends the notification (or ack) to the invocation task and clears the suspendable mark,
    /// as it may unblock the SDK. If the task no longer reads from the channel, the channel is
    /// closed.
    pub(super) fn try_send_notification(
        notifications_tx: &mut Option<mpsc::UnboundedSender<Notification>>,
        suspendable_mark: &mut Option<SuspendableMark>,
        notification: Notification,
    ) {
        *suspendable_mark = None;
        *notifications_tx = notifications_tx
            .take()
            .filter(move |sender| sender.send(notification).is_ok());
    }

    /// Notifies that a retry timer has fired.
    /// Only reacts if the fired timer's key matches the key stored in WaitingRetry state.
    /// This provides defense-in-depth against stale timers.
    pub(super) fn notify_retry_timer_fired(&mut self, fired_key: K) {
        if let AttemptState::WaitingRetry {
            timer_fired,
            retry_timer_key,
            ..
        } = &mut self.invocation_state
        {
            // Only react if the fired timer matches our current timer
            if *retry_timer_key == fired_key {
                *timer_fired = true;
            }
            // Otherwise ignore - it's a stale timer from a previous state
        }
        // If not in WaitingRetry state, ignore the timer
    }

    /// Takes the retry timer key if in WaitingRetry state.
    /// Returns None if not in WaitingRetry state.
    pub(super) fn take_retry_timer_key(&self) -> Option<K> {
        match &self.invocation_state {
            AttemptState::WaitingRetry {
                retry_timer_key, ..
            } => Some(*retry_timer_key),
            _ => None,
        }
    }

    pub(super) fn handle_task_error(
        &mut self,
        error_is_transient: bool,
        requested_error_behavior: RequestedErrorBehavior,
        should_bump_start_message_retry_count_since_last_stored_command: bool,
        register_timer: impl FnOnce(Duration) -> K,
    ) -> OnTaskError {
        if self.requested_pause {
            // Shortcircuit to pause, as this is what the user asked for
            return OnTaskError::Pause;
        }

        let has_parked_limit_key_permit = matches!(
            &self.invocation_state,
            AttemptState::InFlight {
                parked_limit_key_permit: Some(_),
                ..
            }
        );

        let journal_tracker = match self.invocation_state {
            AttemptState::InFlight {
                ref journal_tracker,
                ..
            } => Some(journal_tracker),
            AttemptState::New => None,
            AttemptState::WaitingRetry {
                ref journal_tracker,
                timer_fired,
                ..
            } => {
                // TODO: https://github.com/restatedev/restate/issues/538
                assert!(
                    timer_fired,
                    "Restate does not support multiple retry timers yet. This would require \
                        deduplicating timers by some mean (e.g. fencing them off, overwriting \
                        old timers, not registering a new timer if an old timer has not fired yet, etc.)"
                );
                Some(journal_tracker)
            }
        };

        // The SDK can request a specific behavior, which takes precedence over the retry policy.
        let next_retry_interval_override = match requested_error_behavior {
            RequestedErrorBehavior::Pause => return OnTaskError::Pause,
            RequestedErrorBehavior::Fail => return OnTaskError::Fail,
            RequestedErrorBehavior::Retry => None,
            RequestedErrorBehavior::RetryWithIntervalOverride(interval) => Some(interval),
        };

        if error_is_transient
            && let Some(next_timer) =
                next_retry_interval_override.or_else(|| self.retry_policy_state.retry_iter.next())
        {
            if should_bump_start_message_retry_count_since_last_stored_command {
                self.start_message_retry_count_since_last_stored_command += 1;
            }

            // if Qid is present, vqueues are used so we switch into retrying via the scheduler
            // when the retry interval is greater > (threshold) second, or when this attempt had
            // parked its user concurrency permit (so the retry must re-acquire via the scheduler).
            if has_parked_limit_key_permit
                || next_timer
                    >= Configuration::pinned()
                        .invocation
                        .invocation_yield_threshold()
            {
                trace!(
                    vqueue = %self.qid,
                    "Invocation is using vqueues, switching to retrying via scheduler");
                return OnTaskError::RetryViaScheduler {
                    retry_after: next_timer,
                    retry_attempts: u32::try_from(self.retry_policy_state.retry_iter.attempts())
                        .unwrap_or(u32::MAX),
                    retry_count_since_last_stored_command: self
                        .start_message_retry_count_since_last_stored_command,
                };
            };
            let retry_timer_key = register_timer(next_timer);
            self.invocation_state = AttemptState::WaitingRetry {
                timer_fired: false,
                journal_tracker: journal_tracker.cloned().unwrap_or_default(),
                retry_timer_key,
            };
            OnTaskError::Retrying(next_timer)
        } else {
            match self.retry_policy_state.on_max_attempts {
                OnMaxAttempts::Pause => OnTaskError::Pause,
                OnMaxAttempts::Kill => OnTaskError::Fail,
            }
        }
    }

    pub(super) fn is_ready_to_retry(&self) -> bool {
        match &self.invocation_state {
            AttemptState::WaitingRetry {
                timer_fired,
                journal_tracker,
                ..
            } => *timer_fired && journal_tracker.can_retry(),
            _ => false,
        }
    }

    pub(super) fn attempt_deployment_id(&self) -> AttemptDeploymentId {
        AttemptDeploymentId(match &self.invocation_state {
            AttemptState::InFlight {
                using_deployment, ..
            } => using_deployment.as_ref().map(|pd| pd.deployment_id),
            _ => None,
        })
    }

    // If returns true, we should pause now, otherwise we should wait for that.
    pub(super) fn notify_pause(&mut self) -> bool {
        self.requested_pause = true;
        if let AttemptState::InFlight {
            notifications_tx,
            suspendable_mark,
            ..
        } = &mut self.invocation_state
        {
            // Close notifications_tx to trigger suspension
            *notifications_tx = None;
            *suspendable_mark = None;

            // Invocation is still in-flight, pause will happen later on
            return false;
        }

        // Invocation is not in-flight, all good we can pause now
        true
    }

    /// Marks the attempt as suspendable, see [`SuspendableMark`].
    ///
    /// If already marked, the original mark is kept, so the age counts from the first report
    /// since the mark was last cleared. Returns the effective mark, or `None` if the attempt
    /// cannot be suspended eagerly: it's not in flight, its notification channel is closed
    /// (pause or suspension in progress, request/response mode), a run completion proposal
    /// (regardless of `requested_ack`) or requested command ack is still waiting on the
    /// partition processor, or the report is outdated.
    ///
    /// The invoker can forward a notification (or run completion ack) while the SDK's
    /// `AwaitingOn` is still queued. Such a report must not restore the mark cleared by
    /// [`Self::notify_entry`] if it still lists that notification.
    pub(super) fn try_mark_suspendable(
        &mut self,
        seq: u64,
        now: tokio::time::Instant,
        awaiting_on: &UnresolvedFuture,
    ) -> Option<SuspendableMark> {
        let AttemptState::InFlight {
            notifications_tx: Some(notifications_tx),
            command_acks_to_propagate,
            journal_tracker,
            suspendable_mark,
            ..
        } = &mut self.invocation_state
        else {
            return None;
        };
        // The task closes its end of the channel when it stops reading notifications.
        if notifications_tx.is_closed()
            || !command_acks_to_propagate.is_empty()
            || journal_tracker.has_unacked_notifications()
            || journal_tracker.acked_any_notification_in(awaiting_on)
        {
            return None;
        }
        Some(*suspendable_mark.get_or_insert(SuspendableMark { seq, since: now }))
    }

    /// Whether this in-flight attempt is eligible to park its per-scope/limit-key concurrency
    /// permit while awaiting `awaiting_on` on an open bidirectional stream.
    ///
    /// Refuses to park if:
    /// - this invocation does not hold a `LimitKeyConcurrency` permit (fast path for unscoped),
    /// - any command ack is waiting to be propagated back to the SDK,
    /// - any proposed run completion is still unacked by the partition processor, or
    /// - any notification in `awaiting_on` was already forwarded to the SDK during this attempt
    ///   (staleness fence preventing a late `AwaitingOn` from parking active code).
    pub(super) fn can_park_limit_key_permit(&self, awaiting_on: &UnresolvedFuture) -> bool {
        if self.permit.limit_key_permit().is_none() {
            return false;
        }
        let AttemptState::InFlight {
            notifications_tx: Some(notifications_tx),
            journal_tracker,
            command_acks_to_propagate,
            parked_limit_key_permit: None,
            ..
        } = &self.invocation_state
        else {
            return false;
        };
        !notifications_tx.is_closed()
            && command_acks_to_propagate.is_empty()
            && !journal_tracker.has_unacked_notifications()
            && !journal_tracker.acked_any_notification_in(awaiting_on)
    }

    /// Removes the `LimitKeyConcurrency` permit from [`ReservedResources`] and records it as
    /// parked on this in-flight attempt. Caller must have checked [`Self::can_park_limit_key_permit`]
    /// and must immediately release the returned permit in the scheduler's `UserLimiter`.
    pub(super) fn park_limit_key_permit_unchecked(
        &mut self,
    ) -> Option<(Scope, LimitKey<ReString>)> {
        let (scope, limit_key) = self.permit.take_limit_key_permit()?;
        if let AttemptState::InFlight {
            parked_limit_key_permit,
            ..
        } = &mut self.invocation_state
        {
            *parked_limit_key_permit = Some(Box::new((scope.clone(), limit_key.clone())));
        }
        Some((scope, limit_key))
    }

    /// The parked `LimitKeyConcurrency` permit, if this attempt currently has one parked
    /// **and** its notification stream is still open. Once `notifications_tx` is closed
    /// (suspension/pause already in progress), returns `None` so subsequent notifications
    /// never re-acquire a wasted slot for a closing stream.
    pub(super) fn parked_limit_key_permit(&self) -> Option<(&Scope, &LimitKey<ReString>)> {
        match &self.invocation_state {
            AttemptState::InFlight {
                notifications_tx: Some(tx),
                parked_limit_key_permit: Some(parked),
                ..
            } if !tx.is_closed() => Some((&parked.0, &parked.1)),
            _ => None,
        }
    }

    /// Restores a previously parked `LimitKeyConcurrency` permit onto [`ReservedResources`]
    /// after the caller has successfully re-acquired it in the scheduler's `UserLimiter`.
    pub(super) fn restore_parked_limit_key_permit(&mut self) {
        if let AttemptState::InFlight {
            parked_limit_key_permit,
            ..
        } = &mut self.invocation_state
            && let Some(parked) = parked_limit_key_permit.take()
        {
            let (scope, limit_key) = *parked;
            self.permit.restore_limit_key_permit(scope, limit_key);
        }
    }

    /// Closes the notification channel so the invocation task suspends cleanly (for example,
    /// when a parked invocation cannot re-acquire its user concurrency permit under contention).
    /// Unlike [`Self::notify_eager_suspend`], this does not track a `SuspensionInProgress`.
    pub(super) fn close_for_suspension(&mut self) -> bool {
        if let AttemptState::InFlight {
            notifications_tx,
            suspendable_mark,
            ..
        } = &mut self.invocation_state
            && notifications_tx.as_ref().is_some_and(|tx| !tx.is_closed())
        {
            *notifications_tx = None;
            *suspendable_mark = None;
            return true;
        }
        false
    }

    /// Whether `notify_stored_ack(command_index)` will forward a `CommandAck` to the SDK.
    pub(super) fn needs_command_ack(&self, command_index: CommandIndex) -> bool {
        matches!(
            &self.invocation_state,
            AttemptState::InFlight {
                command_acks_to_propagate,
                ..
            } if command_acks_to_propagate.contains(&command_index)
        )
    }

    /// The suspendable mark, if the attempt is marked.
    pub(super) fn suspendable_mark(&self) -> Option<SuspendableMark> {
        match &self.invocation_state {
            AttemptState::InFlight {
                suspendable_mark, ..
            } => *suspendable_mark,
            _ => None,
        }
    }

    /// Sequence number of the suspendable mark, if the attempt is marked.
    pub(super) fn suspendable_seq(&self) -> Option<u64> {
        self.suspendable_mark().map(|mark| mark.seq)
    }

    /// Clears the suspendable mark, returning its sequence number if it was set.
    pub(super) fn clear_suspendable_mark(&mut self) -> Option<u64> {
        match &mut self.invocation_state {
            AttemptState::InFlight {
                suspendable_mark, ..
            } => suspendable_mark.take().map(|mark| mark.seq),
            _ => None,
        }
    }

    /// Whether the attempt was told to suspend eagerly and is still in flight.
    pub(super) fn requested_eager_suspension(&self) -> bool {
        matches!(
            &self.invocation_state,
            AttemptState::InFlight {
                requested_eager_suspension: Some(_),
                ..
            }
        )
    }

    /// The scope/limit-key permit this invocation holds, used to find invocations that release
    /// a given limit-key concurrency rule when suspended.
    pub(super) fn limit_key_permit(&self) -> Option<(&Scope, &LimitKey<ReString>)> {
        self.permit.limit_key_permit()
    }

    /// Closes the notification channel so that the invocation task stops reading, exactly like
    /// when the inactivity timeout fires: the SDK suspends at its current await point. Unlike
    /// [`Self::notify_pause`], the invocation is suspended, not paused.
    ///
    /// Returns `false` if the attempt is not in flight or its channel is already closed.
    /// Otherwise `started` is called, and what it returns is kept until the attempt ends.
    pub(super) fn notify_eager_suspend(
        &mut self,
        started: impl FnOnce() -> SuspensionInProgress,
    ) -> bool {
        match &mut self.invocation_state {
            AttemptState::InFlight {
                notifications_tx,
                suspendable_mark,
                requested_eager_suspension,
                ..
            } if notifications_tx.as_ref().is_some_and(|tx| !tx.is_closed()) => {
                *notifications_tx = None;
                *suspendable_mark = None;
                *requested_eager_suspension = Some(Box::new(started()));
                true
            }
            _ => false,
        }
    }

    pub(crate) fn should_emit_transient_error_event(
        &mut self,
        new_error_event: &TransientErrorEvent,
    ) -> bool {
        let Some(old_error_event) = &self.last_transient_error_event else {
            // We don't have last transient error, all good, emit it.
            self.last_transient_error_event = Some(new_error_event.clone());
            return true;
        };

        let should_emit = !(old_error_event.error_code == new_error_event.error_code
            && old_error_event.error_message == new_error_event.error_message
            && old_error_event.related_command_index == new_error_event.related_command_index
            && old_error_event.related_command_type == new_error_event.related_command_type
            && old_error_event.related_command_name == new_error_event.related_command_name);

        if should_emit {
            self.last_transient_error_event = Some(new_error_event.clone());
        }

        should_emit
    }

    #[inline]
    pub(super) fn invocation_state_debug(&self) -> impl fmt::Debug + '_ {
        &self.invocation_state
    }
}

#[derive(Debug)]
pub(super) enum OnTaskError {
    RetryViaScheduler {
        retry_after: Duration,
        /// For service-level retry configuration. This is the total number of retries
        /// we have performed throughout.
        retry_attempts: u32,
        /// For sdk-controlled retries. This defines the retry-count value that will be
        /// sent downstream to the SDK to be used for its ctx.run() retries on the next
        /// start message.
        retry_count_since_last_stored_command: u32,
    },
    Retrying(Duration),
    Pause,
    Fail,
}

pub(super) struct AttemptDeploymentId(Option<DeploymentId>);

impl fmt::Display for AttemptDeploymentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(dp) => fmt::Display::fmt(&dp, f),
            None => write!(f, "unknown"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use googletest::matchers::{eq, some};
    use googletest::prelude::err;
    use googletest::{assert_that, pat};
    use std::time::Duration;
    use test_log::test;
    use tokio::sync::mpsc::error::TryRecvError;

    use restate_test_util::{assert, check};
    use restate_types::retries::RetryPolicy;

    fn create_test_invocation_state_machine() -> InvocationStateMachine<u64> {
        InvocationStateMachine::create(
            VQueueId::custom(0, "test"),
            ReservedResources::new_empty(),
            0,
            InvocationTarget::mock_virtual_object(),
            LimitKey::None,
            None,
            RetryPolicy::fixed_delay(Duration::from_secs(1), Some(10)).into_iter(),
            OnMaxAttempts::Kill,
        )
    }

    #[test]
    fn handle_error_when_waiting_for_retry() {
        let mut invocation_state_machine = create_test_invocation_state_machine();

        assert_that!(
            invocation_state_machine.handle_task_error(
                true,
                RequestedErrorBehavior::Retry,
                true,
                |_| 0
            ),
            pat!(OnTaskError::Retrying(_))
        );
        assert_that!(
            invocation_state_machine.invocation_state,
            pat!(AttemptState::WaitingRetry { .. })
        );

        invocation_state_machine.notify_retry_timer_fired(0);

        // We stay in `WaitingForRetry`
        assert_that!(
            invocation_state_machine.handle_task_error(
                true,
                RequestedErrorBehavior::Retry,
                true,
                |_| 1
            ),
            pat!(OnTaskError::Retrying(_))
        );
        assert_that!(
            invocation_state_machine.invocation_state,
            pat!(AttemptState::WaitingRetry { .. })
        );
    }

    #[test]
    fn handle_error_with_pause_behavior_pauses() {
        let mut invocation_state_machine = create_test_invocation_state_machine();

        // Even though the error is transient and the retry policy allows more retries,
        // the SDK-requested Pause behavior takes precedence.
        assert_that!(
            invocation_state_machine.handle_task_error(
                true,
                RequestedErrorBehavior::Pause,
                true,
                |_| 0
            ),
            pat!(OnTaskError::Pause)
        );
    }

    #[test]
    fn handle_error_with_fail_behavior_kills() {
        let mut invocation_state_machine = create_test_invocation_state_machine();

        // Even though the error is transient and the retry policy allows more retries,
        // the SDK-requested Fail behavior takes precedence and fails without retrying.
        assert_that!(
            invocation_state_machine.handle_task_error(
                true,
                RequestedErrorBehavior::Fail,
                true,
                |_| 0
            ),
            pat!(OnTaskError::Fail)
        );
    }

    #[test(tokio::test)]
    async fn handle_requested_ack() {
        let mut invocation_state_machine = create_test_invocation_state_machine();

        let abort_handle = tokio::spawn(async {}).abort_handle();
        let (tx, mut rx) = mpsc::unbounded_channel();

        invocation_state_machine.start(abort_handle, tx);
        invocation_state_machine.notify_new_command(1, true);
        invocation_state_machine.notify_new_command(2, false);
        invocation_state_machine.notify_new_command(3, true);

        invocation_state_machine.notify_stored_ack(1);
        invocation_state_machine.notify_stored_ack(2);
        invocation_state_machine.notify_stored_ack(3);

        // Check notification was sent for ack 1 and 3
        let notification = rx.recv().await;
        assert_that!(notification, some(pat!(Notification::CommandAck(eq(1)))));
        let notification = rx.recv().await;
        assert_that!(notification, some(pat!(Notification::CommandAck(eq(3)))));

        // Channel should be empty
        let try_recv = rx.try_recv();
        assert_that!(try_recv, err(eq(TryRecvError::Empty)));
    }

    fn start_with_protocol(
        ism: &mut InvocationStateMachine<u64>,
        version: ServiceProtocolVersion,
    ) -> mpsc::UnboundedReceiver<Notification> {
        let abort_handle = tokio::spawn(async {}).abort_handle();
        let (tx, rx) = mpsc::unbounded_channel();
        ism.start(abort_handle, tx);
        ism.notify_pinned_deployment(
            PinnedDeployment::new(DeploymentId::default(), version),
            true,
        );
        rx
    }

    #[test(tokio::test)]
    async fn notify_entry_swaps_proposed_run_completion_to_ack_on_v7() {
        let mut ism = create_test_invocation_state_machine();
        let mut rx = start_with_protocol(&mut ism, ServiceProtocolVersion::V7);

        // Track a proposal for CompletionId 5 with requested_ack=true
        ism.notify_new_notification_proposal(
            NotificationType::Completion(CompletionType::Run),
            NotificationId::CompletionId(5),
            true,
        );

        // PP echoes back the stored notification — the ISM must swap to the ack
        ism.notify_entry(7, NotificationId::CompletionId(5));
        assert_that!(
            rx.recv().await,
            some(pat!(Notification::ProposeRunCompletionAck(eq(5))))
        );

        // The proposal was consumed: a second notify_entry for the same id falls
        // back to the regular Entry path.
        ism.notify_entry(7, NotificationId::CompletionId(5));
        assert_that!(rx.recv().await, some(pat!(Notification::Entry(eq(7)))));
    }

    #[test(tokio::test)]
    async fn notify_entry_does_not_swap_on_v6_old_path_preserved() {
        let mut ism = create_test_invocation_state_machine();
        let mut rx = start_with_protocol(&mut ism, ServiceProtocolVersion::V6);

        // Proposal is recorded in the journal tracker (for retry safety) but NOT
        // tracked for swapping, because the deployment is on protocol v6 — even
        // if the SDK had set requested_ack, the runtime caps the behaviour at v7.
        ism.notify_new_notification_proposal(
            NotificationType::Completion(CompletionType::Run),
            NotificationId::CompletionId(5),
            true,
        );

        // PP echoes back the stored notification — the ISM forwards the full Entry,
        // exactly like before protocol v7 existed.
        ism.notify_entry(7, NotificationId::CompletionId(5));
        assert_that!(rx.recv().await, some(pat!(Notification::Entry(eq(7)))));
    }

    #[test(tokio::test)]
    async fn notify_entry_on_v7_without_requested_ack_falls_through_to_entry() {
        let mut ism = create_test_invocation_state_machine();
        let mut rx = start_with_protocol(&mut ism, ServiceProtocolVersion::V7);

        // V7 deployment but SDK did NOT set the requested_ack header flag — the
        // proposal is tracked in the journal tracker for retry safety, but no
        // swap happens, and the SDK gets the full notification back.
        ism.notify_new_notification_proposal(
            NotificationType::Completion(CompletionType::Run),
            NotificationId::CompletionId(5),
            false,
        );

        ism.notify_entry(7, NotificationId::CompletionId(5));
        assert_that!(rx.recv().await, some(pat!(Notification::Entry(eq(7)))));
    }

    #[test(tokio::test)]
    async fn notify_entry_on_v7_without_proposal_falls_through_to_entry() {
        let mut ism = create_test_invocation_state_machine();
        let mut rx = start_with_protocol(&mut ism, ServiceProtocolVersion::V7);

        // No prior proposal: a completion notification flows through as Entry.
        ism.notify_entry(3, NotificationId::CompletionId(5));
        assert_that!(rx.recv().await, some(pat!(Notification::Entry(eq(3)))));

        // Signals are also never swapped — only completion ids tracked at propose time qualify.
        ism.notify_entry(4, NotificationId::SignalIndex(17));
        assert_that!(rx.recv().await, some(pat!(Notification::Entry(eq(4)))));
    }

    #[test(tokio::test)]
    async fn handle_error_counts_attempts_on_same_entry() {
        let mut invocation_state_machine = create_test_invocation_state_machine();

        // Start invocation
        invocation_state_machine.start(
            tokio::spawn(async {}).abort_handle(),
            mpsc::unbounded_channel().0,
        );

        // Notify error
        assert!(let
            OnTaskError::Retrying(_) = invocation_state_machine.handle_task_error(
                true,
                RequestedErrorBehavior::Retry,
                true,
                |_| 0
            )
        );
        assert_eq!(
            invocation_state_machine.start_message_retry_count_since_last_stored_command,
            1
        );

        // Try to start again
        invocation_state_machine.start(
            tokio::spawn(async {}).abort_handle(),
            mpsc::unbounded_channel().0,
        );

        // Get error again
        assert!(let
            OnTaskError::Retrying(_) = invocation_state_machine.handle_task_error(
                true,
                RequestedErrorBehavior::Retry,
                true,
                |_| 1
            )
        );
        assert_eq!(
            invocation_state_machine.start_message_retry_count_since_last_stored_command,
            2
        );

        // Try to start again
        invocation_state_machine.start(
            tokio::spawn(async {}).abort_handle(),
            mpsc::unbounded_channel().0,
        );
        assert_eq!(
            invocation_state_machine.start_message_retry_count_since_last_stored_command,
            2
        );

        // Now complete the entry
        invocation_state_machine.notify_new_command(1, false);
        assert_eq!(
            invocation_state_machine.start_message_retry_count_since_last_stored_command,
            0
        );
    }

    #[test(tokio::test)]
    async fn journal_tracker_correctly_tracks_commands() {
        let mut invocation_state_machine = create_test_invocation_state_machine();

        let abort_handle = tokio::spawn(async {}).abort_handle();
        let (tx, _rx) = mpsc::unbounded_channel();

        invocation_state_machine.start(abort_handle, tx);

        // Invoker generates entry 1
        invocation_state_machine.notify_new_command(1, false);
        assert!(let
            OnTaskError::Retrying(_) = invocation_state_machine.handle_task_error(
                true,
                RequestedErrorBehavior::Retry,
                true,
                |_| 0
            )
        );

        // PP sends ack for command 1
        invocation_state_machine.notify_stored_ack(1);

        // Still waiting retry timer fired
        assert!(!invocation_state_machine.is_ready_to_retry());
        assert!(let AttemptState::WaitingRetry { .. } = &invocation_state_machine.invocation_state);

        // After the retry timer fires, we're ready to retry
        invocation_state_machine.notify_retry_timer_fired(0);
        assert!(invocation_state_machine.is_ready_to_retry());
    }

    #[test(tokio::test)]
    async fn journal_tracker_correctly_tracks_notification_proposals() {
        let mut invocation_state_machine = create_test_invocation_state_machine();

        let abort_handle = tokio::spawn(async {}).abort_handle();
        let (tx, _rx) = mpsc::unbounded_channel();

        invocation_state_machine.start(abort_handle, tx);
        // Only RunCompletion notifications are valid proposals today; the ISM asserts this.
        // requested_ack=false because this test is about journal-tracker accounting for
        // retry safety, not about the v7 ack swap.
        invocation_state_machine.notify_new_notification_proposal(
            NotificationType::Completion(CompletionType::Run),
            NotificationId::CompletionId(18),
            false,
        );
        invocation_state_machine.notify_new_notification_proposal(
            NotificationType::Completion(CompletionType::Run),
            NotificationId::CompletionId(1),
            false,
        );
        assert!(let
            OnTaskError::Retrying(_) = invocation_state_machine.handle_task_error(
                true,
                RequestedErrorBehavior::Retry,
                true,
                |_| 0
            )
        );

        // Waiting notifications acks and retry timer fired
        assert!(!invocation_state_machine.is_ready_to_retry());
        assert!(let AttemptState::WaitingRetry { .. } = &invocation_state_machine.invocation_state);

        // Got completion 18
        invocation_state_machine.notify_entry(0, NotificationId::CompletionId(18));

        // Retry timer fired
        invocation_state_machine.notify_retry_timer_fired(0);

        // Waiting notifications acks
        assert!(!invocation_state_machine.is_ready_to_retry());
        assert!(let AttemptState::WaitingRetry { .. } = &invocation_state_machine.invocation_state);

        // For whatever reason notification index 2
        invocation_state_machine.notify_entry(1, NotificationId::CompletionId(2));

        // Still waiting completion id 1
        assert!(!invocation_state_machine.is_ready_to_retry());
        assert!(let AttemptState::WaitingRetry { .. } = &invocation_state_machine.invocation_state);

        // Send notification index 1
        invocation_state_machine.notify_entry(2, NotificationId::CompletionId(1));

        // Ready to retry
        assert!(invocation_state_machine.is_ready_to_retry());
    }

    #[test]
    fn stale_timer_key_is_ignored() {
        let mut invocation_state_machine = create_test_invocation_state_machine();

        // Put the ISM in WaitingRetry state with timer key 0
        assert!(let
            OnTaskError::Retrying(_) = invocation_state_machine.handle_task_error(
                true,
                RequestedErrorBehavior::Retry,
                true,
                |_| 0
            )
        );
        check!(let AttemptState::WaitingRetry { .. } = invocation_state_machine.invocation_state);

        // Fire with a WRONG timer key (1 instead of 0) - should be ignored
        invocation_state_machine.notify_retry_timer_fired(1);

        // Should NOT be ready to retry because the wrong key was used
        assert!(
            !invocation_state_machine.is_ready_to_retry(),
            "stale timer key should be ignored"
        );

        // Now fire with the CORRECT timer key (0)
        invocation_state_machine.notify_retry_timer_fired(0);

        // Now it should be ready to retry
        assert!(
            invocation_state_machine.is_ready_to_retry(),
            "correct timer key should mark timer as fired"
        );
    }
}
