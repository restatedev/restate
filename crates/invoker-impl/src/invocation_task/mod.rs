// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod retry_after;
mod service_protocol_runner_v4;

use std::cmp;
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use std::convert::Infallible;

use bytes::Bytes;
use futures::{FutureExt, Stream, StreamExt};
use http::response::Parts as ResponseParts;
use http::{HeaderName, HeaderValue, Response};
use http_body::{Body, Frame};
use http_body_util::StreamBody;
use metrics::{counter, histogram};
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tracing::{debug, instrument};

use restate_memory::{
    LendableMemoryPool, LocalMemoryLease, LocalMemoryPool, OutOfMemoryKind, PinnableMemoryStream,
};
use restate_service_client::{ResponseBody, ServiceClient, ServiceClientError};
use restate_types::LimitKey;
use restate_types::deployment::PinnedDeployment;
use restate_types::identifiers::InvocationId;
use restate_types::invocation::{DeploymentAffinityPolicy, FencingToken, InvocationTarget};
use restate_types::journal_v2::raw::RawNotification;
use restate_types::journal_v2::{self, CommandIndex, NotificationId, UnresolvedFuture};
use restate_types::live::Live;
use restate_types::schema::deployment::{Deployment, DeploymentResolver};
use restate_types::schema::invocation_target::{
    InvocationAttemptOptions, InvocationTargetResolver, StatePreloadPolicy,
};
use restate_types::service_protocol::ServiceProtocolVersion;
use restate_util_bytecount::{ByteCount, NonZeroByteCount};
use restate_util_string::ReString;
use restate_worker_api::invoker::InvocationReaderError;
use restate_worker_api::invoker::invocation_reader::{
    EagerState, InvocationReader, InvocationReaderTransaction, JournalMetadata,
};

use super::Notification;
use crate::TokenBucket;
use crate::error::{InvocationMemoryExhausted, InvokerError};
use crate::fair_channel;
use crate::metric_definitions::{INVOKER_EAGER_STATE_TRUNCATED, INVOKER_TASK_DURATION};
use crate::pending_work::{PendingWork, PendingWorkGuard, Tracked};

// Clippy false positive, might be caused by Bytes contained within HeaderValue.
// https://github.com/rust-lang/rust/issues/40543#issuecomment-1212981256
#[allow(clippy::declare_interior_mutable_const)]
const SERVICE_PROTOCOL_VERSION_V1: HeaderValue =
    HeaderValue::from_static("application/vnd.restate.invocation.v1");

#[allow(clippy::declare_interior_mutable_const)]
const SERVICE_PROTOCOL_VERSION_V2: HeaderValue =
    HeaderValue::from_static("application/vnd.restate.invocation.v2");

#[allow(clippy::declare_interior_mutable_const)]
const SERVICE_PROTOCOL_VERSION_V3: HeaderValue =
    HeaderValue::from_static("application/vnd.restate.invocation.v3");

#[allow(clippy::declare_interior_mutable_const)]
const SERVICE_PROTOCOL_VERSION_V4: HeaderValue =
    HeaderValue::from_static("application/vnd.restate.invocation.v4");

#[allow(clippy::declare_interior_mutable_const)]
const SERVICE_PROTOCOL_VERSION_V5: HeaderValue =
    HeaderValue::from_static("application/vnd.restate.invocation.v5");

#[allow(clippy::declare_interior_mutable_const)]
const SERVICE_PROTOCOL_VERSION_V6: HeaderValue =
    HeaderValue::from_static("application/vnd.restate.invocation.v6");

#[allow(clippy::declare_interior_mutable_const)]
const SERVICE_PROTOCOL_VERSION_V7: HeaderValue =
    HeaderValue::from_static("application/vnd.restate.invocation.v7");

#[allow(clippy::declare_interior_mutable_const)]
const SERVICE_PROTOCOL_VERSION_V8: HeaderValue =
    HeaderValue::from_static("application/vnd.restate.invocation.v8");

#[allow(clippy::declare_interior_mutable_const)]
const SERVICE_PROTOCOL_VERSION_V9: HeaderValue =
    HeaderValue::from_static("application/vnd.restate.invocation.v9");

#[allow(clippy::declare_interior_mutable_const)]
const X_RESTATE_SERVER: HeaderName = HeaderName::from_static("x-restate-server");

/// Collects state entries from an [`EagerState`] stream into the START message, up to `size_limit`.
///
/// Returns `(is_partial, entries, memory_lease)`. `is_partial` is true if the source was already
/// partial or the size limit truncated collection. If the first entry alone exceeds the limit,
/// `entries` is empty.
async fn collect_eager_state<S, E, T>(
    state: Option<EagerState<S>>,
    size_limit: usize,
    mut mapper: impl FnMut((Bytes, Bytes)) -> T,
) -> Result<(bool, Vec<T>, Option<LocalMemoryLease>), InvokerError>
where
    S: PinnableMemoryStream<Item = Result<(Bytes, Bytes, LocalMemoryLease), E>> + Send,
    E: InvocationReaderError,
{
    let Some(state) = state else {
        return Ok((true, Vec::new(), None));
    };

    let mut is_partial = state.is_partial();
    let mut merged_lease: Option<LocalMemoryLease> = None;
    let mut entries = Vec::new();
    let mut total_size: usize = 0;

    let mut stream = std::pin::pin!(state.into_inner());
    while let Some(result) = stream.as_mut().next().await {
        let (key, value, lease) = match result {
            Ok(row) => row,
            // The stream reserves an entry's budget before yielding it, so an entry
            // that doesn't fit next to the collected (pinned) ones fails with
            // `UpperBoundExceeded` before the size check below can truncate. Both mean
            // the same: the rest of the state is served lazily.
            Err(err)
                if err
                    .budget_exhaustion()
                    .is_some_and(|oom| oom.kind == OutOfMemoryKind::UpperBoundExceeded) =>
            {
                debug!(
                    "Eager state doesn't fit in the invocation's memory budget after {} entries ({}), \
                     sending partial state",
                    entries.len(),
                    ByteCount::from(total_size),
                );
                counter!(INVOKER_EAGER_STATE_TRUNCATED).increment(1);
                is_partial = true;
                break;
            }
            Err(err) => return Err(InvokerError::from_state_reader(err)),
        };
        let entry_size = key.len() + value.len();

        // Check if adding this entry would exceed the limit
        if total_size.saturating_add(entry_size) > size_limit {
            debug!(
                "Eager state size limit reached ({}, limit: {}), \
                 sending partial state with {} entries",
                ByteCount::from(total_size),
                ByteCount::from(size_limit),
                entries.len()
            );
            counter!(INVOKER_EAGER_STATE_TRUNCATED).increment(1);
            is_partial = true;
            break;
        }

        total_size = total_size.saturating_add(entry_size);
        entries.push(mapper((key, value)));
        stream.as_mut().pin_memory(lease.size());

        match &mut merged_lease {
            Some(existing) => existing.merge(lease),
            None => merged_lease = Some(lease),
        }
    }

    if let Some(merged_lease) = &merged_lease {
        stream.as_mut().unpin_memory(merged_lease.size());
    }

    Ok((is_partial, entries, merged_lease))
}

pub(super) struct InvocationTaskOutput {
    pub(super) invocation_id: InvocationId,
    pub(super) fencing_token: FencingToken,
    pub(super) inner: InvocationTaskOutputInner,
    /// When the task produced this output.
    pub(super) received_at: tokio::time::Instant,
    pub(super) _pending_work: PendingWorkGuard,
}

/// Rough weight of the heap allocations of outputs whose payload isn't measured.
const UNMEASURED_PAYLOAD_WEIGHT: usize = 64;

impl fair_channel::Weight for InvocationTaskOutput {
    fn weight(&self) -> usize {
        // Every output counts its inline size. On top of that, the deployment-controlled payloads
        // are measured; the other outputs' allocations are small or sent at most once per
        // attempt, so they count a fixed weight.
        size_of::<Self>()
            + match &self.inner {
                InvocationTaskOutputInner::NewCommand { command, .. } => {
                    command.serialized_length()
                }
                InvocationTaskOutputInner::NewNotificationProposal { notification, .. } => {
                    notification.serialized_length()
                }
                InvocationTaskOutputInner::AwaitingOn { encoded_length, .. } => *encoded_length,
                // Sent once per attempt, when the deployment is selected or responds.
                InvocationTaskOutputInner::PinnedDeployment(..)
                | InvocationTaskOutputInner::ServerHeaderReceived(_)
                // Terminal: the last output of an attempt.
                | InvocationTaskOutputInner::Closed
                | InvocationTaskOutputInner::SuspendedV2(..)
                | InvocationTaskOutputInner::SuspendedV3(..)
                | InvocationTaskOutputInner::Failed(..)
                | InvocationTaskOutputInner::ShouldYield { .. } => UNMEASURED_PAYLOAD_WEIGHT,
            }
    }
}

pub(super) enum InvocationTaskOutputInner {
    // `has_changed` indicates if we believe this is a freshly selected endpoint or not.
    PinnedDeployment(PinnedDeployment, /* has_changed: */ bool),
    ServerHeaderReceived(String),
    NewCommand {
        command_index: CommandIndex,
        command: journal_v2::raw::RawCommand,
        /// If true, the SDK requested to be notified when the entry is correctly stored.
        ///
        /// When reading the entry from the storage this flag will always be false, as we never need to send acks for entries sent during a journal replay.
        ///
        /// See https://github.com/restatedev/service-protocol/blob/main/service-invocation-protocol.md#acknowledgment-of-stored-entries
        requested_ack: bool,
    },
    NewNotificationProposal {
        notification: RawNotification,
        /// If true, the SDK requested to be notified when the proposed notification
        /// is durably stored.
        ///
        /// The runtime will send back `ProposeRunCompletionAckMessage` instead of `RunCompletionMessage`.
        /// Only protocol >= v7.
        requested_ack: bool,
    },
    AwaitingOn {
        unresolved_future: UnresolvedFuture,
        /// Length of the encoded message, a proxy for the future's size.
        encoded_length: usize,
        /// False if the invocation must not be suspended eagerly: the SDK reports that some
        /// awaited notification is a side effect it is still executing, or the service or
        /// handler is declared non-preemptable.
        suspendable: bool,
    },
    Closed,
    SuspendedV2(HashSet<NotificationId>, RequestStreamEnd),
    SuspendedV3(UnresolvedFuture, RequestStreamEnd),
    Failed(InvokerError, LocalMemoryPool),
    /// The invocation task yielded due to memory pressure.
    /// The budget was dropped, returning memory to the global pool.
    ShouldYield {
        oom: InvocationMemoryExhausted,
        budget: LocalMemoryPool,
    },
}

/// How the request stream to the deployment ended. An SDK suspends once the request stream is
/// closed, so this tells why an attempt ended suspended.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum RequestStreamEnd {
    /// Still open: the SDK suspended on its own.
    #[default]
    Open,
    /// Closed right after the replay, because the deployment runs in request/response mode.
    RequestResponse,
    /// Closed because nothing was exchanged with the deployment for the inactivity timeout.
    InactivityTimeout,
    /// Closed because the invoker closed the notification channel, to pause the invocation or
    /// to suspend it eagerly.
    ClosedByInvoker,
}

/// Sender half of the invoker body channel.
///
/// Unbounded because backpressure is provided by the memory budget rather than
/// channel capacity. Each frame's [`Bytes`] may embed a [`LocalMemoryLease`] via
/// [`Bytes::from_owner`], tying the budget lifetime to the bytes themselves — the
/// lease is released when hyper (and the network stack) drops the `Bytes`.
type InvokerBodySender = mpsc::UnboundedSender<Result<Frame<Bytes>, Infallible>>;

/// The HTTP request body type sent to hyper.
type InvokerBodyType = StreamBody<UnboundedReceiverStream<Result<Frame<Bytes>, Infallible>>>;

/// Combines encoded frame data with a memory budget lease so the lease is
/// released when hyper drops the [`Bytes`] (after sending on the wire).
struct LeasedBytes {
    data: Bytes,
    _lease: LocalMemoryLease,
}

impl AsRef<[u8]> for LeasedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

/// Creates a body frame, optionally embedding a memory lease in the [`Bytes`].
///
/// When a lease is provided, it is attached to the bytes via [`Bytes::from_owner`]
/// so the budget is held exactly as long as hyper holds the data — no circular
/// dependency between frame N's lease and frame N+1's send.
fn leased_frame(data: Bytes, lease: Option<LocalMemoryLease>) -> Frame<Bytes> {
    match lease {
        Some(lease) => Frame::data(Bytes::from_owner(LeasedBytes {
            data,
            _lease: lease,
        })),
        None => Frame::data(data),
    }
}

fn new_invoker_body(
    rx: mpsc::UnboundedReceiver<Result<Frame<Bytes>, Infallible>>,
) -> InvokerBodyType {
    StreamBody::new(UnboundedReceiverStream::new(rx))
}

/// Represents an open invocation stream
pub(super) struct InvocationTask<DMR> {
    // Shared client
    client: ServiceClient,

    // Connection params
    invocation_id: InvocationId,
    fencing_token: FencingToken,
    invocation_target: InvocationTarget,
    limit_key: LimitKey<ReString>,
    idempotency_key: Option<ReString>,
    inactivity_timeout: Duration,
    abort_timeout: Duration,
    /// Whether the invoked handler allows eager suspension, resolved per attempt.
    preemptable: bool,
    /// Bounds the replay phase, during which the task holds a storage snapshot. Unlike the
    /// timeouts above, it cannot be overridden per service or handler.
    replay_timeout: Duration,
    eager_state_size_limit: usize,
    message_size_warning: NonZeroUsize,
    message_size_limit: NonZeroUsize,
    retry_count_since_last_stored_entry: u32,
    max_awaited_future_depth: usize,
    request_stream_end: RequestStreamEnd,

    // Invoker tx/rx
    schemas: Live<DMR>,
    invoker_tx: fair_channel::Sender<InvocationTaskOutput>,
    invoker_rx: mpsc::UnboundedReceiver<Tracked<Notification>>,
    /// Work Restate is still processing for this attempt.
    pending_work: PendingWork,

    // throttling
    action_token_bucket: Option<TokenBucket>,

    max_protocol_version: ServiceProtocolVersion,
}

/// This is needed to split the run_internal in multiple loop functions and have shortcircuiting.
enum TerminalLoopState<T> {
    Continue(T),
    Closed,
    SuspendedV2(HashSet<NotificationId>),
    SuspendedV3(UnresolvedFuture),
    Failed(InvokerError),
    /// Memory budget exhausted — the invocation should yield.
    ShouldYield(InvocationMemoryExhausted),
}

impl<T> TerminalLoopState<T> {
    fn is_closed(&self) -> bool {
        matches!(self, Self::Closed)
    }

    fn is_suspend(&self) -> bool {
        matches!(self, Self::SuspendedV2(_) | Self::SuspendedV3(_))
    }
}

impl<T, E: Into<InvokerError>> From<Result<T, E>> for TerminalLoopState<T> {
    fn from(value: Result<T, E>) -> Self {
        match value {
            Ok(v) => TerminalLoopState::Continue(v),
            Err(e) => {
                let err = e.into();
                match err {
                    InvokerError::OutOfMemory(oom) => TerminalLoopState::ShouldYield(oom),
                    other => TerminalLoopState::Failed(other),
                }
            }
        }
    }
}

/// Could be replaced by ? operator if we had Try stable. See [`InvocationTask::select_protocol_version_and_run`]
#[macro_export]
macro_rules! shortcircuit {
    ($value:expr) => {
        match TerminalLoopState::from($value) {
            TerminalLoopState::Continue(v) => v,
            TerminalLoopState::Closed => return TerminalLoopState::Closed,
            TerminalLoopState::SuspendedV2(v) => return TerminalLoopState::SuspendedV2(v),
            TerminalLoopState::SuspendedV3(v) => return TerminalLoopState::SuspendedV3(v),
            TerminalLoopState::ShouldYield(oom) => return TerminalLoopState::ShouldYield(oom),
            TerminalLoopState::Failed(e) => return TerminalLoopState::Failed(e),
        }
    };
}

impl<Schemas> InvocationTask<Schemas>
where
    Schemas: DeploymentResolver + InvocationTargetResolver,
{
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        client: ServiceClient,
        invocation_id: InvocationId,
        fencing_token: FencingToken,
        invocation_target: InvocationTarget,
        default_inactivity_timeout: Duration,
        default_abort_timeout: Duration,
        replay_timeout: Duration,
        eager_state_size_limit: usize,
        message_size_warning: NonZeroUsize,
        message_size_limit: NonZeroUsize,
        retry_count_since_last_stored_entry: u32,
        deployment_metadata_resolver: Live<Schemas>,
        invoker_tx: fair_channel::Sender<InvocationTaskOutput>,
        invoker_rx: mpsc::UnboundedReceiver<Tracked<Notification>>,
        pending_work: PendingWork,
        action_token_bucket: Option<TokenBucket>,
        limit_key: LimitKey<ReString>,
        idempotency_key: Option<ReString>,
        max_awaited_future_depth: usize,
        max_protocol_version: ServiceProtocolVersion,
    ) -> Self {
        Self {
            client,
            invocation_id,
            fencing_token,
            invocation_target,
            inactivity_timeout: default_inactivity_timeout,
            abort_timeout: default_abort_timeout,
            preemptable: true,
            replay_timeout,
            // Make sure eager_state_size_limit is capped to message size limit
            eager_state_size_limit: cmp::min(eager_state_size_limit, message_size_limit.get()),
            schemas: deployment_metadata_resolver,
            invoker_tx,
            invoker_rx,
            pending_work,
            message_size_limit,
            message_size_warning,
            retry_count_since_last_stored_entry,
            action_token_bucket,
            limit_key,
            idempotency_key,
            max_awaited_future_depth,
            request_stream_end: RequestStreamEnd::Open,
            max_protocol_version,
        }
    }

    /// Loop opening the request to deployment and consuming the stream
    #[instrument(
        level = "info",
        name = "invoker_invocation_task",
        fields(
            rpc.system = "restate",
            rpc.service = %self.invocation_target.service_name(),
            restate.invocation.id = %self.invocation_id,
            restate.invocation.target = %self.invocation_target,
            otel.name = "invocation-task: run",
        ),
        skip_all,
    )]
    pub async fn run<IR>(mut self, mut invocation_reader: IR, budget: LocalMemoryPool)
    where
        IR: InvocationReader + Clone,
    {
        let start = Instant::now();
        let mut budget = LendableMemoryPool::new(budget);
        let terminal_state = self
            .select_protocol_version_and_run(&mut invocation_reader, &mut budget)
            .await;
        // A read that was cut short may still be finishing on a storage worker
        // with the budget lent to it.
        let mut budget = budget.into_inner().await;

        // Failed and ShouldYield return the budget to the invoker main loop.
        // Failed: the budget is stashed on the ISM for retry reuse.
        // ShouldYield: the main loop either drops the budget (yield path) or
        //   stashes it for retry (error fallback path).
        // Other terminal states (Closed, Suspended) end the invocation and the
        // budget is implicitly dropped here.
        let inner = match terminal_state {
            TerminalLoopState::Continue(_) => {
                unreachable!("This is not supposed to happen. This is a runtime bug")
            }
            TerminalLoopState::Closed => InvocationTaskOutputInner::Closed,
            TerminalLoopState::SuspendedV2(v) => {
                InvocationTaskOutputInner::SuspendedV2(v, self.request_stream_end)
            }
            TerminalLoopState::SuspendedV3(v) => {
                InvocationTaskOutputInner::SuspendedV3(v, self.request_stream_end)
            }
            TerminalLoopState::Failed(e) => {
                // Best effort to release excessive memory. Note there can still be effects in flight
                // that are being replicated and thereby occupy memory. Best if we periodically check
                // again to release memory.
                budget.release_excess();
                InvocationTaskOutputInner::Failed(e, budget)
            }
            TerminalLoopState::ShouldYield(mut oom) => {
                // Request at least as much memory as the minimum reserved floor
                // so that re-scheduling can satisfy the outbound budget.
                if budget.min_reserved() > oom.needed {
                    oom.needed = NonZeroByteCount::new(
                        NonZeroUsize::new(budget.min_reserved().as_usize())
                            .expect("min_reserved > needed > 0"),
                    );
                }
                InvocationTaskOutputInner::ShouldYield { oom, budget }
            }
        };

        self.send_invoker_tx(inner);
        histogram!(INVOKER_TASK_DURATION).record(start.elapsed());
    }

    async fn select_protocol_version_and_run<IR>(
        &mut self,
        invocation_reader: &mut IR,
        invocation_budget: &mut LendableMemoryPool,
    ) -> TerminalLoopState<()>
    where
        IR: InvocationReader + Clone,
    {
        // Clone the reader before creating the transaction. The clone will be passed
        // to the protocol runner for non-transactional point reads during the bidi-stream
        // phase (after the transaction is dropped).
        let reader_for_bidi = invocation_reader.clone();

        let mut txn = shortcircuit!(
            invocation_reader
                .transaction()
                .map_err(InvokerError::from_journal_reader)
        );

        // Read journal metadata from storage
        let journal_metadata = shortcircuit!(
            txn.read_journal_metadata(&self.invocation_id)
                .await
                .map_err(|e| InvokerError::JournalReader(e.into()))
                .and_then(|opt| opt.ok_or_else(|| InvokerError::NotInvoked))
        );

        // Resolve the deployment metadata
        let schemas = self.schemas.live_load();
        let (deployment, chosen_service_protocol_version, deployment_changed) =
            shortcircuit!(select_deployment(
                schemas,
                &self.invocation_target,
                &journal_metadata,
                self.max_protocol_version
            ));

        let invocation_attempt_options = schemas
            .resolve_invocation_attempt_options(
                &deployment.id,
                self.invocation_target.service_name(),
                self.invocation_target.handler_name(),
            )
            .unwrap_or(InvocationAttemptOptions {
                abort_timeout: None,
                inactivity_timeout: None,
                state_preload_policy: StatePreloadPolicy::All,
                preemptable: true,
            });

        // Override the inactivity timeout and abort timeout, if available
        if let Some(inactivity_timeout) = invocation_attempt_options.inactivity_timeout {
            self.inactivity_timeout = inactivity_timeout;
        }
        if let Some(abort_timeout) = invocation_attempt_options.abort_timeout {
            self.abort_timeout = abort_timeout;
        }
        self.preemptable = invocation_attempt_options.preemptable;

        // The eager state size limit (a memory safety cap) always applies and comes solely from
        // the server config; the per-handler/service config only carries the eager/lazy *policy*.
        let state_preload_policy = invocation_attempt_options.state_preload_policy;

        self.send_invoker_tx(InvocationTaskOutputInner::PinnedDeployment(
            PinnedDeployment::new(deployment.id, chosen_service_protocol_version),
            deployment_changed,
        ));

        // Protocol runner for service protocol v4+. Preload state upfront only when the policy asks
        // for it and the memory cap allows it.
        let state_read = (state_preload_policy.preload_any_state()
            && self.eager_state_size_limit > 0)
            .then_some(state_preload_policy);
        let service_protocol_runner = service_protocol_runner_v4::ServiceProtocolRunner::new(
            self,
            chosen_service_protocol_version,
            &deployment,
            self.max_awaited_future_depth,
        );
        service_protocol_runner
            .run(
                txn,
                journal_metadata,
                state_read,
                deployment,
                reader_for_bidi,
                invocation_budget,
            )
            .await
    }
}

fn select_deployment<Schemas: DeploymentResolver + InvocationTargetResolver>(
    schemas: &Schemas,
    invocation_target: &InvocationTarget,
    journal_metadata: &JournalMetadata,
    max_protocol_version: ServiceProtocolVersion,
) -> Result<(Deployment, ServiceProtocolVersion, bool), InvokerError> {
    // If we have a pinned deployment, we just have to use that one.
    if let Some(pinned_deployment) = &journal_metadata.pinned_deployment {
        let deployment = schemas
            .get_deployment(&pinned_deployment.deployment_id)
            .ok_or(InvokerError::UnknownDeployment(
                pinned_deployment.deployment_id,
            ))?;

        // A cheap check if there was a mutation of this deployment supported protocol versions since we pinned.
        if !pinned_deployment
            .service_protocol_version
            .is_supported_for_inflight_invocation()
        {
            return Err(InvokerError::ResumeWithWrongServiceProtocolVersion(
                pinned_deployment.service_protocol_version,
            ));
        }

        return Ok((
            deployment,
            pinned_deployment.service_protocol_version,
            /* has_changed= */ false,
        ));
    }

    // --- No deployment pinned yet
    let has_changed = true;

    // If an affinity policy is set for this invocation, let's apply it.
    if let Some(affinity) = &journal_metadata.deployment_affinity {
        let affine = schemas
            .get_deployment_if_has_handler(
                &affinity.deployment_id,
                invocation_target.service_name(),
                invocation_target.handler_name(),
            )
            .and_then(|deployment| {
                let protocol_version = ServiceProtocolVersion::pick(
                    &deployment.supported_protocol_versions,
                    max_protocol_version,
                )?;
                Some((deployment, protocol_version))
            });

        match (affine, affinity.policy) {
            (Some((deployment, protocol_version)), _) => {
                return Ok((deployment, protocol_version, has_changed));
            }
            // This node might not know the deployment yet because of metadata propagation,
            // so fail with an error the invoker retries.
            (None, _) if schemas.get_deployment(&affinity.deployment_id).is_none() => {
                return Err(InvokerError::UnknownDeployment(affinity.deployment_id));
            }
            // Deployments are immutable: if a known deployment can't run this invocation now,
            // it never will, so the policy decides.
            (None, DeploymentAffinityPolicy::Required) => {
                return Err(InvokerError::DeploymentAffinityUnavailable(
                    affinity.deployment_id,
                ));
            }
            (None, DeploymentAffinityPolicy::Preferred) => {
                debug!(
                    "Cannot run on the preferred deployment {}, falling back to the latest deployment",
                    affinity.deployment_id
                );
            }
        }
    }

    // In all other cases, simply resolve latest deployment
    let deployment = schemas
        .resolve_latest_deployment_for_service(invocation_target.service_name())
        .ok_or(InvokerError::NoDeploymentForService)?;

    // Let's make sure the chosen deployment supports the service protocol version we need
    let chosen_service_protocol_version = ServiceProtocolVersion::pick(
        &deployment.supported_protocol_versions,
        max_protocol_version,
    )
    .ok_or_else(|| {
        InvokerError::IncompatibleServiceEndpoint(
            deployment.id,
            deployment.supported_protocol_versions.clone(),
        )
    })?;

    Ok((deployment, chosen_service_protocol_version, has_changed))
}

impl<Schemas> InvocationTask<Schemas> {
    /// Send a non-terminal message to the invoker main loop.
    pub(crate) fn send_invoker_tx(&self, invocation_task_output_inner: InvocationTaskOutputInner) {
        self.invoker_tx.send(InvocationTaskOutput {
            received_at: tokio::time::Instant::now(),
            invocation_id: self.invocation_id,
            fencing_token: self.fencing_token,
            inner: invocation_task_output_inner,
            _pending_work: self.pending_work.acquire(),
        });
    }
}

fn service_protocol_version_to_header_value(
    service_protocol_version: ServiceProtocolVersion,
) -> HeaderValue {
    match service_protocol_version {
        ServiceProtocolVersion::Unspecified => {
            unreachable!("unknown protocol version should never be chosen")
        }
        ServiceProtocolVersion::V1 => SERVICE_PROTOCOL_VERSION_V1,
        ServiceProtocolVersion::V2 => SERVICE_PROTOCOL_VERSION_V2,
        ServiceProtocolVersion::V3 => SERVICE_PROTOCOL_VERSION_V3,
        ServiceProtocolVersion::V4 => SERVICE_PROTOCOL_VERSION_V4,
        ServiceProtocolVersion::V5 => SERVICE_PROTOCOL_VERSION_V5,
        ServiceProtocolVersion::V6 => SERVICE_PROTOCOL_VERSION_V6,
        ServiceProtocolVersion::V7 => SERVICE_PROTOCOL_VERSION_V7,
        ServiceProtocolVersion::V8 => SERVICE_PROTOCOL_VERSION_V8,
        ServiceProtocolVersion::V9 => SERVICE_PROTOCOL_VERSION_V9,
    }
}

fn invocation_id_to_header_value(invocation_id: &InvocationId) -> HeaderValue {
    let value = invocation_id.to_string();

    HeaderValue::try_from(value)
        .unwrap_or_else(|_| unreachable!("invocation id should be always valid"))
}

enum ResponseChunk {
    Parts(ResponseParts),
    Data(Bytes),
}

pin_project_lite::pin_project! {
    #[project = ResponseStreamProj]
    enum ResponseStream<F>{
        WaitingHeaders {
            #[pin]
            fut: F
        },
        ReadingBody {
            #[pin]
            body: ResponseBody,
        },
        Terminated,
    }
}

impl<F> ResponseStream<F>
where
    F: Future<Output = Result<Response<ResponseBody>, ServiceClientError>>,
{
    fn new(fut: F) -> Self {
        Self::WaitingHeaders { fut }
    }
}

impl<F> Stream for ResponseStream<F>
where
    F: Future<Output = Result<Response<ResponseBody>, ServiceClientError>>,
{
    type Item = Result<ResponseChunk, InvokerError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().project();
        match this {
            ResponseStreamProj::WaitingHeaders { mut fut } => {
                let http_response = match ready!(fut.poll_unpin(cx)) {
                    Ok(res) => res,
                    Err(hyper_err) => {
                        self.as_mut().set(ResponseStream::Terminated);
                        return Poll::Ready(Some(Err(InvokerError::Client(Box::new(hyper_err)))));
                    }
                };

                // Convert to response parts
                let (http_response_header, body) = http_response.into_parts();

                // Transition to reading body
                self.as_mut().set(ResponseStream::ReadingBody { body });
                Poll::Ready(Some(Ok(ResponseChunk::Parts(http_response_header))))
            }
            ResponseStreamProj::ReadingBody { body } => {
                let next_element = ready!(body.poll_frame(cx));
                match next_element.transpose() {
                    Ok(Some(frame)) if frame.is_data() => {
                        Poll::Ready(Some(Ok(ResponseChunk::Data(frame.into_data().unwrap()))))
                    }
                    Ok(_) => {
                        self.as_mut().set(ResponseStream::Terminated);
                        Poll::Ready(None)
                    }
                    Err(err) => {
                        self.as_mut().set(ResponseStream::Terminated);
                        Poll::Ready(Some(Err(InvokerError::ClientBody(err))))
                    }
                }
            }
            ResponseStreamProj::Terminated => Poll::Ready(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashSet;
    use std::convert::Infallible;
    use std::num::NonZeroUsize;
    use std::sync::LazyLock;

    use bytes::Bytes;
    use futures::stream;

    use googletest::prelude::{assert_that, eq, err, ok, pat};
    use restate_memory::{
        IgnorePinnableMemoryStream, LocalMemoryLease, LocalMemoryPool, NonZeroByteCount,
        OutOfMemory, OutOfMemoryKind,
    };
    use restate_types::deployment::{DeploymentAddress, Headers};
    use restate_types::identifiers::{DeploymentId, ServiceRevision};
    use restate_types::invocation::{
        DeploymentAffinity, ServiceInvocationSpanContext, ServiceType,
    };
    use restate_types::retries::RetryIter;
    use restate_types::schema::deployment::DeploymentIdOrVersionId;
    use restate_types::schema::deployment::test_util::MockDeploymentMetadataRegistry;
    use restate_types::schema::invocation_target::{InvocationTargetMetadata, OnMaxAttempts};
    use restate_types::schema::service::ServiceMetadata;
    use restate_types::service_protocol::MAX_INFLIGHT_SERVICE_PROTOCOL_VERSION;
    use restate_types::time::MillisSinceEpoch;
    use restate_worker_api::invoker::invocation_reader::JournalKind;
    use restate_worker_api::invoker::{InvocationReaderError, invocation_reader::EagerState};

    /// Optionally carries the kind of budget exhaustion to report.
    #[derive(Debug, derive_more::Display)]
    #[display("test error")]
    struct TestError(Option<OutOfMemoryKind>);

    impl std::error::Error for TestError {}
    impl InvocationReaderError for TestError {
        fn budget_exhaustion(&self) -> Option<OutOfMemory> {
            self.0.map(|kind| OutOfMemory {
                needed: NonZeroByteCount::new(NonZeroUsize::MIN),
                kind,
            })
        }
    }

    type StateResult = Result<(Bytes, Bytes, LocalMemoryLease), TestError>;

    static MEMORY_POOL: LazyLock<LocalMemoryPool> = LazyLock::new(LocalMemoryPool::unlimited);

    // Helper to create a (Bytes, Bytes) pair of known sizes
    fn entry(key_size: usize, value_size: usize) -> StateResult {
        Ok((
            Bytes::from(vec![b'k'; key_size]),
            Bytes::from(vec![b'v'; value_size]),
            MEMORY_POOL.empty_lease(),
        ))
    }

    #[tokio::test]
    async fn collect_eager_state_no_state_returns_partial() {
        let (is_partial, entries, _memory_lease) = collect_eager_state::<
            IgnorePinnableMemoryStream<
                stream::Empty<Result<(Bytes, Bytes, LocalMemoryLease), Infallible>>,
            >,
            _,
            _,
        >(None, 1024, std::convert::identity)
        .await
        .unwrap();

        assert!(is_partial, "no state should be reported as partial");
        assert!(entries.is_empty());
    }

    #[tokio::test]
    async fn collect_eager_state_complete_within_limit() {
        let items = vec![entry(10, 20), entry(5, 15)];
        let state = EagerState::new_complete(IgnorePinnableMemoryStream::new(stream::iter(items)));

        let (is_partial, entries, _memory_lease) =
            collect_eager_state(Some(state), 1024, std::convert::identity)
                .await
                .unwrap();

        assert!(!is_partial, "all entries fit within limit");
        assert_eq!(entries.len(), 2);
    }

    #[tokio::test]
    async fn collect_eager_state_preserves_partial_flag() {
        // Stream is pre-flagged as partial even though all entries fit
        let items = vec![entry(10, 10)];
        let state = EagerState::new_partial(IgnorePinnableMemoryStream::new(stream::iter(items)));

        let (is_partial, entries, _memory_lease) =
            collect_eager_state(Some(state), 1024, std::convert::identity)
                .await
                .unwrap();

        assert!(is_partial, "partial flag should be preserved from source");
        assert_eq!(entries.len(), 1);
    }

    #[tokio::test]
    async fn collect_eager_state_truncates_at_limit() {
        // 3 entries of 50 bytes each, limit of 120 bytes => should fit 2
        let items = vec![entry(25, 25), entry(25, 25), entry(25, 25)];
        let state = EagerState::new_complete(IgnorePinnableMemoryStream::new(stream::iter(items)));

        let (is_partial, entries, _memory_lease) =
            collect_eager_state(Some(state), 120, std::convert::identity)
                .await
                .unwrap();

        assert!(is_partial, "should be partial after truncation");
        assert_eq!(entries.len(), 2, "only 2 entries should fit (100 bytes)");
    }

    #[tokio::test]
    async fn collect_eager_state_first_entry_always_included() {
        // Single entry larger than the limit — should return empty entries
        let items = vec![entry(100, 101)];
        let state = EagerState::new_complete(IgnorePinnableMemoryStream::new(stream::iter(items)));

        let (is_partial, entries, _memory_lease) =
            collect_eager_state(Some(state), 200, std::convert::identity)
                .await
                .unwrap();

        assert!(is_partial, "first entry exceeded limit so partial state");
        assert!(
            entries.is_empty(),
            "first entry exceeded limit so empty entries"
        );
    }

    #[tokio::test]
    async fn collect_eager_state_stream_error_propagated() {
        let items: Vec<StateResult> = vec![Err(TestError(None))];
        let state = EagerState::new_complete(IgnorePinnableMemoryStream::new(stream::iter(items)));

        let result = collect_eager_state(Some(state), 1024, std::convert::identity).await;
        assert!(result.is_err(), "stream error should be propagated");
    }

    #[tokio::test]
    async fn collect_eager_state_budget_exhaustion() {
        // Exceeding the per-invocation upper bound truncates to partial state
        let items = vec![
            entry(10, 10),
            Err(TestError(Some(OutOfMemoryKind::UpperBoundExceeded))),
            entry(10, 10),
        ];
        let state = EagerState::new_complete(IgnorePinnableMemoryStream::new(stream::iter(items)));

        let (is_partial, entries, _memory_lease) =
            collect_eager_state(Some(state), 1024, std::convert::identity)
                .await
                .unwrap();

        assert!(
            is_partial,
            "upper bound exceeded should yield partial state"
        );
        assert_eq!(entries.len(), 1, "entries before the error are kept");

        // Other kinds of exhaustion are still propagated
        let items = vec![
            entry(10, 10),
            Err(TestError(Some(OutOfMemoryKind::PoolExhausted))),
        ];
        let state = EagerState::new_complete(IgnorePinnableMemoryStream::new(stream::iter(items)));

        let result = collect_eager_state(Some(state), 1024, std::convert::identity).await;
        assert!(result.is_err(), "pool exhaustion should be propagated");
    }

    #[tokio::test]
    async fn collect_eager_state_exact_boundary() {
        // 2 entries of exactly 50 bytes each, limit of 100 => both should fit
        let items = vec![entry(25, 25), entry(25, 25)];
        let state = EagerState::new_complete(IgnorePinnableMemoryStream::new(stream::iter(items)));

        let (is_partial, entries, _memory_lease) =
            collect_eager_state(Some(state), 100, std::convert::identity)
                .await
                .unwrap();

        assert!(!is_partial, "entries exactly at limit should fit");
        assert_eq!(entries.len(), 2);
    }

    #[tokio::test]
    async fn collect_eager_state_one_byte_over_limit() {
        // 2 entries of 50 bytes each, limit of 99 => only first should fit
        let items = vec![entry(25, 25), entry(25, 25)];
        let state = EagerState::new_complete(IgnorePinnableMemoryStream::new(stream::iter(items)));

        let (is_partial, entries, _memory_lease) =
            collect_eager_state(Some(state), 99, std::convert::identity)
                .await
                .unwrap();

        assert!(is_partial, "should be partial when 1 byte over");
        assert_eq!(entries.len(), 1, "only first entry should fit");
    }

    /// Two deployments: the latest one, and an older one that serves the target only if `served`.
    struct MockSchemas {
        registry: MockDeploymentMetadataRegistry,
        served: HashSet<DeploymentId>,
    }

    impl DeploymentResolver for MockSchemas {
        fn resolve_latest_deployment_for_service(
            &self,
            service_name: impl AsRef<str>,
        ) -> Option<Deployment> {
            self.registry
                .resolve_latest_deployment_for_service(service_name)
        }

        fn find_deployment(
            &self,
            deployment_address: &DeploymentAddress,
            additional_headers: &Headers,
        ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
            self.registry
                .find_deployment(deployment_address, additional_headers)
        }

        fn get_deployment(&self, deployment_id: &DeploymentId) -> Option<Deployment> {
            self.registry.get_deployment(deployment_id)
        }

        fn get_deployment_if_has_handler(
            &self,
            deployment_id: &DeploymentId,
            _: impl AsRef<str>,
            _: impl AsRef<str>,
        ) -> Option<Deployment> {
            self.served
                .contains(deployment_id)
                .then(|| self.registry.get_deployment(deployment_id))
                .flatten()
        }

        fn get_deployment_and_services(
            &self,
            deployment_id: &DeploymentId,
        ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
            self.registry.get_deployment_and_services(deployment_id)
        }

        fn get_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)> {
            self.registry.get_deployments()
        }

        fn resolve_deployment_id(
            &self,
            deployment: &DeploymentIdOrVersionId,
        ) -> Option<DeploymentId> {
            self.registry.resolve_deployment_id(deployment)
        }
    }

    impl InvocationTargetResolver for MockSchemas {
        fn resolve_latest_invocation_target(
            &self,
            _: impl AsRef<str>,
            _: impl AsRef<str>,
        ) -> Option<InvocationTargetMetadata> {
            None
        }

        fn resolve_invocation_target_for_deployment(
            &self,
            _: &DeploymentId,
            _: impl AsRef<str>,
            _: impl AsRef<str>,
        ) -> Option<InvocationTargetMetadata> {
            None
        }

        fn resolve_invocation_attempt_options(
            &self,
            deployment_id: &DeploymentId,
            _: impl AsRef<str>,
            _: impl AsRef<str>,
        ) -> Option<InvocationAttemptOptions> {
            self.served
                .contains(deployment_id)
                .then_some(InvocationAttemptOptions {
                    abort_timeout: None,
                    inactivity_timeout: None,
                    state_preload_policy: StatePreloadPolicy::All,
                    preemptable: true,
                })
        }

        fn resolve_latest_service_type(&self, _: impl AsRef<str>) -> Option<ServiceType> {
            None
        }

        fn resolve_service_type_for_deployment(
            &self,
            _: &DeploymentId,
            _: impl AsRef<str>,
        ) -> Option<ServiceType> {
            None
        }

        fn resolve_invocation_retry_policy(
            &self,
            _: Option<&DeploymentId>,
            _: impl AsRef<str>,
            _: impl AsRef<str>,
        ) -> (RetryIter<'static>, OnMaxAttempts) {
            unimplemented!("not used to select the deployment")
        }
    }

    fn target() -> InvocationTarget {
        InvocationTarget::service("Greeter", "greet")
    }

    fn deployment() -> Deployment {
        let mut deployment = Deployment::mock();
        deployment.id = DeploymentId::new();
        deployment
    }

    /// Returns the schemas, the latest deployment id and the affinity deployment id.
    fn schemas(
        affinity_deployment_serves_target: bool,
    ) -> (MockSchemas, DeploymentId, DeploymentId) {
        schemas_with_affine(deployment(), affinity_deployment_serves_target)
    }

    fn schemas_with_affine(
        affine: Deployment,
        affinity_deployment_serves_target: bool,
    ) -> (MockSchemas, DeploymentId, DeploymentId) {
        let latest = deployment();
        let (latest_id, affine_id) = (latest.id, affine.id);

        let mut registry = MockDeploymentMetadataRegistry::default();
        registry.mock_deployment(latest);
        registry.mock_deployment(affine);
        registry.mock_latest_service(target().service_name(), latest_id);

        let mut served = HashSet::from([latest_id]);
        if affinity_deployment_serves_target {
            served.insert(affine_id);
        }
        (MockSchemas { registry, served }, latest_id, affine_id)
    }

    fn journal_metadata(
        pinned_deployment: Option<DeploymentId>,
        deployment_affinity: Option<DeploymentAffinity>,
    ) -> JournalMetadata {
        JournalMetadata::new(
            0,
            ServiceInvocationSpanContext::empty(),
            pinned_deployment.map(|id| PinnedDeployment::new(id, ServiceProtocolVersion::V5)),
            deployment_affinity,
            MillisSinceEpoch::UNIX_EPOCH,
            0,
            JournalKind::V2,
        )
    }

    fn selected_deployment(
        schemas: &MockSchemas,
        journal_metadata: &JournalMetadata,
    ) -> std::result::Result<DeploymentId, InvokerError> {
        select_deployment(
            schemas,
            &target(),
            journal_metadata,
            MAX_INFLIGHT_SERVICE_PROTOCOL_VERSION,
        )
        .map(|(deployment, _, _)| deployment.id)
    }

    #[test]
    fn runs_on_affinity_deployment() {
        let (schemas, _, affine_id) = schemas(true);
        let affinity = DeploymentAffinity {
            deployment_id: affine_id,
            policy: DeploymentAffinityPolicy::Preferred,
        };

        assert_that!(
            selected_deployment(&schemas, &journal_metadata(None, Some(affinity))),
            ok(eq(affine_id))
        );
    }

    #[test]
    fn preferred_affinity_falls_back_to_latest_deployment() {
        let (schemas, latest_id, affine_id) = schemas(false);
        let affinity = DeploymentAffinity {
            deployment_id: affine_id,
            policy: DeploymentAffinityPolicy::Preferred,
        };

        assert_that!(
            selected_deployment(&schemas, &journal_metadata(None, Some(affinity))),
            ok(eq(latest_id))
        );
    }

    #[test]
    fn preferred_affinity_falls_back_when_protocol_version_unsupported() {
        let mut affine = deployment();
        affine.supported_protocol_versions = 1..=1;
        let (schemas, latest_id, affine_id) = schemas_with_affine(affine, true);
        let affinity = DeploymentAffinity {
            deployment_id: affine_id,
            policy: DeploymentAffinityPolicy::Preferred,
        };

        assert_that!(
            selected_deployment(&schemas, &journal_metadata(None, Some(affinity))),
            ok(eq(latest_id))
        );
    }

    #[test]
    fn preferred_affinity_retries_when_deployment_unknown() {
        let (schemas, _, _) = schemas(true);
        let unknown_id = DeploymentId::new();
        let affinity = DeploymentAffinity {
            deployment_id: unknown_id,
            policy: DeploymentAffinityPolicy::Preferred,
        };

        assert_that!(
            selected_deployment(&schemas, &journal_metadata(None, Some(affinity))),
            err(pat!(InvokerError::UnknownDeployment(eq(unknown_id))))
        );
    }

    #[test]
    fn required_affinity_retries_when_deployment_unknown() {
        let (schemas, _, _) = schemas(true);
        let unknown_id = DeploymentId::new();
        let affinity = DeploymentAffinity {
            deployment_id: unknown_id,
            policy: DeploymentAffinityPolicy::Required,
        };

        assert_that!(
            selected_deployment(&schemas, &journal_metadata(None, Some(affinity))),
            err(pat!(InvokerError::UnknownDeployment(eq(unknown_id))))
        );
    }

    #[test]
    fn required_affinity_fails_when_deployment_does_not_serve_handler() {
        let (schemas, _, affine_id) = schemas(false);
        let affinity = DeploymentAffinity {
            deployment_id: affine_id,
            policy: DeploymentAffinityPolicy::Required,
        };

        assert_that!(
            selected_deployment(&schemas, &journal_metadata(None, Some(affinity))),
            err(pat!(InvokerError::DeploymentAffinityUnavailable(eq(
                affine_id
            ))))
        );
    }

    #[test]
    fn pinned_deployment_wins_over_affinity() {
        let (schemas, latest_id, affine_id) = schemas(true);
        let affinity = DeploymentAffinity {
            deployment_id: affine_id,
            policy: DeploymentAffinityPolicy::Required,
        };

        assert_that!(
            selected_deployment(&schemas, &journal_metadata(Some(latest_id), Some(affinity))),
            ok(eq(latest_id))
        );
    }
}
