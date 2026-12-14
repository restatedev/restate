// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod builder;
mod extensions;
mod handle;
mod monitoring;
mod runtime;
mod task;
mod task_kind;

pub use builder::*;
pub use extensions::*;
pub use handle::*;
pub use monitoring::*;
pub use runtime::*;
pub use task::*;
pub use task_kind::*;

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::FutureExt;
use futures::future::BoxFuture;
#[cfg(debug_assertions)]
use metrics::counter;
use tokio::runtime::{LocalOptions, LocalRuntime};
use tokio::sync::oneshot;
use tokio::task_local;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{Instrument, debug, error, info, trace, warn};

#[cfg(debug_assertions)]
use crate::metric_definitions::{STATUS_COMPLETED, STATUS_FAILED, TC_FINISHED, TC_SPAWN};
use crate::{Metadata, ShutdownError, ShutdownSourceErr};
use restate_memory::MemoryController;
use restate_platform::prelude::*;
use restate_types::cluster_state::ClusterState;
use restate_types::config::Configuration;
use restate_types::health::{Health, NodeStatus};
use restate_types::identifiers::PartitionId;
use restate_types::net::listener::AddressBook;
use restate_types::{GenerationalNodeId, NodeId};

const EXIT_CODE_FAILURE: i32 = 1;

task_local! {
    // Current task center
    pub(self) static CURRENT_TASK_CENTER: handle::Handle;
    // Tasks provide access to their context
    static TASK_CONTEXT: TaskContext;

    /// Access to a task-level global overrides.
    static OVERRIDES: GlobalOverrides;
}

#[derive(Default, Clone)]
struct GlobalOverrides {
    metadata: Option<Metadata>,
    //config: Arc<Configuration>,
}

#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    #[error("Runtime with name {0} already exists")]
    AlreadyExists(ReString),
    #[error(transparent)]
    Shutdown(#[from] ShutdownError),
}

/// Task center is used to manage long-running and background tasks and their lifecycle.
pub struct TaskCenter {
    _private: (),
}

impl TaskCenter {
    pub fn try_current() -> Option<Handle> {
        Self::try_with_current(Clone::clone)
    }

    pub fn try_with_current<F, R>(f: F) -> Option<R>
    where
        F: FnOnce(&Handle) -> R,
    {
        CURRENT_TASK_CENTER.try_with(|tc| f(tc)).ok()
    }

    /// Get the current task center. Use this to spawn tasks on the current task center.
    /// This must be called from within a task-center task.
    #[track_caller]
    pub fn current() -> Handle {
        Self::with_current(Clone::clone)
    }

    #[track_caller]
    pub fn with_current<F, R>(f: F) -> R
    where
        F: FnOnce(&Handle) -> R,
    {
        CURRENT_TASK_CENTER
            .try_with(|tc| f(tc))
            .expect("called outside task-center task")
    }

    #[track_caller]
    /// Attempt to access task-level overridden metadata first, if we don't have an override,
    /// fallback to task-center's level metadata.
    pub(crate) fn with_metadata<F, R>(f: F) -> Option<R>
    where
        F: FnOnce(&Metadata) -> R,
    {
        Self::with_current(|tc| tc.with_metadata(f))
    }

    /// Attempt to set the global metadata handle. This should be called once
    /// at the startup of the node.
    pub fn try_set_global_metadata(metadata: Metadata) -> bool {
        Self::with_current(|tc| tc.try_set_global_metadata(metadata))
    }

    pub fn try_set_address_book(address_book: AddressBook) -> bool {
        Self::with_current(|tc| tc.try_set_address_book(address_book))
    }

    /// Set a future callback to be executed after task center finishes shutdown.
    pub fn set_on_shutdown(on_shutdown: BoxFuture<'static, ()>) {
        Self::with_current(|tc| tc.set_on_shutdown(on_shutdown))
    }

    /// Register cleanup to await after ordinary shutdown in the test harness.
    /// Registration must finish before test finalization starts. Finalizers run
    /// in registration order and must not retain resources owned by each other.
    #[doc(hidden)]
    pub fn register_test_finalizer(finalizer: BoxFuture<'static, ()>) {
        Self::with_current(|tc| {
            tc.inner
                .test_finalizers
                .lock()
                .as_mut()
                .expect("test finalization has already started")
                .push(finalizer);
        });
    }

    /// Exits the process if a requested shutdown has not completed within twice the shutdown
    /// grace period. The watchdog runs on its own OS thread, so it fires even if the async
    /// runtimes are stuck. Only enable this in binaries that own the process.
    pub fn enable_shutdown_watchdog() {
        Self::with_current(|tc| tc.enable_shutdown_watchdog())
    }

    /// Returns true if the task center was requested to shutdown
    pub fn is_shutdown_requested() -> bool {
        Self::with_current(|tc| tc.is_shutdown_requested())
    }

    /// Returns an error if a shutdown has been requested.
    pub fn check_shutdown() -> Result<(), ShutdownError> {
        Self::with_current(|tc| tc.check_shutdown())
    }

    /// Returns true if our node ID is set and our failure detector says that we are alive.
    pub fn is_my_node_alive() -> bool {
        let Some(node_id) = Metadata::with_current(|m| m.my_node_id_opt()) else {
            return false;
        };

        Self::with_current(|tc| tc.cluster_state().is_alive(NodeId::from(node_id)))
    }

    /// Launch a new task
    #[track_caller]
    pub fn spawn<F>(
        kind: TaskKind,
        name: impl Into<ReString>,
        future: F,
    ) -> Result<TaskId, ShutdownError>
    where
        F: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        Self::with_current(|tc| tc.spawn(kind, name, future))
    }

    /// Spawn a new task that is a child of the current task. The child task will be cancelled if the parent
    /// task is cancelled. At the moment, the parent task will not automatically wait for children tasks to
    /// finish before completion, but this might change in the future if the need for that arises.
    ///
    /// If the parent task is being cancelled at the time of spawning, this call will fail.
    /// Existing children tasks will receive cancellation signal but it's up to the task to react
    /// to the `cancellation_token()` in a cooperative manner.
    #[track_caller]
    pub fn spawn_child<F>(
        kind: TaskKind,
        name: impl Into<ReString>,
        future: F,
    ) -> Result<TaskId, ShutdownError>
    where
        F: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        Self::with_current(|tc| tc.spawn_child(kind, name, future))
    }

    /// An unmanaged task is one that is not automatically cancelled by the task center on
    /// shutdown. Moreover, the task ID will not be registered with task center and therefore
    /// cannot be "taken" by calling [`TaskCenter::take_task`].
    ///
    /// This task is spawned as a child of the current task. If the current task is being cancelled,
    /// this will fail to spawn, but already spawned tasks will continue to run unless they are
    /// manually cancelled (hence the name "unmanaged").
    #[track_caller]
    pub fn spawn_unmanaged_child<F, T>(
        kind: TaskKind,
        name: impl Into<ReString>,
        future: F,
    ) -> Result<TaskHandle<T>, ShutdownError>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        Self::with_current(|tc| tc.spawn_unmanaged_child(kind, name, future))
    }

    /// An unmanaged task is one that is not automatically cancelled by the task center on
    /// shutdown. Moreover, the task ID will not be registered with task center and therefore
    /// cannot be "taken" by calling [`TaskCenter::take_task`].
    #[track_caller]
    pub fn spawn_unmanaged<F, T>(
        kind: TaskKind,
        name: impl Into<ReString>,
        future: F,
    ) -> Result<TaskHandle<T>, ShutdownError>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        Self::with_current(|tc| tc.spawn_unmanaged(kind, name, future))
    }

    /// Like [`Self::spawn_unmanaged`], but for futures that aren't `Send`.
    ///
    /// The task runs on the runtime of the calling thread, which must be a runtime started with
    /// [`Self::start_runtime`]. Calling it from anywhere else panics. `kind` must inherit the
    /// runtime, as there's no other runtime the task could run on.
    ///
    /// As with [`Self::spawn_unmanaged`], task center doesn't track or cancel the task, and it
    /// fails with [`ShutdownError`] if task center is shutting down. The task can't outlive its
    /// runtime though: it is dropped once the runtime's root future completes and the runtime
    /// shuts down.
    pub fn spawn_unmanaged_local<F, T>(
        kind: TaskKind,
        name: impl Into<ReString>,
        future: F,
    ) -> Result<TaskHandle<T>, ShutdownError>
    where
        F: Future<Output = T> + 'static,
        T: 'static,
    {
        Self::with_current(|tc| tc.spawn_unmanaged_local(kind, name, future))
    }

    /// Must be called from a task running on a runtime started with `start_runtime`.
    /// Panics on any other runtime.
    #[track_caller]
    pub fn spawn_local<F>(
        kind: TaskKind,
        name: &'static str,
        future: F,
    ) -> Result<TaskId, ShutdownError>
    where
        F: Future<Output = anyhow::Result<()>> + 'static,
    {
        Self::with_current(|tc| tc.spawn_local(kind, name, future))
    }

    /// Starts the `root_future` on a new runtime. The runtime is stopped once the root future
    /// completes.
    ///
    /// Node shutdown waits for the root future to complete, so it must exit on its cancellation
    /// token and must not await the node shutdown itself.
    #[track_caller]
    pub fn start_runtime<F>(
        root_task_kind: TaskKind,
        runtime_name: &'static str,
        partition_id: Option<PartitionId>,
        root_future: impl FnOnce() -> F + Send + 'static,
    ) -> Result<RuntimeTaskHandle<anyhow::Result<()>>, RuntimeError>
    where
        F: Future<Output = anyhow::Result<()>> + 'static,
    {
        Self::with_current(|tc| {
            tc.start_runtime(root_task_kind, runtime_name, partition_id, root_future)
        })
    }

    /// Take control over the running task from task-center. This returns None if the task was not
    /// found, completed, or has been cancelled.
    #[track_caller]
    pub fn take_task(task_id: TaskId) -> Option<TaskHandle<()>> {
        Self::with_current(|tc| tc.take_task(task_id))
    }

    /// Request cancellation of a task. This returns the join handle if the task was found and was
    /// not already cancelled or completed. The returned task will not be awaited by task-center on
    /// shutdown, and it's the responsibility of the caller to join or abort.
    #[track_caller]
    pub fn cancel_task(task_id: TaskId) -> Option<TaskHandle<()>> {
        Self::with_current(|tc| tc.cancel_task(task_id))
    }

    /// Signal and wait for tasks to stop.
    ///
    ///
    /// You can select which tasks to cancel. Any None arguments are ignored.
    /// For example, to shut down all MetadataBackgroundSync tasks:
    ///
    ///   cancel_tasks(Some(TaskKind::MetadataBackgroundSync), None)
    ///
    /// Or to shut down all tasks for a particular partition ID:
    ///
    ///   cancel_tasks(None, Some(partition_id))
    ///
    pub async fn cancel_tasks(kind: Option<TaskKind>, partition_id: Option<PartitionId>) {
        Self::current().cancel_tasks(kind, partition_id).await
    }

    /// Triggers a shutdown of the system. All running tasks will be asked gracefully
    /// to cancel but we will only wait for tasks with a TaskKind that has the property
    /// "OnCancel" set to "wait". It also waits for the teardown of all managed runtimes,
    /// regardless of their root task kind.
    pub async fn shutdown_node(reason: &str, exit_code: i32) {
        Self::current().shutdown_node(reason, exit_code).await
    }

    /// Sets the current task_center but doesn't create a task. Use this when you need to run a
    /// future within task_center scope.
    #[track_caller]
    pub fn block_on<F, O>(&self, future: F) -> O
    where
        F: Future<Output = O>,
    {
        Self::with_current(|tc| tc.block_on(future))
    }

    /// Sets the current task_center but doesn't create a task. Use this when you need to run a
    /// closure within task_center scope.
    #[track_caller]
    pub fn run_sync<F, O>(f: F) -> O
    where
        F: FnOnce() -> O,
    {
        Self::with_current(|tc| tc.run_sync(f))
    }
}

struct TaskCenterInner {
    #[allow(dead_code)]
    /// used in Debug impl to distinguish between multiple task-centers
    id: u16,
    /// Should we start new runtimes with paused clock?
    #[allow(dead_code)]
    #[cfg(any(test, feature = "test-util"))]
    pause_time: bool,
    default_runtime_handle: tokio::runtime::Handle,
    managed_runtimes: Mutex<HashMap<ReString, OwnedRuntimeHandle>>,
    /// Tracks managed runtimes until their teardown completes. Entries in `managed_runtimes` are
    /// removed before a runtime is torn down, so shutdown waits on this instead.
    runtime_threads: TaskTracker,
    start_time: Instant,
    /// We hold on to the owned Runtime to ensure it's dropped when task center is dropped. If this
    /// is None, it means that it's the responsibility of the Handle owner to correctly drop
    /// tokio's runtime after dropping the task center.
    #[allow(dead_code)]
    default_runtime: Option<tokio::runtime::Runtime>,
    global_cancel_token: CancellationToken,
    shutdown_requested: AtomicBool,
    graceful_shutdown_completed: AtomicBool,
    current_exit_code: AtomicI32,
    managed_tasks: Mutex<HashMap<TaskId, Arc<Task>>>,
    global_metadata: OnceLock<Metadata>,
    address_book: OnceLock<AddressBook>,
    memory_controller: MemoryController,
    health: Health,
    cluster_state: ClusterState,
    root_task_context: TaskContext,
    // A callback to be executed after task center finishes shutdown.
    on_shutdown: Mutex<Option<BoxFuture<'static, ()>>>,
    // None closes registration once test finalization starts.
    test_finalizers: Mutex<Option<Vec<BoxFuture<'static, ()>>>>,
    /// If set, the process exits if a shutdown takes longer than twice the grace period.
    shutdown_watchdog_enabled: AtomicBool,
}

impl TaskCenterInner {
    fn new(
        default_runtime_handle: tokio::runtime::Handle,
        default_runtime: Option<tokio::runtime::Runtime>,
        // used in tests to start all runtimes with clock paused. Note that this only impacts
        // partition processor runtimes
        #[cfg(any(test, feature = "test-util"))] pause_time: bool,
    ) -> Self {
        crate::metric_definitions::describe_metrics();
        let root_task_context = TaskContext {
            id: TaskId::ROOT,
            name: "::".into(),
            kind: TaskKind::InPlace,
            cancellation_token: CancellationToken::new(),
            partition_id: None,
        };
        Self {
            id: rand::random(),
            start_time: Instant::now(),
            default_runtime_handle,
            default_runtime,
            global_cancel_token: CancellationToken::new(),
            shutdown_requested: AtomicBool::new(false),
            graceful_shutdown_completed: AtomicBool::new(false),
            current_exit_code: AtomicI32::new(0),
            managed_tasks: Mutex::new(HashMap::new()),
            global_metadata: OnceLock::new(),
            address_book: OnceLock::new(),
            memory_controller: MemoryController::default(),
            managed_runtimes: Mutex::new(HashMap::with_capacity(64)),
            runtime_threads: TaskTracker::new(),
            root_task_context,
            #[cfg(any(test, feature = "test-util"))]
            pause_time,
            cluster_state: Default::default(),
            health: Health::default(),
            on_shutdown: Mutex::default(),
            test_finalizers: Mutex::new(Some(Vec::new())),
            shutdown_watchdog_enabled: AtomicBool::new(false),
        }
    }

    /// Attempt to set the global metadata handle. This should be called once
    /// at the startup of the node.
    pub fn try_set_global_metadata(self: &Arc<Self>, metadata: Metadata) -> bool {
        self.global_metadata.set(metadata).is_ok()
    }

    /// Attempt to set the global address book. This should be called once
    /// at the startup of the node after all listeners have been taken.
    ///
    /// Once the address book is set in task-center, it becomes immutable.
    pub fn try_set_address_book(self: &Arc<Self>, address_book: AddressBook) -> bool {
        self.address_book.set(address_book).is_ok()
    }

    pub fn set_on_shutdown(&self, on_shutdown: BoxFuture<'static, ()>) {
        let mut guard = self.on_shutdown.lock();
        guard.replace(on_shutdown);
    }

    pub fn global_metadata(self: &Arc<Self>) -> Option<&Metadata> {
        self.global_metadata.get()
    }

    pub fn address_book(self: &Arc<Self>) -> Option<&AddressBook> {
        self.address_book.get()
    }

    pub fn metadata(self: &Arc<Self>) -> Option<Metadata> {
        match OVERRIDES.try_with(|overrides| overrides.metadata.clone()) {
            Ok(Some(o)) => Some(o),
            // No metadata override, use task-center-level metadata
            _ => self.global_metadata.get().cloned(),
        }
    }

    pub fn with_metadata<F, R>(self: &Arc<Self>, f: F) -> Option<R>
    where
        F: FnOnce(&Metadata) -> R,
    {
        OVERRIDES
            .try_with(|overrides| match &overrides.metadata {
                Some(m) => Some(f(m)),
                // No metadata override, use task-center-level metadata
                None => self.global_metadata().map(f),
            })
            .ok()
            .flatten()
    }

    pub fn run_sync<F, O>(self: &Arc<Self>, f: F) -> O
    where
        F: FnOnce() -> O,
    {
        CURRENT_TASK_CENTER.sync_scope(Handle::new(self), || {
            OVERRIDES.sync_scope(OVERRIDES.try_with(Clone::clone).unwrap_or_default(), || {
                TASK_CONTEXT.sync_scope(self.with_task_context(Clone::clone), f)
            })
        })
    }

    /// Sets the current task_center but doesn't create a task. Use this when you need to run a
    /// future within task_center scope.
    pub fn block_on<F, O>(self: &Arc<Self>, future: F) -> O
    where
        F: Future<Output = O>,
    {
        self.default_runtime_handle
            .block_on(future.in_tc(&Handle::new(self)))
    }

    /// Launch a new task
    pub fn spawn<F>(
        self: &Arc<Self>,
        kind: TaskKind,
        name: impl Into<ReString>,
        future: F,
    ) -> Result<TaskId, ShutdownError>
    where
        F: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let name = name.into();

        // spawned tasks get their own unlinked cancellation tokens
        let cancel = CancellationToken::new();
        let (parent_id, parent_name, parent_partition) =
            self.with_task_context(|ctx| (ctx.id, ctx.name.clone(), ctx.partition_id));

        if self.root_task_context.cancellation_token.is_cancelled() {
            debug!(
                kind = ?kind,
                name = %name,
                parent_task = %parent_id,
                parent_name = %parent_name,
                "Cannot start new task \"{}\" because task-center is shutting down.",
                name,
            );
            return Err(ShutdownError);
        }

        let result = self.spawn_inner(
            kind,
            name.clone(),
            parent_id,
            parent_partition,
            cancel,
            future,
        )?;

        trace!(
            kind = ?kind,
            name = %name,
            parent_task = %parent_id,
            "Task \"{}\" {} spawned \"{}\" {}",
            parent_name, parent_id, name, result
        );
        Ok(result)
    }

    /// Spawn a new task that is a child of the current task. The child task will be cancelled if the parent
    /// task is cancelled. At the moment, the parent task will not automatically wait for children tasks to
    /// finish before completion, but this might change in the future if the need for that arises.
    pub fn spawn_child<F>(
        self: &Arc<Self>,
        kind: TaskKind,
        name: impl Into<ReString>,
        future: F,
    ) -> Result<TaskId, ShutdownError>
    where
        F: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let name = name.into();

        let (parent_id, parent_name, parent_kind, parent_partition, cancel) = self
            .with_task_context(|ctx| {
                (
                    ctx.id,
                    ctx.name.clone(),
                    ctx.kind,
                    ctx.partition_id,
                    ctx.cancellation_token.child_token(),
                )
            });

        if cancel.is_cancelled() {
            debug!(
                kind = ?kind,
                name = %name,
                parent_task = %parent_id,
                parent_name = %parent_name,
                "Cannot start new task {} in \"{}\" {} because parent has been cancelled.",
                name, parent_name, parent_id,
            );
            return Err(ShutdownError);
        }

        let result = self.spawn_inner(
            kind,
            name.clone(),
            parent_id,
            parent_partition,
            cancel,
            future,
        )?;

        trace!(
            kind = ?parent_kind,
            name = ?parent_name,
            child_kind = ?kind,
            "Task \"{}\" {} spawned \"{}\" {}",
            parent_name, parent_id, name, result
        );
        Ok(result)
    }

    pub fn spawn_unmanaged<F, T>(
        self: &Arc<Self>,
        kind: TaskKind,
        name: &ReString,
        future: F,
    ) -> Result<TaskHandle<T>, ShutdownError>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let context = self.unmanaged_task_context(kind, name)?;
        let cancel = context.cancellation_token.clone();
        let fut = unmanaged_wrapper(Arc::clone(self), context, future);

        Ok(self.spawn_on_runtime(kind, name, cancel, fut))
    }

    /// See [`TaskCenter::spawn_unmanaged_local`].
    pub fn spawn_unmanaged_local<F, T>(
        self: &Arc<Self>,
        kind: TaskKind,
        name: &ReString,
        future: F,
    ) -> Result<TaskHandle<T>, ShutdownError>
    where
        F: Future<Output = T> + 'static,
        T: 'static,
    {
        // A future that isn't `Send` can only be spawned on the current runtime.
        debug_assert_eq!(
            kind.runtime(),
            crate::AsyncRuntime::Inherit,
            "task kind {kind} must inherit the runtime to be spawned locally"
        );
        let context = self.unmanaged_task_context(kind, name)?;
        let cancellation_token = context.cancellation_token.clone();
        let fut = unmanaged_wrapper(Arc::clone(self), context, future);
        #[cfg(debug_assertions)]
        count_spawn(kind);
        let inner_handle = tokio::task::Builder::new()
            .name(name)
            .spawn_local(fut)
            .expect("must run on a runtime started with start_runtime");

        Ok(TaskHandle {
            cancellation_token,
            inner_handle,
        })
    }

    /// The context of a new unmanaged task, unless task-center is shutting down.
    fn unmanaged_task_context(
        self: &Arc<Self>,
        kind: TaskKind,
        name: &ReString,
    ) -> Result<TaskContext, ShutdownError> {
        let (parent_id, parent_name, parent_partition) =
            self.with_task_context(|ctx| (ctx.id, ctx.name.clone(), ctx.partition_id));

        if self.root_task_context.cancellation_token.is_cancelled() {
            debug!(
                kind = ?kind,
                name = %name,
                parent_task = %parent_id,
                parent_name = %parent_name,
                "Cannot start new task \"{}\" because task-center is shutting down.",
                name,
            );
            return Err(ShutdownError);
        }

        Ok(TaskContext {
            id: TaskId::default(),
            name: name.clone(),
            kind,
            partition_id: parent_partition,
            cancellation_token: CancellationToken::new(),
        })
    }

    pub fn spawn_unmanaged_child<F, T>(
        self: &Arc<Self>,
        kind: TaskKind,
        name: &ReString,
        future: F,
    ) -> Result<TaskHandle<T>, ShutdownError>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let (parent_id, parent_name, parent_partition, is_parent_cancelled) = self
            .with_task_context(|ctx| {
                (
                    ctx.id,
                    ctx.name.clone(),
                    ctx.partition_id,
                    ctx.cancellation_token.is_cancelled(),
                )
            });

        if is_parent_cancelled {
            debug!(
                kind = ?kind,
                name = %name,
                parent_task = %parent_id,
                parent_name = %parent_name,
                "Cannot start new task {} in \"{}\" {} because parent has been cancelled.",
                name, parent_name, parent_id,
            );
            return Err(ShutdownError);
        }

        let cancel = CancellationToken::new();
        let id = TaskId::default();
        let context = TaskContext {
            id,
            name: name.clone(),
            kind,
            partition_id: parent_partition,
            cancellation_token: cancel.clone(),
        };

        let fut = unmanaged_wrapper(Arc::clone(self), context, future);

        Ok(self.spawn_on_runtime(kind, name, cancel, fut))
    }

    /// Must be called from a task running on a runtime started with `start_runtime`.
    /// Panics on any other runtime.
    pub fn spawn_local<F>(
        self: &Arc<Self>,
        kind: TaskKind,
        name: &ReString,
        future: F,
    ) -> Result<TaskId, ShutdownError>
    where
        F: Future<Output = anyhow::Result<()>> + 'static,
    {
        let cancellation_token = CancellationToken::new();
        let id = TaskId::default();
        let context = TaskContext {
            id,
            name: name.clone(),
            kind,
            cancellation_token: cancellation_token.clone(),
            // We must be within task-context already. let's get inherit partition_id
            partition_id: self.with_task_context(|c| c.partition_id),
        };

        let task = Arc::new(Task {
            context: context.clone(),
            handle: Mutex::new(None),
        });

        let fut = wrapper(Arc::clone(self), context, future);
        self.register_task(&task, || {
            let inner_handle = tokio::task::Builder::new()
                .name(name)
                .spawn_local(fut)
                .expect("must run on a runtime started with start_runtime");
            TaskHandle {
                cancellation_token,
                inner_handle,
            }
        })?;

        Ok(id)
    }

    /// Starts the `root_future` on a new runtime. The runtime is stopped once the root future
    /// completes.
    pub fn start_runtime<F, R>(
        self: &Arc<Self>,
        root_task_kind: TaskKind,
        runtime_name: impl Into<ReString>,
        partition_id: Option<PartitionId>,
        root_future: impl FnOnce() -> F + Send + 'static,
    ) -> Result<RuntimeTaskHandle<R>, RuntimeError>
    where
        F: Future<Output = R> + 'static,
        R: Send + 'static,
    {
        let cancel = CancellationToken::new();
        let runtime_name: ReString = runtime_name.into();

        // hold a lock while creating the runtime to avoid concurrent runtimes with the same name
        let mut runtimes_guard = self.managed_runtimes.lock();
        // Checked under the lock: shutdown sets the flag before it cancels the registered runtimes
        // under the same lock, so a new runtime is either rejected here or cancelled by shutdown.
        if self.shutdown_requested.load(Ordering::Relaxed) {
            return Err(ShutdownError.into());
        }
        if runtimes_guard.contains_key(&runtime_name) {
            warn!(
                "Failed to start new runtime, a runtime with name {} already exists",
                runtime_name
            );
            return Err(RuntimeError::AlreadyExists(runtime_name));
        }

        let tc = self.clone();
        let id = TaskId::default();
        let context = TaskContext {
            id,
            name: runtime_name.clone(),
            kind: root_task_kind,
            cancellation_token: cancel.clone(),
            partition_id,
        };

        let (result_tx, result_rx) = oneshot::channel();
        // `LocalRuntime` is !Send, so it is built on the thread that drives it. Only its handle
        // comes back, to register the runtime before this function returns.
        let (handle_tx, handle_rx) = std::sync::mpsc::sync_channel(1);
        #[cfg(any(test, feature = "test-util"))]
        let pause_time = self.pause_time;
        // Taken before the thread starts so that shutdown can't miss this runtime. It's released
        // once the runtime has been shut down.
        let runtime_thread_token = self.runtime_threads.token();

        // start the work on the runtime
        let _ = std::thread::Builder::new()
            .name(format!("rt:{runtime_name}"))
            .spawn({
                let runtime_name = runtime_name.clone();
                move || {
                    // todo: configure the runtime according to a new runtime kind perhaps?
                    let mut builder = tokio::runtime::Builder::new_current_thread();
                    #[cfg(any(test, feature = "test-util"))]
                    builder.start_paused(pause_time);
                    let rt = builder
                        .enable_all()
                        .build_local(LocalOptions::default())
                        .expect("runtime builder succeeds");
                    let _ = handle_tx.send(rt.handle().clone());

                    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                        rt.block_on(unmanaged_wrapper(tc.clone(), context, root_future()))
                    }));
                    // Release the runtime name and run the same teardown if the root panics.
                    tc.drop_runtime(runtime_name, rt);
                    drop(runtime_thread_token);
                    let result = result.unwrap_or_else(|panic| std::panic::resume_unwind(panic));

                    // need to use an oneshot here since we cannot await a thread::JoinHandle :-(
                    let _ = result_tx.send(result);
                }
            })
            .unwrap();

        // The registry lock is still held, so `drop_runtime` can't remove the entry before it
        // is inserted, even if the root future completes right away.
        let rt_handle = handle_rx.recv().expect("runtime builder succeeds");
        runtimes_guard.insert(
            runtime_name.clone(),
            OwnedRuntimeHandle::new(cancel.clone(), rt_handle),
        );
        // release the lock.
        drop(runtimes_guard);

        Ok(RuntimeTaskHandle::new(runtime_name, cancel, result_rx))
    }

    /// Runs on the runtime's own thread once its root future has completed.
    fn drop_runtime(self: &Arc<Self>, name: ReString, runtime: LocalRuntime) {
        // Shutdown can wait for blocking tasks and run arbitrary task destructors.
        // Release the registry lock first so other runtimes can start and stop.
        // Callers must await the runtime handle before starting a replacement.
        self.managed_runtimes.lock().remove(&name);
        debug!("Runtime {} completed", name);
        runtime.shutdown_timeout(Duration::from_secs(2));
        trace!("Runtime {} shutdown completed", name);
    }

    async fn dump_tasks(self: &Arc<Self>, writer: impl std::io::Write) {
        self.dump_tasks_of(writer, true).await
    }

    /// Logs the open server connections and in-flight requests, and the tasks of the default
    /// runtime, while a shutdown takes longer than expected. Leaves out the managed runtimes
    /// because dumping a current_thread runtime can abort the process (#5235).
    async fn diagnose_slow_shutdown(self: &Arc<Self>, shutdown: impl Future<Output = ()>) {
        let mut shutdown = std::pin::pin!(shutdown);
        let started = Instant::now();
        let mut wait = Duration::from_secs(10);
        while tokio::time::timeout(wait, &mut shutdown).await.is_err() {
            warn!(
                "Shutdown has been running for {:?}. {}",
                started.elapsed(),
                crate::network::server_diagnostics::report()
            );
            let mut dump = Vec::new();
            self.dump_tasks_of(&mut dump, false).await;
            warn!(
                "Tasks of the default runtime after {:?} of shutdown:\n{}",
                started.elapsed(),
                String::from_utf8_lossy(&dump)
            );
            wait = Duration::from_secs(20);
        }
    }

    #[cfg(not(all(
        feature = "taskdump",
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86", target_arch = "x86_64")
    )))]
    async fn dump_tasks_of(self: &Arc<Self>, _: impl std::io::Write, _managed_runtimes: bool) {
        warn!(
            "Cannot dump tokio tasks; the taskdump feature was not enabled at compile time. \
            It is disabled by default because dumping re-polls in-flight futures which can abort \
            the process, see https://github.com/restatedev/restate/issues/5235"
        )
    }

    // TODO(#5235): re-polling live futures is not side-effect free. It can wake tasks from within
    //  poll which panics on current_thread runtimes (RefCell already borrowed) and can escalate
    //  into a process abort. Don't enable the taskdump feature until this is fixed.
    #[cfg(all(
        feature = "taskdump",
        target_os = "linux",
        any(target_arch = "aarch64", target_arch = "x86", target_arch = "x86_64")
    ))]
    async fn dump_tasks_of(
        self: &Arc<Self>,
        mut writer: impl std::io::Write,
        include_managed_runtimes: bool,
    ) {
        let managed_tasks: HashMap<_, _> = self
            .managed_tasks
            .lock()
            .iter()
            .filter_map(|(task_id, task)| {
                Some((
                    task.handle.lock().as_ref()?.inner_handle.id(),
                    (*task_id, task.name().to_string()),
                ))
            })
            .collect();

        let mut managed_runtimes: Vec<_> = self
            .managed_runtimes
            .lock()
            .iter()
            .map(|(name, handle)| (name.to_string(), handle.runtime_handle().clone()))
            .collect();
        managed_runtimes.sort_by(|(left_name, _), (right_name, _)| left_name.cmp(right_name));

        let mut dump = async |name: &str, handle: &tokio::runtime::Handle| {
            if let Ok(Ok(dump)) = tokio::time::timeout(
                // The future produced by Handle::dump may never produce Ready if another runtime worker is blocked for more than 250ms
                std::time::Duration::from_secs(2),
                // It is a requirement for current thread runtimes that the dump is executed *inside* the runtime
                handle.spawn({
                    let handle = handle.clone();
                    async move { handle.dump().await }
                }),
            )
            .await
            {
                let _ = writeln!(writer, "Tokio dump (runtime_name = {name}):");

                for task in dump.tasks().iter() {
                    let id = task.id();
                    let trace = task.trace();
                    if let Some((managed_task_id, task_name)) = managed_tasks.get(&id) {
                        let _ = writeln!(
                            writer,
                            "tokio_task_id = {id} task_center_name = {task_name} task_center_task_id = {managed_task_id}:"
                        );
                    } else {
                        let _ = writeln!(writer, "tokio_task_id = {id}:");
                    }
                    let _ = writeln!(writer, "{trace}\n");
                }
            }
        };

        dump("default", &self.default_runtime_handle).await;
        if include_managed_runtimes {
            for (name, handle) in managed_runtimes {
                dump(&name, &handle).await;
            }
        }
    }

    fn with_task_context<F, R>(&self, f: F) -> R
    where
        F: Fn(&TaskContext) -> R,
    {
        TASK_CONTEXT
            .try_with(|ctx| f(ctx))
            .unwrap_or_else(|_| f(&self.root_task_context))
    }

    fn spawn_inner<F>(
        self: &Arc<Self>,
        kind: TaskKind,
        name: ReString,
        _parent_id: TaskId,
        partition_id: Option<PartitionId>,
        cancel: CancellationToken,
        future: F,
    ) -> Result<TaskId, ShutdownError>
    where
        F: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let inner = Arc::clone(self);
        let id = TaskId::default();
        let context = TaskContext {
            id,
            name: name.clone(),
            kind,
            partition_id,
            cancellation_token: cancel.clone(),
        };
        let task = Arc::new(Task {
            context: context.clone(),
            handle: Mutex::new(None),
        });

        let fut = wrapper(inner, context, future);
        self.register_task(&task, || self.spawn_on_runtime(kind, &name, cancel, fut))?;
        Ok(id)
    }

    /// Registers `task` and stores the handle of the task that `spawn` starts. Fails without
    /// starting it once shutdown has cancelled the root task.
    ///
    /// Shutdown cancels the root before it cancels and awaits all registered tasks. Checking the
    /// root under the lock of the registry guarantees that shutdown sees every task registered
    /// here. Locking the handle before releasing the registry guarantees that whoever finds the
    /// task, e.g. to await it on shutdown, finds it with its handle.
    fn register_task(
        &self,
        task: &Arc<Task>,
        spawn: impl FnOnce() -> TaskHandle<()>,
    ) -> Result<(), ShutdownError> {
        let handle = {
            let mut tasks = self.managed_tasks.lock();
            if self.root_task_context.cancellation_token.is_cancelled() {
                None
            } else {
                tasks.insert(task.context.id, Arc::clone(task));
                Some(task.handle.lock())
            }
        };
        // The registry lock is released here, so dropping the unspawned future can't deadlock.
        let Some(mut handle) = handle else {
            return Err(ShutdownError);
        };
        *handle = Some(spawn());
        Ok(())
    }

    fn spawn_on_runtime<F, T>(
        self: &Arc<Self>,
        kind: TaskKind,
        name: &str,
        cancellation_token: CancellationToken,
        fut: F,
    ) -> TaskHandle<T>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let tokio_task = tokio::task::Builder::new().name(name);
        #[cfg(debug_assertions)]
        count_spawn(kind);
        let runtime = match kind.runtime() {
            crate::AsyncRuntime::Inherit => &tokio::runtime::Handle::current(),
            crate::AsyncRuntime::Default => &self.default_runtime_handle,
        };
        let inner_handle = tokio_task
            .spawn_on(fut, runtime)
            .expect("runtime can spawn tasks");

        TaskHandle {
            cancellation_token,
            inner_handle,
        }
    }

    async fn on_finish(
        self: &Arc<Self>,
        task_id: TaskId,
        result: std::result::Result<
            anyhow::Result<()>,
            std::boxed::Box<dyn std::any::Any + std::marker::Send>,
        >,
    ) {
        // Remove our entry from the tasks map.
        let Some(task) = self.managed_tasks.lock().remove(&task_id) else {
            // This can happen if the task ownership was taken by calling take_task(id);
            return;
        };
        #[cfg(debug_assertions)]
        let kind_str: &'static str = task.kind().into();

        let should_shutdown_on_error = task.kind().should_shutdown_on_error();
        let mut request_node_shutdown = false;
        {
            match result {
                Ok(Ok(())) => {
                    trace!(kind = ?task.kind(), name = ?task.name(), "Task {} exited normally", task_id);
                    #[cfg(debug_assertions)]
                    counter!(TC_FINISHED, "kind" => kind_str, "status" => STATUS_COMPLETED)
                        .increment(1);
                }
                Ok(Err(err)) => {
                    if err
                        .root_cause()
                        .downcast_ref::<ShutdownSourceErr>()
                        .is_some()
                    {
                        // The task failed to spawn other tasks because the system
                        // is already shutting down, we ignore those errors.
                        tracing::debug!(kind = ?task.kind(), name = ?task.name(), "[Shutdown] Task {} stopped due to shutdown", task_id);
                        return;
                    }
                    if should_shutdown_on_error {
                        error!(kind = ?task.kind(), name = ?task.name(),
                            "Shutting down: task {} failed with: {:?}",
                            task_id, err
                        );
                        request_node_shutdown = true;
                    } else {
                        error!(kind = ?task.kind(), name = ?task.name(), "Task {} failed with: {:?}", task_id, err);
                    }
                    #[cfg(debug_assertions)]
                    counter!(TC_FINISHED, "kind" => kind_str, "status" => STATUS_FAILED)
                        .increment(1);
                }
                Err(err) => {
                    #[cfg(debug_assertions)]
                    counter!(TC_FINISHED, "kind" => kind_str, "status" => STATUS_FAILED)
                        .increment(1);
                    if should_shutdown_on_error {
                        error!(kind = ?task.kind(), name = ?task.name(), "Shutting down: task {} panicked: {:?}", task_id, err);
                        request_node_shutdown = true;
                    } else {
                        error!(kind = ?task.kind(), name = ?task.name(), "Task {} panicked: {:?}", task_id, err);
                    }
                }
            }
        }

        if request_node_shutdown {
            // Note that the task itself has been already removed from the task map, so shutdown
            // will not wait for its completion.
            self.shutdown_node(
                &format!(
                    "task {}({}) failed and requested a shutdown",
                    task.name(),
                    task.id()
                ),
                EXIT_CODE_FAILURE,
            )
            .await;
        }
    }

    async fn shutdown_node(self: &Arc<Self>, reason: &str, exit_code: i32) {
        let grace_period = Configuration::pinned().common.shutdown_grace_period();
        self.shutdown_node_with_timeout(reason, exit_code, Some(grace_period))
            .await;
    }

    async fn shutdown_node_with_timeout(
        self: &Arc<Self>,
        reason: &str,
        exit_code: i32,
        grace_period: Option<Duration>,
    ) {
        if self
            .shutdown_requested
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .unwrap_or_else(|e| e)
        {
            // already shutting down....
            return;
        }

        // The caller may run on a managed runtime (e.g. a partition processor's) which this
        // shutdown tears down. Drive the shutdown on the default runtime so that it, including
        // its timeout, keeps running even if the caller's future gets dropped.
        let this = Arc::clone(self);
        let reason = reason.to_owned();
        if let Some(grace_period) = grace_period
            && self.shutdown_watchdog_enabled.load(Ordering::Relaxed)
        {
            start_shutdown_watchdog(grace_period * 2, exit_code);
        }
        let shutdown = self.default_runtime_handle.spawn(
            CURRENT_TASK_CENTER
                .scope(Handle::new(self), async move {
                    let start = Instant::now();
                    let shutdown =
                        this.diagnose_slow_shutdown(this.shutdown_node_inner(&reason, exit_code));
                    let shutdown_result = if let Some(grace_period) = grace_period {
                        tokio::time::timeout(grace_period, shutdown).await
                    } else {
                        shutdown.await;
                        Ok(())
                    };

                    if shutdown_result.is_err() {
                        warn!(
                            "Timeout waiting for graceful shutdown. Shutdown took {:?}",
                            start.elapsed()
                        );
                    } else {
                        info!("Restate has gracefully shutdown in {:?}", start.elapsed());
                    };
                    this.root_task_context.cancel();
                    this.global_cancel_token.cancel();
                })
                .in_current_span(),
        );
        // A failed join means the default runtime is going away; nothing left to wait for.
        let _ = shutdown.await;
    }

    async fn shutdown_node_inner(self: &Arc<Self>, reason: &str, exit_code: i32) {
        self.health.node_status().merge(NodeStatus::ShuttingDown);
        self.current_exit_code.store(exit_code, Ordering::Relaxed);

        if exit_code != 0 {
            warn!(%reason, "** Shutdown requested");
        } else {
            info!(%reason, "** Shutdown requested");
        }
        self.cancel_tasks(Some(TaskKind::ClusterController), None)
            .await;
        // stop accepting ingress
        self.cancel_tasks(Some(TaskKind::HttpIngressRole), None)
            .await;
        // stop admin server and in-flight query-server requests
        self.cancel_tasks(Some(TaskKind::AdminApiServer), None)
            .await;
        // Worker will shutdown running processors
        self.cancel_tasks(Some(TaskKind::WorkerRole), None).await;

        self.initiate_managed_runtimes_shutdown();
        // Ask bifrost to shutdown providers and loglets
        self.cancel_tasks(Some(TaskKind::BifrostBackgroundLowPriority), None)
            .await;
        self.cancel_tasks(Some(TaskKind::BifrostWatchdog), None)
            .await;

        // Stop log-server role
        self.cancel_tasks(Some(TaskKind::LogServerRole), None).await;

        // stop metadata server
        self.cancel_tasks(Some(TaskKind::MetadataServer), None)
            .await;

        self.await_managed_runtimes_shutdown().await;
        // global shutdown trigger
        self.root_task_context.cancel();
        self.cancel_tasks(None, None).await;
        // notify outer components that we have completed the shutdown.
        let on_shutdown = self.on_shutdown.lock().take();
        if let Some(on_shutdown) = on_shutdown {
            on_shutdown.await;
        }
        info!("Task center has stopped");
        self.graceful_shutdown_completed
            .store(true, Ordering::Release);
        self.global_cancel_token.cancel();
    }

    /// Take control over the running task from task-center. This returns None if the task was not
    /// found, completed, or has been cancelled.
    pub fn take_task(self: &Arc<Self>, task_id: TaskId) -> Option<TaskHandle<()>> {
        let task = {
            // find the task
            let mut tasks = self.managed_tasks.lock();
            tasks.remove(&task_id)?
        };

        let mut task_mut = task.handle.lock();
        // Task is not running anymore or a cancellation is already in progress.
        task_mut.take()
    }

    /// Request cancellation of a task. This returns the join handle if the task was found and was
    /// not already cancelled or completed. The returned task will not be awaited by task-center on
    /// shutdown, and it's the responsibility of the caller to join or abort.
    pub fn cancel_task(self: &Arc<Self>, task_id: TaskId) -> Option<TaskHandle<()>> {
        let task = {
            // find the task
            let tasks = self.managed_tasks.lock();
            let task = tasks.get(&task_id)?;
            // request cancellation
            task.cancel();
            Arc::clone(task)
        };

        let mut task_mut = task.handle.lock();
        // Task is not running anymore or a cancellation is already in progress.
        task_mut.take()
    }

    /// Signal and wait for tasks to stop.
    ///
    ///
    /// You can select which tasks to cancel. Any None arguments are ignored.
    /// For example, to shut down all MetadataBackgroundSync tasks:
    ///
    ///   cancel_tasks(Some(TaskKind::MetadataBackgroundSync), None)
    ///
    /// Or to shut down all tasks for a particular partition ID:
    ///
    ///   cancel_tasks(None, Some(partition_id))
    ///
    async fn cancel_tasks(
        self: &Arc<Self>,
        kind: Option<TaskKind>,
        partition_id: Option<PartitionId>,
    ) {
        let mut victims = Vec::new();

        {
            let tasks = self.managed_tasks.lock();
            for task in tasks.values() {
                if (kind.is_none() || Some(task.context.kind) == kind)
                    && (partition_id.is_none() || task.context.partition_id == partition_id)
                {
                    task.context.cancellation_token.cancel();
                    victims.push((Arc::clone(task), task.kind(), task.partition_id()));
                }
            }
        }

        for (task, task_kind, partition_id) in victims {
            let handle = {
                let mut task_mut = task.handle.lock();
                // Task is not running anymore or another cancel is waiting for it.
                task_mut.take()
            };
            if let Some(mut handle) = handle {
                if task_kind.should_abort_on_cancel() {
                    // We should not wait, instead, just abort the tokio task.
                    debug!(kind = ?task_kind, name = ?task.name(), partition_id = ?partition_id, "task {} aborted!", task.id());
                    handle.abort();
                } else if task_kind.should_wait_on_cancel() {
                    // Give the task a chance to finish before logging.
                    if tokio::time::timeout(Duration::from_secs(2), &mut handle)
                        .await
                        .is_err()
                    {
                        info!(kind = ?task_kind, name = ?task.name(), partition_id = ?partition_id, "waiting for task {} to shutdown", task.id());
                        // Ignore join errors on cancel. on_finish already takes care
                        let _ = handle.await;
                        info!(kind = ?task_kind, name = ?task.name(), partition_id = ?partition_id, "task {} completed", task.id());
                    }
                } else {
                    // Ignore the task. the task will be dropped on tokio runtime drop.
                }
            } else {
                // Possibly one of:
                //  * The task had not even fully started yet.
                //  * It was shut down concurrently and already exited (or failed)
            }
        }
    }

    fn initiate_managed_runtimes_shutdown(self: &Arc<Self>) {
        let runtimes = self.managed_runtimes.lock();
        for (name, runtime) in runtimes.iter() {
            // asking the root task in the runtime to shutdown gracefully.
            runtime.cancel();
            trace!("Asked runtime {} to shutdown gracefully", name);
        }
    }

    /// Waits up to 2 seconds for all managed runtimes to shut down.
    ///
    /// By the time this runs, most runtimes have already been awaited by their owners. Partition
    /// processors, for example, are stopped and awaited by the partition processor manager when
    /// shutdown cancels the `WorkerRole` task. This is only a safety net for runtimes nobody
    /// awaited on, so it doesn't wait longer and block the remaining shutdown steps, e.g.
    /// flushing RocksDB.
    async fn await_managed_runtimes_shutdown(self: &Arc<Self>) {
        // Each runtime is owned by its thread and shuts itself down once its root future
        // completes (see `drop_runtime`). `start_runtime` rejects new runtimes at this point.
        self.runtime_threads.close();
        if tokio::time::timeout(Duration::from_secs(2), self.runtime_threads.wait())
            .await
            .is_err()
        {
            // Runtimes in the teardown phase are not listed, they've left the registry already.
            let pending: Vec<_> = self.managed_runtimes.lock().keys().cloned().collect();
            warn!(
                ?pending,
                "Gave up waiting for {} managed runtimes to shut down",
                self.runtime_threads.len()
            );
        }
    }
}

/// Exits the process once `deadline` has passed. Runs on a dedicated OS thread so that it does not
/// depend on any (possibly stuck) async runtime. A shutdown that completes in time ends the process
/// before the deadline.
fn start_shutdown_watchdog(deadline: Duration, exit_code: i32) {
    // Not completing the shutdown is a failure, even if the shutdown itself was requested cleanly.
    let exit_code = if exit_code == 0 {
        EXIT_CODE_FAILURE
    } else {
        exit_code
    };
    let result = std::thread::Builder::new()
        .name("shutdown-watchdog".to_owned())
        .spawn(move || {
            std::thread::sleep(deadline);
            // Use stderr since tracing might be stuck as well.
            eprintln!(
                "!!! Restate did not shut down within {:.1}s, exiting with code {exit_code}",
                deadline.as_secs_f64()
            );
            std::process::exit(exit_code);
        });
    if let Err(err) = result {
        warn!(%err, "Failed to start the shutdown watchdog");
    }
}

#[cfg(debug_assertions)]
fn count_spawn(kind: TaskKind) {
    let kind_str: &'static str = kind.into();
    let runtime_name: &'static str = kind.runtime().into();
    counter!(TC_SPAWN, "kind" => kind_str, "runtime" => runtime_name).increment(1);
}

/// Capture task-local scopes before spawning, then finish outside those scopes.
fn wrapper<F>(
    inner: Arc<TaskCenterInner>,
    context: TaskContext,
    future: F,
) -> impl Future<Output = ()>
where
    F: Future<Output = anyhow::Result<()>> + 'static,
{
    let id = context.id;
    unmanaged_wrapper(
        Arc::clone(&inner),
        context,
        // The wrapped future need not be UnwindSafe. Cleanup must not rely on
        // its state after unwinding.
        AssertUnwindSafe(future).catch_unwind(),
    )
    // Then stores the scoped future and cleanup future in successive states,
    // rather than capturing the large input in another async wrapper.
    .then(move |result| async move { inner.on_finish(id, result).await })
}

/// Like wrapper but doesn't call on_finish nor catch panics.
/// Capture overrides at construction, before the future crosses a task boundary.
/// Return the scopes directly: an async wrapper can reserve space for both F
/// and the scoped future containing F in its coroutine layout.
fn unmanaged_wrapper<F, T>(
    inner: Arc<TaskCenterInner>,
    context: TaskContext,
    future: F,
) -> impl Future<Output = T>
where
    F: Future<Output = T> + 'static,
{
    trace!(kind = ?context.kind, name = ?context.name, "Starting task {}", context.id);

    CURRENT_TASK_CENTER.scope(
        Handle::new(&inner),
        OVERRIDES.scope(
            OVERRIDES.try_with(Clone::clone).unwrap_or_default(),
            TASK_CONTEXT.scope(context, future),
        ),
    )
}

/// Access to this node id. This is available in task-center tasks only!
#[track_caller]
pub fn my_node_id() -> GenerationalNodeId {
    // todo: migrate call-sites
    Metadata::with_current(|m| m.my_node_id())
}

/// The current task-center task Id. This returns None if we are not in the scope
/// of a task-center task.
pub fn current_task_id() -> Option<TaskId> {
    TaskContext::try_with_current(|ctx| ctx.id())
}

/// The current partition Id associated to the running task-center task.
pub fn current_task_partition_id() -> Option<PartitionId> {
    TaskContext::try_with_current(|ctx| ctx.partition_id()).flatten()
}

/// A Future that can be used to check if the current task has been requested to
/// shut down.
pub async fn cancellation_watcher() {
    let token = cancellation_token();
    token.cancelled().await;
}

/// Clones the current task's cancellation token, which can be moved across tasks.
///
/// When the system is shutting down, or the current task is being cancelled by a
/// cancel_task() call, or if it's a child and the parent is being cancelled by a
/// cancel_task() call, this cancellation token will be set to cancelled.
pub fn cancellation_token() -> CancellationToken {
    let res = TaskContext::try_with_current(|ctx| ctx.cancellation_token().clone());

    if cfg!(any(test, feature = "test-util")) {
        // allow in tests to call from non-task-center tasks.
        res.unwrap_or_default()
    } else {
        res.expect("cancellation_token() called in in a task-center task")
    }
}

/// Has the current task been requested to cancel?
pub fn is_cancellation_requested() -> bool {
    TaskContext::try_with_current(|ctx| ctx.cancellation_token().is_cancelled()).unwrap_or_else(
        || {
            if cfg!(any(test, feature = "test-util")) {
                warn!("is_cancellation_requested() called outside task-center context");
            }
            false
        },
    )
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use googletest::prelude::*;
    use tracing_test::traced_test;

    use restate_types::config::CommonOptionsBuilder;

    use super::*;
    use crate as restate_core;

    #[tokio::test]
    async fn managed_scopes_inherit_overrides_and_finish_all_outcomes() {
        let tc = TaskCenterBuilder::default()
            .default_runtime_handle(tokio::runtime::Handle::current())
            .build()
            .unwrap()
            .into_handle();
        let data = [0u8; 32 * 1024];
        let input = async move {
            std::future::pending::<()>().await;
            std::hint::black_box(data);
            Ok(())
        };
        let input_size = std::mem::size_of_val(&input);
        let wrapped = wrapper(tc.inner.clone(), tc.inner.root_task_context.clone(), input);
        // Allow fixed wrapper overhead, but not another inline copy of the input.
        assert!(std::mem::size_of_val(&wrapped) < input_size + 4096);
        drop(wrapped);

        let metadata = crate::MetadataBuilder::default().to_metadata();
        for outcome in 0..3 {
            let (tx, rx) = oneshot::channel();
            let id = tc.run_sync(|| {
                OVERRIDES.sync_scope(
                    GlobalOverrides {
                        metadata: Some(metadata.clone()),
                    },
                    || {
                        TaskCenter::spawn(TaskKind::Disposable, "managed-scope-test", async move {
                            tokio::task::yield_now().await;
                            assert!(TaskCenter::with_metadata(|_| ()).is_some());
                            tx.send(current_task_id().unwrap()).unwrap();
                            match outcome {
                                0 => Ok(()),
                                1 => Err(anyhow::anyhow!("expected managed error")),
                                _ => panic!("expected managed panic"),
                            }
                        })
                        .unwrap()
                    },
                )
            });
            assert_eq!(rx.await.unwrap(), id);
            tokio::time::timeout(Duration::from_secs(5), async {
                while tc.inner.managed_tasks.lock().contains_key(&id) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(!tc.inner.shutdown_requested.load(Ordering::Acquire));
            assert!(TaskCenter::try_current().is_none());
            assert!(OVERRIDES.try_with(|_| ()).is_err());
        }
    }

    #[tokio::test]
    async fn unmanaged_scopes_capture_restore_and_keep_future_inline_once() {
        use std::pin::Pin;
        use std::task::{Context, Poll};

        struct Probe {
            bytes: [u8; 32 * 1024],
            id: TaskId,
            dropped: Arc<AtomicBool>,
        }
        impl Future for Probe {
            type Output = ();

            fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
                assert_eq!(current_task_id(), Some(self.id));
                assert!(TaskCenter::with_metadata(|_| ()).is_some());
                std::hint::black_box(&self.bytes);
                Poll::Pending
            }
        }
        impl Drop for Probe {
            fn drop(&mut self) {
                assert_eq!(current_task_id(), Some(self.id));
                assert!(TaskCenter::with_metadata(|_| ()).is_some());
                self.dropped.store(true, Ordering::Relaxed);
            }
        }

        let tc = TaskCenterBuilder::default()
            .default_runtime_handle(tokio::runtime::Handle::current())
            .build()
            .unwrap()
            .into_handle();
        let metadata = crate::MetadataBuilder::default().to_metadata();
        let mut context = tc.inner.root_task_context.clone();
        context.id = TaskId::default();
        let id = context.id;
        let dropped = Arc::new(AtomicBool::new(false));
        let wrapped = OVERRIDES.sync_scope(
            GlobalOverrides {
                metadata: Some(metadata.clone()),
            },
            || {
                unmanaged_wrapper(
                    tc.inner.clone(),
                    context.clone(),
                    Probe {
                        bytes: [0; 32 * 1024],
                        id,
                        dropped: dropped.clone(),
                    },
                )
            },
        );
        // A generous fixed overhead budget catches an extra inline copy of F,
        // without depending on exact compiler or task-local layout sizes.
        assert!(std::mem::size_of_val(&wrapped) < std::mem::size_of::<Probe>() + 1024);
        let mut wrapped = Box::pin(wrapped);
        tc.run_sync(|| {
            let parent = current_task_id();
            assert!(TaskCenter::with_metadata(|_| ()).is_none());
            assert!(wrapped.as_mut().now_or_never().is_none());
            assert_eq!(current_task_id(), parent);
            assert!(TaskCenter::with_metadata(|_| ()).is_none());
            drop(wrapped);
            assert!(dropped.load(Ordering::Relaxed));
            assert_eq!(current_task_id(), parent);
            assert!(TaskCenter::with_metadata(|_| ()).is_none());
        });
        assert!(TaskCenter::try_current().is_none());
        assert!(current_task_id().is_none());
        assert!(OVERRIDES.try_with(|_| ()).is_err());

        // Cross an actual Tokio task boundary: overrides must be captured before
        // spawn, not looked up on the first poll in the new task.
        let task = tc.run_sync(|| {
            OVERRIDES.sync_scope(
                GlobalOverrides {
                    metadata: Some(metadata),
                },
                || {
                    tokio::spawn(unmanaged_wrapper(tc.inner.clone(), context, async move {
                        tokio::task::yield_now().await;
                        assert_eq!(current_task_id(), Some(id));
                        assert!(TaskCenter::with_metadata(|_| ()).is_some());
                        panic!("unmanaged panic must propagate");
                    }))
                },
            )
        });
        let panic = task.await.unwrap_err().into_panic();
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"unmanaged panic must propagate")
        );
        assert!(TaskCenter::try_current().is_none());
        assert!(OVERRIDES.try_with(|_| ()).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn finalizers_wait_for_existing_shutdown() -> Result<()> {
        use std::task::{Context, Waker};

        let tc = TaskCenterBuilder::default()
            .default_runtime_handle(tokio::runtime::Handle::current())
            .build()?
            .into_handle();
        let (entered, reached) = oneshot::channel();
        let (resume, paused) = oneshot::channel();
        tc.set_on_shutdown(Box::pin(async move {
            entered.send(()).unwrap();
            paused.await.unwrap();
        }));
        let finalized = Arc::new(AtomicBool::new(false));
        tc.run_sync(|| {
            let finalized = finalized.clone();
            TaskCenter::register_test_finalizer(Box::pin(async move {
                finalized.store(true, Ordering::Release);
            }));
        });
        let shutdown = tokio::spawn({
            let tc = tc.clone();
            async move { tc.shutdown_node("already requested", 1).await }
        });
        reached.await.unwrap();
        let mut teardown = Box::pin(tc.shutdown_for_test());
        assert!(
            teardown
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(!finalized.load(Ordering::Acquire));
        resume.send(()).unwrap();
        teardown.await;
        shutdown.await.unwrap();
        assert!(finalized.load(Ordering::Acquire));
        assert_eq!(tc.inner.current_exit_code.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn finalizers_reject_incomplete_shutdown() -> Result<()> {
        let tc = TaskCenterBuilder::default()
            .default_runtime_handle(tokio::runtime::Handle::current())
            .build()?
            .into_handle();
        tc.set_on_shutdown(Box::pin(std::future::pending()));
        let finalized = Arc::new(AtomicBool::new(false));
        tc.run_sync(|| {
            let finalized = finalized.clone();
            TaskCenter::register_test_finalizer(Box::pin(async move {
                finalized.store(true, Ordering::Release);
            }));
        });
        tc.inner
            .shutdown_node_with_timeout("timeout", 1, Some(Duration::ZERO))
            .await;
        assert!(
            AssertUnwindSafe(tc.shutdown_for_test())
                .catch_unwind()
                .await
                .is_err()
        );
        assert!(!finalized.load(Ordering::Acquire));
        Ok(())
    }

    #[crate::test(start_paused = true)]
    async fn harness_shutdown_waits_for_real_threads() {
        check_harness_shutdown();
    }

    #[crate::test(start_paused = true)]
    async fn harness_shutdown_accepts_an_already_resumed_clock() {
        tokio::time::resume();
        check_harness_shutdown();
    }

    fn check_harness_shutdown() {
        struct Completion(bool);

        impl Drop for Completion {
            fn drop(&mut self) {
                assert!(
                    self.0,
                    "harness abandoned shutdown before native completion"
                );
            }
        }

        let mut completed = Completion(false);
        TaskCenter::set_on_shutdown(Box::pin(async {
            let (finished, completion) = oneshot::channel();
            let worker = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(50));
                let _ = finished.send(());
            });
            completion.await.expect("worker completed");
            worker.join().expect("worker did not panic");
            completed.0 = true;
            drop(completed);
        }));
    }

    #[tokio::test(start_paused = true)]
    #[traced_test]
    async fn basic_lifecycle() -> Result<()> {
        let common_opts = CommonOptionsBuilder::default()
            .default_thread_pool_size(3)
            .build()
            .unwrap();
        let tc = TaskCenterBuilder::default()
            .options(common_opts)
            .default_runtime_handle(tokio::runtime::Handle::current())
            .build()?
            .into_handle();
        let start = tokio::time::Instant::now();
        tc.spawn(TaskKind::RoleRunner, "worker-role", async {
            info!("Hello async");
            tokio::time::sleep(Duration::from_secs(10)).await;
            info!("Bye async");
            Ok(())
        })
        .unwrap();

        tc.cancel_tasks(None, None).await;
        assert!(logs_contain("Hello async"));
        assert!(logs_contain("Bye async"));
        assert!(start.elapsed() >= Duration::from_secs(10));
        Ok(())
    }

    #[tokio::test]
    async fn runtime_shutdown_releases_registry_and_waits_for_teardown() -> Result<()> {
        struct CheckRegistryOnDrop {
            tc: Handle,
            result: Option<oneshot::Sender<bool>>,
            release: mpsc::Receiver<()>,
        }

        impl Drop for CheckRegistryOnDrop {
            fn drop(&mut self) {
                let unlocked = self.tc.inner.managed_runtimes.try_lock().is_some();
                let _ = self.result.take().unwrap().send(unlocked);
                // Hold teardown open until the test has checked the registry and handle.
                let _ = self.release.recv();
            }
        }

        let tc = TaskCenterBuilder::default()
            .default_runtime_handle(tokio::runtime::Handle::current())
            .build()?
            .into_handle();
        let (result_tx, result_rx) = oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let check = CheckRegistryOnDrop {
            tc: tc.clone(),
            result: Some(result_tx),
            release: release_rx,
        };
        let mut runtime = tc.start_runtime(
            TaskKind::SystemService,
            "shutdown-test",
            None,
            move || async {
                tokio::spawn(async move {
                    let _check = check;
                    std::future::pending::<()>().await;
                });
            },
        )?;

        assert!(result_rx.await?, "runtime shutdown held the registry lock");
        assert!((&mut runtime).now_or_never().is_none());
        assert!(tc.managed_runtime_metrics().is_empty());

        // Other runtimes can both start and finish while this one is tearing down.
        tc.start_runtime(TaskKind::SystemService, "other-runtime", None, || async {})?
            .await;

        release_tx.send(())?;
        runtime.await;

        // Awaiting the handle must make the same name immediately reusable.
        tc.start_runtime(TaskKind::SystemService, "shutdown-test", None, || async {})?
            .await;
        assert!(tc.inner.managed_runtimes.lock().is_empty());
        Ok(())
    }

    /// A panicking root future must still tear down its runtime: release the name and the
    /// shutdown tracker, and propagate the panic to the handle's owner.
    #[tokio::test]
    async fn root_panic_tears_down_runtime() -> Result<()> {
        let tc = TaskCenterBuilder::default()
            .default_runtime_handle(tokio::runtime::Handle::current())
            .build()?
            .into_handle();
        let runtime = tc.start_runtime(TaskKind::SystemService, "panic-test", None, || async {
            panic!("boom")
        })?;

        let join_err = tokio::spawn(runtime).await.unwrap_err();
        assert!(join_err.is_panic());
        // The tracker token is released before the handle resolves.
        assert!(tc.inner.runtime_threads.is_empty());
        assert!(tc.inner.managed_runtimes.lock().is_empty());

        // The name is reusable.
        tc.start_runtime(TaskKind::SystemService, "panic-test", None, || async {})?
            .await;
        assert!(tc.inner.runtime_threads.is_empty());
        Ok(())
    }

    /// A panic in a shutdown-on-error local task on a managed runtime must complete the node
    /// shutdown, even though the shutdown tears down the runtime the panicking task ran on.
    #[tokio::test]
    async fn panic_on_managed_runtime_completes_shutdown() -> Result<()> {
        async fn panicking_task() -> anyhow::Result<()> {
            panic!("boom")
        }

        let tc = TaskCenterBuilder::default()
            .default_runtime_handle(tokio::runtime::Handle::current())
            .build()?
            .into_handle();
        // Makes the shutdown yield after it asked the managed runtime to stop.
        tc.spawn(TaskKind::MetadataServer, "slow-to-stop", async {
            cancellation_watcher().await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok(())
        })?;
        let runtime =
            tc.start_runtime(TaskKind::PartitionProcessor, "pp-test", None, || async {
                TaskCenter::spawn_local(TaskKind::LogTrimmer, "log-trimmer", panicking_task())
                    .unwrap();
                cancellation_watcher().await;
            })?;

        tokio::time::timeout(Duration::from_secs(10), tc.shutdown_token().cancelled())
            .await
            .expect("node shutdown completes");
        assert_eq!(
            tc.inner.current_exit_code.load(Ordering::Relaxed),
            EXIT_CODE_FAILURE
        );
        runtime.await;
        assert!(tc.inner.managed_runtimes.lock().is_empty());
        Ok(())
    }

    /// Shutdown cancels and awaits the tasks that are registered when it has cancelled the root.
    /// So no task may be registered afterwards, not even by a task that isn't cancelled yet.
    #[tokio::test]
    async fn no_task_is_registered_after_root_is_cancelled() -> Result<()> {
        let tc = TaskCenterBuilder::default()
            .default_runtime_handle(tokio::runtime::Handle::current())
            .build()?
            .into_handle();
        let (spawner_tx, spawner_rx) = oneshot::channel::<()>();
        let (result_tx, result_rx) = oneshot::channel();
        tc.spawn(TaskKind::Disposable, "spawner", async move {
            spawner_rx.await?;
            let child = TaskCenter::spawn_child(TaskKind::Disposable, "child", async { Ok(()) });
            let _ = result_tx.send(child);
            Ok(())
        })?;
        let (local_tx, local_rx) = oneshot::channel::<()>();
        let runtime = tc.start_runtime(
            TaskKind::PartitionProcessor,
            "local-test",
            None,
            || async move {
                local_rx.await.unwrap();
                TaskCenter::spawn_local(TaskKind::Disposable, "local", async { Ok(()) })
            },
        )?;

        tc.inner.root_task_context.cancel();
        spawner_tx.send(()).unwrap();
        local_tx.send(()).unwrap();

        assert!(
            result_rx.await?.is_err(),
            "spawn_child fails although its parent isn't cancelled"
        );
        assert!(runtime.await.is_err(), "spawn_local fails");
        Ok(())
    }

    /// The shutdown watchdog must exit the process even if the runtime driving the shutdown is
    /// blocked. Since that kills the process, the test re-runs itself in a child process.
    #[tokio::test]
    async fn shutdown_watchdog_exits_stuck_process() -> Result<()> {
        const CHILD_ENV: &str = "RESTATE_TEST_SHUTDOWN_WATCHDOG_CHILD";

        if std::env::var_os(CHILD_ENV).is_some() {
            let mut config = Configuration::default();
            config.common.shutdown_timeout =
                restate_util_time::NonZeroFriendlyDuration::from_secs_unchecked(1);
            restate_types::config::set_current_config(config);

            let tc = TaskCenterBuilder::default()
                .default_runtime_handle(tokio::runtime::Handle::current())
                .build()?
                .into_handle();
            tc.enable_shutdown_watchdog();
            // Blocks the only runtime thread, so the shutdown timeout can never fire.
            tc.set_on_shutdown(Box::pin(async {
                std::thread::sleep(Duration::from_secs(20));
            }));
            tc.shutdown_node("test", 3).await;
            unreachable!("the watchdog exits the process");
        }

        let start = std::time::Instant::now();
        let output = std::process::Command::new(std::env::current_exe()?)
            .args([
                "task_center::tests::shutdown_watchdog_exits_stuck_process",
                "--exact",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .output()?;

        assert_eq!(output.status.code(), Some(3));
        assert!(String::from_utf8_lossy(&output.stderr).contains("did not shut down within"));
        assert!(start.elapsed() < Duration::from_secs(30));
        Ok(())
    }
}
