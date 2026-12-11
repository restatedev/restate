// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tracing::{debug, instrument, trace};

use restate_core::my_node_id;
use restate_core::network::{Networking, TransportConnect};
use restate_types::logs::metadata::SegmentIndex;
use restate_types::logs::{
    KeyFilter, LogId, LogletId, LogletOffset, Record, RecordCache, SequenceNumber, TailOffsetWatch,
    TailState,
};
use restate_types::replicated_loglet::ReplicatedLogletParams;

use crate::loglet::{
    FindTailOptions, Loglet, LogletCommit, OperationError, SendableLogletReadStream,
};
use crate::providers::replicated_loglet::replication::spread_selector::SelectorStrategy;
use crate::providers::replicated_loglet::sequencer::Sequencer;
use crate::providers::replicated_loglet::tasks::{
    FindTailTask, GetTrimPointTask, SealTask, TrimTask,
};

use super::error::ReplicatedLogletError;
use super::metric_definitions::{BIFROST_RECORDS_ENQUEUED_BYTES, BIFROST_RECORDS_ENQUEUED_TOTAL};
use super::read_path::{ReadStreamTask, ReplicatedLogletReadStream};
use super::remote_sequencer::RemoteSequencer;
use super::tasks::{CheckSealOutcome, CheckSealTask, FindTailResult};

#[derive(derive_more::Debug)]
pub(super) struct ReplicatedLoglet<T> {
    #[debug(skip)]
    log_id: LogId,
    #[debug(skip)]
    segment_index: SegmentIndex,
    my_params: ReplicatedLogletParams,
    #[debug(skip)]
    networking: Networking<T>,
    #[debug(skip)]
    record_cache: RecordCache,
    /// A shared watch for the last known global tail of the loglet.
    /// Note that this comes with a few caveats:
    /// - On startup, this defaults to `Open(OLDEST)`
    /// - find_tail() should use this value iff we have a local sequencer for all other cases, we
    ///   should run a proper tail search.
    known_global_tail: TailOffsetWatch,
    sequencer: SequencerAccess<T>,
    #[debug(skip)]
    seal_in_progress: Mutex<()>,
}

impl<T: TransportConnect> ReplicatedLoglet<T> {
    pub fn new(
        log_id: LogId,
        segment_index: SegmentIndex,
        my_params: ReplicatedLogletParams,
        networking: Networking<T>,
        record_cache: RecordCache,
    ) -> Self {
        let known_global_tail = TailOffsetWatch::new(TailState::Open(LogletOffset::OLDEST));
        let sequencer = if my_node_id() == my_params.sequencer {
            debug!(
                loglet_id = %my_params.loglet_id,
                "We are the sequencer node for this loglet"
            );
            // todo(asoli): Potentially configurable or controllable in tests either in
            // ReplicatedLogletParams or in the config file.
            let selector_strategy = SelectorStrategy::Flood;

            SequencerAccess::Local {
                handle: Sequencer::new(
                    my_params.clone(),
                    selector_strategy,
                    networking.clone(),
                    record_cache.clone(),
                    known_global_tail.clone(),
                ),
            }
        } else {
            SequencerAccess::Remote {
                handle: RemoteSequencer::new(
                    log_id,
                    segment_index,
                    my_params.clone(),
                    networking.clone(),
                    known_global_tail.clone(),
                ),
            }
        };
        Self {
            log_id,
            segment_index,
            my_params,
            networking,
            record_cache,
            known_global_tail,
            sequencer,
            seal_in_progress: Mutex::new(()),
        }
    }

    pub(crate) fn params(&self) -> &ReplicatedLogletParams {
        &self.my_params
    }

    pub(crate) fn is_sequencer_local(&self) -> bool {
        self.sequencer.is_local()
    }

    pub(crate) fn known_global_tail(&self) -> &TailOffsetWatch {
        &self.known_global_tail
    }
}

#[derive(derive_more::Debug, derive_more::IsVariant)]
pub enum SequencerAccess<T> {
    /// The sequencer is remote (or retired/preempted)
    #[debug("Remote")]
    Remote { handle: RemoteSequencer<T> },
    /// We are the loglet leaders
    #[debug("Local")]
    Local { handle: Sequencer<T> },
}

impl<T> SequencerAccess<T> {
    pub fn mark_as_maybe_sealed(&self) {
        match self {
            SequencerAccess::Remote { handle } => handle.mark_as_maybe_sealed(),
            SequencerAccess::Local { handle } => handle.sequencer_state().mark_as_maybe_sealed(),
        }
    }

    pub fn maybe_sealed(&self) -> bool {
        match self {
            SequencerAccess::Remote { handle } => handle.maybe_sealed(),
            SequencerAccess::Local { handle } => handle.sequencer_state().maybe_sealed(),
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FindTailFlags {
    #[default]
    Default,
    /// Tells the loglet provider to force a check on the seal status of the loglet. Note that the
    /// seal flag invariants still hold. If the tail is open, we are absolutely sure that the tail
    /// LSN is committed.
    ForceSealCheck,
}

impl<T: TransportConnect> ReplicatedLoglet<T> {
    pub fn last_known_global_tail(&self) -> TailState<LogletOffset> {
        *self.known_global_tail.get()
    }

    pub async fn shutdown(&self) {
        if self.sequencer.is_local() {
            if !self.known_global_tail().is_sealed() {
                debug!(
                    loglet_id = %self.my_params.loglet_id,
                    "Attempting to seal loglet due to shutdown"
                );
            }
            let _ = self.seal().await;
        }
    }

    pub async fn find_tail_inner(
        &self,
        find_tail_opts: FindTailFlags,
    ) -> Result<TailState<LogletOffset>, OperationError> {
        let latest_tail = *self.known_global_tail.get();
        if latest_tail.is_sealed() {
            return Ok(latest_tail);
        }
        let find_tail_opts = if self.sequencer.maybe_sealed() {
            // auto-force seal check if we have reasons to believe that it might be sealing
            FindTailFlags::ForceSealCheck
        } else {
            find_tail_opts
        };

        match self.sequencer {
            SequencerAccess::Local { ref handle } => {
                if find_tail_opts == FindTailFlags::ForceSealCheck {
                    if self.sequencer.maybe_sealed() {
                        // let's fire a seal to ensure this seal is complete.
                        self.seal().await?;
                    } else {
                        // We might have been sealed by external node and the sequencer is unaware. In this
                        // case, we run a check seal task to determine if we suspect that sealing is
                        // happening.
                        let result = CheckSealTask::run(
                            &self.my_params,
                            handle.sequencer_state().remote_log_servers(),
                            &self.known_global_tail,
                            &self.networking,
                        )
                        .await?;
                        // things might have changed during this time
                        if self.known_global_tail.get().is_sealed() {
                            return Ok(*self.known_global_tail.get());
                        }
                        match result {
                            CheckSealOutcome::Unknown {
                                is_partially_sealed: true,
                            }
                            | CheckSealOutcome::Open {
                                is_partially_sealed: true,
                            } => {
                                // We are likely to be sealing...
                                // let's fire a seal to ensure this seal is complete.
                                self.seal().await?;
                            }
                            CheckSealOutcome::Sealed => {
                                // already fully sealed, just make sure the sequencer is drained.
                                handle.drain().await;
                                // note that we can only do that if we are the sequencer because
                                // our known_global_tail is authoritative. We have no doubt about
                                // whether the tail needs to be repaired or not.
                                self.known_global_tail.notify_seal();
                            }
                            _ => {}
                        }
                    }
                }
                return Ok(*self.known_global_tail.get());
            }
            SequencerAccess::Remote { .. } => {
                let task = FindTailTask::new(
                    self.log_id,
                    self.segment_index,
                    self.my_params.clone(),
                    self.networking.clone(),
                    self.known_global_tail.clone(),
                    self.record_cache.clone(),
                );
                let tail_status = task.run(find_tail_opts).await;
                match tail_status {
                    FindTailResult::Open { global_tail } => {
                        self.known_global_tail.notify_offset_update(global_tail);
                        Ok(*self.known_global_tail.get())
                    }
                    FindTailResult::Sealed { global_tail } => {
                        self.known_global_tail.notify(true, global_tail);
                        Ok(*self.known_global_tail.get())
                    }
                    FindTailResult::Error(reason) => {
                        Err(ReplicatedLogletError::FindTailFailed(reason).into())
                    }
                }
            }
        }
    }
}

#[async_trait]
impl<T: TransportConnect> Loglet for ReplicatedLoglet<T> {
    fn id(&self) -> Option<LogletId> {
        Some(self.my_params.loglet_id)
    }

    fn debug_str(&self) -> Cow<'static, str> {
        Cow::from(format!("replicated/{}", self.my_params.loglet_id))
    }

    async fn create_read_stream(
        self: Arc<Self>,
        filter: KeyFilter,
        from: LogletOffset,
        to: Option<LogletOffset>,
    ) -> Result<SendableLogletReadStream, OperationError> {
        trace!("create_read_stream() called");
        let cache = self.record_cache.clone();
        let known_global_tail = self.known_global_tail.clone();
        let my_params = self.my_params.clone();
        let networking = self.networking.clone();

        let (rx_stream, reader_task) = ReadStreamTask::start(
            my_params,
            networking,
            filter,
            from,
            to,
            known_global_tail,
            cache,
            false,
        )
        .await?;
        let read_stream = ReplicatedLogletReadStream::new(from, rx_stream, reader_task);

        Ok(Box::pin(read_stream))
    }

    fn watch_tail(&self) -> BoxStream<'static, TailState<LogletOffset>> {
        // It's acceptable for watch_tail to return an outdated value in the beginning,
        // but if the loglet is unsealed, we need to ensure that we have a mechanism to update
        // this value if we don't have a local sequencer.
        Box::pin(self.known_global_tail.to_stream())
    }

    #[instrument(
        level="trace",
        skip_all,
        fields(
            otel.name = "replicated_loglet: enqueue_batch",
        )
    )]
    async fn enqueue_batch(&self, payloads: Arc<[Record]>) -> Result<LogletCommit, OperationError> {
        if self.known_global_tail().is_sealed() {
            return Ok(LogletCommit::sealed());
        }
        metrics::counter!(BIFROST_RECORDS_ENQUEUED_TOTAL).increment(payloads.len() as u64);
        metrics::counter!(BIFROST_RECORDS_ENQUEUED_BYTES).increment(
            payloads
                .iter()
                .map(|r| r.estimated_encode_size())
                .sum::<usize>() as u64,
        );

        match self.sequencer {
            SequencerAccess::Local { ref handle } => handle.enqueue_batch(payloads).await,
            SequencerAccess::Remote { ref handle } => handle.append(payloads).await,
        }
    }

    async fn find_tail(
        &self,
        opts: FindTailOptions,
    ) -> Result<TailState<LogletOffset>, OperationError> {
        if opts == FindTailOptions::Fast {
            return Ok(self.last_known_global_tail());
        }
        self.find_tail_inner(FindTailFlags::default()).await
    }

    #[instrument(
        level="debug",
        skip_all,
        fields(
            loglet_id = %self.my_params.loglet_id,
            otel.name = "replicated_loglet: get_trim_point",
        )
    )]
    async fn get_trim_point(&self) -> Result<Option<LogletOffset>, OperationError> {
        trace!("get_trim_point() called");
        GetTrimPointTask::new(&self.my_params, self.known_global_tail.clone())
            .run(self.networking.clone())
            .await
    }

    #[instrument(
        level="debug",
        skip_all,
        fields(
            loglet_id = %self.my_params.loglet_id,
            new_trim_point,
            otel.name = "replicated_loglet: trim",
        )
    )]
    /// Trim the log to the min(trim_point, last_committed_offset)
    /// trim_point is inclusive (will be trimmed)
    async fn trim(&self, trim_point: LogletOffset) -> Result<(), OperationError> {
        trace!("trim() called");
        TrimTask::new(&self.my_params, self.known_global_tail.clone())
            .run(trim_point, self.networking.clone())
            .await?;
        debug!(
            loglet_id=%self.my_params.loglet_id,
            ?trim_point,
            "Loglet has been trimmed successfully"
        );
        Ok(())
    }

    #[instrument(
        level="error",
        skip_all,
        fields(
            otel.name = "replicated_loglet: seal",
        )
    )]
    async fn seal(&self) -> Result<(), OperationError> {
        // lock-free fast-path
        if self.known_global_tail.get().is_sealed() {
            return Ok(());
        }
        trace!("seal() called");

        // Ensure that only one seal operation is in progress at a time.
        let start = Instant::now();
        let _guard = self.seal_in_progress.lock().await;
        trace!("seal() lock acquired after {:?}", start.elapsed());

        if self.known_global_tail.get().is_sealed() {
            return Ok(());
        }

        debug!("Attempting to seal loglet");
        let _ = SealTask::run(&self.my_params, &self.known_global_tail, &self.networking).await?;
        // If we are the sequencer, we need to wait until the sequencer is drained.
        if let SequencerAccess::Local { handle } = &self.sequencer {
            handle.drain().await;
            self.known_global_tail.notify_seal();
        };
        // Primarily useful for remote sequencer to enforce seal check on the next find_tail() call
        self.sequencer.mark_as_maybe_sealed();
        // On remote sequencer, we only set our global tail to sealed when we call find_tail and it
        // returns Sealed. We should NOT:
        // - Use AppendError::Sealed to mark our sealed global_tail
        // - Mark our global tail as sealed on successful seal() call because our view of known_global_tail might
        //   not be up-to-date at the time we sealed. We want that to happen by find_tail() after
        //   it consults the sequencer, or by running a full find-tail algorithm directly on log
        //   servers.
        debug!(loglet_id=%self.my_params.loglet_id, "seal() has completed successfully in {:?}",
            start.elapsed());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::num::{NonZeroU8, NonZeroU16, NonZeroUsize};

    use futures::StreamExt;
    use googletest::prelude::*;
    use test_log::test;

    use restate_core::TestCoreEnvBuilder;
    use restate_core::network::NetworkServerBuilder;
    use restate_log_server::LogServerService;
    use restate_rocksdb::RocksDbManager;
    use restate_types::config::{Configuration, set_current_config};
    use restate_types::health::HealthStatus;
    use restate_types::live::Live;
    use restate_types::logs::builder::BuilderError;
    use restate_types::logs::metadata::{
        Chain, LogletParams, Logs, ProviderKind, new_single_node_loglet_params,
    };
    use restate_types::logs::{Keys, LogletId, Lsn};
    use restate_types::net::listener::AddressBook;
    use restate_types::nodes_config::{NodesConfigError, NodesConfiguration, StorageState};
    use restate_types::replication::{NodeSet, ReplicationProperty};
    use restate_types::{GenerationalNodeId, PlainNodeId, Version};
    use restate_util_bytecount::NonZeroByteCount;

    use crate::loglet::{AppendError, Loglet};
    use crate::providers::replicated_loglet::Factory;
    use crate::{BifrostService, ErrorRecoveryStrategy};

    struct TestEnv {
        pub loglet: Arc<dyn Loglet>,
        pub record_cache: RecordCache,
    }

    async fn run_in_test_env<F, O>(
        config: Configuration,
        loglet_params: ReplicatedLogletParams,
        record_cache: RecordCache,
        mut future: F,
    ) -> googletest::Result<()>
    where
        F: FnMut(TestEnv) -> O,
        O: std::future::Future<Output = googletest::Result<()>>,
    {
        set_current_config(config.clone());
        let config = Live::from_value(config);

        RocksDbManager::init();
        let mut address_book = AddressBook::new(restate_types::config::node_filepath(""));

        let mut node_env =
            TestCoreEnvBuilder::with_incoming_only_connector().add_mock_nodes_config();
        let mut server_builder = NetworkServerBuilder::new(&mut address_book);

        let log_server = LogServerService::create(
            HealthStatus::default(),
            config.clone(),
            node_env.metadata.clone(),
            &mut node_env.router_builder,
            &mut server_builder,
        )
        .await?;

        let node_env = node_env.build().await;

        log_server
            .start(node_env.metadata_writer.clone())
            .await
            .into_test_result()?;

        let loglet = Arc::new(HoldClockDuringTrims(Arc::new(ReplicatedLoglet::new(
            LogId::new(1),
            SegmentIndex::from(1),
            loglet_params,
            node_env.networking.clone(),
            record_cache.clone(),
        ))));

        let env = TestEnv {
            loglet,
            record_cache,
        };

        future(env).await?;
        Ok(())
    }

    /// Runs `fut` while holding a paused test clock still.
    ///
    /// Trims and seals wait for the log-server's RocksDB writer, which runs on its
    /// own thread. The test runtime sees no work meanwhile, so a paused clock would
    /// jump to the next timer and time out their RPC attempts before the commit
    /// lands. Tokio doesn't auto-advance a paused clock while a blocking task runs,
    /// so one runs until `fut` returns.
    async fn hold_clock_during<T>(fut: impl Future<Output = T>) -> T {
        let (release, released) = std::sync::mpsc::channel::<()>();
        // Returns once `release` is dropped, also if this future is cancelled.
        let clock_held = tokio::task::spawn_blocking(move || released.recv());
        let output = fut.await;
        drop(release);
        let _ = clock_held.await;
        output
    }

    /// Holds a paused test clock still while a trim runs. See [`hold_clock_during`].
    struct HoldClockDuringTrims(Arc<dyn Loglet>);

    #[async_trait]
    impl Loglet for HoldClockDuringTrims {
        fn id(&self) -> Option<LogletId> {
            self.0.id()
        }

        fn debug_str(&self) -> Cow<'static, str> {
            self.0.debug_str()
        }

        async fn create_read_stream(
            self: Arc<Self>,
            filter: KeyFilter,
            from: LogletOffset,
            to: Option<LogletOffset>,
        ) -> std::result::Result<SendableLogletReadStream, OperationError> {
            Arc::clone(&self.0)
                .create_read_stream(filter, from, to)
                .await
        }

        fn watch_tail(&self) -> BoxStream<'static, TailState<LogletOffset>> {
            self.0.watch_tail()
        }

        async fn enqueue_batch(
            &self,
            payloads: Arc<[Record]>,
        ) -> std::result::Result<LogletCommit, OperationError> {
            self.0.enqueue_batch(payloads).await
        }

        async fn find_tail(
            &self,
            opts: FindTailOptions,
        ) -> std::result::Result<TailState<LogletOffset>, OperationError> {
            self.0.find_tail(opts).await
        }

        async fn get_trim_point(
            &self,
        ) -> std::result::Result<Option<LogletOffset>, OperationError> {
            self.0.get_trim_point().await
        }

        async fn trim(&self, trim_point: LogletOffset) -> std::result::Result<(), OperationError> {
            hold_clock_during(self.0.trim(trim_point)).await
        }

        async fn seal(&self) -> std::result::Result<(), OperationError> {
            self.0.seal().await
        }
    }

    // ** Single-node replicated-loglet smoke tests **
    #[test(restate_core::test(start_paused = true))]
    async fn append_local_sequencer_single_node() -> Result<()> {
        let loglet_id = LogletId::new_unchecked(122);
        let params = ReplicatedLogletParams {
            loglet_id,
            sequencer: GenerationalNodeId::new(1, 1),
            replication: ReplicationProperty::new(NonZeroU8::new(1).unwrap()),
            nodeset: NodeSet::from_single(PlainNodeId::new(1)),
        };
        let record_cache = RecordCache::new(1_000_000);

        run_in_test_env(
            Configuration::default(),
            params,
            record_cache,
            |env| async move {
                let batch: Arc<[Record]> = vec![
                    ("record-1", Keys::Single(1)).into(),
                    ("record-2", Keys::Single(2)).into(),
                    ("record-3", Keys::Single(3)).into(),
                ]
                .into();
                let offset = env.loglet.enqueue_batch(batch.clone()).await?.await?;
                assert_that!(offset, eq(LogletOffset::new(3)));
                let offset = env.loglet.enqueue_batch(batch.clone()).await?.await?;
                assert_that!(offset, eq(LogletOffset::new(6)));
                let tail = env.loglet.find_tail(FindTailOptions::default()).await?;
                assert_that!(tail, eq(TailState::Open(LogletOffset::new(7))));

                let cached_record = env.record_cache.get(loglet_id, 1.into());
                assert!(cached_record.is_some());
                assert_that!(
                    cached_record.unwrap().keys().clone(),
                    matches_pattern!(Keys::Single(eq(1)))
                );

                Ok(())
            },
        )
        .await
    }

    // ** Single-node replicated-loglet seal **
    // The log-server writer runs on a separate thread; paused time can exhaust seal RPC retries
    // before its RocksDB write completes.
    #[test(restate_core::test(start_paused = false))]
    async fn seal_local_sequencer_single_node() -> Result<()> {
        let loglet_id = LogletId::new_unchecked(122);
        let params = ReplicatedLogletParams {
            loglet_id,
            sequencer: GenerationalNodeId::new(1, 1),
            replication: ReplicationProperty::new(NonZeroU8::new(1).unwrap()),
            nodeset: NodeSet::from_single(PlainNodeId::new(1)),
        };

        let record_cache = RecordCache::new(1_000_000);
        run_in_test_env(
            Configuration::default(),
            params,
            record_cache,
            |env| async move {
                let batch: Arc<[Record]> = vec![
                    ("record-1", Keys::Single(1)).into(),
                    ("record-2", Keys::Single(2)).into(),
                    ("record-3", Keys::Single(3)).into(),
                ]
                .into();
                let offset = env.loglet.enqueue_batch(batch.clone()).await?.await?;
                assert_that!(offset, eq(LogletOffset::new(3)));
                let offset = env.loglet.enqueue_batch(batch.clone()).await?.await?;
                assert_that!(offset, eq(LogletOffset::new(6)));
                let tail = env.loglet.find_tail(FindTailOptions::default()).await?;
                assert_that!(tail, eq(TailState::Open(LogletOffset::new(7))));

                env.loglet.seal().await?;
                let batch: Arc<[Record]> = vec![
                    ("record-4", Keys::Single(4)).into(),
                    ("record-5", Keys::Single(5)).into(),
                ]
                .into();
                let not_appended = env.loglet.enqueue_batch(batch).await?.await;
                assert_that!(not_appended, err(pat!(AppendError::Sealed)));
                let tail = env.loglet.find_tail(FindTailOptions::default()).await?;
                assert_that!(tail, eq(TailState::Sealed(LogletOffset::new(7))));

                Ok(())
            },
        )
        .await
    }

    // # Loglet Spec Tests On Single Node
    // ** Single-node replicated-loglet **
    async fn single_node_gapless_loglet_smoke(record_cache: RecordCache) -> Result<()> {
        let params = ReplicatedLogletParams {
            loglet_id: LogletId::new_unchecked(122),
            sequencer: GenerationalNodeId::new(1, 1),
            replication: ReplicationProperty::new(NonZeroU8::new(1).unwrap()),
            nodeset: NodeSet::from_single(PlainNodeId::new(1)),
        };
        run_in_test_env(Configuration::default(), params, record_cache, |env| {
            crate::loglet::loglet_tests::gapless_loglet_smoke_test(env.loglet)
        })
        .await
    }

    #[test(restate_core::test(start_paused = true))]
    async fn single_node_gapless_loglet_smoke_test() -> Result<()> {
        single_node_gapless_loglet_smoke(RecordCache::new(1_000_000)).await
    }

    /// The same, with every read served by log-servers instead of the record cache.
    #[test(restate_core::test(start_paused = true))]
    async fn single_node_gapless_loglet_smoke_test_uncached() -> Result<()> {
        single_node_gapless_loglet_smoke(RecordCache::new(0)).await
    }

    #[test(restate_core::test(start_paused = true))]
    async fn single_node_single_loglet_readstream() -> Result<()> {
        let loglet_id = LogletId::new_unchecked(122);
        let params = ReplicatedLogletParams {
            loglet_id,
            sequencer: GenerationalNodeId::new(1, 1),
            replication: ReplicationProperty::new(NonZeroU8::new(1).unwrap()),
            nodeset: NodeSet::from_single(PlainNodeId::new(1)),
        };
        let record_cache = RecordCache::new(1_000_000);
        run_in_test_env(Configuration::default(), params, record_cache, |env| {
            crate::loglet::loglet_tests::single_loglet_readstream(env.loglet)
        })
        .await
    }

    #[test(restate_core::test(start_paused = true))]
    async fn single_node_single_loglet_readstream_with_trims() -> Result<()> {
        let loglet_id = LogletId::new_unchecked(122);
        let params = ReplicatedLogletParams {
            loglet_id,
            sequencer: GenerationalNodeId::new(1, 1),
            replication: ReplicationProperty::new(NonZeroU8::new(1).unwrap()),
            nodeset: NodeSet::from_single(PlainNodeId::new(1)),
        };
        // For this test to work, we need to disable the record cache to ensure we
        // observer the moving trimpoint.
        let mut config = Configuration::default();
        // disable read-ahead to avoid reading records from log-servers before the trim taking
        // place.
        config.bifrost.replicated_loglet.readahead_records = NonZeroU16::new(1).unwrap();
        config.bifrost.replicated_loglet.readahead_trigger_ratio = 1.0;
        let record_cache = RecordCache::new(0);
        run_in_test_env(config, params, record_cache, |env| {
            crate::loglet::loglet_tests::single_loglet_readstream_with_trims(env.loglet)
        })
        .await
    }

    /// Records smaller than a read batch, between a read batch and the read-ahead memory, and
    /// larger than both are all read, in order.
    #[test(restate_core::test(start_paused = true))]
    async fn single_node_readstream_with_small_readahead_memory() -> Result<()> {
        let loglet_id = LogletId::new_unchecked(122);
        let params = ReplicatedLogletParams {
            loglet_id,
            sequencer: GenerationalNodeId::new(1, 1),
            replication: ReplicationProperty::new(NonZeroU8::new(1).unwrap()),
            nodeset: NodeSet::from_single(PlainNodeId::new(1)),
        };
        let mut config = Configuration::default();
        config.bifrost.replicated_loglet.readahead_bytes =
            NonZeroByteCount::new(NonZeroUsize::new(2048).unwrap());
        config.bifrost.replicated_loglet.read_batch_size =
            NonZeroByteCount::new(NonZeroUsize::new(512).unwrap());
        // read every record from the log server
        let record_cache = RecordCache::new(0);
        run_in_test_env(config, params, record_cache, |env| async move {
            let bodies: Vec<String> = (1..=40).map(|i| "x".repeat(100 * i)).collect();
            for body in &bodies {
                let batch: Arc<[Record]> = vec![(body.as_str(), Keys::None).into()].into();
                env.loglet.enqueue_batch(batch).await?.await?;
            }

            let mut stream = env
                .loglet
                .clone()
                .create_read_stream(
                    KeyFilter::Any,
                    LogletOffset::OLDEST,
                    Some(LogletOffset::new(40)),
                )
                .await?;
            for (offset, body) in (1..).zip(&bodies) {
                let entry = stream.next().await.expect("record")?;
                assert_that!(entry.sequence_number(), eq(LogletOffset::new(offset)));
                assert_that!(entry.decode_unchecked::<String>(), eq(body.as_str()));
            }
            assert!(stream.next().await.is_none());
            Ok(())
        })
        .await
    }

    // Seal RPCs must use real time while the log-server writer commits on another thread.
    #[test(restate_core::test(start_paused = false))]
    async fn single_node_append_after_seal() -> Result<()> {
        let loglet_id = LogletId::new_unchecked(122);
        let params = ReplicatedLogletParams {
            loglet_id,
            sequencer: GenerationalNodeId::new(1, 1),
            replication: ReplicationProperty::new(NonZeroU8::new(1).unwrap()),
            nodeset: NodeSet::from_single(PlainNodeId::new(1)),
        };
        let record_cache = RecordCache::new(1_000_000);
        run_in_test_env(Configuration::default(), params, record_cache, |env| {
            crate::loglet::loglet_tests::append_after_seal(env.loglet)
        })
        .await
    }

    #[test(restate_core::test(start_paused = true))]
    async fn single_node_append_after_seal_concurrent() -> Result<()> {
        let loglet_id = LogletId::new_unchecked(122);
        let params = ReplicatedLogletParams {
            loglet_id,
            sequencer: GenerationalNodeId::new(1, 1),
            replication: ReplicationProperty::new(NonZeroU8::new(1).unwrap()),
            nodeset: NodeSet::from_single(PlainNodeId::new(1)),
        };

        let record_cache = RecordCache::new(1_000_000);
        run_in_test_env(Configuration::default(), params, record_cache, |env| {
            crate::loglet::loglet_tests::append_after_seal_concurrent(env.loglet)
        })
        .await
    }

    #[test(restate_core::test(start_paused = true))]
    async fn single_node_seal_empty() -> Result<()> {
        let loglet_id = LogletId::new_unchecked(122);
        let params = ReplicatedLogletParams {
            loglet_id,
            sequencer: GenerationalNodeId::new(1, 1),
            replication: ReplicationProperty::new(NonZeroU8::new(1).unwrap()),
            nodeset: NodeSet::from_single(PlainNodeId::new(1)),
        };
        let record_cache = RecordCache::new(1_000_000);
        run_in_test_env(Configuration::default(), params, record_cache, |env| {
            crate::loglet::loglet_tests::seal_empty(env.loglet)
        })
        .await
    }

    /// Reading past a sealed segment continues at the next segment's first record.
    ///
    /// A replicated loglet whose nodes are all disabled reports `LogletOffset::MAX`
    /// as its trim point, so its sealed segment reads as a trim gap. That gap must
    /// end at the segment's last LSN.
    #[test(restate_core::test(start_paused = true))]
    async fn trim_gap_of_sealed_segment_ends_at_its_tail() -> Result<()> {
        const LOG_ID: LogId = LogId::new(100);
        const MY_NODE: PlainNodeId = PlainNodeId::new(1);

        let config = Configuration::default();
        set_current_config(config.clone());
        RocksDbManager::init();

        // This node runs a log-server, the replicated loglet provider and the
        // in-memory loglet provider.
        let mut address_book = AddressBook::new(restate_types::config::node_filepath(""));
        let mut node_env =
            TestCoreEnvBuilder::with_incoming_only_connector().add_mock_nodes_config();
        let mut server_builder = NetworkServerBuilder::new(&mut address_book);
        let log_server = LogServerService::create(
            HealthStatus::default(),
            Live::from_value(config),
            node_env.metadata.clone(),
            &mut node_env.router_builder,
            &mut server_builder,
        )
        .await?;
        let replicated = Factory::new(
            node_env.networking.clone(),
            RecordCache::new(0),
            &mut node_env.router_builder,
        );
        let node_env = node_env.build().await;
        log_server
            .start(node_env.metadata_writer.clone())
            .await
            .into_test_result()?;
        let svc = BifrostService::new(node_env.metadata_writer.clone())
            .with_factory(replicated)
            .enable_in_memory_loglet();
        let bifrost = svc.handle();
        svc.start().await.into_test_result()?;

        // Segment 0 is a replicated loglet on this node, holding LSNs 1..=10.
        let params = LogletParams::from(
            ReplicatedLogletParams {
                loglet_id: LogletId::new(LOG_ID, SegmentIndex::default()),
                sequencer: GenerationalNodeId::new(1, 1),
                replication: ReplicationProperty::new(NonZeroU8::new(1).unwrap()),
                nodeset: NodeSet::from_single(MY_NODE),
            }
            .serialize()?,
        );
        node_env
            .metadata_writer
            .global_metadata()
            .read_modify_write(|logs: Option<Arc<Logs>>| {
                let mut builder = logs
                    .expect("logs exist")
                    .as_ref()
                    .clone()
                    .try_into_builder()?;
                builder.add_log(LOG_ID, Chain::new(ProviderKind::Replicated, params.clone()))?;
                Ok::<_, BuilderError>(builder.build())
            })
            .await?;
        let mut appender = bifrost.create_appender(LOG_ID, ErrorRecoveryStrategy::Wait)?;
        for i in 1..=10 {
            let lsn = appender.append(format!("segment-0-{i}")).await?;
            assert_that!(lsn, eq(Lsn::new(i)));
        }

        // Seal segment 0 and continue in an in-memory segment, holding LSNs 11..=15.
        hold_clock_during(bifrost.admin().seal_and_extend_chain(
            LOG_ID,
            None,
            Version::MIN,
            ProviderKind::InMemory,
            new_single_node_loglet_params(ProviderKind::InMemory),
        ))
        .await?;
        for i in 11..=15 {
            let lsn = appender.append(format!("segment-1-{i}")).await?;
            assert_that!(lsn, eq(Lsn::new(i)));
        }

        // Disable segment 0's only node.
        node_env
            .metadata_writer
            .global_metadata()
            .read_modify_write(|nodes_config: Option<Arc<NodesConfiguration>>| {
                let mut nodes_config = nodes_config
                    .expect("nodes configuration exists")
                    .as_ref()
                    .clone();
                let mut node = nodes_config.find_node_by_id(MY_NODE)?.clone();
                node.log_server_config.storage_state = StorageState::Disabled;
                nodes_config.upsert_node(node);
                nodes_config.increment_version();
                Ok::<_, NodesConfigError>(nodes_config)
            })
            .await?;

        let mut reader = bifrost.create_reader(LOG_ID, KeyFilter::Any, Lsn::OLDEST, Lsn::MAX)?;
        // Segment 0 reads as one trim gap that ends at its last LSN...
        let gap = reader.next().await.expect("reader is alive")?;
        assert_that!(gap.sequence_number(), eq(Lsn::OLDEST));
        assert_that!(gap.trim_gap_to_sequence_number(), eq(Some(Lsn::new(10))));
        assert_that!(reader.read_pointer(), eq(Lsn::new(11)));
        // ...and reading continues with segment 1's records.
        for i in 11..=15 {
            let record = reader.next().await.expect("reader is alive")?;
            assert_that!(record.sequence_number(), eq(Lsn::new(i)));
            assert_that!(
                record.decode_unchecked::<String>(),
                eq(format!("segment-1-{i}"))
            );
        }
        Ok(())
    }
}
