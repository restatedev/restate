// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use ahash::HashMap;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, trace};

use restate_core::{
    Metadata, MetadataKind, MetadataWriter, TaskCenter, TaskHandle, TaskKind, cancellation_token,
};
use restate_metadata_store::{ReadModifyWriteError, ReadWriteError};
use restate_types::logs::builder::{BuilderError, LogsBuilder};
use restate_types::logs::metadata::{
    Chain, LogletParams, Logs, ProviderKind, SealMetadata, SegmentIndex,
};
use restate_types::logs::{LogId, Lsn, SequenceNumber};
use restate_types::metadata_store::keys::BIFROST_CONFIG_KEY;
use restate_types::{Version, Versioned};

use crate::Error;
use crate::error::AdminError;

const MAX_BATCH_SIZE: usize = 1024;

struct OpOutput<T> {
    tx: oneshot::Sender<Result<T, Error>>,
    staged_result: Option<Result<T, Error>>,
}

impl<T> OpOutput<T> {
    fn stage_output(&mut self, result: Result<T, Error>) {
        self.staged_result = Some(result);
    }

    fn fail(self, err: Error) {
        // ignore if the receiver disappeared
        let _ = self.tx.send(Err(err));
    }

    fn complete(self) {
        let result = self
            .staged_result
            .expect("complete must be called on a staged result");
        // ignore if the receiver disappeared
        let _ = self.tx.send(result);
    }
}

/// A command for the [`LogChainWriter`].
#[derive(Debug)]
pub(super) enum LogChainCommand {
    /// Applied and answered within one write.
    Change(ChainChange),
    /// Merged into the pending trims, which stay pending until a write applies them or a
    /// fresh view of the logs shows that they change nothing.
    TrimPrefix { log_id: LogId, trim_point: Lsn },
}

/// A change to one log's chain: adding the log, extending it or sealing it.
#[derive(Debug)]
pub(super) struct ChainChange {
    log_id: LogId,
    op: ChainOp,
}

impl LogChainCommand {
    pub fn add_log(
        log_id: LogId,
        provider: ProviderKind,
        params: LogletParams,
    ) -> (oneshot::Receiver<Result<(), Error>>, Self) {
        let (tx, rx) = oneshot::channel();
        let cmd = Self::Change(ChainChange {
            log_id,
            op: ChainOp::AddLog {
                provider,
                params,
                response: OpOutput {
                    tx,
                    staged_result: None,
                },
            },
        });
        (rx, cmd)
    }

    pub fn extend(
        log_id: LogId,
        last_segment_index: SegmentIndex,
        base_lsn: Lsn,
        provider: ProviderKind,
        params: LogletParams,
    ) -> (oneshot::Receiver<Result<(), Error>>, Self) {
        let (tx, rx) = oneshot::channel();
        let cmd = Self::Change(ChainChange {
            log_id,
            op: ChainOp::Extend {
                last_segment_index,
                base_lsn,
                provider,
                params,
                response: OpOutput {
                    tx,
                    staged_result: None,
                },
            },
        });
        (rx, cmd)
    }

    pub fn seal_chain(
        log_id: LogId,
        last_segment_index: SegmentIndex,
        tail_lsn: Lsn,
        metadata: SealMetadata,
    ) -> (oneshot::Receiver<Result<Lsn, Error>>, Self) {
        let (tx, rx) = oneshot::channel();
        let cmd = Self::Change(ChainChange {
            log_id,
            op: ChainOp::SealChain {
                last_segment_index,
                tail_lsn,
                metadata,
                response: OpOutput {
                    tx,
                    staged_result: None,
                },
            },
        });
        (rx, cmd)
    }

    pub fn trim_prefix(log_id: LogId, trim_point: Lsn) -> Self {
        Self::TrimPrefix { log_id, trim_point }
    }
}

impl ChainChange {
    fn fail(self, err: Error) {
        match self.op {
            ChainOp::Extend { response, .. } => response.fail(err),
            ChainOp::SealChain { response, .. } => response.fail(err),
            ChainOp::AddLog { response, .. } => response.fail(err),
        }
    }

    fn complete(self) {
        match self.op {
            ChainOp::Extend { response, .. } => response.complete(),
            ChainOp::SealChain { response, .. } => response.complete(),
            ChainOp::AddLog { response, .. } => response.complete(),
        }
    }
}

#[derive(derive_more::Debug)]
enum ChainOp {
    Extend {
        last_segment_index: SegmentIndex,
        base_lsn: Lsn,
        provider: ProviderKind,
        #[debug(skip)]
        params: LogletParams,
        #[debug(skip)]
        response: OpOutput<()>,
    },
    SealChain {
        last_segment_index: SegmentIndex,
        tail_lsn: Lsn,
        metadata: SealMetadata,
        #[debug(skip)]
        response: OpOutput<Lsn>,
    },
    AddLog {
        provider: ProviderKind,
        #[debug(skip)]
        params: LogletParams,
        #[debug(skip)]
        response: OpOutput<()>,
    },
}

/// Why a batch wrote no new [`Logs`].
#[derive(Debug)]
enum NoWrite {
    /// The batch was empty, and the pending trims changed no chain of this version of the
    /// logs.
    Unchanged(Version),
    Failed(Error),
}

impl From<Error> for NoWrite {
    fn from(err: Error) -> Self {
        NoWrite::Failed(err)
    }
}

impl From<ReadWriteError> for NoWrite {
    fn from(err: ReadWriteError) -> Self {
        NoWrite::Failed(err.into())
    }
}

/// Component which coalesces multiple log-chain updates into a single [`Logs`] update. It works
/// by draining all available [`LogChainCommand`] commands and applying them to the current logs
/// configuration using a read-modify-write metadata operation.
///
/// Trims need no reply, so they wait in `pending_trims` until they are written, or until a
/// fresh view of the logs shows that they change nothing.
pub struct LogChainWriter {
    metadata_writer: MetadataWriter,
    rx: mpsc::UnboundedReceiver<LogChainCommand>,
    /// The highest trim point requested for each log, not yet applied to the logs.
    pending_trims: HashMap<LogId, Lsn>,
}

impl LogChainWriter {
    fn new(metadata_writer: MetadataWriter, rx: mpsc::UnboundedReceiver<LogChainCommand>) -> Self {
        Self {
            metadata_writer,
            rx,
            pending_trims: HashMap::default(),
        }
    }

    pub fn start(
        metadata_writer: MetadataWriter,
    ) -> anyhow::Result<(mpsc::UnboundedSender<LogChainCommand>, TaskHandle<()>)> {
        let (tx, rx) = mpsc::unbounded_channel();

        let writer = Self::new(metadata_writer, rx);
        let handle = TaskCenter::spawn_unmanaged(
            TaskKind::BifrostBackgroundHighPriority,
            "log-chain-writer",
            writer.run(),
        )?;

        Ok((tx, handle))
    }

    pub async fn run(self) {
        trace!("Bifrost log chain writer started");

        cancellation_token()
            .run_until_cancelled(self.run_inner())
            .await;
    }

    pub async fn run_inner(mut self) {
        let mut buffer = Vec::new();
        let mut logs_version = Metadata::with_current(|m| m.watch(MetadataKind::Logs));

        loop {
            tokio::select! {
                received = self.rx.recv_many(&mut buffer, MAX_BATCH_SIZE) => {
                    if received == 0 {
                        break;
                    }
                }
                // A newer version of the logs arrived, so the pending trims may apply now.
                Ok(()) = logs_version.changed(), if !self.pending_trims.is_empty() => {}
            }
            // A version that arrives from here on triggers another attempt.
            logs_version.mark_unchanged();
            self.write(&mut buffer).await;
        }
    }

    /// Drains `cmds`, merging its trims into the pending trims, then applies its changes and
    /// all pending trims to the logs and writes the result.
    async fn write(&mut self, cmds: &mut Vec<LogChainCommand>) {
        let mut batch = Vec::new();
        for cmd in cmds.drain(..) {
            match cmd {
                LogChainCommand::Change(change) => batch.push(change),
                LogChainCommand::TrimPrefix { log_id, trim_point } => {
                    let pending = self.pending_trims.entry(log_id).or_insert(trim_point);
                    *pending = (*pending).max(trim_point);
                }
            }
        }
        if batch.is_empty() && self.pending_trims.is_empty() {
            return;
        }

        match self.write_batch(&mut batch).await {
            Ok(trims_done) => {
                if trims_done && !self.pending_trims.is_empty() {
                    debug!(trim_points = ?self.pending_trims, "Log chains have been trimmed");
                    self.pending_trims.clear();
                }
                for change in batch {
                    change.complete();
                }
            }
            Err(err) => {
                for change in batch {
                    change.fail(err.clone());
                }
            }
        }
    }

    /// Applies `batch` and the pending trims to the logs and writes the result to the
    /// metadata store.
    ///
    /// Returns whether the pending trims are done: written, or confirmed to change
    /// nothing. They aren't while this node's view of the logs lags the store.
    async fn write_batch(&self, batch: &mut [ChainChange]) -> Result<bool, Error> {
        let seen = match self
            .metadata_writer
            .global_metadata()
            .read_modify_write(|logs: Option<Arc<Logs>>| {
                Self::apply_batch(logs, batch, &self.pending_trims)
            })
            .await
            .map_err(ReadModifyWriteError::transpose)
        {
            Ok(_) => return Ok(true),
            Err(NoWrite::Failed(err)) => return Err(err),
            Err(NoWrite::Unchanged(seen)) => seen,
        };

        // The trims changed nothing in this node's view of the logs, which can lag the
        // store. They are done only if the store holds the version we saw. Otherwise
        // they wait until this node has fetched the newer version.
        match self
            .metadata_writer
            .raw_metadata_store_client()
            .get_version(BIFROST_CONFIG_KEY.clone())
            .await
        {
            Ok(Some(stored)) if stored == seen => Ok(true),
            Ok(Some(stored)) if stored > seen => {
                Metadata::with_current(|m| {
                    m.notify_observed_version(MetadataKind::Logs, stored, None)
                });
                Ok(false)
            }
            stored => {
                debug!(%seen, ?stored, "Could not confirm that the pending trims change nothing");
                Ok(false)
            }
        }
    }

    /// Applies `batch`, then `trims`, to `logs`.
    ///
    /// A non-empty batch writes even if it changes nothing: the write only succeeds
    /// against the latest version, and that confirms replies such as "already sealed"
    /// weren't read from a stale view. With an empty batch, the trims write only if they
    /// change a chain; otherwise this returns [`NoWrite::Unchanged`].
    fn apply_batch(
        logs: Option<Arc<Logs>>,
        batch: &mut [ChainChange],
        trims: &HashMap<LogId, Lsn>,
    ) -> Result<Logs, NoWrite> {
        let logs = logs.ok_or(Error::LogsMetadataNotProvisioned)?;
        let seen = logs.version();
        let mut builder = Arc::unwrap_or_clone(logs)
            .try_into_builder()
            .map_err(|err| Error::Other(format!("LogsBuilder error: {err}")))?;

        for cmd in batch.iter_mut() {
            match cmd.op {
                ChainOp::AddLog {
                    provider,
                    ref params,
                    ref mut response,
                } => {
                    response.stage_output(Self::add_log(
                        &mut builder,
                        cmd.log_id,
                        provider,
                        params,
                    ));
                }
                ChainOp::Extend {
                    last_segment_index,
                    base_lsn,
                    provider,
                    ref params,
                    ref mut response,
                } => {
                    response.stage_output(Self::extend_log_chain(
                        &mut builder,
                        cmd.log_id,
                        last_segment_index,
                        base_lsn,
                        provider,
                        params,
                    ));
                }
                ChainOp::SealChain {
                    last_segment_index,
                    tail_lsn,
                    ref metadata,
                    ref mut response,
                } => {
                    response.stage_output(Self::seal_log_chain(
                        &mut builder,
                        cmd.log_id,
                        last_segment_index,
                        tail_lsn,
                        metadata,
                    ));
                }
            }
        }

        // Trims go last, so they can also drop a segment that this batch sealed or
        // extended past.
        for (&log_id, &trim_point) in trims {
            // ignores the error if the log is unknown.
            let _ = Self::trim_prefix(&mut builder, log_id, trim_point);
        }

        if batch.is_empty() {
            builder.build_if_modified().ok_or(NoWrite::Unchanged(seen))
        } else {
            Ok(builder.build())
        }
    }

    fn add_log(
        builder: &mut LogsBuilder,
        log_id: LogId,
        provider_kind: ProviderKind,
        params: &LogletParams,
    ) -> Result<(), Error> {
        match builder.add_log(log_id, Chain::new(provider_kind, params.clone())) {
            Ok(_) => Ok(()),
            // If the log already exists, it's okay to ignore the error.
            Err(BuilderError::LogAlreadyExists(_)) => Ok(()),
            Err(other) => Err(other),
        }
        .map_err(AdminError::from)?;

        Ok(())
    }

    fn extend_log_chain(
        builder: &mut LogsBuilder,
        log_id: LogId,
        last_segment_index: SegmentIndex,
        base_lsn: Lsn,
        provider_kind: ProviderKind,
        params: &LogletParams,
    ) -> Result<(), Error> {
        let mut chain_builder = builder.chain(log_id).ok_or(Error::UnknownLogId(log_id))?;

        if chain_builder.tail().index() != last_segment_index {
            // tail is not what we expected.
            Err(AdminError::SegmentMismatch {
                expected: last_segment_index,
                found: chain_builder.tail().index(),
            })?;
        }

        let _ = chain_builder
            .append_segment(base_lsn, provider_kind, params.clone())
            .map_err(AdminError::from)?;

        Ok(())
    }

    fn seal_log_chain(
        builder: &mut LogsBuilder,
        log_id: LogId,
        last_segment_index: SegmentIndex,
        tail_lsn: Lsn,
        metadata: &SealMetadata,
    ) -> Result<Lsn, Error> {
        let mut chain_builder = builder.chain(log_id).ok_or(Error::UnknownLogId(log_id))?;

        if chain_builder.tail().index() != last_segment_index {
            // tail segment is not what we expected.
            Err(AdminError::SegmentMismatch {
                expected: last_segment_index,
                found: chain_builder.tail().index(),
            })?;
        }

        let lsn = chain_builder
            .seal(tail_lsn, metadata)
            .map_err(AdminError::from)?;

        Ok(lsn)
    }

    fn trim_prefix(builder: &mut LogsBuilder, log_id: LogId, trim_point: Lsn) -> Result<(), Error> {
        let mut chain_builder = builder.chain(log_id).ok_or(Error::UnknownLogId(log_id))?;

        // trim_prefix's lsn is exclusive. Trim-point is inclusive of the last trimmed lsn,
        // therefore, we need to trim _including_ the trim point.
        chain_builder.trim_prefix(trim_point.next());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use googletest::prelude::*;

    use restate_core::TestCoreEnvBuilder;
    use restate_metadata_store::MetadataStoreClient;
    use restate_types::metadata::Precondition;

    // Logs the test environment creates, each with a single segment at LSN 1.
    const LOG_1: LogId = LogId::new(1);
    const LOG_2: LogId = LogId::new(2);

    async fn stored_logs(client: &MetadataStoreClient) -> Logs {
        client
            .get::<Logs>(BIFROST_CONFIG_KEY.clone())
            .await
            .unwrap()
            .unwrap()
    }

    /// Extends `log_id` at `base_lsn` in the store without telling this node, as
    /// another node would. Returns the new version.
    async fn extend_elsewhere(
        client: &MetadataStoreClient,
        log_id: LogId,
        base_lsn: Lsn,
    ) -> Version {
        let logs = stored_logs(client).await;
        let mut builder = logs.clone().try_into_builder().unwrap();
        builder
            .chain(log_id)
            .unwrap()
            .append_segment(
                base_lsn,
                ProviderKind::InMemory,
                LogletParams::from(format!("{log_id}-{base_lsn}")),
            )
            .unwrap();
        let extended = builder.build();
        client
            .put(
                BIFROST_CONFIG_KEY.clone(),
                &extended,
                Precondition::MatchesVersion(logs.version()),
            )
            .await
            .unwrap();
        extended.version()
    }

    /// Trims wait until they are written, or until a fresh view of the logs shows they
    /// change nothing. A stale view only delays them, and a command that awaits a
    /// reply writes them along with it.
    #[restate_core::test]
    async fn trims_wait_until_written_or_confirmed() -> googletest::Result<()> {
        let env = TestCoreEnvBuilder::with_incoming_only_connector()
            .build()
            .await;
        let client = env.metadata_store_client.clone();
        let (_tx, rx) = mpsc::unbounded_channel();
        let mut writer = LogChainWriter::new(env.metadata_writer, rx);
        let trim_log_1_to = |lsn| vec![LogChainCommand::trim_prefix(LOG_1, Lsn::new(lsn))];
        env.metadata
            .wait_for_version(MetadataKind::Logs, stored_logs(&client).await.version())
            .await?;

        // Log 1 is extended at LSN 10 elsewhere. Trimming to 9 changes nothing in this
        // node's stale view, so the trim waits instead of writing.
        let version = extend_elsewhere(&client, LOG_1, Lsn::new(10)).await;
        writer.write(&mut trim_log_1_to(9)).await;
        assert_that!(stored_logs(&client).await.version(), eq(version));
        assert_that!(writer.pending_trims.get(&LOG_1), some(eq(&Lsn::new(9))));

        // This node fetches the newer version, and the trim drops the first segment.
        env.metadata
            .wait_for_version(MetadataKind::Logs, version)
            .await?;
        writer.write(&mut Vec::new()).await;
        let logs = stored_logs(&client).await;
        assert_that!(logs.chain(&LOG_1).unwrap().num_segments(), eq(1));
        assert_that!(writer.pending_trims, empty());

        // The same trim against a fresh view changes nothing and writes nothing.
        writer.write(&mut trim_log_1_to(9)).await;
        assert_that!(stored_logs(&client).await.version(), eq(logs.version()));
        assert_that!(writer.pending_trims, empty());

        // With a stale view again, a trim that changes nothing in the newer version
        // either still writes nothing.
        let version = extend_elsewhere(&client, LOG_2, Lsn::new(10)).await;
        writer.write(&mut trim_log_1_to(9)).await;
        env.metadata
            .wait_for_version(MetadataKind::Logs, version)
            .await?;
        writer.write(&mut Vec::new()).await;
        assert_that!(stored_logs(&client).await.version(), eq(version));
        assert_that!(writer.pending_trims, empty());

        // A trim waiting for a stale view is written along with a command that awaits
        // a reply, here adding a log that exists.
        let version = extend_elsewhere(&client, LOG_1, Lsn::new(20)).await;
        writer.write(&mut trim_log_1_to(19)).await;
        let (_reply, add_log) =
            LogChainCommand::add_log(LOG_1, ProviderKind::InMemory, LogletParams::from("a"));
        writer.write(&mut vec![add_log]).await;
        let logs = stored_logs(&client).await;
        assert_that!(logs.version(), eq(version.next()));
        assert_that!(logs.chain(&LOG_1).unwrap().num_segments(), eq(1));
        assert_that!(writer.pending_trims, empty());

        Ok(())
    }
}
