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

use tokio::sync::{mpsc, oneshot};
use tracing::{debug, trace};

use restate_core::{MetadataWriter, TaskCenter, TaskHandle, TaskKind, cancellation_token};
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

#[derive(Debug)]
pub(super) struct LogChainCommand {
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
        let cmd = Self {
            log_id,
            op: ChainOp::AddLog {
                provider,
                params,
                response: OpOutput {
                    tx,
                    staged_result: None,
                },
            },
        };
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
        let cmd = Self {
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
        };
        (rx, cmd)
    }

    pub fn seal_chain(
        log_id: LogId,
        last_segment_index: SegmentIndex,
        tail_lsn: Lsn,
        metadata: SealMetadata,
    ) -> (oneshot::Receiver<Result<Lsn, Error>>, Self) {
        let (tx, rx) = oneshot::channel();
        let cmd = Self {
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
        };
        (rx, cmd)
    }

    pub fn trim_prefix(log_id: LogId, trim_point: Lsn) -> Self {
        Self {
            log_id,
            op: ChainOp::TrimPrefix { trim_point },
        }
    }

    fn fail(self, err: Error) {
        match self.op {
            ChainOp::Extend { response, .. } => response.fail(err),
            ChainOp::SealChain { response, .. } => response.fail(err),
            ChainOp::AddLog { response, .. } => response.fail(err),
            ChainOp::TrimPrefix { .. } => { /* do nothing */ }
        }
    }

    fn complete(self) {
        match self.op {
            ChainOp::Extend { response, .. } => response.complete(),
            ChainOp::SealChain { response, .. } => response.complete(),
            ChainOp::AddLog { response, .. } => response.complete(),
            ChainOp::TrimPrefix { trim_point } => {
                debug!(
                    "Log {} chain has been trimmed to trim-point {}",
                    self.log_id, trim_point,
                );
            }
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
    TrimPrefix {
        trim_point: Lsn,
    },
}

/// Why a batch wrote no new [`Logs`].
#[derive(Debug)]
enum NoWrite {
    /// The batch held only trims, and none changed a chain of this version of the logs.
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
pub struct LogChainWriter {
    metadata_writer: MetadataWriter,
    rx: mpsc::UnboundedReceiver<LogChainCommand>,
}

impl LogChainWriter {
    pub fn start(
        metadata_writer: MetadataWriter,
    ) -> anyhow::Result<(mpsc::UnboundedSender<LogChainCommand>, TaskHandle<()>)> {
        let (tx, rx) = mpsc::unbounded_channel();

        let writer = Self {
            metadata_writer,
            rx,
        };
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

        // await the first log chain command
        loop {
            let received = self.rx.recv_many(&mut buffer, MAX_BATCH_SIZE).await;

            if received == 0 {
                break;
            }

            // batch-apply all collected log chain commands
            match self.write_batch(&mut buffer).await {
                Ok(()) => {
                    for cmd in buffer.drain(..) {
                        cmd.complete();
                    }
                }
                Err(err) => {
                    for cmd in buffer.drain(..) {
                        cmd.fail(err.clone());
                    }
                }
            }
        }
    }

    /// Applies `batch` to the logs and writes the result to the metadata store.
    async fn write_batch(&self, batch: &mut [LogChainCommand]) -> Result<(), Error> {
        let mut always_write = false;
        loop {
            match self
                .metadata_writer
                .global_metadata()
                .read_modify_write(|logs: Option<Arc<Logs>>| {
                    Self::apply_batch(logs, batch, always_write)
                })
                .await
                .map_err(ReadModifyWriteError::transpose)
            {
                Ok(_) => return Ok(()),
                Err(NoWrite::Failed(err)) => return Err(err),
                Err(NoWrite::Unchanged(seen)) => {
                    // The batch changed nothing in this node's view of the logs, which
                    // can lag the store. Skip the write only if the store holds the
                    // version we saw. Otherwise write as usual: the conditional write
                    // catches up with the store and applies the batch to its version.
                    let stored = self
                        .metadata_writer
                        .raw_metadata_store_client()
                        .get_version(BIFROST_CONFIG_KEY.clone())
                        .await;
                    if matches!(stored, Ok(Some(version)) if version == seen) {
                        return Ok(());
                    }
                    always_write = true;
                }
            }
        }
    }

    /// Applies `batch` to `logs`.
    ///
    /// A batch of trims that changes no chain returns [`NoWrite::Unchanged`], unless
    /// `always_write` is set. Any other batch writes even if it changes nothing: the
    /// write only succeeds against the latest version, and that confirms replies
    /// such as "already sealed" weren't read from a stale view.
    fn apply_batch(
        logs: Option<Arc<Logs>>,
        batch: &mut [LogChainCommand],
        always_write: bool,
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
                ChainOp::TrimPrefix { trim_point } => {
                    // ignores the error if the log is unknown.
                    let _ = Self::trim_prefix(&mut builder, cmd.log_id, trim_point);
                }
            }
        }

        let awaits_reply = batch
            .iter()
            .any(|cmd| !matches!(cmd.op, ChainOp::TrimPrefix { .. }));
        if always_write || awaits_reply {
            Ok(builder.build())
        } else {
            builder.build_if_modified().ok_or(NoWrite::Unchanged(seen))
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

    use restate_core::{MetadataKind, TestCoreEnvBuilder};
    use restate_metadata_store::MetadataStoreClient;
    use restate_types::metadata::Precondition;

    // One of the logs the test environment creates, with a single segment at LSN 1.
    const LOG_ID: LogId = LogId::new(1);

    async fn stored_logs(client: &MetadataStoreClient) -> Logs {
        client
            .get::<Logs>(BIFROST_CONFIG_KEY.clone())
            .await
            .unwrap()
            .unwrap()
    }

    /// A batch of trims writes only if it changes a chain in the stored logs, even
    /// when this node's view of the logs lags the store. A batch with a command
    /// that awaits a reply always writes.
    #[restate_core::test]
    async fn trim_batches_write_only_changes() -> googletest::Result<()> {
        let env = TestCoreEnvBuilder::with_incoming_only_connector()
            .build()
            .await;
        let client = env.metadata_store_client.clone();
        let (_tx, rx) = mpsc::unbounded_channel();
        let writer = LogChainWriter {
            metadata_writer: env.metadata_writer,
            rx,
        };

        // Another node extends the chain at LSN 10. This node hasn't seen it yet.
        let logs = stored_logs(&client).await;
        env.metadata
            .wait_for_version(MetadataKind::Logs, logs.version())
            .await?;
        let mut builder = logs.clone().try_into_builder()?;
        builder.chain(LOG_ID).unwrap().append_segment(
            Lsn::new(10),
            ProviderKind::InMemory,
            LogletParams::from("b"),
        )?;
        client
            .put(
                BIFROST_CONFIG_KEY.clone(),
                &builder.build(),
                Precondition::MatchesVersion(logs.version()),
            )
            .await?;
        assert_that!(env.metadata.logs_version(), eq(logs.version()));

        // Trimming to 9 changes nothing in this node's view, but drops the first
        // segment of the stored chain.
        writer
            .write_batch(&mut [LogChainCommand::trim_prefix(LOG_ID, Lsn::new(9))])
            .await?;
        let logs = stored_logs(&client).await;
        assert_that!(logs.chain(&LOG_ID).unwrap().num_segments(), eq(1));

        // The same trim against an up-to-date view changes nothing and writes nothing.
        assert_that!(env.metadata.logs_version(), eq(logs.version()));
        writer
            .write_batch(&mut [LogChainCommand::trim_prefix(LOG_ID, Lsn::new(9))])
            .await?;
        assert_that!(stored_logs(&client).await.version(), eq(logs.version()));

        // Adding a log that exists changes nothing but awaits a reply, so it writes.
        let (_reply, add_log) =
            LogChainCommand::add_log(LOG_ID, ProviderKind::InMemory, LogletParams::from("a"));
        writer
            .write_batch(&mut [LogChainCommand::trim_prefix(LOG_ID, Lsn::new(9)), add_log])
            .await?;
        assert_that!(
            stored_logs(&client).await.version(),
            eq(logs.version().next())
        );

        Ok(())
    }
}
