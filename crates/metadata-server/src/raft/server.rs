// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod member;
mod standby;
mod uninitialized;

use arc_swap::ArcSwapOption;
use futures::never::Never;
use prost::{DecodeError, EncodeError};
use protobuf::ProtobufError;
use raft_proto::eraftpb::Message;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};
use tracing::debug;

use restate_core::network::NetworkServerBuilder;
use restate_core::{Metadata, MetadataWriter, ShutdownError, cancellation_watcher};
use restate_types::Version;
use restate_types::config::Configuration;
use restate_types::errors::{ConversionError, GenericError};
use restate_types::health::HealthStatus;
use restate_types::protobuf::common::MetadataServerStatus;

use crate::grpc::handler::MetadataServerHandler;
use crate::raft::network::{ConnectionManager, MetadataServerNetworkHandler};
use crate::raft::server::member::Member;
use crate::raft::server::standby::Standby;
use crate::raft::server::uninitialized::Uninitialized;
use crate::raft::storage::RocksDbStorage;
use crate::raft::{RaftServerState, network, storage};
use crate::{
    JoinClusterHandle, JoinClusterReceiver, MemberId, MetadataCommandReceiver, MetadataServer,
    MetadataServerSummary, RequestError, RequestReceiver, StatusSender,
};

const RAFT_INITIAL_LOG_TERM: u64 = 1;
const RAFT_INITIAL_LOG_INDEX: u64 = 1;

struct RaftServerComponents {
    connection_manager: Arc<ArcSwapOption<ConnectionManager<Message>>>,
    storage: RocksDbStorage,
    request_rx: RequestReceiver,
    status_tx: StatusSender,
    command_rx: MetadataCommandReceiver,
    join_cluster_rx: JoinClusterReceiver,
    metadata_writer: Option<MetadataWriter>,
}

#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    #[error("failed creating raft node: {0}")]
    Raft(#[from] raft::Error),
    #[error("failed creating raft storage: {0}")]
    Storage(#[from] storage::BuildError),
    #[error("failed initializing the storage: {0}")]
    InitStorage(String),
    #[error("failed bootstrapping conf state: {0}")]
    BootstrapConfState(#[from] storage::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("failed running raft: {0}")]
    Raft(#[from] raft::Error),
    #[error("failed deserializing raft serialized requests: {0}")]
    DecodeRequest(GenericError),
    #[error("failed changing conf: {0}")]
    ConfChange(#[from] ConfChangeError),
    #[error("failed reading/writing from/to storage: {0}")]
    Storage(#[from] storage::Error),
    #[error("failed restoring snapshot: {0}")]
    RestoreSnapshot(#[from] RestoreSnapshotError),
    #[error("failed creating snapshot: {0}")]
    CreateSnapshot(#[from] CreateSnapshotError),
    #[error(transparent)]
    Shutdown(#[from] ShutdownError),
}

#[derive(Debug, thiserror::Error)]
pub enum ConfChangeError {
    #[error("failed applying conf change: {0}")]
    Apply(#[from] raft::Error),
    #[error("failed decoding conf change: {0}")]
    DecodeConfChange(#[from] ProtobufError),
    #[error("failed decoding conf context: {0}")]
    DecodeContext(#[from] DecodeError),
    #[error("failed creating snapshot after conf change: {0}")]
    Snapshot(#[from] CreateSnapshotError),
}

#[derive(Debug, thiserror::Error)]
pub enum RestoreSnapshotError {
    #[error(transparent)]
    Protobuf(#[from] DecodeError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
}

#[derive(Debug, thiserror::Error)]
pub enum CreateSnapshotError {
    #[error("failed applying snapshot: {0}")]
    ApplySnapshot(#[from] storage::Error),
    #[error("failed encoding snapshot: {0}")]
    Encode(#[from] EncodeError),
}

pub struct RaftMetadataServer {
    health_status: Option<HealthStatus<MetadataServerStatus>>,
    inner: Option<RaftMetadataServerState>,
}

impl RaftMetadataServer {
    pub async fn create(
        health_status: HealthStatus<MetadataServerStatus>,
        server_builder: &mut NetworkServerBuilder,
    ) -> Result<Self, BuildError> {
        health_status.update(MetadataServerStatus::StartingUp);

        let (request_tx, request_rx) = mpsc::channel(2);
        let (command_tx, command_rx) = mpsc::channel(2);
        let (provision_tx, provision_rx) = mpsc::channel(1);
        let (join_cluster_tx, join_cluster_rx) = mpsc::channel(1);
        let (status_tx, status_rx) = watch::channel(MetadataServerSummary::default());

        let storage = RocksDbStorage::create().await?;

        // make sure that the storage is initialized with a storage id to be able to detect disk losses
        if let Some(storage_marker) = storage
            .get_marker()
            .map_err(|err| BuildError::InitStorage(err.to_string()))?
        {
            if storage_marker.id() != Configuration::pinned().common.node_name() {
                return Err(BuildError::InitStorage(format!(
                    "metadata-server storage marker was found but it was created by another node. Found node name '{}' while this node name is '{}'",
                    storage_marker.id(),
                    Configuration::pinned().common.node_name()
                )));
            } else {
                debug!(
                    "Found matching metadata-server storage marker in raft-storage, written at '{}'",
                    storage_marker.created_at().to_rfc2822()
                );
            }
        }

        let connection_manager = Arc::default();

        server_builder.register_grpc_service(
            MetadataServerNetworkHandler::new(
                Arc::clone(&connection_manager),
                Some(JoinClusterHandle::new(join_cluster_tx)),
            )
            .into_server(&Configuration::pinned().networking),
            network::FILE_DESCRIPTOR_SET,
        );
        server_builder.register_grpc_service(
            MetadataServerHandler::new(request_tx, provision_tx, status_rx, command_tx)
                .into_server(&Configuration::pinned().networking),
            restate_metadata_server_grpc::grpc::FILE_DESCRIPTOR_SET,
        );

        Ok(Self {
            health_status: Some(health_status),
            inner: Some(RaftMetadataServerState::Uninitialized(Uninitialized::new(
                connection_manager,
                storage,
                request_rx,
                status_tx,
                command_rx,
                join_cluster_rx,
                Some(provision_rx),
            ))),
        })
    }

    pub async fn run(mut self, metadata_writer: MetadataWriter) -> Result<(), Error> {
        let mut shutdown = std::pin::pin!(cancellation_watcher());
        let health_status = self.health_status.take().expect("to be present");

        let result = tokio::select! {
            _ = &mut shutdown => {
                debug!("Shutting down RaftMetadataServer");
                self.shutdown().await
            },
            result = self.run_inner(&health_status, metadata_writer) => {
                result.map(|_| ())
            },
        };

        self.drain_request_channels().await;
        health_status.update(MetadataServerStatus::Unknown);

        result
    }

    /// Answers every request that reached the server's channels with "shut down", on every way
    /// out of [`Self::run`].
    async fn drain_request_channels(&mut self) {
        // None if a state transition failed. Its channels are dropped already.
        let Some(inner) = self.inner.take() else {
            return;
        };

        let mut provision_rx = None;
        let mut components = match inner {
            RaftMetadataServerState::Uninitialized(mut uninitialized) => {
                provision_rx = uninitialized.take_provision_rx();
                uninitialized.into_inner()
            }
            RaftMetadataServerState::Member(member) => member.into_inner(),
            RaftMetadataServerState::Standby(standby) => standby.into_inner(),
        };

        tokio::join!(
            close_and_drain(&mut components.request_rx),
            close_and_drain(&mut components.command_rx),
            close_and_drain(&mut components.join_cluster_rx),
            async {
                if let Some(provision_rx) = provision_rx.as_mut() {
                    close_and_drain(provision_rx).await;
                }
            },
        );
    }

    async fn run_inner(
        &mut self,
        health_status: &HealthStatus<MetadataServerStatus>,
        metadata_writer: MetadataWriter,
    ) -> Result<Never, Error> {
        self.initialize(health_status, metadata_writer).await?;

        loop {
            match self.inner.as_mut().expect("inner state must be set") {
                RaftMetadataServerState::Member(member) => {
                    health_status.update(MetadataServerStatus::Member);
                    member.run().await?;
                    self.become_standby();
                }
                RaftMetadataServerState::Standby(standby) => {
                    health_status.update(MetadataServerStatus::Standby);
                    let (my_member_id, min_expected_nodes_config_version) = standby.run().await?;
                    self.become_member(my_member_id, min_expected_nodes_config_version)?;
                }
                RaftMetadataServerState::Uninitialized(_uninitialized) => {
                    panic!("Raft metadata server is uninitialized");
                }
            }
        }
    }

    async fn shutdown(&mut self) -> Result<(), Error> {
        self.inner
            .as_mut()
            .expect("inner state must be set")
            .shutdown()
            .await
    }

    async fn initialize(
        &mut self,
        health_status: &HealthStatus<MetadataServerStatus>,
        metadata_writer: MetadataWriter,
    ) -> Result<(), Error> {
        let RaftMetadataServerState::Uninitialized(uninitialized) =
            self.inner.as_mut().expect("inner state should be set")
        else {
            panic!("Raft metadata server should have been uninitialized");
        };

        let initial_state = uninitialized
            .initialize(health_status, metadata_writer)
            .await?;

        if let RaftServerState::Member {
            my_member_id,
            min_expected_nodes_config_version,
        } = initial_state
        {
            self.become_member(
                my_member_id,
                min_expected_nodes_config_version
                    .unwrap_or(Version::MIN)
                    .max(Metadata::with_current(|m| m.nodes_config_version())),
            )?;
        } else {
            self.become_standby();
        }

        Ok(())
    }

    fn become_standby(&mut self) {
        self.inner = Some(RaftMetadataServerState::Standby(
            match self.inner.take().expect("inner state must be set") {
                RaftMetadataServerState::Uninitialized(uninitialized) => {
                    Standby::from(uninitialized)
                }
                RaftMetadataServerState::Member(member) => Standby::from(member),
                RaftMetadataServerState::Standby(standby) => standby,
            },
        ));
    }

    fn become_member(
        &mut self,
        my_member_id: MemberId,
        min_expected_nodes_config_version: Version,
    ) -> Result<(), Error> {
        self.inner = Some(RaftMetadataServerState::Member(
            match self.inner.take().expect("inner state must be set") {
                RaftMetadataServerState::Uninitialized(uninitialized) => {
                    Member::try_from_uninitialized(
                        my_member_id,
                        min_expected_nodes_config_version,
                        uninitialized,
                    )?
                }
                RaftMetadataServerState::Member(member) => member,
                RaftMetadataServerState::Standby(standby) => Member::try_from_standby(
                    my_member_id,
                    min_expected_nodes_config_version,
                    standby,
                )?,
            },
        ));

        Ok(())
    }
}

/// Closes the channel and drops every request in it, which drops the request's response sender
/// and tells its caller that the metadata server is shut down.
///
/// Dropping the receiver is not enough: it drops only the requests queued at that moment. A
/// sender that reserved a slot before then still enqueues its request afterwards, and the request
/// stays in the channel, unanswered, for as long as any sender is alive. `recv` returns `None`
/// only after those reserved slots are used or released.
async fn close_and_drain<T>(rx: &mut mpsc::Receiver<T>) {
    rx.close();
    while rx.recv().await.is_some() {}
}

#[allow(clippy::large_enum_variant)]
enum RaftMetadataServerState {
    Uninitialized(Uninitialized),
    Member(Member),
    Standby(Standby),
}

impl RaftMetadataServerState {
    async fn shutdown(&mut self) -> Result<(), Error> {
        match self {
            RaftMetadataServerState::Uninitialized(_) => {
                // nothing to do since we are uninitialized
            }
            RaftMetadataServerState::Member(member) => member.shutdown().await?,
            RaftMetadataServerState::Standby(_) => {
                // nothing to do since we are in standby mode
            }
        }

        Ok(())
    }
}

#[async_trait::async_trait]
impl MetadataServer for RaftMetadataServer {
    async fn run(self, metadata_writer: MetadataWriter) -> anyhow::Result<()> {
        self.run(metadata_writer).await.map_err(Into::into)
    }
}

impl From<raft::Error> for RequestError {
    fn from(value: raft::Error) -> Self {
        match value {
            err @ raft::Error::ProposalDropped => RequestError::Unavailable(err.into(), None),
            err => RequestError::Internal(err.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::{mpsc, oneshot};

    use super::close_and_drain;

    #[restate_core::test]
    async fn drained_channel_answers_requests_sent_on_reserved_slots() {
        let (request_tx, mut request_rx) = mpsc::channel::<oneshot::Sender<()>>(2);
        let (queued_tx, queued_rx) = oneshot::channel();
        request_tx.send(queued_tx).await.unwrap();
        // A handler that took a slot but has not enqueued its request yet.
        let reserved = request_tx.reserve().await.unwrap();

        let drain = tokio::spawn(async move { close_and_drain(&mut request_rx).await });
        // Requests sent after the close are rejected.
        while !request_tx.is_closed() {
            tokio::task::yield_now().await;
        }
        let (late_tx, _late_rx) = oneshot::channel();
        assert!(request_tx.send(late_tx).await.is_err());

        // The drain waits for the reserved slot and drops the request sent on it.
        let (reserved_tx, reserved_rx) = oneshot::channel();
        reserved.send(reserved_tx);
        tokio::time::timeout(Duration::from_secs(10), drain)
            .await
            .expect("the drain finishes once the reserved slot is used")
            .unwrap();

        assert!(queued_rx.await.is_err());
        let reserved = tokio::time::timeout(Duration::from_secs(10), reserved_rx).await;
        assert!(
            reserved
                .expect("the request sent on the reserved slot is answered")
                .is_err()
        );
        // The handler still holds its sender, as the gRPC handler does while the server runs.
        drop(request_tx);
    }
}
