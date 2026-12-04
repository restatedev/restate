// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod failure_detector;
mod init;
mod introspection;
mod metric_definitions;
mod network_server;
mod roles;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use enumset::EnumSet;
use prost_dto::IntoProst;
use tracing::{debug, info, trace, warn};

use codederror::CodedError;
use restate_bifrost::BifrostService;
use restate_core::network::{
    GrpcConnector, MessageRouterBuilder, NetworkServerBuilder, Networking, Swimlane,
};
use restate_core::partitions::PartitionRouting;
use restate_core::{Metadata, MetadataKind, MetadataWriter, TaskKind, migrate_metadata};
use restate_core::{MetadataBuilder, MetadataManager, TaskCenter, spawn_metadata_manager};
use restate_distributed_datafusion as distributed_datafusion;
use restate_futures_util::overdue::OverdueLoggingExt;
use restate_ingestion_client::{IngestionClient, SessionOptions};
use restate_log_server::LogServerService;
use restate_storage_query_datafusion::bifrost_read_stream::BifrostReadStreamsTable;
use restate_storage_query_datafusion::config::ConfigTable;
use restate_storage_query_datafusion::context::{
    DataFusionQueryEngine, SelectPartitionsFromMetadata,
};
use restate_storage_query_datafusion::loglet_worker::LogletWorkersTable;
use restate_storage_query_datafusion::remote_query_scanner_client::create_remote_scanner_service;
use restate_storage_query_datafusion::remote_query_scanner_manager::{
    RemoteScannerManager, create_partition_locator,
};
use restate_storage_query_datafusion::remote_query_scanner_server::RemoteQueryScannerServer;
use restate_storage_query_datafusion::{DataFusionEnv, MetadataTables, UserTables};

use restate_metadata_server::{
    BoxedMetadataServer, MetadataServer, MetadataStoreClient, ReadModifyWriteError,
};
use restate_metadata_store::{ReadWriteError, WriteError, retry_on_retryable_error};
use restate_partition_store::PartitionStoreManager;
use restate_partition_store::snapshots::RestorePlan;
use restate_service_client::initialize_gcp_federation_config;
use restate_tracing_instrumentation::prometheus_metrics::Prometheus;
use restate_types::cluster_marker::{ClusterMarker, ClusterValidationError};
use restate_types::config::{CommonOptions, Configuration};
use restate_types::errors::IntoMaybeRetryable;
use restate_types::health::NodeStatus;
use restate_types::live::Live;
use restate_types::live::LiveLoadExt;
use restate_types::logs::metadata::{Logs, LogsConfiguration, ProviderConfiguration, ProviderKind};
use restate_types::logs::{self, RecordCache};
use restate_types::metadata::{GlobalMetadata, Precondition};
use restate_types::net::listener::AddressBook;
use restate_types::nodes_config::{
    ClusterFeature, ClusterFingerprint, NodeConfig, NodesConfiguration, Role,
};
use restate_types::partition_table::{PartitionReplication, PartitionTable, PartitionTableBuilder};
use restate_types::partitions::state::PartitionReplicaSetStates;
use restate_types::protobuf::common::{
    AdminStatus, IngressStatus, LogServerStatus, NodeRpcStatus, WorkerStatus,
};
use restate_types::{GenerationalNodeId, RestateVersion, Version, Versioned};

use self::failure_detector::FailureDetector;
use crate::init::NodeInit;
use crate::network_server::NetworkServer;
use crate::roles::{AdminRole, IngressRole, WorkerRole};

#[derive(Debug, thiserror::Error, CodedError)]
pub enum Error {
    #[error("node failed to start due to failed safety check: {0}")]
    #[code(unknown)]
    SafetyCheck(String),
    #[error(
        "missing nodes configuration; can only create it if '--allow-bootstrap true' is specified"
    )]
    #[code(unknown)]
    MissingNodesConfiguration,
    #[error("detected concurrent node registration for node '{0}'; stepping down")]
    #[code(unknown)]
    ConcurrentNodeRegistration(String),
    #[error("could not read/write from/to metadata store: {0}")]
    #[code(unknown)]
    MetadataStore(#[from] ReadWriteError),
}

#[derive(Debug, thiserror::Error, CodedError)]
pub enum BuildError {
    #[error("Invalid configuration: {0}")]
    #[code(unknown)]
    InvalidConfiguration(anyhow::Error),

    #[error("building partition-store-manager failed: {0}")]
    #[code(unknown)]
    PartitionStoreManager(#[from] restate_partition_store::BuildError),

    #[error("building query engine failed: {0}")]
    #[code(unknown)]
    QueryEngine(#[from] restate_storage_query_datafusion::BuildError),

    #[error("building distributed query engine failed: {0}")]
    #[code(unknown)]
    DistributedQueryEngine(#[from] distributed_datafusion::BuildError),

    #[error("building worker failed: {0}")]
    Worker(
        #[from]
        #[code]
        roles::WorkerRoleBuildError,
    ),
    #[error("building cluster controller failed: {0}")]
    ClusterController(
        #[from]
        #[code]
        roles::AdminRoleBuildError,
    ),
    #[error("building log-server failed: {0}")]
    LogServer(
        #[from]
        #[code]
        restate_log_server::LogServerBuildError,
    ),
    #[error("node neither runs cluster controller nor its address has been configured")]
    #[code(unknown)]
    UnknownClusterController,
    #[error("cluster bootstrap failed: {0}")]
    #[code(unknown)]
    Bootstrap(String),
    #[error("failed validating and updating cluster marker: {0}")]
    #[code(unknown)]
    ClusterValidation(#[from] ClusterValidationError),

    #[error("failed to initialize metadata store client: {0}")]
    #[code(unknown)]
    MetadataStoreClient(anyhow::Error),

    #[error("building metadata store failed: {0}")]
    #[code(unknown)]
    MetadataStore(#[from] anyhow::Error),

    #[error("invalid GCP federation configuration: {0}")]
    #[code(unknown)]
    GcpFederationConfig(String),
}

pub struct Node {
    server_builder: NetworkServerBuilder,
    updateable_config: Live<Configuration>,
    metadata_manager: MetadataManager,
    bifrost: BifrostService,
    metadata_server_role: Option<BoxedMetadataServer>,
    failure_detector: FailureDetector<Networking<GrpcConnector>>,
    admin_role: Option<AdminRole<GrpcConnector>>,
    worker_role: Option<WorkerRole<GrpcConnector>>,
    ingress_role: Option<IngressRole<GrpcConnector>>,
    log_server: Option<LogServerService>,
    datafusion_remote_scanner: RemoteQueryScannerServer,
    distributed_query_server: Option<distributed_datafusion::distributed::DistributedQueryServer>,
    networking: Networking<GrpcConnector>,
    is_provisioned: bool,
    prometheus: Prometheus,
    address_book: AddressBook,
}

impl Node {
    pub async fn create(
        updateable_config: Live<Configuration>,
        prometheus: Prometheus,
        mut address_book: AddressBook,
    ) -> Result<Self, BuildError> {
        metric_definitions::describe_metrics();
        let mut server_builder = NetworkServerBuilder::new(&mut address_book);
        let config = updateable_config.pinned();

        initialize_gcp_federation_config(
            config.worker.invoker.service_client.gcp_federation.clone(),
        )
        .map_err(BuildError::GcpFederationConfig)?;

        let metadata_builder = MetadataBuilder::default();
        let metadata = metadata_builder.to_metadata();
        // We need to se the global metadata as soon as possible since the metadata store client's
        // auto update functionality won't be started if the global metadata is not set.
        let is_set = TaskCenter::try_set_global_metadata(metadata.clone());
        let tc = TaskCenter::current();
        debug_assert!(is_set, "Global metadata was already set");

        let marker = ClusterMarker::validate_or_create(
            config.common.cluster_name(),
            config.worker.use_multi_db_layout,
        )?;

        let is_provisioned = marker.provisioned();

        // If MetadataServerKind::Local and Role::MetadataServer are configured,
        // we use an in-memory client, ignoring the rest of the client config.
        // Client kind defaults to MetadataClientKind::Replicated, so we turn a
        // blind eye to that, but reject other values (etcd, object-store) to
        // avoid confusion. This disparity will disappear once we remove the
        // local metadata server as an option.
        if !matches!(
            &config.common.metadata_client.kind,
            restate_types::config::MetadataClientKind::Replicated { .. }
        ) && config.has_role(Role::MetadataServer)
        {
            return Err(BuildError::InvalidConfiguration(anyhow::anyhow!(
                "Detected possible misconfiguration. This node runs a metadata \
                server but is configured to use the \"{}\" metadata client. If you \
                don't want to run a metadata server, remove the metadata-server role. If you \
                would like to use the Restate metadata store, then set \
                metadata-client.type = \"replicated\" or leave it unset",
                config.common.metadata_client.kind,
            )));
        };

        // Initialize fabric TLS if configured. This must happen before any
        // channel to a fabric peer is created (including the metadata-store
        // client below, which eagerly builds its initial channels): channels
        // pick up the identity/verifier via the process-wide client config.
        let tls_server_config = config
            .common
            .fabric_tls()
            .map(|tls_opts| {
                use restate_core::network::tls::{
                    TlsClientConfig, TlsServerConfig, spawn_reloader,
                };
                tls_opts.validate()?;
                tls_opts.validate_advertised_address(
                    &config.common.advertised_address(&address_book),
                )?;
                let server_config = TlsServerConfig::new(tls_opts)?;
                let client_config = TlsClientConfig::from_fabric_options(tls_opts)?;
                spawn_reloader(
                    tls_opts.clone(),
                    &server_config,
                    &client_config,
                    *tls_opts.refresh_interval,
                )?;
                // register process-wide so channels created via create_tonic_channel
                // (metadata-store, raft, control) can dial https:// fabric peers
                assert!(client_config.set_global());
                Ok(server_config)
            })
            .transpose()
            .map_err(BuildError::InvalidConfiguration)?;
        server_builder.set_tls(tls_server_config);

        let (metadata_store_role, metadata_store_client) = if config.has_role(Role::MetadataServer)
        {
            restate_metadata_server::create_metadata_server_and_client(
                updateable_config.clone(),
                tc.health().metadata_server_status(),
                &mut server_builder,
                &address_book,
            )
            .await
            .map(|(server, client)| (Some(server), client))?
        } else {
            let metadata_store_client =
                restate_metadata_providers::create_client(config.common.metadata_client.clone())
                    .await
                    .map_err(BuildError::MetadataStoreClient)?;
            (None, metadata_store_client)
        };

        let mut metadata_manager =
            MetadataManager::new(metadata_builder, metadata_store_client.clone());
        let default_pool = TaskCenter::with_current(|tc| {
            tc.memory_controller().create_pool("fabric-default", || {
                Configuration::pinned().networking.fabric_memory_limit()
            })
        });
        let mut router_builder = MessageRouterBuilder::with_default_pool(default_pool);

        let networking = Networking::with_grpc_connector();
        metadata_manager.register_in_message_router(&mut router_builder);
        let replica_set_states = PartitionReplicaSetStates::default();

        let record_cache = RecordCache::new(
            Configuration::pinned()
                .bifrost
                .record_cache_memory_size
                .as_usize(),
        );

        // Setup Bifrost replicated-loglet
        let replicated_loglet_factory = restate_bifrost::providers::replicated_loglet::Factory::new(
            networking.clone(),
            record_cache.clone(),
            &mut router_builder,
        );

        let bifrost_svc = BifrostService::new(metadata_manager.writer());

        let bifrost_svc = bifrost_svc.enable_local_loglet(
            updateable_config
                .clone()
                .map(|config| &config.bifrost.local)
                .boxed(),
        );

        let bifrost_svc = bifrost_svc.with_factory(replicated_loglet_factory);

        #[cfg(feature = "memory-loglet")]
        let bifrost_svc = bifrost_svc.enable_in_memory_loglet();

        let bifrost = bifrost_svc.handle();

        let partition_store_manager =
            PartitionStoreManager::create(marker.uses_multi_db_layout()).await?;

        let log_server = if config.has_role(Role::LogServer) {
            Some(
                LogServerService::create(
                    tc.health().log_server_status(),
                    updateable_config.clone(),
                    metadata.clone(),
                    &mut router_builder,
                    &mut server_builder,
                )
                .await?,
            )
        } else {
            None
        };

        // initialize the ingestion client.
        let ingestion_client = IngestionClient::new(
            networking.clone(),
            Metadata::with_current(|m| m.updateable_partition_table()),
            PartitionRouting::new(replica_set_states.clone(), TaskCenter::current()),
            config
                .ingress
                .ingestion
                .inflight_memory_budget
                .as_non_zero_usize(),
            SessionOptions::builder()
                .batch_size(
                    config
                        .ingress
                        .ingestion
                        .request_batch_size
                        .as_non_zero_usize(),
                )
                .record_size_limit(config.ingress.request_size_limit())
                .connection_retry_policy(config.ingress.ingestion.connection_retry_policy.clone())
                .swimlane(Swimlane::IngressData)
                .build()
                .expect("Ingestion session options to build"),
        );

        let datafusion_env = DataFusionEnv::from_options(&config.admin.query_engine)
            .map_err(restate_storage_query_datafusion::BuildError::from)?;

        // Create a node-level RemoteScannerManager shared across all roles.
        // The partition locator routes partition-scoped scan RPCs to the right
        // node, and the RemoteQueryScannerServer below serves scan RPCs for
        // all registered scanners regardless of role.
        let remote_scanner_manager = RemoteScannerManager::new(
            create_remote_scanner_service(networking.clone()),
            create_partition_locator(
                PartitionRouting::new(replica_set_states.clone(), TaskCenter::current()),
                metadata.clone(),
            ),
            metadata.clone(),
        );

        let worker_role = if config.has_role(Role::Worker) {
            Some(
                WorkerRole::create(
                    tc.health().worker_status(),
                    replica_set_states.clone(),
                    &mut router_builder,
                    partition_store_manager.clone(),
                    networking.clone(),
                    bifrost_svc.handle(),
                    ingestion_client.clone(),
                    metadata_manager.writer(),
                    &remote_scanner_manager,
                )
                .await?,
            )
        } else {
            None
        };

        // Register loglet_workers local scanner if the log-server role is present.
        if let Some(log_server) = &log_server {
            let local_scanner = introspection::loglet_workers::create_local_scanner(
                log_server.state_map().clone(),
                log_server.active_worker_map().clone(),
                metadata.clone(),
            );
            remote_scanner_manager.register_node_scanner::<LogletWorkersTable>(local_scanner);
        }

        // Register bifrost_read_streams scanner — available on every node since
        // any node with bifrost can have active read streams.
        {
            let local_scanner = introspection::bifrost_read_streams::create_local_scanner(
                bifrost.read_stream_registry().clone(),
                metadata.clone(),
            );
            remote_scanner_manager.register_node_scanner::<BifrostReadStreamsTable>(local_scanner);
        }

        // Register config scanner on every node; SQL visibility is decided per session.
        {
            let local_scanner = restate_storage_query_datafusion::config::create_scanner(
                metadata.clone(),
                Configuration::live(),
            );
            remote_scanner_manager.register_node_scanner::<ConfigTable>(local_scanner);
        }

        let datafusion_remote_scanner = RemoteQueryScannerServer::new(
            datafusion_env.clone(),
            remote_scanner_manager.clone(),
            &mut router_builder,
        );

        let distributed_query = if config.common.experimental.is_query_engine_v2_enabled() {
            let env =
                distributed_datafusion::DataFusionEnv::from_options(&config.admin.query_engine)
                    .map_err(distributed_datafusion::BuildError::from)?
                    .with_distributed_execution(networking.clone());
            let remote =
                distributed_datafusion::remote_query_scanner_client::create_remote_scanner_service(
                    networking.clone(),
                );
            let locator =
                distributed_datafusion::remote_query_scanner_manager::create_partition_locator(
                    PartitionRouting::new(replica_set_states.clone(), TaskCenter::current()),
                    metadata.clone(),
                );
            let scanners =
                distributed_datafusion::remote_query_scanner_manager::RemoteScannerManager::new(
                    remote,
                    locator,
                    metadata.clone(),
                );
            if let Some(worker) = &worker_role {
                distributed_datafusion::local_scanners::register_partition_scanners(
                    Arc::clone(&partition_store_manager),
                    &scanners,
                );
                distributed_datafusion::local_scanners::register_live_scanners(
                    worker.partition_processor_manager_handle().query_access(),
                    &scanners,
                );
            }
            Some((env, scanners))
        } else {
            None
        };
        let distributed_query_server = distributed_query.as_ref().map(|(env, scanners)| {
            distributed_datafusion::distributed::DistributedQueryServer::new(
                env.clone(),
                scanners.clone(),
                &mut router_builder,
            )
        });

        let ingress_role = if config.has_role(Role::HttpIngress) {
            Some(IngressRole::create(
                updateable_config
                    .clone()
                    .map(|config| &config.ingress)
                    .boxed(),
                ingestion_client.clone(),
                &mut address_book,
                tc.health().ingress_status(),
                networking.clone(),
                metadata.updateable_schema(),
                metadata.updateable_partition_table(),
                PartitionRouting::new(replica_set_states.clone(), tc.clone()),
            ))
        } else {
            None
        };

        let admin_role = if config.has_role(Role::Admin) {
            // get the processor manager which should be used to access partition stores, processor
            // states, and other things.
            let processor_manager = worker_role
                .as_ref()
                .map(|worker_role| worker_role.partition_processor_manager_handle());
            let local_rule_book_observer =
                processor_manager.as_ref().map(|pm| pm.rule_book_observer());

            let query_engine = DataFusionQueryEngine::with_user_tables(
                datafusion_env.clone(),
                config.admin.query_engine.rate_limiting.as_ref(),
                UserTables::new(SelectPartitionsFromMetadata, remote_scanner_manager)
                    .with_metadata(MetadataTables::new(
                        metadata.updateable_schema(),
                        metadata_store_client.clone(),
                        local_rule_book_observer.clone(),
                    )),
            )
            .await?;

            let distributed_query_engine = if let Some((env, scanners)) = distributed_query {
                Some(
                    distributed_datafusion::context::DataFusionQueryEngine::with_user_tables(
                        env,
                        config.admin.query_engine.rate_limiting.as_ref(),
                        distributed_datafusion::UserTables::new(
                            distributed_datafusion::context::SelectPartitionsFromMetadata,
                            scanners,
                        )
                        .with_metadata(
                            distributed_datafusion::MetadataTables::new(
                                metadata.updateable_schema(),
                                metadata_store_client.clone(),
                                local_rule_book_observer.clone(),
                            ),
                        ),
                    )
                    .await?,
                )
            } else {
                None
            };

            Some(
                AdminRole::create(
                    tc.health().admin_status(),
                    bifrost.clone(),
                    ingestion_client,
                    updateable_config.clone(),
                    PartitionRouting::new(replica_set_states.clone(), tc),
                    metadata.updateable_partition_table(),
                    replica_set_states.clone(),
                    networking.clone(),
                    metadata,
                    metadata_manager.writer(),
                    &mut server_builder,
                    &mut address_book,
                    query_engine,
                    distributed_query_engine,
                    datafusion_env,
                    local_rule_book_observer,
                )
                .await?,
            )
        } else {
            None
        };

        let failure_detector = FailureDetector::new(
            &updateable_config.pinned().common.gossip,
            networking.clone(),
            &mut router_builder,
            replica_set_states,
            worker_role
                .as_ref()
                .map(|role| role.partition_processor_manager_handle()),
        );

        // Ensures that message router is updated after all services have registered themselves in
        // the builder.
        let message_router = router_builder.build();
        networking
            .connection_manager()
            .set_message_router(message_router);

        Ok(Node {
            updateable_config,
            metadata_manager,
            bifrost: bifrost_svc,
            metadata_server_role: metadata_store_role,
            failure_detector,
            admin_role,
            ingress_role,
            worker_role,
            log_server,
            datafusion_remote_scanner,
            distributed_query_server,
            server_builder,
            networking,
            is_provisioned,
            prometheus,
            address_book,
        })
    }

    pub async fn start(self) -> Result<(), anyhow::Error> {
        assert!(TaskCenter::try_set_address_book(self.address_book));
        let config = self.updateable_config.pinned();

        let metadata_writer = self.metadata_manager.writer();
        let metadata = Metadata::current();

        // Start metadata manager
        spawn_metadata_manager(self.metadata_manager)?;

        // spawn the node rpc server first to enable connecting to the metadata store
        TaskCenter::spawn(TaskKind::NodeRpcServer, "node-rpc-server", {
            let connection_manager = self.networking.connection_manager().clone();
            let metadata_writer = metadata_writer.clone();
            async move {
                NetworkServer::run(
                    connection_manager,
                    self.server_builder,
                    metadata_writer,
                    self.prometheus,
                )
                .await?;
                Ok(())
            }
        })?;

        // wait until the node rpc server is up and running before continuing
        let node_rpc_status = TaskCenter::with_current(|tc| tc.health().node_rpc_status());
        node_rpc_status.wait_for_value(NodeRpcStatus::Ready).await;

        if let Some(metadata_server) = self.metadata_server_role {
            TaskCenter::spawn(
                TaskKind::MetadataServer,
                "metadata-server",
                metadata_server.run(metadata_writer.clone()),
            )?;
        }

        if config.common.auto_provision {
            if self.is_provisioned {
                debug!(
                    "No need to auto-provision cluster '{}' because it has been provisioned before",
                    config.common.cluster_name()
                );
            } else {
                TaskCenter::spawn(TaskKind::SystemBoot, "auto-provision-cluster", {
                    let cluster_configuration = ClusterConfiguration::from_configuration(&config);
                    let metadata_writer = metadata_writer.clone();
                    let common_opts = config.common.clone();

                    async move {
                        let response = provision_cluster_metadata(
                            &metadata_writer,
                            &common_opts,
                            &cluster_configuration,
                            ClusterFeature::default_features(),
                            None,
                        )
                        .await;

                        match response {
                            Ok(provisioned) => {
                                if provisioned {
                                    info!(
                                        "Cluster '{}' has been automatically provisioned",
                                        common_opts.cluster_name()
                                    );
                                } else {
                                    debug!("The cluster is already provisioned");
                                }
                            }
                            Err(err) => {
                                warn!(
                                    %err,
                                    "Failed to auto provision the cluster. In order to continue you have to provision the cluster manually"
                                );
                            }
                        }

                        Ok(())
                    }
                })?;
            }
        }

        let initialization_timeout = config.common.initialization_timeout.into();

        let my_node_config = tokio::time::timeout(
            initialization_timeout,
            NodeInit::new(
                &metadata_writer,
                self.is_provisioned,
            )
            .init(),
        )
        .await
            .context("Giving up trying to initialize the node. Make sure that it can reach the metadata store and don't forget to provision the cluster on a fresh start")?
            .context("Failed initializing the node")?;

        if metadata
            .nodes_config_ref()
            .features()
            .contains(ClusterFeature::ControlledIdempotentSharding)
        {
            restate_types::identifiers::enable_controlled_idempotent_sharding();
        } else {
            debug!("Feature `controlled-idempotent-sharding` is disabled");
        }

        self.failure_detector
            .start(self.updateable_config.clone().map(|c| &c.common.gossip))?;

        // Wait for initial metadata sync.
        //
        // Note that the sync can happen via adhoc peer-to-peer connection since failure
        // detector/gossip service has been started as well.
        let initial_fetch_dur = Duration::from_secs(15);
        let (logs_version, partition_table_version) = match futures::future::join(
            metadata.wait_for_version(MetadataKind::Logs, Version::MIN),
            metadata.wait_for_version(MetadataKind::PartitionTable, Version::MIN),
        )
        .log_slow_after(
            initial_fetch_dur,
            tracing::Level::INFO,
            "Initial fetch of global metadata",
        )
        .with_overdue(initial_fetch_dur * 2, tracing::Level::WARN)
        .await
        {
            (Ok(logs_version), Ok(partition_table_version)) => {
                (logs_version, partition_table_version)
            }
            _ => {
                anyhow::bail!(
                    "Failed to fetch the latest metadata when initializing the node, maybe server is shutting down"
                );
            }
        };

        // Bifrost expects metadata to be in sync, which it is by this point.
        self.bifrost.start().await?;

        let nodes_config = metadata.nodes_config_ref();
        info!(
            node_name = %my_node_config.name,
            roles = %my_node_config.roles,
            address = %my_node_config.address,
            location = %my_node_config.location,
            nodes_config_version = %metadata.nodes_config_version(),
            cluster_name = %nodes_config.cluster_name(),
            cluster_fingerprint = ?nodes_config.cluster_fingerprint(),
            %partition_table_version,
            %logs_version,
            "My Node ID is {}", my_node_config.current_generation,
        );

        let my_node_id = metadata.my_node_id();
        debug_assert!(nodes_config.find_node_by_id(my_node_id).is_ok());

        migrate_logs_configuration_to_replicated_if_needed(
            &nodes_config,
            &metadata,
            &metadata_writer,
            &config,
        )
        .await?;

        migrate_metadata(&metadata_writer).await?;

        // Start the DataFusion remote scanner server — serves scan RPCs from
        // the admin node for node-level and partition-level tables.
        TaskCenter::spawn(
            TaskKind::SystemService,
            "datafusion-scan-server",
            self.datafusion_remote_scanner.run(),
        )?;
        if let Some(server) = self.distributed_query_server {
            TaskCenter::spawn(
                TaskKind::SystemService,
                "distributed-query-server",
                server.run(),
            )?;
        }

        if let Some(log_server) = self.log_server {
            log_server.start(metadata_writer).await?;
        }

        if let Some(ingress_role) = self.ingress_role {
            ingress_role.start()?;
        }

        if let Some(worker_role) = self.worker_role {
            worker_role.start()?;
        }

        if let Some(admin_role) = self.admin_role {
            admin_role.start()?;
        }

        let my_roles = my_node_config.roles;
        // Report that the node is running when all roles are ready
        let _ = TaskCenter::spawn(TaskKind::Disposable, "status-report", async move {
            let health = TaskCenter::with_current(|tc| tc.health().clone());
            trace!("Node-to-node networking is ready");
            for role in my_roles {
                match role {
                    Role::Worker => {
                        health
                            .worker_status()
                            .wait_for_value(WorkerStatus::Ready)
                            .await;
                        trace!("Worker role is reporting ready");
                    }
                    Role::Admin => {
                        health
                            .admin_status()
                            .wait_for_value(AdminStatus::Ready)
                            .await;
                        trace!("Worker role is reporting ready");
                    }
                    Role::MetadataServer => {
                        health
                            .metadata_server_status()
                            .wait_for(|status| status.is_running())
                            .await;
                        trace!("Metadata role is reporting ready");
                    }

                    Role::LogServer => {
                        health
                            .log_server_status()
                            .wait_for_value(LogServerStatus::Ready)
                            .await;
                        trace!("Log-server is reporting ready");
                    }
                    Role::HttpIngress => {
                        health
                            .ingress_status()
                            .wait_for_value(IngressStatus::Ready)
                            .await;
                        trace!("Ingress is reporting ready");
                    }
                }
            }
            health.node_status().update(NodeStatus::Alive);
            info!("Restate node roles [{}] were started", my_roles);
            Ok(())
        });

        Ok(())
    }

    pub fn bifrost(&self) -> restate_bifrost::Bifrost {
        self.bifrost.handle()
    }

    pub fn metadata_store_client(&self) -> MetadataStoreClient {
        self.metadata_manager
            .writer()
            .raw_metadata_store_client()
            .clone()
    }

    pub fn metadata_writer(&self) -> restate_core::MetadataWriter {
        self.metadata_manager.writer()
    }
}

#[derive(Clone, Debug, IntoProst)]
#[prost(target = "restate_types::protobuf::cluster::ClusterConfiguration")]
pub struct ClusterConfiguration {
    pub num_partitions: u16,
    pub partition_replication: PartitionReplication,
    #[prost(required)]
    pub bifrost_provider: ProviderConfiguration,
}

impl ClusterConfiguration {
    pub fn from_configuration(configuration: &Configuration) -> Self {
        ClusterConfiguration {
            num_partitions: configuration.common.default_num_partitions,
            partition_replication: configuration.common.default_replication.clone().into(),
            bifrost_provider: ProviderConfiguration::from_configuration(configuration),
        }
    }
}

/// Provision the cluster metadata. Returns `true` if the cluster was newly provisioned. Returns
/// `false` if the cluster is already provisioned.
///
/// This method returns an error if any of the initial metadata couldn't be written to the
/// metadata store. In this case, the method does not try to clean the already written metadata
/// up. Instead, the caller can retry to complete the provisioning.
async fn provision_cluster_metadata(
    metadata_writer: &MetadataWriter,
    common_opts: &CommonOptions,
    cluster_configuration: &ClusterConfiguration,
    features: EnumSet<ClusterFeature>,
    restore: Option<&RestorePlan>,
) -> anyhow::Result<bool> {
    let (initial_nodes_configuration, initial_partition_table, initial_logs) =
        generate_initial_metadata(common_opts, cluster_configuration, features, restore)?;

    let result = retry_on_retryable_error(common_opts.network_error_retry_policy.clone(), || {
        metadata_writer
            .raw_metadata_store_client()
            .provision(&initial_nodes_configuration)
    })
    .await?;

    retry_on_retryable_error(common_opts.network_error_retry_policy.clone(), || {
        write_initial_logs_dont_fail_if_it_exists(metadata_writer, initial_logs.clone())
    })
    .await
    .context("failed provisioning the initial logs")?;

    // NOTE:
    // The partition table metadata must be initialized only after the bifrost (logs) metadata.
    // Otherwise, the logs controller may begin creating logs with incorrect configurations
    // initialized by bifrost.
    let initial_partition_table = Arc::new(initial_partition_table);
    retry_on_retryable_error(common_opts.network_error_retry_policy.clone(), || {
        write_initial_value_dont_fail_if_it_exists(
            metadata_writer,
            Arc::clone(&initial_partition_table),
        )
    })
    .await
    .context("failed provisioning the initial partition table")?;

    Ok(result)
}

fn create_initial_nodes_configuration(
    common_opts: &CommonOptions,
    features: EnumSet<ClusterFeature>,
) -> NodesConfiguration {
    let mut initial_nodes_configuration = NodesConfiguration::new(
        Version::MIN,
        common_opts.cluster_name().to_owned(),
        ClusterFingerprint::generate(),
    );
    initial_nodes_configuration.set_features(features);
    let my_advertised_address =
        TaskCenter::with_current(|tc| common_opts.advertised_address(tc.address_book()));

    let node_config = NodeConfig::builder()
        .name(common_opts.node_name().to_owned())
        .current_generation(
            common_opts
                .force_node_id
                .map(|force_node_id| force_node_id.with_generation(1))
                .unwrap_or(GenerationalNodeId::INITIAL_NODE_ID),
        )
        .location(common_opts.location().clone())
        .address(my_advertised_address)
        .roles(common_opts.roles)
        .binary_version(RestateVersion::current())
        .build();
    initial_nodes_configuration.upsert_node(node_config);
    initial_nodes_configuration
}

fn generate_initial_metadata(
    common_opts: &CommonOptions,
    cluster_configuration: &ClusterConfiguration,
    features: EnumSet<ClusterFeature>,
    restore: Option<&RestorePlan>,
) -> anyhow::Result<(NodesConfiguration, PartitionTable, Logs)> {
    let mut initial_partition_table_builder = PartitionTableBuilder::default();
    match restore {
        None => initial_partition_table_builder
            .with_equally_sized_partitions(cluster_configuration.num_partitions)
            .expect("Empty partition table should not have conflicts"),
        // The partitions of the cluster to restore from, each starting from its snapshot.
        Some(restore) => {
            for partition in restore.partitions() {
                initial_partition_table_builder
                    .add_partition(partition)
                    .context("the partitions to restore don't make up a partition table")?;
            }
        }
    }
    initial_partition_table_builder
        .set_partition_replication(cluster_configuration.partition_replication.clone());
    let initial_partition_table = initial_partition_table_builder.build();

    let initial_logs = Logs::with_logs_configuration(LogsConfiguration::from(
        cluster_configuration.bifrost_provider.clone(),
    ));

    let initial_nodes_configuration = create_initial_nodes_configuration(common_opts, features);

    Ok((
        initial_nodes_configuration,
        initial_partition_table,
        initial_logs,
    ))
}

async fn write_initial_value_dont_fail_if_it_exists<T: GlobalMetadata>(
    metadata_writer: &MetadataWriter,
    initial_value: Arc<T>,
) -> Result<(), WriteError> {
    match metadata_writer
        .global_metadata()
        .put(initial_value, Precondition::DoesNotExist)
        .await
    {
        Ok(_) => Ok(()),
        Err(WriteError::FailedPrecondition(_)) => {
            // we might have failed on a previous attempt after writing this value; so let's continue
            Ok(())
        }
        Err(err) => Err(err),
    }
}

async fn write_initial_logs_dont_fail_if_it_exists(
    metadata_writer: &MetadataWriter,
    initial_value: Logs,
) -> Result<(), ReadWriteError> {
    let value = metadata_writer
        .global_metadata()
        .read_modify_write(|current| match current {
            None => Ok(initial_value.clone()),
            Some(current_value) => {
                if current_value.configuration() == initial_value.configuration() {
                    Err(WriteInitialLogsError::AlreadyInitialized)
                } else if current_value.version() == Version::MIN && current_value.num_logs() == 0 {
                    let builder = initial_value.clone().try_into_builder()?;
                    // make sure version is incremented to MIN + 1
                    Ok(builder.build())
                } else {
                    Err(WriteInitialLogsError::AlreadyInitialized)
                }
            }
        })
        .await;

    match value {
        Ok(_) => Ok(()),
        Err(ReadModifyWriteError::FailedOperation(WriteInitialLogsError::AlreadyInitialized)) => {
            Ok(())
        }
        Err(ReadModifyWriteError::FailedOperation(WriteInitialLogsError::BuilderError(err))) => {
            Err(ReadWriteError::Other(Box::new(err.into_terminal())))
        }
        Err(ReadModifyWriteError::ReadWrite(err)) => Err(err),
    }
}

#[derive(Debug, thiserror::Error)]
enum WriteInitialLogsError {
    #[error("Logs already initialized")]
    AlreadyInitialized,

    #[error(transparent)]
    BuilderError(#[from] logs::builder::BuilderError),
}
/// Update the logs configuration metadata on single nodes, if it is still using the local loglet
/// when the configured provider is replicated (default in 1.4.0+). This migrates older nodes
/// provisioned with default config from versions <1.4.0 to use the replicated loglet. Does not
/// update logs, we leave it to Bifrost auto-improvement to create the new segments.
async fn migrate_logs_configuration_to_replicated_if_needed(
    nodes_config: &NodesConfiguration,
    metadata: &Metadata,
    metadata_writer: &MetadataWriter,
    config: &Configuration,
) -> Result<(), anyhow::Error> {
    if nodes_config.len() != 1 {
        // Bail if this is a multi-node cluster.
        return Ok(());
    }

    if !config.has_role(Role::LogServer) {
        // This means that roles were explicitly set; we can not migrate to replicated.
        return Ok(());
    }

    let logs = metadata.logs_ref();
    let logs_configuration = logs.configuration();

    if matches!(config.bifrost.default_provider, ProviderKind::Replicated)
        && matches!(
            logs_configuration.default_provider.kind(),
            ProviderKind::Local
        )
    {
        info!("Migrating default loglet configuration to replicated");
        let result = metadata_writer
            .global_metadata()
            .read_modify_write(|current: Option<Arc<Logs>>| {
                let logs = current.expect("logs are initialized");
                let mut builder = logs.as_ref().clone().try_into_builder()?;

                // Why not ProviderConfiguration::from_configuration(config)? Using the default
                // replicated loglet provider configuration is a safer alternative as there might be
                // untested config changes that would fail later, while this is an appropriate
                // successor to the pre-1.4.0 default local loglet config for single nodes. Anything
                // more complex should be done as an explicit reconfiguration by the operator.
                let logs_configuration = LogsConfiguration {
                    default_provider: ProviderConfiguration::default(),
                };
                builder.set_configuration(logs_configuration);

                let Some(logs) = builder.build_if_modified() else {
                    return Err(anyhow::anyhow!("already up to date"));
                };

                Ok(logs)
            })
            .await;

        match result {
            Ok(_) => {}
            Err(err) => {
                warn!(
                    "Failed to update the default loglet configuration in metadata: {}",
                    err
                );
            }
        }
    }

    Ok(())
}
