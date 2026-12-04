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
use std::time::Duration;

use axum::error_handling::HandleErrorLayer;
use http::{Request, Response, StatusCode};
use tokio::sync::watch;
use tower::ServiceBuilder;
use tower_http::classify::ServerErrorsFailureClass;
use tower_http::compression::CompressionLayer;
use tower_http::trace::TraceLayer;
use tracing::{Span, debug, info, info_span};

use restate_admin_rest_model::version::AdminApiVersion;
use restate_core::network::misdirected_requests::MisdirectedRequestsLayer;
use restate_core::network::{TransportConnect, net_util};
use restate_core::{MetadataWriter, TaskCenter, TaskKind};
use restate_ingestion_client::IngestionClient;
use restate_limiter::rule_book::RuleBookObserver;
use restate_metadata_store::MetadataStoreClient;
use restate_service_client::HttpClient;
use restate_service_protocol_v4::discovery::ServiceDiscovery;
use restate_service_protocol_v4::serdes::SerdesClient;
use restate_storage_query_api::QueryEngine;
use restate_types::config::{AdminOptions, Configuration};
use restate_types::invocation::client::InvocationClient;
use restate_types::live::LiveLoad;
use restate_types::net::address::AdminPort;
use restate_types::net::listener::Listeners;
use restate_types::partitions::state::PartitionReplicaSetStates;
use restate_types::schema::registry::SchemaRegistry;
use restate_util_time::DurationExt;
use restate_wal_protocol::v2::{Envelope, Raw};

use crate::index_catalog::IndexCatalog;
use crate::metric_definitions::describe_metrics;
use crate::rest_api::{MAX_ADMIN_API_VERSION, MIN_ADMIN_API_VERSION};
use crate::schema_registry_integration::{MetadataService, TelemetryClient};
use crate::{rest_api, state};

#[derive(Debug, thiserror::Error)]
#[error("could not create the service client: {0}")]
pub struct BuildError(#[from] restate_service_client::BuildError);

pub struct AdminService<Metadata, Discovery, Telemetry, Invocations, Transport> {
    listeners: Listeners<AdminPort>,
    ingestion_client: IngestionClient<Transport, Envelope<Raw>>,
    schema_registry: SchemaRegistry<Metadata, Discovery, Telemetry>,
    serdes_client: SerdesClient,
    invocation_client: Invocations,
    query_engine: Arc<QueryEngine>,
    metadata_client: MetadataStoreClient,
    rule_book_observer: Option<Arc<dyn RuleBookObserver>>,
    replica_sets: PartitionReplicaSetStates,
}

impl<Invocations, Transport>
    AdminService<MetadataService, ServiceDiscovery, TelemetryClient, Invocations, Transport>
where
    Invocations: InvocationClient + Send + Sync + Clone + 'static,
    Transport: TransportConnect,
{
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        listeners: Listeners<AdminPort>,
        metadata_writer: MetadataWriter,
        ingestion_client: IngestionClient<Transport, Envelope<Raw>>,
        invocation_client: Invocations,
        serdes_client: SerdesClient,
        service_discovery: ServiceDiscovery,
        telemetry_http_client: Option<HttpClient>,
        query_engine: Arc<QueryEngine>,
    ) -> Self {
        describe_metrics();

        let metadata_client = metadata_writer.raw_metadata_store_client().clone();
        Self {
            listeners,
            ingestion_client,
            schema_registry: SchemaRegistry::new(
                MetadataService(metadata_writer),
                service_discovery,
                TelemetryClient(telemetry_http_client),
            ),
            serdes_client,
            invocation_client,
            query_engine,
            metadata_client,
            rule_book_observer: None,
            replica_sets: PartitionReplicaSetStates::default(),
        }
    }

    /// The partitions' replica sets as this node observes them. The index catalog
    /// uses them to find each partition's leader, which statistics reads go to;
    /// without them it finds no evidence that the statistics tables fail.
    pub fn with_replica_sets(self, replica_sets: PartitionReplicaSetStates) -> Self {
        Self {
            replica_sets,
            ..self
        }
    }

    pub fn with_rule_book_observer(self, observer: Arc<dyn RuleBookObserver>) -> Self {
        Self {
            rule_book_observer: Some(observer),
            ..self
        }
    }

    fn build_router(
        self,
        opts: &AdminOptions,
    ) -> anyhow::Result<(Listeners<AdminPort>, axum::Router)> {
        let (index_catalog, catalog) = watch::channel(IndexCatalog::initial());
        TaskCenter::spawn_child(
            TaskKind::Background,
            "index-catalog",
            crate::index_catalog::refresh(
                Arc::clone(&self.query_engine),
                self.replica_sets.clone(),
                index_catalog,
            ),
        )?;

        let mut rest_state = state::AdminServiceState::new(
            self.schema_registry,
            self.serdes_client,
            self.invocation_client,
            self.ingestion_client,
            self.metadata_client.clone(),
            self.query_engine,
            self.rule_book_observer,
        );
        rest_state.index_catalog = catalog;
        rest_state.query_operator_tables = Configuration::pinned()
            .common
            .experimental
            .is_query_operator_tables_enabled();

        let router = axum::Router::new();

        #[cfg(feature = "metadata-api")]
        let router = router.merge(crate::metadata_api::router(&self.metadata_client));

        // Add now the tracing layer, this makes sure we don't log ui requests
        let router = router.layer(
            TraceLayer::new_for_http()
                .make_span_with(|request: &Request<_>| {
                    info_span!(
                        target: "restate_admin::api",
                        "admin-api-request",
                        http.version = ?request.version(),
                        http.request.method = %request.method(),
                        url.path = request.uri().path(),
                        url.query = request.uri().query().unwrap_or_default(),
                        url.scheme = request.uri().scheme_str().unwrap_or("http")
                    )
                })
                // Just log on response
                .on_request(())
                .on_eos(())
                .on_body_chunk(())
                .on_response(
                    move |response: &Response<_>, latency: Duration, span: &Span| {
                        debug!(
                            name: "access-log",
                            target: "restate_admin::api",
                            parent: span,
                            { http.response.status_code = response.status().as_u16(), http.response.latency = %latency.friendly().to_seconds_span() },
                            "Replied"
                        )
                    },
                )
                .on_failure(
                    move |error: ServerErrorsFailureClass, latency: Duration, span: &Span| {
                        match error {
                            ServerErrorsFailureClass::StatusCode(_) => {
                                // No need to log it, on_response will log it already
                            }
                            ServerErrorsFailureClass::Error(error_string) => {
                                debug!(
                                    name: "access-log",
                                    target: "restate_admin::api",
                                    parent: span,
                                    { error.type = error_string, http.response.latency = %latency.friendly().to_seconds_span() },
                                    "Failed processing"
                                )
                            }
                        }
                    },
                ),
        );

        // Merge Web UI router
        #[cfg(feature = "serve-web-ui")]
        let router = if !opts.disable_web_ui {
            router.merge(crate::web_ui::web_ui_router())
        } else {
            router
        };

        // Merge meta API router
        let router = router.merge(rest_api::create_router(rest_state));

        let router = axum::Router::new()
            .merge(with_api_version_middleware(
                router.clone(),
                AdminApiVersion::Unknown,
            ))
            .nest("/v1", unsupported_api_version(AdminApiVersion::V1))
            .nest(
                "/v2",
                with_api_version_middleware(router.clone(), AdminApiVersion::V2),
            )
            .nest(
                "/v3",
                with_api_version_middleware(router.clone(), AdminApiVersion::V3),
            )
            .nest(
                "/v4",
                with_api_version_middleware(router.clone(), AdminApiVersion::V4),
            )
            .nest(
                "/v5",
                with_api_version_middleware(router, AdminApiVersion::V5),
            )
            .layer(CompressionLayer::new())
            .layer(
                ServiceBuilder::new()
                    .layer(HandleErrorLayer::new(|_| async {
                        StatusCode::TOO_MANY_REQUESTS
                    }))
                    .layer(tower::load_shed::LoadShedLayer::new())
                    .layer(tower::limit::GlobalConcurrencyLimitLayer::new(
                        opts.concurrent_api_requests_limit(),
                    )),
            );

        Ok((self.listeners, router))
    }

    pub async fn run(
        self,
        mut updateable_config: impl LiveLoad<Live = AdminOptions>,
    ) -> anyhow::Result<()> {
        let opts = updateable_config.live_load();
        let misdirected_requests = {
            let config = Configuration::pinned();
            config
                .common
                .reject_misdirected_requests
                .then(|| MisdirectedRequestsLayer::new(config.common.cluster_name()))
        };

        let (listeners, router) = self.build_router(opts)?;
        let router = ServiceBuilder::new()
            .option_layer(misdirected_requests)
            .service(router.into_service());
        let service = hyper_util::service::TowerToHyperService::new(router);

        info!(
            "Admin API starting on: {}",
            TaskCenter::with_current(|tc| opts.advertised_address(tc.address_book()))
        );

        net_util::run_hyper_server(listeners, service, || (), None)
            .await
            .map_err(Into::into)
    }
}

fn unsupported_api_version(version: AdminApiVersion) -> axum::Router {
    axum::Router::new().fallback((
        StatusCode::BAD_REQUEST,
        format!(
            "Unsupported Admin API version {:?}. This server supports versions between {:?} and {:?}.",
            version, MIN_ADMIN_API_VERSION, MAX_ADMIN_API_VERSION,
        ),
    ))
}

fn with_api_version_middleware(router: axum::Router, version: AdminApiVersion) -> axum::Router {
    router.layer(axum::middleware::from_fn(
        move |mut request: axum::extract::Request, next: axum::middleware::Next| {
            request.extensions_mut().insert(version);
            next.run(request)
        },
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::future::{Future, ready};
    use std::num::NonZeroUsize;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;

    use googletest::prelude::*;
    use http::{Method, Request, StatusCode, header};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    use restate_admin_rest_model::deployments::ListDeploymentsResponse;
    use restate_core::network::{FailingConnector, Swimlane};
    use restate_core::partitions::PartitionRouting;
    use restate_core::{TaskCenter, TestCoreEnv};
    use restate_distributed_datafusion as v2;
    use restate_ingestion_client::SessionOptions;
    use restate_service_client::{AssumeRoleCacheMode, ServiceClient};
    use restate_storage_query_api::{QueryEngine, QueryEngineVersion};
    use restate_storage_query_datafusion as v1;
    use restate_types::Version;
    use restate_types::config::Configuration;
    use restate_types::deployment::{DeploymentAddress, Headers, HttpDeploymentAddress, Metadata};
    use restate_types::endpoint_manifest;
    use restate_types::identifiers::{DeploymentId, PartitionProcessorRpcRequestId};
    use restate_types::net::address::AdminPort;
    use restate_types::net::listener::AddressBook;
    use restate_types::partition_processor::client::{
        PartitionProcessorClient, PartitionProcessorClientError, PartitionProcessorRpc,
    };
    use restate_types::partitions::state::PartitionReplicaSetStates;
    use restate_types::retries::RetryPolicy;
    use restate_types::schema::Schema;
    use restate_types::schema::registry::{
        AllowBreakingChanges, ApplyMode, DiscoveryResponse, Overwrite, RegisterDeploymentRequest,
        SchemaRegistry, mocks::mock_arc_schema,
    };

    use super::*;
    use crate::query_context::QUERY_ENGINE_HEADER;

    #[derive(Clone)]
    struct UnusedPartitionProcessorClient;

    impl PartitionProcessorClient for UnusedPartitionProcessorClient {
        fn send<R: PartitionProcessorRpc>(
            &self,
            _request_id: PartitionProcessorRpcRequestId,
            _request: R,
        ) -> impl Future<Output = std::result::Result<R::Response, PartitionProcessorClientError>> + Send
        {
            ready(Err(PartitionProcessorClientError::new(
                anyhow::anyhow!("unused in this test"),
                false,
            )))
        }
    }

    async fn build_query_engine(env: &TestCoreEnv<FailingConnector>) -> Arc<QueryEngine> {
        let v1_env = v1::DataFusionEnv::new(16 * 1024 * 1024, None, Some(1), &HashMap::new())
            .expect("v1 env builds")
            .with_mock_clock(restate_types::clock::MockClock::new())
            .expect("v1 mock clock");
        let v1_scanners = v1::remote_query_scanner_manager::RemoteScannerManager::local_only(
            env.metadata.clone(),
        );
        v1_env
            .register_tables(
                v1::UserTables::new(v1::context::SelectPartitionsFromMetadata, v1_scanners)
                    .with_metadata(v1::MetadataTables::new(
                        env.metadata.updateable_schema(),
                        env.metadata_writer.raw_metadata_store_client().clone(),
                        None,
                    )),
            )
            .await
            .expect("v1 tables register");

        let v2_env = v2::DataFusionEnv::new(16 * 1024 * 1024, None, Some(1), &HashMap::new())
            .expect("v2 env builds")
            .with_mock_clock(restate_types::clock::MockClock::new())
            .expect("v2 mock clock");
        let v2_sources = v2::source_registry::SourceRegistry::local_only(env.metadata.clone());
        v2::local_scanners::register_metadata_scanners(
            env.metadata.updateable_schema(),
            env.metadata_writer.raw_metadata_store_client().clone(),
            None,
            &v2_sources,
        );
        v2_env
            .register_tables(
                v2::UserTables::new(v2::context::SelectPartitionsFromMetadata, v2_sources)
                    .with_metadata(),
            )
            .await
            .expect("v2 tables register");

        Arc::new(
            v1::context::DataFusionQueryEngine::from_env(v1_env, None)
                .with_engine(v2::context::DataFusionQueryEngine::from_env(v2_env, None))
                .with_default_version(QueryEngineVersion::V2),
        )
    }

    async fn build_test_router(env: &TestCoreEnv<FailingConnector>) -> axum::Router {
        let mut address_book = AddressBook::new(PathBuf::new());
        let listeners = address_book.take_listeners::<AdminPort>();
        TaskCenter::try_set_address_book(address_book);

        let config = Configuration::pinned();
        let retry_policy = RetryPolicy::exponential(Duration::from_millis(100), 2.0, Some(4), None);
        let service_client = ServiceClient::from_options(
            &config.worker.invoker.service_client,
            AssumeRoleCacheMode::None,
        )
        .expect("the default service client options are valid");

        let session_options = SessionOptions::builder()
            .batch_size(NonZeroUsize::new(1).expect("non-zero"))
            .record_size_limit(NonZeroUsize::new(1024).expect("non-zero"))
            .connection_retry_policy(retry_policy.clone())
            .swimlane(Swimlane::General)
            .build()
            .expect("valid session options");
        let ingestion_client = IngestionClient::new(
            env.networking.clone(),
            env.metadata.updateable_partition_table(),
            PartitionRouting::new(PartitionReplicaSetStates::default(), TaskCenter::current()),
            NonZeroUsize::new(1024 * 1024).expect("non-zero"),
            session_options,
        );

        let query_engine = build_query_engine(env).await;
        let (_, router) = AdminService::new(
            listeners,
            env.metadata_writer.clone(),
            ingestion_client,
            UnusedPartitionProcessorClient,
            SerdesClient::new(service_client.clone()),
            ServiceDiscovery::new(retry_policy, service_client),
            None,
            query_engine,
        )
        .build_router(&AdminOptions::default())
        .expect("the admin router builds");

        router
    }

    async fn schema_with_a_deployment() -> (Schema, DeploymentId) {
        let schema = mock_arc_schema();
        schema.store(Arc::new(Schema::initial()));

        let service: endpoint_manifest::Service = serde_json::from_value(serde_json::json!({
            "name": "greeter.Greeter",
            "ty": "SERVICE",
            "handlers": [{ "name": "greet" }],
        }))
        .expect("a valid service manifest");

        let registry = SchemaRegistry::new(
            Arc::clone(&schema),
            DiscoveryResponse::mock(vec![service]),
            TelemetryClient(None),
        );
        let (_, deployment, _) = registry
            .register_deployment(RegisterDeploymentRequest {
                deployment_address: DeploymentAddress::Http(HttpDeploymentAddress::new(
                    "http://localhost:9080".parse().expect("a valid uri"),
                )),
                additional_headers: Headers::default(),
                metadata: Metadata::default(),
                use_http_11: false,
                allow_breaking: AllowBreakingChanges::No,
                overwrite: Overwrite::No,
                apply_mode: ApplyMode::Apply,
            })
            .await
            .expect("the deployment registers");
        let schema = schema.load_full().as_ref().clone();

        (schema, deployment.id)
    }

    async fn send_request(
        router: &axum::Router,
        method: Method,
        uri: &str,
    ) -> http::Response<axum::body::Body> {
        router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(axum::body::Body::empty())
                    .expect("valid request"),
            )
            .await
            .expect("infallible router")
    }

    async fn send_query(
        router: &axum::Router,
        engine: &str,
        sql: &str,
    ) -> http::Response<axum::body::Body> {
        router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/query")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "application/json")
                    .header(QUERY_ENGINE_HEADER, engine)
                    .body(axum::body::Body::from(
                        serde_json::json!({ "query": sql }).to_string(),
                    ))
                    .expect("valid query request"),
            )
            .await
            .expect("infallible router")
    }

    #[restate_core::test]
    async fn admin_api_gates_schema_routes_and_tables_until_schema_loads() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        let router = build_test_router(&env).await;
        assert_that!(env.metadata.schema_version(), eq(Version::INVALID));

        // While the schema is unloaded, non-schema routes and non-schema SQL queries still work,
        // while schema-backed REST routes and sys_deployment/sys_service queries answer 503.
        assert_that!(
            send_request(&router, Method::GET, "/health").await.status(),
            eq(StatusCode::OK)
        );
        assert_that!(
            send_request(&router, Method::GET, "/version")
                .await
                .status(),
            eq(StatusCode::OK)
        );
        assert_that!(
            send_request(&router, Method::GET, "/openapi")
                .await
                .status(),
            eq(StatusCode::OK)
        );
        assert_that!(
            send_request(&router, Method::POST, "/vqueues/not-a-vqueue/pause")
                .await
                .status(),
            eq(StatusCode::BAD_REQUEST)
        );

        let response = send_request(&router, Method::GET, "/deployments").await;
        assert_that!(response.status(), eq(StatusCode::SERVICE_UNAVAILABLE));
        assert_that!(
            response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            some(eq("1"))
        );
        assert_that!(
            send_request(&router, Method::GET, "/v3/deployments")
                .await
                .status(),
            eq(StatusCode::SERVICE_UNAVAILABLE)
        );

        for engine in ["v1", "v2"] {
            assert_that!(
                send_query(&router, engine, "SELECT 1").await.status(),
                eq(StatusCode::OK)
            );
            for table in ["sys_deployment", "sys_service"] {
                let response = send_query(&router, engine, &format!("SELECT * FROM {table}")).await;
                assert_that!(response.status(), eq(StatusCode::SERVICE_UNAVAILABLE));
                assert_that!(
                    response
                        .headers()
                        .get(header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok()),
                    some(eq("1"))
                );
            }
        }

        // Once a valid schema is loaded, both REST and SQL schema reads answer with its contents.
        let (stored, deployment_id) = schema_with_a_deployment().await;
        env.metadata_writer.update(Arc::new(stored)).await?;

        let response = send_request(&router, Method::GET, "/deployments").await;
        assert_that!(response.status(), eq(StatusCode::OK));
        let body = response.into_body().collect().await?.to_bytes();
        let listed: ListDeploymentsResponse = serde_json::from_slice(&body)?;
        assert_that!(listed.deployments.len(), eq(1));
        assert_that!(listed.deployments[0].id(), eq(deployment_id));

        for engine in ["v1", "v2"] {
            let response = send_query(&router, engine, "SELECT id FROM sys_deployment").await;
            assert_that!(response.status(), eq(StatusCode::OK));
            let body: serde_json::Value =
                serde_json::from_slice(&response.into_body().collect().await?.to_bytes())?;
            assert_that!(
                body,
                eq(serde_json::json!({ "rows": [{ "id": deployment_id.to_string() }] }))
            );

            let response = send_query(&router, engine, "SELECT name FROM sys_service").await;
            assert_that!(response.status(), eq(StatusCode::OK));
            let body: serde_json::Value =
                serde_json::from_slice(&response.into_body().collect().await?.to_bytes())?;
            assert_that!(
                body,
                eq(serde_json::json!({ "rows": [{ "name": "greeter.Greeter" }] }))
            );
        }
        Ok(())
    }
}
