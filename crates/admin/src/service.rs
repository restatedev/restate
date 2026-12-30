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
use axum::response::IntoResponse;
use http::{HeaderValue, Request, Response, StatusCode};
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
use crate::rest_api::{ErrorDescriptionResponse, MAX_ADMIN_API_VERSION, MIN_ADMIN_API_VERSION};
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
                with_api_version_middleware(router.clone(), AdminApiVersion::V5),
            )
            .nest(
                "/v6",
                with_api_version_middleware(router, AdminApiVersion::V6),
            )
            .layer(CompressionLayer::new())
            .layer(
                ServiceBuilder::new()
                    .layer(HandleErrorLayer::new(|_| async {
                        admin_overloaded_response()
                    }))
                    .layer(tower::load_shed::LoadShedLayer::new())
                    .layer(tower::limit::GlobalConcurrencyLimitLayer::new(
                        opts.concurrent_api_requests_limit(),
                    )),
            );

        let router = ServiceBuilder::new()
            .option_layer(misdirected_requests)
            .service(router.into_service());
        let service = hyper_util::service::TowerToHyperService::new(router);

        info!(
            "Admin API starting on: {}",
            TaskCenter::with_current(|tc| opts.advertised_address(tc.address_book()))
        );

        net_util::run_hyper_server(self.listeners, service, || (), None)
            .await
            .map_err(Into::into)
    }
}

fn admin_overloaded_response() -> axum::response::Response {
    (
        StatusCode::TOO_MANY_REQUESTS,
        [(http::header::RETRY_AFTER, HeaderValue::from_static("1"))],
        axum::Json(ErrorDescriptionResponse {
            message: "Too many requests, the admin API is overloaded. Retry later.".to_owned(),
            restate_code: None,
        }),
    )
        .into_response()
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
    use axum::body::Body;
    use axum::routing::get;
    use http_body_util::BodyExt;
    use tokio::sync::Notify;
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn admin_load_shed_returns_429_json_with_retry_after() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let entered_clone = Arc::clone(&entered);
        let release_clone = Arc::clone(&release);

        let router = axum::Router::new()
            .route(
                "/hold",
                get(move || {
                    let entered = Arc::clone(&entered_clone);
                    let release = Arc::clone(&release_clone);
                    async move {
                        entered.notify_one();
                        release.notified().await;
                        StatusCode::OK
                    }
                }),
            )
            .route("/health", get(|| async { StatusCode::OK }))
            .layer(
                ServiceBuilder::new()
                    .layer(HandleErrorLayer::new(|_| async {
                        admin_overloaded_response()
                    }))
                    .layer(tower::load_shed::LoadShedLayer::new())
                    .layer(tower::limit::GlobalConcurrencyLimitLayer::new(1)),
            );

        let first_svc = router.clone();
        let first_req = Request::builder().uri("/hold").body(Body::empty()).unwrap();
        let first_handle = tokio::spawn(async move { first_svc.oneshot(first_req).await.unwrap() });
        entered.notified().await;

        let second_req = Request::builder()
            .uri("/health")
            .body(Body::empty())
            .unwrap();
        let shed = router.clone().oneshot(second_req).await.unwrap();
        assert_eq!(shed.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            shed.headers().get(http::header::RETRY_AFTER),
            Some(&HeaderValue::from_static("1"))
        );
        assert_eq!(
            shed.headers().get(http::header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("application/json"))
        );
        let bytes = shed.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            serde_json::json!({
                "message": "Too many requests, the admin API is overloaded. Retry later.",
                "restate_code": null,
            })
        );

        release.notify_one();
        let first_res = first_handle.await.unwrap();
        assert_eq!(first_res.status(), StatusCode::OK);

        let third_req = Request::builder()
            .uri("/health")
            .body(Body::empty())
            .unwrap();
        let after = router.oneshot(third_req).await.unwrap();
        assert_eq!(after.status(), StatusCode::OK);
    }
}
