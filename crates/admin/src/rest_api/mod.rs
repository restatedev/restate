// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! This module implements the Meta API endpoint.

mod deployments;
mod error;
mod handlers;
mod health;
mod invocations;
mod kafka_clusters;
mod query;
mod rules;
mod serdes;
mod services;
mod subscriptions;
mod version;
mod vqueues;

use axum::extract::State;
use serde::Serialize;
use utoipa::OpenApi;
use utoipa_axum::{router::OpenApiRouter, routes};

use restate_core::network::TransportConnect;
use restate_types::invocation::client::InvocationClient;
use restate_types::schema::registry::{DiscoveryClient, MetadataService, TelemetryClient};

use crate::state::AdminServiceState;

pub use version::{MAX_ADMIN_API_VERSION, MIN_ADMIN_API_VERSION};

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Admin API",
        version = env!("CARGO_PKG_VERSION"),
        description = "This API exposes the admin operations of a Restate cluster, such as registering new service deployments, interacting with running invocations, register Kafka subscriptions, retrieve service metadata. For an overview, check out the [Server documentation](https://docs.restate.dev/server/overview). If you're looking for how to call your services, check out the [Ingress HTTP API](https://docs.restate.dev/invoke/http) instead.",
        license(
            name = "MIT",
            url = "https://opensource.org/license/mit"
        ),
    ),
    external_docs(url = "https://docs.restate.dev/server/overview", description = "Restate server documentation"),
    tags(
        (name = "deployment", description = "Service Deployment management"),
        (name = "invocation", description = "Invocation management",
         external_docs(url = "https://docs.restate.dev/services/invocation/http", description = "Invocations documentation")),
        (name = "subscription", description = "Subscription management",
         external_docs(url = "https://docs.restate.dev/services/invocation/kafka#managing-kafka-subscriptions", description = "Kafka subscriptions documentation")),
        (name = "kafka_cluster", description = "Kafka cluster management"),
        (name = "service", description = "Service management"),
        (name = "service_handler", description = "Service handlers metadata"),
        (name = "health", description = "Admin API health"),
        (name = "version", description = "API Version"),
        (name = "introspection", description = "System introspection"),
        (name = "rule", description = "Limiter rule book management"),
    ),
    components(schemas(ErrorDescriptionResponse), responses(
        error::meta_api_error::BadRequest,
        error::meta_api_error::NotFound,
        error::meta_api_error::MethodNotAllowed,
        error::meta_api_error::Conflict,
        error::meta_api_error::UnprocessableEntity,
        error::meta_api_error::InternalServerError))
)]
struct AdminApiDoc;

pub fn create_router<Metadata, Discovery, Telemetry, Invocations, Transport>(
    state: AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>,
) -> axum::Router<()>
where
    Metadata: MetadataService + Send + Sync + Clone + 'static,
    Discovery: DiscoveryClient + Send + Sync + Clone + 'static,
    Telemetry: TelemetryClient + Send + Sync + Clone + 'static,
    Invocations: InvocationClient + Send + Sync + Clone + 'static,
    Transport: TransportConnect,
{
    let router = OpenApiRouter::with_openapi(AdminApiDoc::openapi())
        .merge(schema_routes(state.clone()))
        .merge(non_schema_routes());

    let (router, api) = router.split_for_parts();

    router
        .route(
            "/openapi",
            axum::routing::get(|| async move { axum::Json(api) }),
        )
        .with_state(state)
}

/// Routes that read or mutate the node's schema (deployments, services, handlers, subscriptions,
/// Kafka clusters, serdes). Gated behind [`require_schema`] so they answer `503` instead of an
/// empty catalog until a valid schema has loaded.
fn schema_routes<Metadata, Discovery, Telemetry, Invocations, Transport>(
    state: AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>,
) -> OpenApiRouter<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>
where
    Metadata: MetadataService + Send + Sync + Clone + 'static,
    Discovery: DiscoveryClient + Send + Sync + Clone + 'static,
    Telemetry: TelemetryClient + Send + Sync + Clone + 'static,
    Invocations: InvocationClient + Send + Sync + Clone + 'static,
    Transport: TransportConnect,
{
    #[allow(deprecated)]
    OpenApiRouter::new()
        // Deployment endpoints
        .routes(routes!(deployments::list_deployments))
        .routes(routes!(deployments::create_deployment))
        .routes(routes!(deployments::get_deployment))
        .routes(routes!(deployments::delete_deployment))
        .routes(routes!(deployments::bulk_delete_deployments))
        .routes(routes!(deployments::update_deployment))
        // The PUT route is deprecated and intentionally not documented in OpenAPI
        // Only PATCH has #[utoipa::path], PUT is kept for backward compatibility only
        .route(
            "/deployments/{deployment}",
            axum::routing::put(deployments::update_deployment),
        )
        // Service endpoints
        .routes(routes!(services::list_services))
        .routes(routes!(services::get_service))
        .routes(routes!(services::get_service_openapi))
        .routes(routes!(services::modify_service))
        .routes(routes!(services::modify_service_state))
        // Handler endpoints
        .routes(routes!(handlers::list_service_handlers))
        .routes(routes!(handlers::get_service_handler))
        // Subscription endpoints
        .routes(routes!(subscriptions::create_subscription))
        .routes(routes!(subscriptions::list_subscriptions))
        .routes(routes!(subscriptions::get_subscription))
        .routes(routes!(subscriptions::delete_subscription))
        // Kafka cluster endpoints
        .routes(routes!(kafka_clusters::create_kafka_cluster))
        .routes(routes!(kafka_clusters::list_kafka_clusters))
        .routes(routes!(kafka_clusters::get_kafka_cluster))
        .routes(routes!(kafka_clusters::update_kafka_cluster))
        .routes(routes!(kafka_clusters::delete_kafka_cluster))
        .route(
            "/internal/services/{service}/serdes/decode/{*serde_name}",
            axum::routing::post(serdes::decode),
        )
        .route(
            "/internal/services/{service}/serdes/encode/{*serde_name}",
            axum::routing::post(serdes::encode),
        )
        .route_layer(axum::middleware::from_fn_with_state(state, require_schema))
}

/// Routes that do not read the node's schema (or gate schema tables individually, like `/query`),
/// so they keep answering during start-up and metadata-store outages.
fn non_schema_routes<Metadata, Discovery, Telemetry, Invocations, Transport>()
-> OpenApiRouter<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>
where
    Metadata: MetadataService + Send + Sync + Clone + 'static,
    Discovery: DiscoveryClient + Send + Sync + Clone + 'static,
    Telemetry: TelemetryClient + Send + Sync + Clone + 'static,
    Invocations: InvocationClient + Send + Sync + Clone + 'static,
    Transport: TransportConnect,
{
    #[allow(deprecated)]
    OpenApiRouter::new()
        // Query endpoint (`sys_deployment` and `sys_service` gate at the table level)
        .routes(routes!(query::query))
        // Invocation endpoints
        .routes(routes!(invocations::delete_invocation))
        .routes(routes!(invocations::kill_invocation))
        .routes(routes!(invocations::cancel_invocation))
        .routes(routes!(invocations::purge_invocation))
        .routes(routes!(invocations::purge_journal))
        .routes(routes!(invocations::restart_as_new_invocation))
        .routes(routes!(invocations::resume_invocation))
        .routes(routes!(invocations::pause_invocation))
        .routes(routes!(invocations::send_invocation_signal))
        // Internal batch operation routes (for UI only, not documented in OpenAPI)
        .route(
            "/internal/invocations_batch_operations/kill",
            axum::routing::post(invocations::batch_kill_invocations),
        )
        .route(
            "/internal/invocations_batch_operations/cancel",
            axum::routing::post(invocations::batch_cancel_invocations),
        )
        .route(
            "/internal/invocations_batch_operations/purge",
            axum::routing::post(invocations::batch_purge_invocations),
        )
        .route(
            "/internal/invocations_batch_operations/purge-journal",
            axum::routing::post(invocations::batch_purge_journal),
        )
        .route(
            "/internal/invocations_batch_operations/restart-as-new",
            axum::routing::post(invocations::batch_restart_as_new_invocations),
        )
        .route(
            "/internal/invocations_batch_operations/resume",
            axum::routing::post(invocations::batch_resume_invocations),
        )
        .route(
            "/internal/invocations_batch_operations/pause",
            axum::routing::post(invocations::batch_pause_invocations),
        )
        // TODO: re-enable OpenAPI docs for these (and the "vqueue" tag) once vqueue pausing/resuming is fixed
        .route(
            "/vqueues/{vqueue_id}/pause",
            axum::routing::post(vqueues::pause_vqueue),
        )
        .route(
            "/vqueues/{vqueue_id}/resume",
            axum::routing::post(vqueues::resume_vqueue),
        )
        // Rule book endpoints
        .routes(routes!(rules::upsert_rules))
        .routes(routes!(rules::delete_rules))
        .routes(routes!(health::health))
        .routes(routes!(version::version))
}

/// Answers 503 until the node has loaded a valid schema; until then, schema-backed routes would
/// answer from an empty catalog.
async fn require_schema<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response
where
    Metadata: MetadataService + Send + Sync + Clone + 'static,
    Discovery: DiscoveryClient + Send + Sync + Clone + 'static,
    Telemetry: TelemetryClient + Send + Sync + Clone + 'static,
    Invocations: InvocationClient + Send + Sync + Clone + 'static,
    Transport: TransportConnect,
{
    if state.schema_registry.is_schema_valid() {
        return next.run(request).await;
    }
    axum::response::IntoResponse::into_response((
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        [(axum::http::header::RETRY_AFTER, "1")],
        axum::Json(ErrorDescriptionResponse {
            message: "This node has not loaded the schema yet".to_owned(),
            restate_code: None,
        }),
    ))
}

/// # Error description response
///
/// Error details of the response
#[derive(Debug, Serialize, utoipa::ToSchema)]
struct ErrorDescriptionResponse {
    message: String,
    /// # Restate code
    ///
    /// Restate error code describing this error
    restate_code: Option<&'static str>,
}

#[cfg(test)]
mod tests {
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
    use restate_core::network::Swimlane;
    use restate_core::partitions::PartitionRouting;
    use restate_core::{TaskCenter, TestCoreEnv};
    use restate_ingestion_client::{IngestionClient, SessionOptions};
    use restate_service_client::{AssumeRoleCacheMode, ServiceClient};
    use restate_service_protocol_v4::serdes::SerdesClient;
    use restate_storage_query_api::QueryEngine;
    use restate_types::config::Configuration;
    use restate_types::deployment::{DeploymentAddress, Headers, HttpDeploymentAddress, Metadata};
    use restate_types::endpoint_manifest;
    use restate_types::identifiers::PartitionProcessorRpcRequestId;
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

    #[restate_core::test]
    async fn schema_routes_return_503_until_schema_loads() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        TaskCenter::try_set_address_book(AddressBook::new(PathBuf::new()));

        let schema = mock_arc_schema();
        let service: endpoint_manifest::Service = serde_json::from_value(serde_json::json!({
            "name": "greeter.Greeter",
            "ty": "SERVICE",
            "handlers": [{ "name": "greet" }],
        }))?;
        let schema_registry = SchemaRegistry::new(
            Arc::clone(&schema),
            DiscoveryResponse::mock(vec![service]),
            (),
        );

        let config = Configuration::pinned();
        let retry_policy = RetryPolicy::exponential(Duration::from_millis(100), 2.0, Some(4), None);
        let service_client = ServiceClient::from_options(
            &config.worker.invoker.service_client,
            AssumeRoleCacheMode::None,
        )?;
        let session_options = SessionOptions::builder()
            .batch_size(NonZeroUsize::new(1).expect("non-zero"))
            .record_size_limit(NonZeroUsize::new(1024).expect("non-zero"))
            .connection_retry_policy(retry_policy)
            .swimlane(Swimlane::General)
            .build()?;
        let ingestion_client = IngestionClient::new(
            "test",
            env.networking.clone(),
            env.metadata.updateable_partition_table(),
            PartitionRouting::new(PartitionReplicaSetStates::default(), TaskCenter::current()),
            NonZeroUsize::new(1024 * 1024).expect("non-zero"),
            session_options,
        );
        let query_engine = Arc::new(QueryEngine::default());

        let router = create_router(AdminServiceState::new(
            schema_registry.clone(),
            SerdesClient::new(service_client),
            UnusedPartitionProcessorClient,
            ingestion_client,
            env.metadata_writer.raw_metadata_store_client().clone(),
            query_engine,
            None,
        ));

        // Non-schema routes remain available while the schema is unloaded.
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

        // Schema-backed routes answer 503 with Retry-After: 1 until a valid schema is loaded.
        for (method, uri) in [
            (Method::GET, "/deployments"),
            (Method::GET, "/services"),
            (Method::GET, "/subscriptions"),
            (Method::GET, "/kafka-clusters"),
            (
                Method::POST,
                "/internal/services/greeter.Greeter/serdes/decode/foo",
            ),
        ] {
            let response = send_request(&router, method, uri).await;
            assert_that!(response.status(), eq(StatusCode::SERVICE_UNAVAILABLE));
            assert_that!(
                response
                    .headers()
                    .get(header::RETRY_AFTER)
                    .and_then(|v| v.to_str().ok()),
                some(eq("1"))
            );
        }

        // Once a valid schema is loaded, schema-backed routes serve its contents.
        schema.store(Arc::new(Schema::initial()));
        let (_, deployment, _) = schema_registry
            .register_deployment(RegisterDeploymentRequest {
                deployment_address: DeploymentAddress::Http(HttpDeploymentAddress::new(
                    "http://localhost:9080".parse()?,
                )),
                additional_headers: Headers::default(),
                metadata: Metadata::default(),
                use_http_11: false,
                allow_breaking: AllowBreakingChanges::No,
                overwrite: Overwrite::No,
                apply_mode: ApplyMode::Apply,
            })
            .await?;

        let response = send_request(&router, Method::GET, "/deployments").await;
        assert_that!(response.status(), eq(StatusCode::OK));
        let body = response.into_body().collect().await?.to_bytes();
        let listed: ListDeploymentsResponse = serde_json::from_slice(&body)?;
        assert_that!(listed.deployments.len(), eq(1));
        assert_that!(listed.deployments[0].id(), eq(deployment.id));
        assert_that!(
            send_request(&router, Method::GET, "/services")
                .await
                .status(),
            eq(StatusCode::OK)
        );

        Ok(())
    }
}
