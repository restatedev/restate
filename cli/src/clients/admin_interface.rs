// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use super::AdminClient;
use super::admin_client::{DISCOVERY_REQUEST_TIMEOUT, Envelope};
use super::errors::ClientError;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream;
use http::{StatusCode, Uri, Version};
use indicatif::ProgressBar;
use restate_admin_rest_model::deployments::*;
use restate_admin_rest_model::handlers::ModifyHandlerRequest;
use restate_admin_rest_model::invocations::RestartAsNewInvocationResponse;
use restate_admin_rest_model::kafka_clusters::*;
use restate_admin_rest_model::rules::*;
use restate_admin_rest_model::services::*;
use restate_admin_rest_model::subscriptions::*;
use restate_admin_rest_model::version::VersionInformation;
use restate_futures_util::streams::StreamExt as RestateStreamExt;
use restate_serde_util::SerdeableHeaderHashMap;
use restate_types::SemanticRestateVersion;
use restate_types::identifiers::{DeploymentId, LambdaARN};
use restate_types::schema::deployment::ProtocolType;
use restate_types::schema::service::{HandlerMetadata, ServiceMetadata};
use std::collections::HashMap;

const MAX_PARALLEL_REQUESTS: usize = 500;

pub trait AdminClientInterface {
    /// Check if the admin service is healthy by invoking /health
    fn health(&self) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static;
    fn get_services(
        &self,
    ) -> impl Future<Output = reqwest::Result<Envelope<ListServicesResponse>>> + Send + 'static;
    fn get_service(
        &self,
        name: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<ServiceMetadata>>> + Send + 'static;
    fn patch_service(
        &self,
        name: &str,
        modify_service_request: ModifyServiceRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<ServiceMetadata>>> + Send + 'static;
    fn patch_service_handler(
        &self,
        service: &str,
        handler: &str,
        modify_handler_request: ModifyHandlerRequest,
    ) -> impl Future<Output = Result<Envelope<HandlerMetadata>, ClientError>> + Send + 'static;
    fn get_deployments(
        &self,
    ) -> impl Future<Output = reqwest::Result<Envelope<ListDeploymentsResponse>>> + Send + 'static;
    fn get_deployment<D: AsRef<str>>(
        &self,
        id: D,
    ) -> impl Future<Output = reqwest::Result<Envelope<DetailedDeploymentResponse>>> + Send + 'static;
    fn remove_deployment(
        &self,
        id: &str,
        force: bool,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static;
    /// Makes the deployment, by id or version id, the latest for its services. With `dry_run`, only
    /// checks that it could.
    fn promote_deployment(
        &self,
        id_or_version_id: &str,
        dry_run: bool,
    ) -> impl Future<Output = reqwest::Result<Envelope<DetailedDeploymentResponse>>> + Send + 'static;
    fn bulk_remove_deployments(
        &self,
        body: BulkDeleteDeploymentsRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<BulkDeleteDeploymentsResponse>>> + Send + 'static;

    fn discover_deployment(
        &self,
        body: RegisterDeploymentRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<RegisterDeploymentResponse>>> + Send + 'static;

    fn cancel_invocation(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static;

    fn resume_invocation(
        &self,
        id: &str,
        deployment: Option<&str>,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static;

    fn send_invocation_signal(
        &self,
        id: &str,
        name: &str,
        content_type: &'static str,
        body: Bytes,
    ) -> impl Future<Output = Result<Envelope<()>, ClientError>> + Send + 'static;

    fn kill_invocation(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static;

    fn purge_invocation(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static;

    fn restart_invocation(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<RestartAsNewInvocationResponse>>> + Send + 'static;

    fn pause_invocation(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static;

    fn pause_vqueue(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static;

    fn resume_vqueue(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static;

    fn patch_state(
        &self,
        service: &str,
        req: ModifyServiceStateRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static;

    fn version(
        &self,
    ) -> impl Future<Output = reqwest::Result<Envelope<VersionInformation>>> + Send + 'static;

    // --- Kafka clusters ----------------------------------------------------

    fn list_kafka_clusters(
        &self,
    ) -> impl Future<Output = reqwest::Result<Envelope<ListKafkaClustersResponse>>> + Send + 'static;

    fn get_kafka_cluster(
        &self,
        name: &str,
        include_subscriptions: bool,
    ) -> impl Future<Output = reqwest::Result<Envelope<KafkaClusterResponse>>> + Send + 'static;

    fn create_kafka_cluster(
        &self,
        body: CreateKafkaClusterRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<SimpleKafkaClusterResponse>>> + Send + 'static;

    fn update_kafka_cluster(
        &self,
        name: &str,
        body: UpdateKafkaClusterRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<SimpleKafkaClusterResponse>>> + Send + 'static;

    fn delete_kafka_cluster(
        &self,
        name: &str,
        force: bool,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static;

    // --- Subscriptions -----------------------------------------------------

    fn list_subscriptions(
        &self,
        sink: Option<&str>,
        source: Option<&str>,
    ) -> impl Future<Output = reqwest::Result<Envelope<ListSubscriptionsResponse>>> + Send + 'static;

    fn get_subscription(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<SubscriptionResponse>>> + Send + 'static;

    fn create_subscription(
        &self,
        body: CreateSubscriptionRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<SubscriptionResponse>>> + Send + 'static;

    fn delete_subscription(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static;

    // --- Rules -------------------------------------------------------------

    fn upsert_rules(
        &self,
        body: Vec<UpsertRuleRequest>,
    ) -> impl Future<Output = reqwest::Result<Envelope<Vec<RuleResponse>>>> + Send + 'static;

    fn delete_rules(
        &self,
        body: Vec<DeleteRuleRequest>,
    ) -> impl Future<Output = reqwest::Result<Envelope<Vec<String>>>> + Send + 'static;
}

impl AdminClientInterface for AdminClient {
    fn health(&self) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static {
        let url = self.versioned_url(["health"]);
        self.run(reqwest::Method::GET, url)
    }

    fn get_services(
        &self,
    ) -> impl Future<Output = reqwest::Result<Envelope<ListServicesResponse>>> + Send + 'static
    {
        let url = self.versioned_url(["services"]);
        self.run(reqwest::Method::GET, url)
    }

    fn get_service(
        &self,
        name: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<ServiceMetadata>>> + Send + 'static {
        let url = self.versioned_url(["services", name]);
        self.run(reqwest::Method::GET, url)
    }

    fn patch_service(
        &self,
        name: &str,
        modify_service_request: ModifyServiceRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<ServiceMetadata>>> + Send + 'static {
        let url = self.versioned_url(["services", name]);
        self.run_with_body(reqwest::Method::PATCH, url, modify_service_request)
    }

    fn patch_service_handler(
        &self,
        service: &str,
        handler: &str,
        modify_handler_request: ModifyHandlerRequest,
    ) -> impl Future<Output = Result<Envelope<HandlerMetadata>, ClientError>> + Send + 'static {
        let server_version = self.restate_server_version.clone();
        let request = self.run_with_body(
            reqwest::Method::PATCH,
            self.versioned_url(["services", service, "handlers", handler]),
            modify_handler_request,
        );
        async move {
            let envelope = request.await?;
            // Older servers only serve GET on this path. 404 is not checked: the endpoint
            // returns it for unknown services and handlers.
            if envelope.status_code() == StatusCode::METHOD_NOT_ALLOWED {
                return Err(ClientError::UnsupportedServerVersion {
                    feature: "Modifying a handler's configuration",
                    min_version: "1.8.3",
                    server_version,
                });
            }
            Ok(envelope)
        }
    }

    fn get_deployments(
        &self,
    ) -> impl Future<Output = reqwest::Result<Envelope<ListDeploymentsResponse>>> + Send + 'static
    {
        let url = self.versioned_url(["deployments"]);
        self.run(reqwest::Method::GET, url)
    }

    fn get_deployment<D: AsRef<str>>(
        &self,
        id: D,
    ) -> impl Future<Output = reqwest::Result<Envelope<DetailedDeploymentResponse>>> + Send + 'static
    {
        let url = self.versioned_url(["deployments", id.as_ref()]);
        self.run(reqwest::Method::GET, url)
    }

    fn remove_deployment(
        &self,
        id: &str,
        force: bool,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static {
        let mut url = self.versioned_url(["deployments", id]);
        url.set_query(Some(&format!("force={force}")));

        self.run(reqwest::Method::DELETE, url)
    }

    fn promote_deployment(
        &self,
        id_or_version_id: &str,
        dry_run: bool,
    ) -> impl Future<Output = reqwest::Result<Envelope<DetailedDeploymentResponse>>> + Send + 'static
    {
        let url = self.versioned_url(["deployments", id_or_version_id, "promote"]);
        self.run_with_body(
            reqwest::Method::POST,
            url,
            PromoteDeploymentRequest { dry_run },
        )
    }

    fn bulk_remove_deployments(
        &self,
        body: BulkDeleteDeploymentsRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<BulkDeleteDeploymentsResponse>>> + Send + 'static
    {
        let url = self.versioned_url(["deployments", "bulk-delete"]);
        self.run_with_body(reqwest::Method::POST, url, body)
    }

    fn discover_deployment(
        &self,
        body: RegisterDeploymentRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<RegisterDeploymentResponse>>> + Send + 'static
    {
        let url = self.versioned_url(["deployments"]);
        self.run_with_body_and_timeout(
            reqwest::Method::POST,
            url,
            body,
            self.request_timeout.max(DISCOVERY_REQUEST_TIMEOUT),
        )
    }

    fn cancel_invocation(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static {
        self.run(
            reqwest::Method::PATCH,
            self.versioned_url(["invocations", id, "cancel"]),
        )
    }

    fn resume_invocation(
        &self,
        id: &str,
        deployment: Option<&str>,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static {
        let mut url = self.versioned_url(["invocations", id, "resume"]);
        if let Some(deployment) = deployment {
            url.set_query(Some(&format!("deployment={deployment}")));
        }
        self.run(reqwest::Method::PATCH, url)
    }

    fn send_invocation_signal(
        &self,
        id: &str,
        name: &str,
        content_type: &'static str,
        body: Bytes,
    ) -> impl Future<Output = Result<Envelope<()>, ClientError>> + Send + 'static {
        let server_version = self.restate_server_version.clone();
        let request = self.run_with_raw_body(
            reqwest::Method::POST,
            self.versioned_url(["invocations", id, "signals", name]),
            content_type,
            body,
        );
        async move {
            let unsupported = |server_version| ClientError::UnsupportedServerVersion {
                feature: "Sending signals",
                min_version: "1.8.2",
                server_version,
            };
            let min_version =
                SemanticRestateVersion::parse("1.8.2-dev").expect("valid semantic version");
            // An unknown version (no /version endpoint) falls back to the status check below.
            if server_version != SemanticRestateVersion::unknown()
                && !server_version.is_equal_or_newer_than(&min_version)
            {
                return Err(unsupported(server_version));
            }

            let envelope = request.await?;
            // The endpoint never answers 404/405 itself: the server doesn't have it.
            if matches!(
                envelope.status_code(),
                StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
            ) {
                return Err(unsupported(server_version));
            }
            Ok(envelope)
        }
    }

    fn kill_invocation(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static {
        self.run(
            reqwest::Method::PATCH,
            self.versioned_url(["invocations", id, "kill"]),
        )
    }

    fn purge_invocation(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static {
        self.run(
            reqwest::Method::PATCH,
            self.versioned_url(["invocations", id, "purge"]),
        )
    }

    fn restart_invocation(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<RestartAsNewInvocationResponse>>> + Send + 'static
    {
        let url = self.versioned_url(["invocations", id, "restart-as-new"]);
        self.run(reqwest::Method::PATCH, url)
    }

    fn pause_invocation(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static {
        let url = self.versioned_url(["invocations", id, "pause"]);
        self.run(reqwest::Method::PATCH, url)
    }

    fn pause_vqueue(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static {
        let url = self.versioned_url(["vqueues", id, "pause"]);
        self.run(reqwest::Method::POST, url)
    }

    fn resume_vqueue(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static {
        let url = self.versioned_url(["vqueues", id, "resume"]);
        self.run(reqwest::Method::POST, url)
    }

    fn patch_state(
        &self,
        service: &str,
        req: ModifyServiceStateRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static {
        let url = self.versioned_url(["services", service, "state"]);
        self.run_with_body(reqwest::Method::POST, url, req)
    }

    fn version(
        &self,
    ) -> impl Future<Output = reqwest::Result<Envelope<VersionInformation>>> + Send + 'static {
        let url = self.versioned_url(["version"]);
        self.run(reqwest::Method::GET, url)
    }

    // --- Kafka clusters ----------------------------------------------------

    fn list_kafka_clusters(
        &self,
    ) -> impl Future<Output = reqwest::Result<Envelope<ListKafkaClustersResponse>>> + Send + 'static
    {
        let url = self.versioned_url(["kafka-clusters"]);
        self.run(reqwest::Method::GET, url)
    }

    fn get_kafka_cluster(
        &self,
        name: &str,
        include_subscriptions: bool,
    ) -> impl Future<Output = reqwest::Result<Envelope<KafkaClusterResponse>>> + Send + 'static
    {
        let mut url = self.versioned_url(["kafka-clusters", name]);
        if include_subscriptions {
            url.set_query(Some("include_subscriptions=true"));
        }
        self.run(reqwest::Method::GET, url)
    }

    fn create_kafka_cluster(
        &self,
        body: CreateKafkaClusterRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<SimpleKafkaClusterResponse>>> + Send + 'static
    {
        let url = self.versioned_url(["kafka-clusters"]);
        self.run_with_body(reqwest::Method::POST, url, body)
    }

    fn update_kafka_cluster(
        &self,
        name: &str,
        body: UpdateKafkaClusterRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<SimpleKafkaClusterResponse>>> + Send + 'static
    {
        let url = self.versioned_url(["kafka-clusters", name]);
        self.run_with_body(reqwest::Method::PATCH, url, body)
    }

    fn delete_kafka_cluster(
        &self,
        name: &str,
        force: bool,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static {
        let mut url = self.versioned_url(["kafka-clusters", name]);
        if force {
            url.set_query(Some("force=true"));
        }
        self.run(reqwest::Method::DELETE, url)
    }

    // --- Subscriptions -----------------------------------------------------

    fn list_subscriptions(
        &self,
        sink: Option<&str>,
        source: Option<&str>,
    ) -> impl Future<Output = reqwest::Result<Envelope<ListSubscriptionsResponse>>> + Send + 'static
    {
        let mut url = self.versioned_url(["subscriptions"]);
        let mut q = url.query_pairs_mut();
        if let Some(s) = sink {
            q.append_pair("sink", s);
        }
        if let Some(s) = source {
            q.append_pair("source", s);
        }
        drop(q);
        // Avoid an empty `?` when no filters are set.
        if url.query() == Some("") {
            url.set_query(None);
        }
        self.run(reqwest::Method::GET, url)
    }

    fn get_subscription(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<SubscriptionResponse>>> + Send + 'static
    {
        let url = self.versioned_url(["subscriptions", id]);
        self.run(reqwest::Method::GET, url)
    }

    fn create_subscription(
        &self,
        body: CreateSubscriptionRequest,
    ) -> impl Future<Output = reqwest::Result<Envelope<SubscriptionResponse>>> + Send + 'static
    {
        let url = self.versioned_url(["subscriptions"]);
        self.run_with_body(reqwest::Method::POST, url, body)
    }

    fn delete_subscription(
        &self,
        id: &str,
    ) -> impl Future<Output = reqwest::Result<Envelope<()>>> + Send + 'static {
        let url = self.versioned_url(["subscriptions", id]);
        self.run(reqwest::Method::DELETE, url)
    }

    // --- Rules -------------------------------------------------------------

    fn upsert_rules(
        &self,
        body: Vec<UpsertRuleRequest>,
    ) -> impl Future<Output = reqwest::Result<Envelope<Vec<RuleResponse>>>> + Send + 'static {
        let url = self.versioned_url(["limits", "rules"]);
        self.run_with_body(reqwest::Method::PUT, url, body)
    }

    fn delete_rules(
        &self,
        body: Vec<DeleteRuleRequest>,
    ) -> impl Future<Output = reqwest::Result<Envelope<Vec<String>>>> + Send + 'static {
        let url = self.versioned_url(["limits", "rules", "bulk-delete"]);
        self.run_with_body(reqwest::Method::POST, url, body)
    }
}

pub async fn batch_execute<
    In: Clone + Send + 'static,
    Out: Send + 'static,
    Fun: Fn(AdminClient, In) -> Fut + Copy + Send + 'static,
    Fut: Future<Output = Result<Out, anyhow::Error>> + Send,
>(
    client: AdminClient,
    input: Vec<In>,
    fun: Fun,
) -> (Vec<(In, Out)>, Vec<(In, anyhow::Error)>) {
    let progress = ProgressBar::new(input.len() as u64);
    progress.enable_steady_tick(std::time::Duration::from_millis(120));

    let results = stream::iter(input)
        .concurrent_map_unordered(
            MAX_PARALLEL_REQUESTS,
            client,
            move |client, input| async move {
                fun(client, input.clone())
                    .await
                    .map(|out| (input.clone(), out))
                    .map_err(|e| (input.clone(), e))
            },
        )
        .fold((vec![], vec![]), |(mut done, mut failed), result| {
            progress.inc(1);
            async {
                match result {
                    Ok(ok) => done.push(ok),
                    Err(err) => failed.push(err),
                }
                (done, failed)
            }
        })
        .await;

    progress.finish_and_clear();

    results
}

// Helper type used within the cli crate
#[derive(Clone, Debug)]
pub enum Deployment {
    Http {
        uri: Uri,
        protocol_type: ProtocolType,
        http_version: Version,
        additional_headers: SerdeableHeaderHashMap,
        created_at: humantime::Timestamp,
        min_protocol_version: i32,
        max_protocol_version: i32,
        metadata: HashMap<String, String>,
        sdk_version: Option<String>,
        auth: Option<restate_admin_rest_model::deployments::HttpAuth>,
        version_id: Option<String>,
    },
    Lambda {
        arn: LambdaARN,
        assume_role_arn: Option<String>,
        additional_headers: SerdeableHeaderHashMap,
        created_at: humantime::Timestamp,
        min_protocol_version: i32,
        max_protocol_version: i32,
        metadata: HashMap<String, String>,
        sdk_version: Option<String>,
        version_id: Option<String>,
    },
}

impl Deployment {
    pub fn created_at(&self) -> humantime::Timestamp {
        match self {
            Self::Http { created_at, .. } => *created_at,
            Self::Lambda { created_at, .. } => *created_at,
        }
    }

    pub fn version_id(&self) -> Option<&str> {
        match self {
            Self::Http { version_id, .. } | Self::Lambda { version_id, .. } => {
                version_id.as_deref()
            }
        }
    }

    pub fn from_deployment_response(
        deployment_response: DeploymentResponse,
    ) -> (DeploymentId, Self, Vec<ServiceNameRevPair>) {
        match deployment_response {
            DeploymentResponse::Http(HttpDeploymentResponse {
                id,
                uri,
                protocol_type,
                http_version,
                additional_headers,
                created_at,
                min_protocol_version,
                max_protocol_version,
                services,
                metadata,
                sdk_version,
                auth,
                version_id,
                ..
            }) => (
                id,
                Deployment::Http {
                    uri,
                    protocol_type,
                    http_version,
                    additional_headers,
                    created_at,
                    min_protocol_version,
                    max_protocol_version,
                    metadata,
                    sdk_version,
                    auth,
                    version_id,
                },
                services,
            ),
            DeploymentResponse::Lambda(LambdaDeploymentResponse {
                id,
                arn,
                assume_role_arn,
                additional_headers,
                created_at,
                min_protocol_version,
                max_protocol_version,
                services,
                metadata,
                sdk_version,
                version_id,
                ..
            }) => (
                id,
                Deployment::Lambda {
                    arn,
                    assume_role_arn,
                    additional_headers,
                    created_at,
                    min_protocol_version,
                    max_protocol_version,
                    metadata,
                    sdk_version,
                    version_id,
                },
                services,
            ),
        }
    }

    pub fn from_detailed_deployment_response(
        detailed_deployment_response: DetailedDeploymentResponse,
    ) -> (DeploymentId, Self, Vec<ServiceMetadata>) {
        match detailed_deployment_response {
            DetailedDeploymentResponse::Http(HttpDetailedDeploymentResponse {
                id,
                uri,
                protocol_type,
                http_version,
                additional_headers,
                created_at,
                min_protocol_version,
                max_protocol_version,
                services,
                metadata,
                sdk_version,
                auth,
                version_id,
                ..
            }) => (
                id,
                Deployment::Http {
                    uri,
                    protocol_type,
                    http_version,
                    additional_headers,
                    created_at,
                    min_protocol_version,
                    max_protocol_version,
                    metadata,
                    sdk_version,
                    auth,
                    version_id,
                },
                services,
            ),
            DetailedDeploymentResponse::Lambda(LambdaDetailedDeploymentResponse {
                id,
                arn,
                assume_role_arn,
                additional_headers,
                created_at,
                min_protocol_version,
                max_protocol_version,
                services,
                metadata,
                sdk_version,
                version_id,
                ..
            }) => (
                id,
                Deployment::Lambda {
                    arn,
                    assume_role_arn,
                    additional_headers,
                    created_at,
                    min_protocol_version,
                    max_protocol_version,
                    metadata,
                    sdk_version,
                    version_id,
                },
                services,
            ),
        }
    }
}
