// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod handler;
mod ingestion;
mod layers;
mod metric_definitions;
mod rpc_request_dispatcher;
mod server;

use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;

use restate_types::identifiers::InvocationId;
use restate_types::invocation::client::{
    AttachInvocationResponse, GetInvocationOutputResponse, GetInvocationStatusResponse,
    InvocationOutput, SubmittedInvocationNotification,
};
use restate_types::invocation::{InvocationQuery, InvocationRequest, InvocationResponse};
use restate_types::journal_v2::Signal;
use restate_types::net::address::SocketAddress;

pub use rpc_request_dispatcher::InvocationClientRequestDispatcher;
pub use server::{HyperServerIngress, IngressServerError};

/// Client connection information for a given RPC request
#[derive(Clone, Debug)]
pub(crate) struct ConnectInfo {
    remote: SocketAddress,
}

impl ConnectInfo {
    fn new(remote: SocketAddress) -> Self {
        Self { remote }
    }

    fn address(&self) -> String {
        match self.remote {
            SocketAddress::Socket(socket_addr) => socket_addr.ip().to_string(),
            SocketAddress::Uds(ref path) => path.display().to_string(),
            SocketAddress::Anonymous => "<anonymous>".to_string(),
        }
    }

    fn port(&self) -> Option<u16> {
        match self.remote {
            SocketAddress::Socket(socket_addr) => Some(socket_addr.port()),
            SocketAddress::Uds(_) | SocketAddress::Anonymous => None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RequestDispatcherError {
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

/// Trait used by the invoker to dispatch requests to target partition processors.
#[cfg_attr(test, mockall::automock)]
pub trait RequestDispatcher {
    /// Send: append invocation and wait for the [`SubmittedInvocationNotification`]
    fn send(
        &self,
        invocation_request: Arc<InvocationRequest>,
    ) -> impl Future<Output = Result<SubmittedInvocationNotification, RequestDispatcherError>> + Send;

    /// Call: append invocation and wait for its response
    fn call(
        &self,
        invocation_request: Arc<InvocationRequest>,
    ) -> impl Future<Output = Result<InvocationOutput, RequestDispatcherError>> + Send;

    /// Attach to an invocation using the given query
    fn attach_invocation(
        &self,
        invocation_query: InvocationQuery,
    ) -> impl Future<Output = Result<AttachInvocationResponse, RequestDispatcherError>> + Send;

    /// Get invocation output, without blocking when it's still running.
    fn get_invocation_output(
        &self,
        invocation_query: InvocationQuery,
    ) -> impl Future<Output = Result<GetInvocationOutputResponse, RequestDispatcherError>> + Send;

    /// Get invocation status, without blocking when it's still running.
    fn get_invocation_status(
        &self,
        invocation_id: InvocationId,
    ) -> impl Future<Output = Result<GetInvocationStatusResponse, RequestDispatcherError>> + Send;

    /// Send invocation response (for awakeables).
    /// **NOTE:** This works only for targeting invocations using Journal Table V1/Service Protocol <= V3.
    fn send_invocation_response(
        &self,
        invocation_response: InvocationResponse,
    ) -> impl Future<Output = Result<(), RequestDispatcherError>> + Send;

    /// Send signal to invocation.
    /// **NOTE:** This works only for targeting invocations using Journal Table V2/Service Protocol >= V4.
    fn send_signal(
        &self,
        target_invocation: InvocationId,
        signal: Signal,
    ) -> impl Future<Output = Result<(), RequestDispatcherError>> + Send;
}

// Contains some mocks we use in unit tests in this crate
#[cfg(test)]
mod mocks {
    use super::*;
    use restate_types::config::{DEFAULT_ABORT_TIMEOUT, DEFAULT_INACTIVITY_TIMEOUT};
    use restate_types::deployment::Headers;
    use restate_types::identifiers::{DeploymentId, ServiceRevision};
    use restate_types::invocation::{
        InvocationQuery, InvocationTargetType, ServiceType, VirtualObjectHandlerType,
    };
    use restate_types::net::address::{AdvertisedAddress, HttpIngressPort};
    use restate_types::retries::RetryIter;
    use restate_types::schema::deployment::test_util::MockDeploymentMetadataRegistry;
    use restate_types::schema::deployment::{
        Deployment, DeploymentIdOrVersionId, DeploymentResolver,
    };
    use restate_types::schema::invocation_target::test_util::MockInvocationTargetResolver;
    use restate_types::schema::invocation_target::{
        DEFAULT_IDEMPOTENCY_RETENTION, InvocationAttemptOptions, InvocationTargetMetadata,
        InvocationTargetResolver, OnMaxAttempts,
    };
    use restate_types::schema::service::test_util::MockServiceMetadataResolver;
    use restate_types::schema::service::{
        HandlerMetadata, ServiceMetadata, ServiceMetadataResolver,
    };
    use restate_types::{Version, Versioned};
    use serde::{Deserialize, Serialize};
    use serde_json::Value;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub(super) struct GreetingRequest {
        pub person: String,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub(super) struct GreetingResponse {
        pub greeting: String,
    }

    #[derive(Debug, Clone)]
    pub(crate) struct MockSchemas(
        pub(crate) MockServiceMetadataResolver,
        pub(crate) MockInvocationTargetResolver,
        pub(crate) MockDeploymentMetadataRegistry,
        Version,
    );

    impl Default for MockSchemas {
        fn default() -> Self {
            Self(
                MockServiceMetadataResolver::default(),
                MockInvocationTargetResolver::default(),
                MockDeploymentMetadataRegistry::default(),
                Version::MIN,
            )
        }
    }

    impl MockSchemas {
        pub(crate) fn mark_not_ready(&mut self) {
            self.3 = Version::INVALID;
        }

        pub fn add_service_and_target(
            &mut self,
            service_name: &str,
            handler_name: &str,
            invocation_target_metadata: InvocationTargetMetadata,
        ) {
            self.0.add(ServiceMetadata {
                name: service_name.to_string(),
                handlers: HashMap::from([(
                    handler_name.to_string(),
                    HandlerMetadata {
                        name: handler_name.to_string(),
                        ty: invocation_target_metadata.target_ty.into(),
                        documentation: None,
                        metadata: Default::default(),
                        idempotency_retention: None,
                        journal_retention: None,
                        inactivity_timeout: None,
                        abort_timeout: None,
                        enable_lazy_state: None,
                        state_preload_policy: None,
                        preemptable: true,
                        public: true,
                        input_description: "any".to_string(),
                        output_description: "any".to_string(),
                        input_json_schema: None,
                        output_json_schema: None,
                        retry_policy: Default::default(),
                        info: vec![],
                    },
                )]),
                ty: invocation_target_metadata.target_ty.into(),
                documentation: None,
                metadata: Default::default(),
                deployment_id: DeploymentId::default(),
                revision: 0,
                public: invocation_target_metadata.public,
                idempotency_retention: DEFAULT_IDEMPOTENCY_RETENTION,
                workflow_completion_retention: None,
                journal_retention: None,
                inactivity_timeout: DEFAULT_INACTIVITY_TIMEOUT,
                abort_timeout: DEFAULT_ABORT_TIMEOUT,
                enable_lazy_state: false,
                state_preload_policy: Default::default(),
                preemptable: true,
                retry_policy: Default::default(),
                info: vec![],
            });
            self.1.add(
                service_name,
                invocation_target_metadata.target_ty.into(),
                [(handler_name, invocation_target_metadata)],
            );
        }

        pub fn with_service_and_target(
            mut self,
            service_name: &str,
            handler_name: &str,
            invocation_target_metadata: InvocationTargetMetadata,
        ) -> Self {
            self.add_service_and_target(service_name, handler_name, invocation_target_metadata);
            self
        }
    }

    impl ServiceMetadataResolver for MockSchemas {
        fn resolve_latest_service(&self, service_name: impl AsRef<str>) -> Option<ServiceMetadata> {
            self.0.resolve_latest_service(service_name)
        }

        fn resolve_latest_service_openapi(
            &self,
            service_name: impl AsRef<str>,
            ingress_address: AdvertisedAddress<HttpIngressPort>,
        ) -> Option<Value> {
            self.0
                .resolve_latest_service_openapi(service_name, ingress_address)
        }

        fn list_services(&self) -> Vec<ServiceMetadata> {
            self.0.list_services()
        }

        fn list_service_names(&self) -> Vec<String> {
            self.0.list_service_names()
        }
    }

    impl Versioned for MockSchemas {
        fn version(&self) -> Version {
            self.3
        }
    }

    impl InvocationTargetResolver for MockSchemas {
        fn resolve_latest_invocation_target(
            &self,
            service_name: impl AsRef<str>,
            handler_name: impl AsRef<str>,
        ) -> Option<InvocationTargetMetadata> {
            self.1
                .resolve_latest_invocation_target(service_name, handler_name)
        }

        fn resolve_invocation_target_for_deployment(
            &self,
            deployment_id: &DeploymentId,
            service_name: impl AsRef<str>,
            handler_name: impl AsRef<str>,
        ) -> Option<InvocationTargetMetadata> {
            self.1.resolve_invocation_target_for_deployment(
                deployment_id,
                service_name,
                handler_name,
            )
        }

        fn resolve_invocation_attempt_options(
            &self,
            deployment_id: &DeploymentId,
            service_name: impl AsRef<str>,
            handler_name: impl AsRef<str>,
        ) -> Option<InvocationAttemptOptions> {
            self.1
                .resolve_invocation_attempt_options(deployment_id, service_name, handler_name)
        }

        fn resolve_latest_service_type(
            &self,
            service_name: impl AsRef<str>,
        ) -> Option<ServiceType> {
            self.1.resolve_latest_service_type(service_name)
        }

        fn resolve_service_type_for_deployment(
            &self,
            deployment_id: &DeploymentId,
            service_name: impl AsRef<str>,
        ) -> Option<ServiceType> {
            self.1
                .resolve_service_type_for_deployment(deployment_id, service_name)
        }

        fn resolve_invocation_retry_policy(
            &self,
            deployment_id: Option<&DeploymentId>,
            service_name: impl AsRef<str>,
            handler_name: impl AsRef<str>,
        ) -> (RetryIter<'static>, OnMaxAttempts) {
            self.1
                .resolve_invocation_retry_policy(deployment_id, service_name, handler_name)
        }
    }

    impl DeploymentResolver for MockSchemas {
        fn resolve_latest_deployment_for_service(
            &self,
            service_name: impl AsRef<str>,
        ) -> Option<Deployment> {
            self.2.resolve_latest_deployment_for_service(service_name)
        }

        fn find_deployment(
            &self,
            deployment_address: &restate_types::deployment::DeploymentAddress,
            additional_headers: &Headers,
        ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
            self.2
                .find_deployment(deployment_address, additional_headers)
        }

        fn get_deployment(&self, deployment_id: &DeploymentId) -> Option<Deployment> {
            self.2.get_deployment(deployment_id)
        }

        fn get_deployment_if_has_handler(
            &self,
            deployment_id: &DeploymentId,
            service_name: impl AsRef<str>,
            handler_name: impl AsRef<str>,
        ) -> Option<Deployment> {
            self.2
                .get_deployment_if_has_handler(deployment_id, service_name, handler_name)
        }

        fn get_deployment_and_services(
            &self,
            deployment_id: &DeploymentId,
        ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
            self.2.get_deployment_and_services(deployment_id)
        }

        fn get_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)> {
            self.2.get_deployments()
        }

        fn resolve_deployment_id(
            &self,
            deployment: &DeploymentIdOrVersionId,
        ) -> Option<DeploymentId> {
            self.2.resolve_deployment_id(deployment)
        }
    }

    pub(super) fn mock_schemas() -> MockSchemas {
        let mut mock_schemas = MockSchemas::default();

        mock_schemas.add_service_and_target(
            "greeter.Greeter",
            "greet",
            InvocationTargetMetadata::mock(InvocationTargetType::Service),
        );
        mock_schemas.add_service_and_target(
            "greeter.GreeterObject",
            "greet",
            InvocationTargetMetadata::mock(InvocationTargetType::VirtualObject(
                VirtualObjectHandlerType::Exclusive,
            )),
        );

        mock_schemas
    }

    impl RequestDispatcher for Arc<MockRequestDispatcher> {
        fn send(
            &self,
            invocation_request: Arc<InvocationRequest>,
        ) -> impl Future<Output = Result<SubmittedInvocationNotification, RequestDispatcherError>> + Send
        {
            MockRequestDispatcher::send(self, invocation_request)
        }

        fn call(
            &self,
            invocation_request: Arc<InvocationRequest>,
        ) -> impl Future<Output = Result<InvocationOutput, RequestDispatcherError>> + Send {
            MockRequestDispatcher::call(self, invocation_request)
        }

        fn attach_invocation(
            &self,
            invocation_query: InvocationQuery,
        ) -> impl Future<Output = Result<AttachInvocationResponse, RequestDispatcherError>> + Send
        {
            MockRequestDispatcher::attach_invocation(self, invocation_query)
        }

        fn get_invocation_output(
            &self,
            invocation_query: InvocationQuery,
        ) -> impl Future<Output = Result<GetInvocationOutputResponse, RequestDispatcherError>> + Send
        {
            MockRequestDispatcher::get_invocation_output(self, invocation_query)
        }

        fn get_invocation_status(
            &self,
            invocation_id: InvocationId,
        ) -> impl Future<Output = Result<GetInvocationStatusResponse, RequestDispatcherError>> + Send
        {
            MockRequestDispatcher::get_invocation_status(self, invocation_id)
        }

        fn send_invocation_response(
            &self,
            invocation_response: InvocationResponse,
        ) -> impl Future<Output = Result<(), RequestDispatcherError>> + Send {
            MockRequestDispatcher::send_invocation_response(self, invocation_response)
        }

        fn send_signal(
            &self,
            target_invocation: InvocationId,
            signal: Signal,
        ) -> impl Future<Output = Result<(), RequestDispatcherError>> + Send {
            MockRequestDispatcher::send_signal(self, target_invocation, signal)
        }
    }
}
