// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;

use restate_util_time::FriendlyDuration;

use crate::config::{DEFAULT_ABORT_TIMEOUT, DEFAULT_INACTIVITY_TIMEOUT};
use crate::identifiers::{DeploymentId, ServiceRevision};
use crate::invocation::{
    InvocationTargetType, ServiceType, VirtualObjectHandlerType, WorkflowHandlerType,
};
use crate::net::address::AdvertisedAddress;
use crate::net::address::HttpIngressPort;
use crate::schema::info::SchemaInfo;
use crate::schema::invocation_target::{
    DEFAULT_IDEMPOTENCY_RETENTION, OnMaxAttempts, StatePreloadPolicy,
};

/// This API returns service metadata, as shown in the Admin API.
///
/// Changing the types returned here has effect on the Admin API returned types!
pub trait ServiceMetadataResolver {
    fn resolve_latest_service(&self, service_name: impl AsRef<str>) -> Option<ServiceMetadata>;

    /// Like [`Self::resolve_latest_service`], for the revision that the deployment tag `tag`
    /// routes new invocations to. Without a tag, this is the revision that new invocations
    /// without a tag are routed to.
    fn resolve_latest_service_with_tag(
        &self,
        service_name: impl AsRef<str>,
        tag: Option<&str>,
    ) -> Option<ServiceMetadata> {
        match tag {
            None => self.resolve_latest_service(service_name),
            Some(_) => None,
        }
    }

    fn resolve_latest_service_openapi(
        &self,
        service_name: impl AsRef<str>,
        ingress_address: AdvertisedAddress<HttpIngressPort>,
    ) -> Option<serde_json::Value>;

    /// Like [`Self::resolve_latest_service_openapi`], for the revision that the deployment tag
    /// `tag` routes new invocations to.
    fn resolve_latest_service_openapi_with_tag(
        &self,
        service_name: impl AsRef<str>,
        tag: Option<&str>,
        ingress_address: AdvertisedAddress<HttpIngressPort>,
    ) -> Option<serde_json::Value> {
        match tag {
            None => self.resolve_latest_service_openapi(service_name, ingress_address),
            Some(_) => None,
        }
    }

    fn list_services(&self) -> Vec<ServiceMetadata>;

    /// The service revisions that new invocations are routed to, each with the deployment tag
    /// that routes to it, or `None` for the invocations without a tag.
    fn list_service_routes(&self) -> Vec<(Option<String>, ServiceMetadata)> {
        self.list_services()
            .into_iter()
            .map(|service| (None, service))
            .collect()
    }

    fn list_service_names(&self) -> Vec<String>;
}

/// Metadata of a registered service.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa-schema", derive(utoipa::ToSchema))]
pub struct ServiceMetadata {
    /// # Name
    ///
    /// Fully qualified name of the service
    pub name: String,

    /// # Type
    ///
    /// Service type
    pub ty: ServiceType,

    /// # Handlers
    ///
    /// Handlers for this service.
    #[serde(with = "serde_with::As::<restate_serde_util::MapAsVec>")]
    #[cfg_attr(feature = "utoipa-schema", schema(value_type = Vec<HandlerMetadata>))]
    pub handlers: HashMap<String, HandlerMetadata>,

    /// # Documentation
    ///
    /// Documentation of the service, as propagated by the SDKs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub documentation: Option<String>,
    /// # Metadata
    ///
    /// Additional service metadata, as propagated by the SDKs.
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    pub metadata: HashMap<String, String>,

    /// # Deployment Id
    ///
    /// Deployment exposing the latest revision of the service.
    pub deployment_id: DeploymentId,

    /// # Revision
    ///
    /// Latest revision of the service.
    #[cfg_attr(feature = "utoipa-schema", schema(value_type = u32))]
    pub revision: ServiceRevision,

    /// # Public
    ///
    /// If true, the service can be invoked through the ingress.
    /// If false, the service can be invoked only from another Restate service.
    #[serde(default = "restate_serde_util::default::bool::<true>")]
    pub public: bool,

    /// # Idempotency retention
    ///
    /// The retention duration of idempotent requests for this service.
    ///
    /// If not configured, this returns the default idempotency retention.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    #[serde(
        with = "serde_with::As::<FriendlyDuration>",
        default = "default_idempotency_retention"
    )]
    pub idempotency_retention: Duration,

    /// # Workflow completion retention
    ///
    /// The retention duration of workflows. Only available on workflow services.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    #[serde(
        with = "serde_with::As::<Option<FriendlyDuration>>",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub workflow_completion_retention: Option<Duration>,

    /// # Journal retention
    ///
    /// The journal retention. When set, this applies to all requests to all handlers of this service.
    ///
    /// In case the invocation has an idempotency key, the `idempotency_retention` caps the maximum `journal_retention` time.
    /// In case the invocation targets a workflow handler, the `workflow_completion_retention` caps the maximum `journal_retention` time.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    #[serde(
        with = "serde_with::As::<Option<FriendlyDuration>>",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub journal_retention: Option<Duration>,

    /// # Inactivity timeout
    ///
    /// This timer guards against stalled service/handler invocations. Once it expires,
    /// Restate triggers a graceful termination by asking the service invocation to
    /// suspend (which preserves intermediate progress).
    ///
    /// The 'abort timeout' is used to abort the invocation, in case it doesn't react to
    /// the request to suspend.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    ///
    /// If unset, this returns the default inactivity timeout configured in invoker options.
    #[serde(
        with = "serde_with::As::<FriendlyDuration>",
        default = "default_inactivity_timeout"
    )]
    pub inactivity_timeout: Duration,

    /// # Abort timeout
    ///
    /// This timer guards against stalled service/handler invocations that are supposed to
    /// terminate. The abort timeout is started after the 'inactivity timeout' has expired
    /// and the service/handler invocation has been asked to gracefully terminate. Once the
    /// timer expires, it will abort the service/handler invocation.
    ///
    /// This timer potentially **interrupts** user code. If the user code needs longer to
    /// gracefully terminate, then this value needs to be set accordingly.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    ///
    /// If unset, this returns the default abort timeout configured in invoker options.
    #[serde(
        with = "serde_with::As::<FriendlyDuration>",
        default = "default_abort_timeout"
    )]
    pub abort_timeout: Duration,

    // TODO(v1.9): remove `enable_lazy_state`; it is superseded by `state_preload_policy` and only
    //  kept for backwards compatibility of the Admin API.
    /// # Enable lazy state
    ///
    /// If true, lazy state will be enabled for all invocations to this service.
    /// This is relevant only for Workflows and Virtual Objects.
    #[serde(default = "restate_serde_util::default::bool::<false>")]
    pub enable_lazy_state: bool,

    /// # State preload policy
    ///
    /// Which state is preloaded (sent eagerly) at the start of an invocation to this service.
    /// This is relevant only for Workflows and Virtual Objects.
    ///
    /// `"All"` preloads all state eagerly; `{"Partial": ["key", ...]}` preloads only the listed
    /// keys eagerly (an empty list means fully lazy state).
    #[serde(default)]
    pub state_preload_policy: StatePreloadPolicy,

    /// # Preemptable
    ///
    /// If true, Restate may suspend invocations of this service while they wait on an await
    /// point, to free up concurrency capacity for other invocations (eager suspension).
    /// If false, invocations of this service only suspend when the inactivity timeout fires.
    #[serde(default = "restate_serde_util::default::bool::<true>")]
    pub preemptable: bool,

    /// # Retry policy
    ///
    /// Retry policy applied to invocations of this service.
    ///
    /// If unset, it returns the default values configured in the Restate configuration.
    #[serde(default)]
    pub retry_policy: ServiceRetryPolicyMetadata,

    /// # Info
    ///
    /// List of configuration/deprecation information related to this service.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub info: Vec<SchemaInfo>,
}

fn default_idempotency_retention() -> Duration {
    DEFAULT_IDEMPOTENCY_RETENTION
}

fn default_inactivity_timeout() -> Duration {
    DEFAULT_INACTIVITY_TIMEOUT
}

fn default_abort_timeout() -> Duration {
    DEFAULT_ABORT_TIMEOUT
}

/// # Service retry policy
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "utoipa-schema", derive(utoipa::ToSchema))]
pub struct ServiceRetryPolicyMetadata {
    /// # Initial Interval
    ///
    /// Initial interval for the first retry attempt.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    #[serde(
        default = "default_initial_interval",
        with = "serde_with::As::<FriendlyDuration>"
    )]
    pub initial_interval: Duration,

    /// # Factor
    ///
    /// The factor to use to compute the next retry attempt. Default: `2.0`.
    #[serde(default = "default_exponentiation_factor")]
    pub exponentiation_factor: f32,

    /// # Max attempts
    ///
    /// Number of maximum attempts (including the initial) before giving up. Infinite retries if unset. No retries if set to 1.
    #[serde(default)]
    // todo remove once utoipa supports NonZero integers (https://github.com/juhaku/utoipa/pull/1334)
    #[cfg_attr(feature = "utoipa-schema", schema(value_type = Option<usize>, minimum = 1))]
    pub max_attempts: Option<NonZeroUsize>,

    /// # Max interval
    ///
    /// Maximum interval between retries.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    #[serde(default, with = "serde_with::As::<Option<FriendlyDuration>>")]
    pub max_interval: Option<Duration>,

    /// # On max attempts
    ///
    /// Behavior when max attempts are reached.
    #[serde(default)]
    pub on_max_attempts: OnMaxAttempts,
}

impl Default for ServiceRetryPolicyMetadata {
    fn default() -> Self {
        Self {
            initial_interval: default_initial_interval(),
            exponentiation_factor: default_exponentiation_factor(),
            max_attempts: None,
            max_interval: None,
            on_max_attempts: Default::default(),
        }
    }
}

fn default_initial_interval() -> Duration {
    Duration::from_millis(100)
}

fn default_exponentiation_factor() -> f32 {
    2.0
}

// This type is used only for exposing the handler metadata, and not internally. See [ServiceAndHandlerType].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "utoipa-schema", derive(utoipa::ToSchema))]
pub enum HandlerMetadataType {
    Exclusive,
    Shared,
    Workflow,
}

impl From<InvocationTargetType> for Option<HandlerMetadataType> {
    fn from(value: InvocationTargetType) -> Self {
        match value {
            InvocationTargetType::Service => None,
            InvocationTargetType::VirtualObject(h_ty) => match h_ty {
                VirtualObjectHandlerType::Exclusive => Some(HandlerMetadataType::Exclusive),
                VirtualObjectHandlerType::Shared => Some(HandlerMetadataType::Shared),
            },
            InvocationTargetType::Workflow(h_ty) => match h_ty {
                WorkflowHandlerType::Workflow => Some(HandlerMetadataType::Workflow),
                WorkflowHandlerType::Shared => Some(HandlerMetadataType::Shared),
            },
        }
    }
}

/// Handler metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa-schema", derive(utoipa::ToSchema))]
pub struct HandlerMetadata {
    /// # Name
    ///
    /// The handler name.
    pub name: String,

    /// # Type
    ///
    /// The handler type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ty: Option<HandlerMetadataType>,

    /// # Documentation
    ///
    /// Documentation of the handler, as propagated by the SDKs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub documentation: Option<String>,
    /// # Metadata
    ///
    /// Additional handler metadata, as propagated by the SDKs.
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    pub metadata: HashMap<String, String>,

    /// # Idempotency retention
    ///
    /// The retention duration of idempotent requests for this handler. If set, it overrides the value set in the service.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    #[serde(
        with = "serde_with::As::<Option<FriendlyDuration>>",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub idempotency_retention: Option<Duration>,

    /// # Journal retention
    ///
    /// The journal retention. When set, this applies to all requests to this handler.
    ///
    /// In case the invocation has an idempotency key, the `idempotency_retention` caps the maximum `journal_retention` time.
    /// In case this handler is a workflow handler, the `workflow_completion_retention` caps the maximum `journal_retention` time.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    ///
    /// If set, it overrides the value set in the service.
    #[serde(
        with = "serde_with::As::<Option<FriendlyDuration>>",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub journal_retention: Option<Duration>,

    /// # Inactivity timeout
    ///
    /// This timer guards against stalled service/handler invocations. Once it expires,
    /// Restate triggers a graceful termination by asking the service invocation to
    /// suspend (which preserves intermediate progress).
    ///
    /// The 'abort timeout' is used to abort the invocation, in case it doesn't react to
    /// the request to suspend.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    ///
    /// If set, it overrides the value set in the service.
    #[serde(
        with = "serde_with::As::<Option<FriendlyDuration>>",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub inactivity_timeout: Option<Duration>,

    /// # Abort timeout
    ///
    /// This timer guards against stalled service/handler invocations that are supposed to
    /// terminate. The abort timeout is started after the 'inactivity timeout' has expired
    /// and the service/handler invocation has been asked to gracefully terminate. Once the
    /// timer expires, it will abort the service/handler invocation.
    ///
    /// This timer potentially **interrupts** user code. If the user code needs longer to
    /// gracefully terminate, then this value needs to be set accordingly.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    ///
    /// If set, it overrides the value set in the service.
    #[serde(
        with = "serde_with::As::<Option<FriendlyDuration>>",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub abort_timeout: Option<Duration>,

    // TODO(v1.9): remove `enable_lazy_state`; it is superseded by `state_preload_policy` and only
    //  kept for backwards compatibility of the Admin API.
    /// # Enable lazy state
    ///
    /// If true, lazy state will be enabled for all invocations to this service.
    /// This is relevant only for Workflows and Virtual Objects.
    ///
    /// If set, it overrides the value set in the service.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub enable_lazy_state: Option<bool>,

    /// # State preload policy
    ///
    /// Which state is preloaded (sent eagerly) at the start of an invocation to this handler.
    /// This is relevant only for Workflows and Virtual Objects.
    ///
    /// If set, it overrides the service-level policy.
    ///
    /// `"All"` preloads all state eagerly; `{"Partial": ["key", ...]}` preloads only the listed
    /// keys eagerly (an empty list means fully lazy state).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_preload_policy: Option<StatePreloadPolicy>,

    /// # Preemptable
    ///
    /// If true, Restate may suspend invocations of this handler while they wait on an await
    /// point, to free up concurrency capacity for other invocations (eager suspension).
    /// If false, invocations of this handler only suspend when the inactivity timeout fires.
    ///
    /// This is the effective value: the handler's own setting if declared, otherwise the
    /// service's.
    #[serde(default = "restate_serde_util::default::bool::<true>")]
    pub preemptable: bool,

    /// # Public
    ///
    /// If true, this handler can be invoked through the ingress.
    /// If false, this handler can be invoked only from another Restate service.
    #[serde(default = "restate_serde_util::default::bool::<true>")]
    pub public: bool,

    /// # Human readable input description
    ///
    /// If empty, no schema was provided by the user at discovery time.
    pub input_description: String,

    /// # Human readable output description
    ///
    /// If empty, no schema was provided by the user at discovery time.
    pub output_description: String,

    /// # Input JSON Schema
    ///
    /// JSON Schema of the handler input
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_json_schema: Option<serde_json::Value>,

    /// # Output JSON Schema
    ///
    /// JSON Schema of the handler output
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_json_schema: Option<serde_json::Value>,

    /// # Retry policy
    ///
    /// Retry policy overrides applied for this handler.
    #[serde(default)]
    pub retry_policy: HandlerRetryPolicyMetadata,

    /// # Info
    ///
    /// List of configuration/deprecation information related to this handler.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub info: Vec<SchemaInfo>,
}

impl restate_serde_util::MapAsVecItem for HandlerMetadata {
    type Key = String;

    fn key(&self) -> Self::Key {
        self.name.clone()
    }
}

/// # Handler retry policy overrides
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "utoipa-schema", derive(utoipa::ToSchema))]
pub struct HandlerRetryPolicyMetadata {
    /// # Initial Interval
    ///
    /// Initial interval for the first retry attempt.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "serde_with::As::<Option<FriendlyDuration>>"
    )]
    pub initial_interval: Option<Duration>,

    /// # Factor
    ///
    /// The factor to use to compute the next retry attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exponentiation_factor: Option<f32>,

    /// # Max attempts
    ///
    /// Number of maximum attempts (including the initial) before giving up. Infinite retries if unset. No retries if set to 1.
    // todo remove once utoipa supports NonZero integers (https://github.com/juhaku/utoipa/pull/1334)
    #[cfg_attr(feature = "utoipa-schema", schema(value_type = Option<usize>, minimum = 1))]
    pub max_attempts: Option<NonZeroUsize>,

    /// # Max interval
    ///
    /// Maximum interval between retries.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "serde_with::As::<Option<FriendlyDuration>>"
    )]
    pub max_interval: Option<Duration>,

    /// # On max attempts
    ///
    /// Behavior when max attempts are reached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_max_attempts: Option<OnMaxAttempts>,
}

#[cfg(feature = "test-util")]
#[allow(dead_code)]
pub mod test_util {
    use super::*;

    use crate::schema::invocation_target::DEFAULT_IDEMPOTENCY_RETENTION;
    use serde_json::Value;
    use std::collections::HashMap;

    #[derive(Debug, Default, Clone)]
    pub struct MockServiceMetadataResolver(HashMap<String, ServiceMetadata>);

    impl MockServiceMetadataResolver {
        pub fn add(&mut self, service_metadata: ServiceMetadata) {
            self.0
                .insert(service_metadata.name.clone(), service_metadata);
        }
    }

    impl ServiceMetadataResolver for MockServiceMetadataResolver {
        fn resolve_latest_service(&self, service_name: impl AsRef<str>) -> Option<ServiceMetadata> {
            self.0.get(service_name.as_ref()).cloned()
        }

        fn resolve_latest_service_openapi(
            &self,
            _service_name: impl AsRef<str>,
            _ingress_address: AdvertisedAddress<HttpIngressPort>,
        ) -> Option<Value> {
            Some(Value::Null)
        }

        fn list_services(&self) -> Vec<ServiceMetadata> {
            self.0.values().cloned().collect()
        }

        fn list_service_names(&self) -> Vec<String> {
            self.0.values().map(|s| s.name.clone()).collect()
        }
    }

    impl ServiceMetadata {
        pub fn mock_service(
            name: impl AsRef<str>,
            handlers: impl IntoIterator<Item = impl AsRef<str>>,
        ) -> Self {
            Self {
                name: name.as_ref().to_string(),
                handlers: handlers
                    .into_iter()
                    .map(|s| {
                        (
                            s.as_ref().to_string(),
                            HandlerMetadata {
                                name: s.as_ref().to_string(),
                                ty: None,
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
                        )
                    })
                    .collect(),
                ty: ServiceType::Service,
                documentation: None,
                metadata: Default::default(),
                deployment_id: Default::default(),
                revision: 0,
                public: true,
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
            }
        }

        pub fn mock_virtual_object(
            name: impl AsRef<str>,
            handlers: impl IntoIterator<Item = impl AsRef<str>>,
        ) -> Self {
            Self {
                name: name.as_ref().to_string(),
                handlers: handlers
                    .into_iter()
                    .map(|s| {
                        (
                            s.as_ref().to_string(),
                            HandlerMetadata {
                                name: s.as_ref().to_string(),
                                ty: Some(HandlerMetadataType::Exclusive),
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
                        )
                    })
                    .collect(),
                ty: ServiceType::VirtualObject,
                documentation: None,
                metadata: Default::default(),
                deployment_id: Default::default(),
                revision: 0,
                public: true,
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
            }
        }
    }
}
