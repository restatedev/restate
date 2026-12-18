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
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use restate_types::schema::service::ServiceMetadata;
use restate_util_time::FriendlyDuration;

/// List of all registered services.
#[cfg_attr(feature = "schema", derive(utoipa::ToSchema))]
#[derive(Debug, Serialize, Deserialize)]
pub struct ListServicesResponse {
    pub services: Vec<ServiceMetadata>,
}

/// Changes to the configuration of a service.
///
/// Only the options that are set are changed.
#[cfg_attr(feature = "schema", derive(utoipa::ToSchema))]
#[derive(Debug, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ModifyServiceRequest(
    #[cfg_attr(feature = "schema", schema(inline))] pub ConfigurationPatch,
);

/// Options of a service or handler configuration to change.
#[cfg_attr(feature = "schema", derive(utoipa::ToSchema))]
#[derive(Debug, Serialize, Deserialize)]
pub struct ConfigurationPatch {
    /// # Public
    ///
    /// If true, the service/handler can be invoked through the ingress.
    /// If false, the service/handler can be invoked only from another Restate service.
    #[serde(default)]
    pub public: Option<bool>,

    /// # Idempotency retention
    ///
    /// Modify the retention of idempotent requests. This cannot be set on the `run` handler of a workflow.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    #[serde(default, with = "serde_with::As::<Option<FriendlyDuration>>")]
    pub idempotency_retention: Option<Duration>,

    /// # Workflow completion retention
    ///
    /// Modify the retention of the workflow completion. This can be modified only for workflow services, or for their `run` handler!
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    #[serde(default, with = "serde_with::As::<Option<FriendlyDuration>>")]
    pub workflow_completion_retention: Option<Duration>,

    /// # Journal retention
    ///
    /// Modify the journal retention. When set on a service, this applies to all requests to all handlers of this service.
    ///
    /// In case the invocation has an idempotency key, the `idempotency_retention` caps the maximum `journal_retention` time.
    /// In case the invocation targets a workflow handler, the `workflow_completion_retention` caps the maximum `journal_retention` time.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    #[serde(default, with = "serde_with::As::<Option<FriendlyDuration>>")]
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
    /// This overrides the default inactivity timeout set in invoker options.
    #[serde(default, with = "serde_with::As::<Option<FriendlyDuration>>")]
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
    /// This overrides the default abort timeout set in invoker options.
    #[serde(default, with = "serde_with::As::<Option<FriendlyDuration>>")]
    pub abort_timeout: Option<Duration>,
}

impl From<ConfigurationPatch> for restate_types::schema::registry::ModifyServiceRequest {
    fn from(
        ConfigurationPatch {
            public,
            idempotency_retention,
            workflow_completion_retention,
            journal_retention,
            inactivity_timeout,
            abort_timeout,
        }: ConfigurationPatch,
    ) -> Self {
        Self {
            public,
            idempotency_retention,
            journal_retention,
            workflow_completion_retention,
            inactivity_timeout,
            abort_timeout,
        }
    }
}

#[cfg_attr(feature = "schema", derive(utoipa::ToSchema))]
#[derive(Debug, Serialize, Deserialize)]
pub struct ModifyServiceStateRequest {
    /// # Version
    ///
    /// If set, the latest version of the state is compared with this value and the operation will fail
    /// when the versions differ.
    pub version: Option<String>,

    /// # Service key
    ///
    /// To what virtual object key to apply this change
    pub object_key: String,

    /// # Scope
    ///
    /// Optional scope for the virtual object instance. When set, targets the scoped
    /// instance instead of the unscoped one. Since v1.7.0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,

    /// # New State
    ///
    /// The new state to replace the previous state with
    #[cfg_attr(feature = "schema", schema(value_type = HashMap<String, Vec<u8>>))]
    pub new_state: HashMap<String, Bytes>,
}
