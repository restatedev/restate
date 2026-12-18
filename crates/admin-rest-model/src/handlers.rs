// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use restate_types::schema::service::HandlerMetadata;
use restate_util_time::FriendlyDuration;

/// List of all the handlers of a service
#[cfg_attr(feature = "schema", derive(utoipa::ToSchema))]
#[derive(Debug, Serialize, Deserialize)]
pub struct ListServiceHandlersResponse {
    pub handlers: Vec<HandlerMetadata>,
}

#[cfg_attr(feature = "schema", derive(utoipa::ToSchema))]
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct ModifyHandlerRequest {
    /// # Public
    ///
    /// If true, the handler can be invoked through the ingress.
    /// If false, the handler can be invoked only from another Restate service.
    ///
    /// This overrides the value set on the service.
    #[serde(default)]
    pub public: Option<bool>,

    /// # Idempotency retention
    ///
    /// Modify the retention of idempotent requests for this handler. This cannot be set on the workflow `run` handler.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    ///
    /// This overrides the value set on the service.
    #[serde(default, with = "serde_with::As::<Option<FriendlyDuration>>")]
    pub idempotency_retention: Option<Duration>,

    /// # Workflow completion retention
    ///
    /// Modify the retention of the workflow completion. This can be set only on the workflow `run` handler!
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    ///
    /// This overrides the value set on the service.
    #[serde(default, with = "serde_with::As::<Option<FriendlyDuration>>")]
    pub workflow_completion_retention: Option<Duration>,

    /// # Journal retention
    ///
    /// Modify the journal retention for this handler.
    ///
    /// In case the invocation has an idempotency key, the `idempotency_retention` caps the maximum `journal_retention` time.
    /// In case the invocation targets a workflow handler, the `workflow_completion_retention` caps the maximum `journal_retention` time.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    ///
    /// This overrides the value set on the service.
    #[serde(default, with = "serde_with::As::<Option<FriendlyDuration>>")]
    pub journal_retention: Option<Duration>,

    /// # Inactivity timeout
    ///
    /// This timer guards against stalled handler invocations. Once it expires,
    /// Restate triggers a graceful termination by asking the handler invocation to
    /// suspend (which preserves intermediate progress).
    ///
    /// The 'abort timeout' is used to abort the invocation, in case it doesn't react to
    /// the request to suspend.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    ///
    /// This overrides the inactivity timeout set on the service and the default one set in invoker options.
    #[serde(default, with = "serde_with::As::<Option<FriendlyDuration>>")]
    pub inactivity_timeout: Option<Duration>,

    /// # Abort timeout
    ///
    /// This timer guards against stalled handler invocations that are supposed to
    /// terminate. The abort timeout is started after the 'inactivity timeout' has expired
    /// and the handler invocation has been asked to gracefully terminate. Once the
    /// timer expires, it will abort the handler invocation.
    ///
    /// This timer potentially **interrupts** user code. If the user code needs longer to
    /// gracefully terminate, then this value needs to be set accordingly.
    ///
    /// Can be configured using the [`jiff::fmt::friendly`](https://docs.rs/jiff/latest/jiff/fmt/friendly/index.html) format or ISO8601, for example `5 hours`.
    ///
    /// This overrides the abort timeout set on the service and the default one set in invoker options.
    #[serde(default, with = "serde_with::As::<Option<FriendlyDuration>>")]
    pub abort_timeout: Option<Duration>,
}
