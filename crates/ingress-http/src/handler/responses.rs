// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::handler::Handler;
use crate::handler::error::HandlerError;
use bytes::Bytes;
use chrono::DateTime;
use http::{HeaderName, Response, header};
use http_body_util::Full;
use restate_types::Versioned;
use restate_types::errors::GONE_INVOCATION_ERROR;
use restate_types::invocation::InvocationTarget;
use restate_types::invocation::client::{InvocationOutput, InvocationOutputResponse};
use restate_types::schema::invocation_target::{
    InvocationTargetMetadata, InvocationTargetResolver, RequestedRetentions,
};
use tracing::{info, trace};

pub(crate) const IDEMPOTENCY_EXPIRES: HeaderName = HeaderName::from_static("idempotency-expires");
/// Contains the string representation of the invocation id
pub(crate) const X_RESTATE_ID: HeaderName = HeaderName::from_static("x-restate-id");

/// Metadata to answer for an invocation of a service the local registry doesn't know (created
/// through the generic invoke endpoint): the default output rules.
pub(crate) fn unregistered_target_metadata(
    invocation_target: &InvocationTarget,
) -> InvocationTargetMetadata {
    InvocationTargetMetadata::from_external_semantics(
        invocation_target.invocation_target_ty(),
        RequestedRetentions::default(),
    )
}

impl<Schemas, Dispatcher> Handler<Schemas, Dispatcher>
where
    Schemas: InvocationTargetResolver + Versioned,
{
    /// Resolves the metadata used to set the content type of an invocation output. A service the
    /// loaded schema doesn't know gets the default output rules (it was invoked through the
    /// generic invoke endpoint).
    pub(crate) fn resolve_output_metadata(
        &self,
        invocation_target: &InvocationTarget,
    ) -> Result<InvocationTargetMetadata, HandlerError> {
        let schemas = self.schemas.pinned();
        match schemas.resolve_latest_invocation_target(
            invocation_target.service_name(),
            invocation_target.handler_name(),
        ) {
            Some(metadata) => Ok(metadata),
            // A lookup miss is only conclusive once the schema has been loaded.
            None if schemas.valid() => Ok(unregistered_target_metadata(invocation_target)),
            None => Err(HandlerError::SchemaNotReady),
        }
    }
}

impl<Schemas, Dispatcher> Handler<Schemas, Dispatcher> {
    pub(crate) fn reply_with_invocation_response(
        InvocationOutput {
            response,
            invocation_id,
            completion_expiry_time,
            ..
        }: InvocationOutput,
        invocation_target_metadata_retriever: impl FnOnce(
            &InvocationTarget,
        ) -> Result<
            InvocationTargetMetadata,
            HandlerError,
        >,
    ) -> Result<Response<Full<Bytes>>, HandlerError> {
        // Prepare response metadata
        let mut response_builder = hyper::Response::builder();

        // Add invocation id if any
        if let Some(id) = invocation_id {
            response_builder = response_builder.header(X_RESTATE_ID, id.to_string());
        }

        // Add idempotency expiry time if available
        if let Some(expiry_time) = completion_expiry_time {
            response_builder = response_builder.header(
                IDEMPOTENCY_EXPIRES,
                DateTime::from_timestamp_millis(expiry_time.as_u64() as i64)
                    .expect("conversion to chrono should work")
                    .to_rfc3339(),
            );
        }

        match response {
            InvocationOutputResponse::Success(invocation_target, response_payload) => {
                trace!(rpc.response = ?response_payload, "Complete external HTTP request successfully");

                // Resolve invocation target metadata.
                // We need it for the output content type.
                let invocation_target_metadata =
                    invocation_target_metadata_retriever(&invocation_target)?;

                // Write out the content-type, if any
                // TODO fix https://github.com/restatedev/restate/issues/1496
                if let Some(ct) = invocation_target_metadata
                    .output_rules
                    .infer_content_type(response_payload.is_empty())
                {
                    response_builder = response_builder.header(header::CONTENT_TYPE, ct)
                }

                Ok(response_builder.body(Full::new(response_payload)).unwrap())
            }
            InvocationOutputResponse::Failure(error) => {
                info!(rpc.response = ?error, "Complete external HTTP request with a failure");
                Ok(HandlerError::Invocation(error).fill_builder(response_builder))
            }
            InvocationOutputResponse::Gone => {
                Ok(HandlerError::Invocation(GONE_INVOCATION_ERROR).fill_builder(response_builder))
            }
        }
    }
}
