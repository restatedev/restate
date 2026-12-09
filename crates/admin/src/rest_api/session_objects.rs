// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Queries of a session object's state, for the UI: the leader of the object's partition runs
//! its hidden `__query` handler, without making it an invocation. The request body is the
//! handler's input, and the response body what it returned.

use axum::Json;
use axum::extract::{Path, State};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use http::StatusCode;
use http::header::CONTENT_TYPE;

use restate_types::identifiers::{PartitionProcessorRpcRequestId, ServiceId};
use restate_types::invocation::client::InvocationClient;
use restate_types::net::partition_processor::QuerySessionObjectRpcResponse;

use super::ErrorDescriptionResponse;
use crate::state::AdminServiceState;

pub(crate) async fn query<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path((service, key)): Path<(String, String)>,
    body: Bytes,
) -> Response
where
    Invocations: InvocationClient,
{
    let service_id = ServiceId::new(None, service.clone(), key);
    let response = match state
        .invocation_client
        .query_session_object(PartitionProcessorRpcRequestId::new(), service_id, body)
        .await
    {
        Ok(response) => response,
        Err(err) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("Error when routing the request within restate: {err}"),
            );
        }
    };
    match response {
        QuerySessionObjectRpcResponse::Output { body } => {
            ([(CONTENT_TYPE, "application/json")], body).into_response()
        }
        QuerySessionObjectRpcResponse::Failure { code, message } => error(
            u16::try_from(code)
                .ok()
                .and_then(|code| StatusCode::from_u16(code).ok())
                .filter(|code| code.is_client_error() || code.is_server_error())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            message,
        ),
        QuerySessionObjectRpcResponse::NotSessionObject => error(
            StatusCode::NOT_FOUND,
            format!("The service '{service}' does not exist, or is not a session object"),
        ),
        QuerySessionObjectRpcResponse::Busy => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "No invoker capacity to run the query now, retry later".to_owned(),
        ),
        QuerySessionObjectRpcResponse::Failed { message } => {
            error(StatusCode::INTERNAL_SERVER_ERROR, message)
        }
        QuerySessionObjectRpcResponse::Unknown => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Unexpected response from the partition processor".to_owned(),
        ),
    }
}

fn error(status: StatusCode, message: String) -> Response {
    (
        status,
        Json(ErrorDescriptionResponse {
            message,
            restate_code: None,
        }),
    )
        .into_response()
}
