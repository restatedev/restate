// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use axum::Json;
use axum::extract::{Path, Query, State};
use bytes::Bytes;
use http::StatusCode;
use serde::Deserialize;
use tracing::{debug, warn};

use restate_admin_rest_model::services::ListServicesResponse;
use restate_admin_rest_model::services::*;
use restate_core::TaskCenter;
use restate_core::network::TransportConnect;
use restate_errors::warn_it;
use restate_ingestion_client::Ingestion;
use restate_types::config::Configuration;
use restate_types::identifiers::{ServiceId, WithPartitionKey};
use restate_types::logs::{BodyWithKeys, Keys};
use restate_types::schema::registry::MetadataService;
use restate_types::schema::service::ServiceMetadata;
use restate_types::state_mut::ExternalStateMutation;
use restate_types::{Scope, schema};
use restate_wal_protocol::v2;
use restate_wal_protocol::v2::commands;

use super::deployments::check_deployment_tags_supported;
use super::error::*;
use crate::state::AdminServiceState;

#[derive(Debug, Default, Deserialize, utoipa::IntoParams)]
pub struct DeploymentTagParams {
    /// Deployment tag. If set, the revision of the service that the tag routes new invocations
    /// to, instead of the one that the invocations without a tag go to. Since v1.8.2.
    pub tag: Option<String>,
}

impl DeploymentTagParams {
    /// The deployment tag, validated.
    pub(crate) fn validated(self) -> Result<Option<String>, MetaApiError> {
        let Some(tag) = self.tag else {
            return Ok(None);
        };
        schema::deployment::validate_deployment_tag(&tag)
            .map_err(|err| MetaApiError::InvalidField("tag", err.to_string()))?;
        check_deployment_tags_supported()?;
        Ok(Some(tag))
    }
}

/// List services
///
/// Returns a list of all registered services, including their metadata and configuration.
#[utoipa::path(
    get,
    path = "/services",
    operation_id = "list_services",
    tag = "service",
    responses(
        (status = 200, description = "List of all registered services with their metadata", body = ListServicesResponse),
        MetaApiError
    )
)]
pub async fn list_services<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
) -> Result<Json<ListServicesResponse>, MetaApiError>
where
    Metadata: MetadataService,
{
    let services = state.schema_registry.list_services();

    Ok(ListServicesResponse { services }.into())
}

/// Get service
///
/// Returns detailed metadata about a specific service, including its type, handlers, and configuration settings.
#[utoipa::path(
    get,
    path = "/services/{service}",
    operation_id = "get_service",
    tag = "service",
    params(
        ("service" = String, Path, description = "Fully qualified service name."),
        DeploymentTagParams,
    ),
    responses(
        (status = 200, description = "Service metadata including type, revision, handlers, and configuration", body = ServiceMetadata),
        MetaApiError
    )
)]
pub async fn get_service<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path(service_name): Path<String>,
    Query(tag): Query<DeploymentTagParams>,
) -> Result<Json<ServiceMetadata>, MetaApiError>
where
    Metadata: MetadataService,
{
    let tag = tag.validated()?;
    state
        .schema_registry
        .get_service(&service_name, tag.as_deref())
        .map(Into::into)
        .ok_or_else(|| MetaApiError::ServiceNotFound(service_name))
}

/// Get service OpenAPI definition
///
/// Returns the OpenAPI 3.1 specification for the service, describing all handlers and their request/response schemas.
#[utoipa::path(
    get,
    path = "/services/{service}/openapi",
    operation_id = "get_service_openapi",
    tag = "service",
    params(
        ("service" = String, Path, description = "Fully qualified service name."),
        DeploymentTagParams,
    ),
    responses(
        (status = 200, description = "OpenAPI 3.1 specification document describing the service's API", body = serde_json::Value),
        MetaApiError
    )
)]
pub async fn get_service_openapi<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path(service_name): Path<String>,
    Query(tag): Query<DeploymentTagParams>,
) -> Result<Json<serde_json::Value>, MetaApiError>
where
    Metadata: MetadataService,
{
    let tag = tag.validated()?;
    // TODO return correct vnd type
    // TODO accept content negotiation for yaml
    let ingress_address = TaskCenter::with_current(|tc| {
        Configuration::pinned()
            .ingress
            .advertised_address(tc.address_book())
    });
    state
        .schema_registry
        .get_service_openapi(&service_name, tag.as_deref(), ingress_address)
        .map(Into::into)
        .ok_or_else(|| MetaApiError::ServiceNotFound(service_name))
}

/// Modify service configuration
///
/// Updates the configuration of a registered service, such as public visibility, retention policies, and timeout settings.
/// With `tag`, it updates the revision of the service that the deployment tag routes new invocations to.
/// Note: Service re-discovery will update these settings based on the service endpoint configuration.
#[utoipa::path(
    patch,
    path = "/services/{service}",
    operation_id = "modify_service",
    tag = "service",
    params(
        ("service" = String, Path, description = "Fully qualified service name."),
        DeploymentTagParams,
    ),
    responses(
        (status = 200, description = "Service configuration updated successfully", body = ServiceMetadata),
        MetaApiError
    )
)]
pub async fn modify_service<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path(service_name): Path<String>,
    Query(tag): Query<DeploymentTagParams>,
    Json(ModifyServiceRequest {
        public,
        idempotency_retention,
        workflow_completion_retention,
        journal_retention,
        inactivity_timeout,
        abort_timeout,
    }): Json<ModifyServiceRequest>,
) -> Result<Json<ServiceMetadata>, MetaApiError>
where
    Metadata: MetadataService,
{
    let tag = tag.validated()?;
    let modify_request = schema::registry::ModifyServiceRequest {
        public,
        idempotency_retention,
        journal_retention,
        workflow_completion_retention,
        inactivity_timeout,
        abort_timeout,
    };

    if modify_request.public.is_none()
        && modify_request.idempotency_retention.is_none()
        && modify_request.journal_retention.is_none()
        && modify_request.workflow_completion_retention.is_none()
        && modify_request.inactivity_timeout.is_none()
        && modify_request.abort_timeout.is_none()
    {
        // No need to do anything
        return get_service(
            State(state),
            Path(service_name),
            Query(DeploymentTagParams { tag }),
        )
        .await;
    }

    let response = state
        .schema_registry
        .modify_service(service_name, tag, modify_request)
        .await
        .inspect_err(|e| warn_it!(e))?;

    Ok(response.into())
}

/// Modify service state
///
/// Modifies the K/V state of a Virtual Object. For a detailed description of this API and how to use it, see the [state documentation](https://docs.restate.dev/services/introspection#inspecting-application-state).
#[utoipa::path(
    post,
    path = "/services/{service}/state",
    operation_id = "modify_service_state",
    tag = "service",
    params(
        ("service" = String, Path, description = "Fully qualified service name."),
    ),
    responses(
        (status = 202, description = "State modification request accepted and will be applied asynchronously"),
        MetaApiError
    )
)]
pub async fn modify_service_state<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(mut state): State<
        AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>,
    >,
    Path(service_name): Path<String>,
    Json(ModifyServiceStateRequest {
        version,
        object_key,
        scope,
        new_state,
    }): Json<ModifyServiceStateRequest>,
) -> Result<StatusCode, MetaApiError>
where
    Metadata: MetadataService,
    Transport: TransportConnect,
{
    // The type of a service is the same on all routes, a service might only have tagged ones.
    if let Some(ty) = state.schema_registry.get_any_service_type(&service_name) {
        if !ty.has_state() {
            return Err(MetaApiError::UnsupportedOperation("modify state", ty));
        }
    } else if new_state.is_empty() {
        // could be a deleted service; we still want to allow state to be cleared, so lets continue given that the new state is empty
        debug!(
            rpc.service = service_name,
            "Attempting to delete state for service that does not exist in the registry (perhaps deleted)"
        );
    } else {
        return Err(MetaApiError::ServiceNotFound(service_name));
    }

    let scope = if let Some(scope) = scope {
        Some(Scope::try_non_interned(&scope).map_err(MetaApiError::BadScope)?)
    } else {
        None
    };

    let service_id = ServiceId::new(scope, service_name, object_key);

    let new_state = new_state
        .into_iter()
        .map(|(k, v)| (Bytes::from(k), v))
        .collect();

    let partition_key = service_id.partition_key();
    let patch_state =
        ExternalStateMutation::new(service_id, version, new_state).with_generated_id();

    let envelop = v2::Envelope::new(
        v2::Dedup::None,
        commands::PatchStateCommand::from(patch_state),
    );

    let result = state
        .ingestion_client
        .ingest(
            partition_key,
            BodyWithKeys::new(envelop.into_raw(), Keys::Single(partition_key)),
        )
        .await
        .map_err(|err| {
            warn!("Could not ingest state patching command: {err}");
            MetaApiError::Internal(
                "Failed sending state patching command to the cluster.".to_owned(),
            )
        })?;

    if let Err(err) = result.await {
        warn!("Could not ingest state patching command: {err}");
        Err(MetaApiError::Internal(
            "Failed sending state patching command to the cluster.".to_owned(),
        ))
    } else {
        Ok(StatusCode::ACCEPTED)
    }
}
