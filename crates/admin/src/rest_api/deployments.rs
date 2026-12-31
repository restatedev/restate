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
use std::time::SystemTime;

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::{Extension, Json};
use http::{HeaderName, HeaderValue, Method, Uri};
use serde::Deserialize;

use restate_admin_rest_model::deployments::*;
use restate_admin_rest_model::invocations::BATCH_OPERATION_MAX_SIZE;
use restate_admin_rest_model::version::AdminApiVersion;
use restate_errors::warn_it;
use restate_serde_util::SerdeableHeaderHashMap;
use restate_types::config::Configuration;
use restate_types::deployment::{HttpDeploymentAddress, LambdaDeploymentAddress};
use restate_types::identifiers::{DeploymentId, InvalidLambdaARN, ServiceRevision};
use restate_types::schema;
use restate_types::schema::deployment::{Deployment, DeploymentIdOrVersionId, DeploymentType};
use restate_types::schema::registry::{
    AddDeploymentResult, AllowBreakingChanges, ApplyMode, DeleteDeploymentsResult, DiscoveryClient,
    MetadataService, Overwrite, TelemetryClient, effective_http_patch_inputs, validate_http_auth,
};
use restate_types::schema::service::ServiceMetadata;

use super::error::*;
use crate::generate_meta_api_error;
use crate::state::AdminServiceState;

/// Register deployment
///
/// Registers a new deployment (HTTP or Lambda). Restate will invoke the endpoint to discover available services and handlers,
/// and make them available for invocation. For more information, see the [deployment documentation](https://docs.restate.dev/services/versioning#registering-a-deployment).
#[utoipa::path(
    post,
    path = "/deployments",
    operation_id = "create_deployment",
    tag = "deployment",
    request_body = RegisterDeploymentRequest,
    responses(
        (status = 200, description = "Deployment already exists. No change if force = false, services overwritten if force = true", body = RegisterDeploymentResponse, headers(
            ("Location" = String, description = "URI of the deployment")
        )),
        (status = 201, description = "Deployment created successfully and services discovered", body = RegisterDeploymentResponse, headers(
            ("Location" = String, description = "URI of the created deployment")
        )),
        MetaApiError
    )
)]
pub async fn create_deployment<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Extension(version): Extension<AdminApiVersion>,
    Json(payload): Json<RegisterDeploymentRequest>,
) -> Result<impl IntoResponse, MetaApiError>
where
    Metadata: MetadataService,
    Discovery: DiscoveryClient,
    Telemetry: TelemetryClient,
{
    // -- Bunch of data structures mapping back and forth
    let (force, breaking, dry_run, version_id, latest) = match &payload {
        RegisterDeploymentRequest::Http {
            breaking,
            dry_run,
            force,
            version_id,
            latest,
            ..
        }
        | RegisterDeploymentRequest::Lambda {
            breaking,
            dry_run,
            force,
            version_id,
            latest,
            ..
        } => (*force, *breaking, *dry_run, version_id.clone(), *latest),
    };
    let latest = latest.unwrap_or(true);
    let (allow_breaking, overwrite) =
        // Force defaults to true only in admin api version 1 or 2
        if force.unwrap_or(version == AdminApiVersion::V1 || version == AdminApiVersion::V2) {
            (AllowBreakingChanges::Yes, Overwrite::Yes)
        } else if breaking {
            (AllowBreakingChanges::Yes, Overwrite::No)
        } else {
            (AllowBreakingChanges::No, Overwrite::No)
        };
    let apply_mode = if dry_run {
        ApplyMode::DryRun
    } else {
        ApplyMode::Apply
    };
    let request = match payload {
        RegisterDeploymentRequest::Http {
            uri,
            additional_headers,
            metadata,
            use_http_11,
            auth,
            ..
        } => {
            validate_uri(&uri)?;
            let additional_headers: HashMap<HeaderName, HeaderValue> =
                additional_headers.unwrap_or_default().into();
            validate_additional_headers(&additional_headers)?;
            let persisted_auth = if let Some(wire_auth) = auth {
                validate_gcp_federation_admission(
                    version,
                    Configuration::pinned()
                        .common
                        .experimental
                        .is_gcp_workload_identity_federation_enabled(),
                    &wire_auth,
                )?;
                let HttpAuth::GoogleIdToken(google_auth) = &wire_auth;
                validate_http_auth(
                    &uri,
                    Some(&additional_headers),
                    google_auth.allow_insecure_transport,
                )?;
                let persisted = wire_auth
                    .into_persisted(&uri)
                    .map_err(|e| MetaApiError::InvalidField(e.field(), e.to_string()))?;
                Some(persisted)
            } else {
                None
            };

            schema::registry::RegisterDeploymentRequest {
                deployment_address: HttpDeploymentAddress::new(uri)
                    .with_auth(persisted_auth)
                    .into(),
                additional_headers,
                metadata,
                use_http_11,
                allow_breaking,
                overwrite,
                apply_mode,
                version_id,
                latest,
            }
        }
        RegisterDeploymentRequest::Lambda {
            arn,
            assume_role_arn,
            additional_headers,
            metadata,
            ..
        } => {
            let additional_headers: HashMap<HeaderName, HeaderValue> =
                additional_headers.unwrap_or_default().into();
            validate_additional_headers(&additional_headers)?;
            schema::registry::RegisterDeploymentRequest {
                deployment_address: LambdaDeploymentAddress::new(
                    arn.parse().map_err(|e: InvalidLambdaARN| {
                        MetaApiError::InvalidField("arn", e.to_string())
                    })?,
                    assume_role_arn,
                )
                .into(),
                additional_headers,
                metadata,
                use_http_11: false,
                allow_breaking,
                overwrite,
                apply_mode,
                version_id,
                latest,
            }
        }
    };

    // -- Perform the registration with the schema registry
    let (result, deployment, services) = state
        .schema_registry
        .register_deployment(request)
        .await
        .inspect_err(|e| warn_it!(e))?;

    // -- Map response
    let status_code = match result {
        AddDeploymentResult::Created => StatusCode::CREATED,
        AddDeploymentResult::Unchanged => {
            if version == AdminApiVersion::Unknown || version.as_repr() >= 3 {
                StatusCode::OK
            } else {
                return Err(MetaApiError::Conflict(format!(
                    "deployment {} already exists",
                    deployment.id
                )));
            }
        }
        AddDeploymentResult::Overwritten => {
            if version == AdminApiVersion::Unknown || version.as_repr() >= 3 {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            }
        }
    };

    Ok((
        status_code,
        [(header::LOCATION, format!("deployments/{}", deployment.id))],
        Json(to_register_response(deployment, services)),
    ))
}

/// Get deployment
///
/// Returns detailed information about a registered deployment, including deployment metadata and the services it exposes.
#[utoipa::path(
    get,
    path = "/deployments/{deployment}",
    operation_id = "get_deployment",
    tag = "deployment",
    params(
        ("deployment" = String, Path, description = "Deployment id or deployment version id"),
    ),
    responses(
        (status = 200, description = "Deployment details including services and configuration", body = DetailedDeploymentResponse),
        MetaApiError
    )
)]
pub async fn get_deployment<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path(deployment): Path<DeploymentIdOrVersionId>,
) -> Result<Json<DetailedDeploymentResponse>, MetaApiError>
where
    Metadata: MetadataService,
{
    let (deployment, services) = state
        .schema_registry
        .get_deployment_and_services(&deployment)
        .ok_or_else(|| MetaApiError::DeploymentNotFound(deployment.to_string()))?;

    Ok(to_detailed_deployment_response(deployment, services).into())
}

/// List deployments
///
/// Returns a list of all registered deployments, including their endpoints and associated services.
#[utoipa::path(
    get,
    path = "/deployments",
    operation_id = "list_deployments",
    tag = "deployment",
    responses(
        (status = 200, description = "List of all registered deployments with their metadata", body = ListDeploymentsResponse)
    )
)]
pub async fn list_deployments<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
) -> Json<ListDeploymentsResponse>
where
    Metadata: MetadataService,
{
    let deployments = state
        .schema_registry
        .list_deployments()
        .into_iter()
        .map(|(deployment, services)| to_deployment_response(deployment, services))
        .collect();

    ListDeploymentsResponse { deployments }.into()
}

#[derive(Debug, Deserialize, utoipa::IntoParams)]
pub struct DeleteDeploymentParams {
    /// If true, the deployment will be forcefully deleted. This might break in-flight invocations, use with caution.
    pub force: Option<bool>,
}

/// Delete deployment
///
/// Delete a deployment. Currently, only forced deletions are supported.
/// **Use with caution**: forcing a deployment deletion can break in-flight invocations.
#[utoipa::path(
    delete,
    path = "/deployments/{deployment}",
    operation_id = "delete_deployment",
    tag = "deployment",
    params(
        ("deployment" = String, Path, description = "Deployment id or deployment version id"),
        DeleteDeploymentParams
    ),
    responses(
        (status = 202, description = "Deployment deletion accepted and will be processed asynchronously"),
        DeleteDeploymentError
    )
)]
pub async fn delete_deployment<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path(deployment): Path<DeploymentIdOrVersionId>,
    Query(DeleteDeploymentParams { force }): Query<DeleteDeploymentParams>,
) -> Result<StatusCode, DeleteDeploymentError>
where
    Metadata: MetadataService,
{
    if force != Some(true) {
        return Err(GracefulDeploymentDeletionNotSupportedError.into());
    }
    state
        .schema_registry
        .delete_deployment(&deployment)
        .await
        .inspect_err(|e| warn_it!(e))
        .map_err(MetaApiError::from)?;
    Ok(StatusCode::ACCEPTED)
}

generate_meta_api_error!(DeleteDeploymentError: [GracefulDeploymentDeletionNotSupportedError, MetaApiError]);

generate_meta_api_error!(BulkDeleteDeploymentsError: [InvalidRequestBodyError, BatchTooLargeError, GracefulDeploymentDeletionNotSupportedError, MetaApiError]);

/// Bulk delete deployments
///
/// Delete up to 1000 deployments at once. Duplicate ids are ignored, and an empty list succeeds with empty
/// results. The request is rejected as a whole if it lists more than 1000 ids, or a malformed id.
///
/// All the existing deployments of the request are deleted together, with a single update of the schema.
/// Deployments that can't be deleted, e.g. because they don't exist, are reported in `failed`, with a
/// machine-readable `reason`, without failing the others.
///
/// Currently, only forced deletions are supported.
/// **Use with caution**: forcing a deployment deletion can break in-flight invocations.
#[utoipa::path(
    post,
    path = "/deployments/bulk-delete",
    operation_id = "bulk_delete_deployments",
    tag = "deployment",
    request_body = BulkDeleteDeploymentsRequest,
    responses(
        (status = 200, description = "The deployments that were deleted, and the ones that were not.", body = BulkDeleteDeploymentsResponse),
        (status = 400, response = meta_api_error::BadRequest),
        GracefulDeploymentDeletionNotSupportedError,
        (status = 500, response = meta_api_error::InternalServerError),
    )
)]
pub async fn bulk_delete_deployments<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    payload: Result<Json<BulkDeleteDeploymentsRequest>, JsonRejection>,
) -> Result<Json<BulkDeleteDeploymentsResponse>, BulkDeleteDeploymentsError>
where
    Metadata: MetadataService,
{
    let Json(request) = payload.map_err(InvalidRequestBodyError)?;
    let deployment_ids = validate_bulk_delete(request)?;

    let DeleteDeploymentsResult { deleted, not_found } = state
        .schema_registry
        .delete_deployments(deployment_ids)
        .await
        .inspect_err(|e| warn_it!(e))
        .map_err(MetaApiError::from)?;

    Ok(Json(BulkDeleteDeploymentsResponse {
        succeeded: deleted,
        failed: not_found
            .into_iter()
            .map(|deployment_id| FailedDeploymentDeletion {
                deployment_id,
                reason: DeploymentDeletionFailureReason::NotFound,
                error: MetaApiError::DeploymentNotFound(deployment_id.to_string()).to_string(),
            })
            .collect(),
    }))
}

/// Validates the whole bulk delete request before deleting anything, and returns the deployments
/// to delete. An empty list is a success, whatever `force` says.
fn validate_bulk_delete(
    BulkDeleteDeploymentsRequest {
        deployment_ids,
        force,
    }: BulkDeleteDeploymentsRequest,
) -> Result<Vec<DeploymentId>, BulkDeleteDeploymentsError> {
    if deployment_ids.len() > BATCH_OPERATION_MAX_SIZE {
        return Err(BatchTooLargeError(deployment_ids.len(), BATCH_OPERATION_MAX_SIZE).into());
    }
    if !force && !deployment_ids.is_empty() {
        return Err(GracefulDeploymentDeletionNotSupportedError.into());
    }
    Ok(deployment_ids)
}

/// Update deployment
///
/// Updates an existing deployment configuration, such as the endpoint address or invocation headers.
/// By default, service schemas are not re-discovered. Set `overwrite: true` to trigger re-discovery.
#[utoipa::path(
    patch,
    path = "/deployments/{deployment}",
    operation_id = "update_deployment",
    tag = "deployment",
    params(
        ("deployment" = String, Path, description = "Deployment id or deployment version id"),
    ),
    responses(
        (status = 200, description = "Deployment updated successfully. Address and invocation options are updated. Service schemas are only updated if overwrite was set to true.", body = DetailedDeploymentResponse),
        MetaApiError
    )
)]
pub async fn update_deployment<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Extension(version): Extension<AdminApiVersion>,
    method: Method,
    Path(deployment): Path<DeploymentIdOrVersionId>,
    Json(payload): Json<UpdateDeploymentRequest>,
) -> Result<Json<DetailedDeploymentResponse>, MetaApiError>
where
    Metadata: MetadataService,
    Discovery: DiscoveryClient,
{
    if (version >= AdminApiVersion::V3 || version == AdminApiVersion::Unknown)
        && method == Method::PUT
    {
        return Err(MetaApiError::DeprecatedPutDeployment);
    }
    // -- Bunch of data structures mapping back and forth
    let (overwrite, dry_run) = match &payload {
        UpdateDeploymentRequest::Http {
            overwrite, dry_run, ..
        } => (*overwrite, *dry_run),
        UpdateDeploymentRequest::Lambda {
            overwrite, dry_run, ..
        } => (*overwrite, *dry_run),
    };
    let overwrite = if overwrite {
        Overwrite::Yes
    } else {
        Overwrite::No
    };
    let apply_mode = if dry_run {
        ApplyMode::DryRun
    } else {
        ApplyMode::Apply
    };
    let (update_deployment_address, additional_headers) = match payload {
        UpdateDeploymentRequest::Http {
            uri,
            additional_headers,
            use_http_11,
            ..
        } => {
            if uri.is_none() && additional_headers.is_none() && use_http_11.is_none() {
                // No changes to do, just return 200
                let (deployment, services) = state
                    .schema_registry
                    .get_deployment_and_services(&deployment)
                    .ok_or_else(|| MetaApiError::DeploymentNotFound(deployment.to_string()))?;

                return Ok(to_detailed_deployment_response(deployment, services).into());
            }

            if let Some(uri) = &uri {
                validate_uri(uri)?;
            }

            let additional_headers: Option<HashMap<HeaderName, HeaderValue>> =
                additional_headers.map(Into::into);
            if let Some(headers) = &additional_headers {
                validate_additional_headers(headers)?;
            }

            // Validate the (uri, additional_headers) auth invariant against the post-merge
            // values. PATCH preserves the persisted `auth` unchanged (see
            // schema::registry::update_deployment) -- and `GoogleIdTokenAuth::new` guarantees any
            // persisted auth already satisfies its own invariants, so only the uri/headers
            // interaction needs re-checking here: a PATCH that changes the URI to http:// or adds
            // an X-Serverless-Authorization header must be rejected just like the equivalent
            // register call would be.
            let existing_deployment = state
                .schema_registry
                .get_deployment(&deployment)
                .ok_or_else(|| MetaApiError::DeploymentNotFound(deployment.to_string()))?;
            if let DeploymentType::Http {
                address: existing_uri,
                auth: Some(restate_types::deployment::HttpAuth::GoogleIdToken(existing_auth)),
                ..
            } = &existing_deployment.ty
            {
                let (effective_uri, effective_headers) = effective_http_patch_inputs(
                    uri.as_ref(),
                    additional_headers.as_ref(),
                    existing_uri,
                    &existing_deployment.additional_headers,
                );
                validate_http_auth(
                    effective_uri,
                    Some(effective_headers.as_ref()),
                    existing_auth.allow_insecure_transport(),
                )?;
            }

            (
                if uri.is_none() && use_http_11.is_none() {
                    None
                } else {
                    Some(schema::registry::UpdateDeploymentAddress::Http { uri, use_http_11 })
                },
                additional_headers,
            )
        }
        UpdateDeploymentRequest::Lambda {
            arn,
            assume_role_arn,
            additional_headers,
            ..
        } => {
            if arn.is_none() && additional_headers.is_none() && assume_role_arn.is_none() {
                // No changes to do, just return 200
                let (deployment, services) = state
                    .schema_registry
                    .get_deployment_and_services(&deployment)
                    .ok_or_else(|| MetaApiError::DeploymentNotFound(deployment.to_string()))?;

                return Ok(to_detailed_deployment_response(deployment, services).into());
            }

            let additional_headers: Option<HashMap<HeaderName, HeaderValue>> =
                additional_headers.map(Into::into);
            if let Some(headers) = &additional_headers {
                validate_additional_headers(headers)?;
            }

            (
                if arn.is_none() && assume_role_arn.is_none() {
                    None
                } else {
                    Some(schema::registry::UpdateDeploymentAddress::Lambda {
                        arn: arn
                            .map(|a| {
                                a.parse().map_err(|e: InvalidLambdaARN| {
                                    MetaApiError::InvalidField("arn", e.to_string())
                                })
                            })
                            .transpose()?,
                        assume_role_arn,
                    })
                },
                additional_headers,
            )
        }
    };

    let (deployment, services) = state
        .schema_registry
        .update_deployment(
            &deployment,
            schema::registry::UpdateDeploymentRequest {
                update_deployment_address,
                additional_headers,
                overwrite,
                apply_mode,
            },
        )
        .await
        .inspect_err(|e| warn_it!(e))?;

    Ok(Json(to_detailed_deployment_response(deployment, services)))
}

/// Promote deployment
///
/// Makes the deployment the latest for all the services it serves, so that new invocations of
/// those services run on it. Promote an older deployment to roll back. Promoting a deployment
/// that already is the latest has no effect.
#[utoipa::path(
    post,
    path = "/deployments/{deployment}/promote",
    operation_id = "promote_deployment",
    tag = "deployment",
    params(
        ("deployment" = String, Path, description = "Deployment id or deployment version id"),
    ),
    request_body = Option<PromoteDeploymentRequest>,
    responses(
        (status = 200, description = "The deployment is the latest for all the services it serves, or would be with `dry_run`", body = DetailedDeploymentResponse),
        MetaApiError
    )
)]
pub async fn promote_deployment<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path(deployment): Path<DeploymentIdOrVersionId>,
    payload: Option<Json<PromoteDeploymentRequest>>,
) -> Result<Json<DetailedDeploymentResponse>, MetaApiError>
where
    Metadata: MetadataService,
{
    let apply_mode = if payload.is_some_and(|Json(request)| request.dry_run) {
        ApplyMode::DryRun
    } else {
        ApplyMode::Apply
    };
    let (deployment, services) = state
        .schema_registry
        .promote_deployment(&deployment, apply_mode)
        .await
        .inspect_err(|e| warn_it!(e))?;

    Ok(to_detailed_deployment_response(deployment, services).into())
}

fn to_register_response(
    Deployment {
        id,
        supported_protocol_versions,
        sdk_version,
        version_id,
        info,
        ..
    }: Deployment,
    services: Vec<ServiceMetadata>,
) -> RegisterDeploymentResponse {
    RegisterDeploymentResponse {
        id,
        version_id,
        services,
        min_protocol_version: *supported_protocol_versions.start(),
        max_protocol_version: *supported_protocol_versions.end(),
        sdk_version,
        info,
    }
}

fn to_deployment_response(
    Deployment {
        id,
        ty,
        additional_headers,
        supported_protocol_versions,
        sdk_version,
        created_at,
        metadata,
        version_id,
        info,
        ..
    }: Deployment,
    services: Vec<(String, ServiceRevision)>,
) -> DeploymentResponse {
    match ty {
        DeploymentType::Http {
            http_version,
            protocol_type,
            address,
            auth,
        } => DeploymentResponse::Http(HttpDeploymentResponse {
            ty: HttpDeploymentType::Http,
            id,
            version_id,
            uri: address,
            protocol_type,
            http_version,
            additional_headers: additional_headers.into(),
            metadata,
            created_at: SystemTime::from(created_at).into(),
            min_protocol_version: *supported_protocol_versions.start(),
            max_protocol_version: *supported_protocol_versions.end(),
            sdk_version,
            services: services
                .into_iter()
                .map(|(name, revision)| ServiceNameRevPair { name, revision })
                .collect(),
            info,
            auth: auth.map(Into::into),
        }),
        DeploymentType::Lambda {
            arn,
            assume_role_arn,
            compression,
        } => DeploymentResponse::Lambda(LambdaDeploymentResponse {
            ty: LambdaDeploymentType::Lambda,
            id,
            version_id,
            arn,
            assume_role_arn: assume_role_arn.map(Into::into),
            compression,
            additional_headers: additional_headers.into(),
            metadata,
            created_at: SystemTime::from(created_at).into(),
            min_protocol_version: *supported_protocol_versions.start(),
            max_protocol_version: *supported_protocol_versions.end(),
            sdk_version,
            services: services
                .into_iter()
                .map(|(name, revision)| ServiceNameRevPair { name, revision })
                .collect(),
            info,
        }),
    }
}

fn to_detailed_deployment_response(
    Deployment {
        id,
        ty,
        additional_headers,
        supported_protocol_versions,
        sdk_version,
        created_at,
        metadata,
        version_id,
        info,
        ..
    }: Deployment,
    services: Vec<ServiceMetadata>,
) -> DetailedDeploymentResponse {
    match ty {
        DeploymentType::Http {
            http_version,
            protocol_type,
            address,
            auth,
        } => DetailedDeploymentResponse::Http(HttpDetailedDeploymentResponse {
            ty: HttpDeploymentType::Http,
            id,
            version_id,
            uri: address,
            protocol_type,
            http_version,
            additional_headers: additional_headers.into(),
            metadata,
            created_at: SystemTime::from(created_at).into(),
            min_protocol_version: *supported_protocol_versions.start(),
            max_protocol_version: *supported_protocol_versions.end(),
            sdk_version,
            services,
            info,
            auth: auth.map(Into::into),
        }),
        DeploymentType::Lambda {
            arn,
            assume_role_arn,
            compression,
        } => DetailedDeploymentResponse::Lambda(LambdaDetailedDeploymentResponse {
            ty: LambdaDeploymentType::Lambda,
            id,
            version_id,
            arn,
            assume_role_arn: assume_role_arn.map(Into::into),
            compression,
            additional_headers: additional_headers.into(),
            metadata,
            created_at: SystemTime::from(created_at).into(),
            min_protocol_version: *supported_protocol_versions.start(),
            max_protocol_version: *supported_protocol_versions.end(),
            sdk_version,
            services,
            info,
        }),
    }
}

#[allow(clippy::declare_interior_mutable_const)]
const RESERVED_ADDITIONAL_HEADERS: [HeaderName; 12] = [
    header::CONTENT_TYPE,
    header::ACCEPT,
    header::ACCEPT_ENCODING,
    header::CONTENT_ENCODING,
    HeaderName::from_static("traceparent"),
    HeaderName::from_static("tracestate"),
    HeaderName::from_static("x-restate-invocation-id"),
    HeaderName::from_static("x-restate-service-key"),
    HeaderName::from_static("x-restate-serdes-protocol"),
    HeaderName::from_static("x-restate-signature-scheme"),
    HeaderName::from_static("x-restate-jwt-v1"),
    HeaderName::from_static("x-restate-cluster-name"),
];

#[allow(clippy::result_large_err)]
fn validate_additional_headers(
    headers: &HashMap<HeaderName, HeaderValue>,
) -> Result<(), MetaApiError> {
    if headers.is_empty() {
        return Ok(());
    }
    let config = Configuration::pinned();
    validate_additional_headers_with_config(
        headers,
        config
            .worker
            .invoker
            .service_client
            .additional_request_headers
            .as_ref(),
        &config.admin.deployment_routing_headers,
    )
}

#[allow(clippy::result_large_err)]
fn validate_additional_headers_with_config(
    headers: &HashMap<HeaderName, HeaderValue>,
    additional_request_headers: Option<&SerdeableHeaderHashMap>,
    deployment_routing_headers: &[HeaderName],
) -> Result<(), MetaApiError> {
    for name in headers.keys() {
        let reserved = RESERVED_ADDITIONAL_HEADERS.contains(name)
            || additional_request_headers.is_some_and(|h| h.contains_key(name))
            || (name.as_str().starts_with("x-restate-")
                && !deployment_routing_headers.contains(name));
        if reserved {
            return Err(MetaApiError::InvalidField(
                "additional_headers",
                format!(
                    "header '{name}' is reserved for Restate server-managed headers and cannot \
                     be set in additional_headers"
                ),
            ));
        }
    }
    Ok(())
}

#[inline]
#[allow(clippy::result_large_err)]
fn validate_uri(uri: &Uri) -> Result<(), MetaApiError> {
    if uri.scheme().is_none() || uri.authority().is_none() {
        return Err(MetaApiError::InvalidField(
            "uri",
            format!("The provided uri {uri} is not absolute, only absolute URIs can be used."),
        ));
    }
    Ok(())
}

#[allow(clippy::result_large_err)]
fn validate_gcp_federation_admission(
    version: AdminApiVersion,
    feature_enabled: bool,
    auth: &HttpAuth,
) -> Result<(), MetaApiError> {
    let requested = matches!(
        auth,
        HttpAuth::GoogleIdToken(auth) if auth.workload_identity_provider.is_some()
    );
    if !requested {
        return Ok(());
    }
    // V5 prevents clients from mistaking an ignored provider field for ADC auth.
    if version != AdminApiVersion::Unknown && version < AdminApiVersion::V5 {
        return Err(MetaApiError::InvalidField(
            "auth.workload_identity_provider",
            "workload identity federation requires Admin API v5".to_owned(),
        ));
    }
    if !feature_enabled {
        return Err(MetaApiError::InvalidField(
            "auth.workload_identity_provider",
            "workload identity federation requires the server option \
             experimental-enable-gcp-workload-identity-federation"
                .to_owned(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use bytestring::ByteString;

    use super::*;

    fn federated_auth() -> HttpAuth {
        HttpAuth::GoogleIdToken(GoogleIdTokenAuth {
            impersonate_service_account: Some(ByteString::from_static(
                "sa@example.iam.gserviceaccount.com",
            )),
            audience: None,
            workload_identity_provider: Some(ByteString::from_static(
                "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/r",
            )),
            allow_insecure_transport: false,
        })
    }

    #[test]
    fn federated_registration_requires_v5_and_the_experimental_feature() {
        let auth = federated_auth();
        validate_gcp_federation_admission(AdminApiVersion::V4, true, &auth)
            .expect_err("Admin API v4 must reject the provider field");
        validate_gcp_federation_admission(AdminApiVersion::V5, false, &auth)
            .expect_err("the experimental feature must be enabled");
        validate_gcp_federation_admission(AdminApiVersion::V5, true, &auth)
            .expect("an enabled Admin API v5 server accepts federation");
    }

    #[tokio::test]
    async fn bulk_delete_validation() {
        use axum::extract::FromRequest;

        async fn rejection_status(content_type: Option<&str>, body: &'static str) -> StatusCode {
            let mut request = http::Request::builder();
            if let Some(content_type) = content_type {
                request = request.header(header::CONTENT_TYPE, content_type);
            }
            let rejection = Json::<BulkDeleteDeploymentsRequest>::from_request(
                request.body(body.into()).unwrap(),
                &(),
            )
            .await
            .expect_err("the body must be rejected");
            InvalidRequestBodyError(rejection).into_response().status()
        }

        let json = Some("application/json");
        // A malformed id is a 400, not axum's default 422.
        assert_eq!(
            rejection_status(json, r#"{"deployment_ids": ["dp_bogus"], "force": true}"#).await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(rejection_status(json, "{").await, StatusCode::BAD_REQUEST);
        assert_eq!(
            rejection_status(None, r#"{"deployment_ids": []}"#).await,
            StatusCode::UNSUPPORTED_MEDIA_TYPE
        );

        let validate = |len, force| {
            validate_bulk_delete(BulkDeleteDeploymentsRequest {
                deployment_ids: (0..len).map(|_| DeploymentId::new()).collect(),
                force,
            })
        };
        // An empty list succeeds, even without force.
        assert!(validate(0, false).unwrap().is_empty());
        assert_eq!(validate(2, true).unwrap().len(), 2);
        assert!(matches!(
            validate(1, false),
            Err(BulkDeleteDeploymentsError::GracefulDeploymentDeletionNotSupportedError(_))
        ));
        assert!(matches!(
            validate(BATCH_OPERATION_MAX_SIZE + 1, true),
            Err(BulkDeleteDeploymentsError::BatchTooLargeError(_))
        ));
    }

    #[test]
    fn additional_headers_validation_rejects_reserved_headers() {
        let node_headers = SerdeableHeaderHashMap::from(HashMap::from([(
            HeaderName::from_static("x-tenant"),
            HeaderValue::from_static("acme"),
        )]));
        let routing_headers = [
            HeaderName::from_static("x-restate-routing"),
            HeaderName::from_static("x-restate-cluster-name"),
        ];

        for name in [
            "content-type",
            "accept",
            "accept-encoding",
            "content-encoding",
            "traceparent",
            "tracestate",
            "x-restate-invocation-id",
            "x-restate-service-key",
            "x-restate-serdes-protocol",
            "x-restate-signature-scheme",
            "x-restate-jwt-v1",
            "x-restate-cluster-name",
            "x-restate-future-header",
            "x-tenant",
        ] {
            let headers = HashMap::from([(
                HeaderName::from_static(name),
                HeaderValue::from_static("forged"),
            )]);
            assert!(
                matches!(
                    validate_additional_headers_with_config(
                        &headers,
                        Some(&node_headers),
                        &routing_headers,
                    ),
                    Err(MetaApiError::InvalidField("additional_headers", _))
                ),
                "expected {name} to be rejected"
            );
        }

        let allowed = HashMap::from([
            (
                HeaderName::from_static("x-restate-routing"),
                HeaderValue::from_static("canary"),
            ),
            (
                HeaderName::from_static("authorization"),
                HeaderValue::from_static("Bearer token"),
            ),
            (
                HeaderName::from_static("x-custom"),
                HeaderValue::from_static("value"),
            ),
        ]);
        validate_additional_headers_with_config(&allowed, Some(&node_headers), &routing_headers)
            .expect("custom headers and configured routing headers should be allowed");
    }
}
