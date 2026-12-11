// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, SystemTime};

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::{Extension, Json};
use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type, UInt32Type};
use futures::TryStreamExt;
use http::{Method, Uri};
use itertools::Itertools;
use serde::Deserialize;
use tracing::debug;

use restate_admin_rest_model::deployments::*;
use restate_admin_rest_model::invocations::BATCH_OPERATION_MAX_SIZE;
use restate_admin_rest_model::version::AdminApiVersion;
use restate_errors::warn_it;
use restate_storage_query_api::{QueryOptions, SessionOptions};
use restate_types::config::Configuration;
use restate_types::deployment::{HttpDeploymentAddress, LambdaDeploymentAddress};
use restate_types::identifiers::{DeploymentId, InvalidLambdaARN, ServiceRevision};
use restate_types::nodes_config::{NodesConfiguration, Role};
use restate_types::schema;
use restate_types::schema::deployment::{
    Deployment, DeploymentRouting, DeploymentType, validate_deployment_tag,
};
use restate_types::schema::registry::{
    AddDeploymentResult, AllowBreakingChanges, ApplyMode, DeleteDeploymentsResult, DiscoveryClient,
    MetadataService, Overwrite, RemoveDeployments, TelemetryClient, effective_http_patch_inputs,
    validate_http_auth,
};
use restate_types::schema::service::ServiceMetadata;
use restate_types::time::MillisSinceEpoch;
use restate_types::{PlainNodeId, RESTATE_VERSION_1_8_2, SemanticRestateVersion};

use super::error::*;
use crate::generate_meta_api_error;
use crate::state::AdminServiceState;

/// How long after no route leads new invocations to a deployment anymore, because it was drained
/// or other deployments replaced it, its removal without force waits. Until then, nodes that
/// haven't seen the change yet might still start invocations on it, which don't show up in flight
/// yet.
const DRAIN_GRACE_PERIOD: Duration = Duration::from_secs(5);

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
    let (force, breaking, dry_run) = match &payload {
        RegisterDeploymentRequest::Http {
            breaking,
            dry_run,
            force,
            ..
        } => (*force, *breaking, *dry_run),
        RegisterDeploymentRequest::Lambda {
            breaking,
            dry_run,
            force,
            ..
        } => (*force, *breaking, *dry_run),
    };
    let tag = payload.tag().map(str::to_owned);
    if let Some(tag) = &tag {
        validate_tag(tag)?;
        check_deployment_tags_supported()?;
        check_partitions_record_deployment_tags(&state).await?;
    }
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
            let persisted_auth = if let Some(wire_auth) = auth {
                validate_gcp_federation_admission(
                    version,
                    Configuration::pinned()
                        .common
                        .experimental
                        .is_gcp_workload_identity_federation_enabled(),
                    &wire_auth,
                )?;
                let headers_for_validation: Option<HashMap<http::HeaderName, http::HeaderValue>> =
                    additional_headers.clone().map(Into::into);
                let HttpAuth::GoogleIdToken(google_auth) = &wire_auth;
                validate_http_auth(
                    &uri,
                    headers_for_validation.as_ref(),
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
                additional_headers: additional_headers.unwrap_or_default().into(),
                metadata,
                use_http_11,
                allow_breaking,
                overwrite,
                apply_mode,
                tag,
            }
        }
        RegisterDeploymentRequest::Lambda {
            arn,
            assume_role_arn,
            additional_headers,
            metadata,
            ..
        } => schema::registry::RegisterDeploymentRequest {
            deployment_address: LambdaDeploymentAddress::new(
                arn.parse().map_err(|e: InvalidLambdaARN| {
                    MetaApiError::InvalidField("arn", e.to_string())
                })?,
                assume_role_arn,
            )
            .into(),
            additional_headers: additional_headers.unwrap_or_default().into(),
            metadata,
            use_http_11: false,
            allow_breaking,
            overwrite,
            apply_mode,
            tag,
        },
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
        AddDeploymentResult::Tagged => StatusCode::OK,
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
        ("deployment" = String, Path, description = "Deployment identifier"),
    ),
    responses(
        (status = 200, description = "Deployment details including services and configuration", body = DetailedDeploymentResponse),
        MetaApiError
    )
)]
pub async fn get_deployment<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path(deployment_id): Path<DeploymentId>,
) -> Result<Json<DetailedDeploymentResponse>, MetaApiError>
where
    Metadata: MetadataService,
{
    let (deployment, services) = state
        .schema_registry
        .get_deployment_and_services(deployment_id)
        .ok_or_else(|| MetaApiError::DeploymentNotFound(deployment_id))?;
    let routing = state.schema_registry.get_deployment_routing(deployment_id);

    Ok(to_detailed_deployment_response(deployment, services, routing).into())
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
        .map(|(deployment, services)| {
            let routing = state.schema_registry.get_deployment_routing(deployment.id);
            to_deployment_response(deployment, services, routing)
        })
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
/// Delete a deployment. Without `force`, the deployment is deleted only if no route leads new
/// invocations to it, with or without a deployment tag, and it has no invocations in flight: see
/// `POST /deployments/{deployment}/drain`. Deleting without `force` requires Admin API v6.
/// **Use with caution**: forcing a deployment deletion can break in-flight invocations.
#[utoipa::path(
    delete,
    path = "/deployments/{deployment}",
    operation_id = "delete_deployment",
    tag = "deployment",
    params(
        ("deployment" = String, Path, description = "Deployment identifier"),
        DeleteDeploymentParams
    ),
    responses(
        (status = 202, description = "Deployment deletion accepted and will be processed asynchronously"),
        DeleteDeploymentError
    )
)]
pub async fn delete_deployment<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Extension(version): Extension<AdminApiVersion>,
    Path(deployment_id): Path<DeploymentId>,
    Query(DeleteDeploymentParams { force }): Query<DeleteDeploymentParams>,
) -> Result<StatusCode, DeleteDeploymentError>
where
    Metadata: MetadataService,
{
    let checked;
    let which = if force == Some(true) {
        forced_removal(version)
    } else {
        check_safe_removal_supported(version)?;
        let RemovalCheck { removable, failed } = check_removal(&state, &[deployment_id]).await?;
        if let Some(failure) = failed.into_iter().next() {
            return Err(removal_failure_error(failure).into());
        }
        checked = removable;
        RemoveDeployments::Inactive(&checked)
    };
    let result = state
        .schema_registry
        .delete_deployments([deployment_id], which)
        .await
        .inspect_err(|e| warn_it!(e))
        .map_err(MetaApiError::from)?;
    if let Some(failure) = not_deleted(&state, result, which).into_iter().next() {
        return Err(removal_failure_error(failure).into());
    }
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
/// Without `force`, only the deployments that no route leads new invocations to, and that have no
/// invocations in flight, are deleted. Deleting without `force` requires Admin API v6.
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
        (status = 503, response = meta_api_error::ServiceUnavailable),
    )
)]
pub async fn bulk_delete_deployments<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Extension(version): Extension<AdminApiVersion>,
    payload: Result<Json<BulkDeleteDeploymentsRequest>, JsonRejection>,
) -> Result<Json<BulkDeleteDeploymentsResponse>, BulkDeleteDeploymentsError>
where
    Metadata: MetadataService,
{
    let Json(request) = payload.map_err(InvalidRequestBodyError)?;
    let force = request.force;
    let deployment_ids = validate_bulk_delete(request, version)?;

    let checked;
    let (which, mut failed, deployment_ids) = if force {
        (forced_removal(version), vec![], deployment_ids)
    } else {
        let deployment_ids: Vec<_> = deployment_ids.into_iter().unique().collect();
        let RemovalCheck { removable, failed } = check_removal(&state, &deployment_ids).await?;
        let deployment_ids = deployment_ids
            .into_iter()
            .filter(|id| removable.contains_key(id))
            .collect();
        checked = removable;
        (
            RemoveDeployments::Inactive(&checked),
            failed,
            deployment_ids,
        )
    };

    let result = state
        .schema_registry
        .delete_deployments(deployment_ids, which)
        .await
        .inspect_err(|e| warn_it!(e))
        .map_err(MetaApiError::from)?;
    let succeeded = result.deleted.clone();
    failed.extend(not_deleted(&state, result, which));

    Ok(Json(BulkDeleteDeploymentsResponse { succeeded, failed }))
}

/// Validates the whole bulk delete request before deleting anything, and returns the deployments
/// to delete. An empty list is a success, whatever `force` says.
fn validate_bulk_delete(
    BulkDeleteDeploymentsRequest {
        deployment_ids,
        force,
    }: BulkDeleteDeploymentsRequest,
    version: AdminApiVersion,
) -> Result<Vec<DeploymentId>, BulkDeleteDeploymentsError> {
    if deployment_ids.len() > BATCH_OPERATION_MAX_SIZE {
        return Err(BatchTooLargeError(deployment_ids.len(), BATCH_OPERATION_MAX_SIZE).into());
    }
    if !force && !deployment_ids.is_empty() {
        check_safe_removal_supported(version)?;
    }
    Ok(deployment_ids)
}

/// Fails for clients older than Admin API v6, which only know forced removals: without force, they
/// expect a `501 Not Implemented`, not reasons for keeping a deployment that they don't know.
fn check_safe_removal_supported(
    version: AdminApiVersion,
) -> Result<(), GracefulDeploymentDeletionNotSupportedError> {
    if version != AdminApiVersion::Unknown && version < AdminApiVersion::V6 {
        return Err(GracefulDeploymentDeletionNotSupportedError);
    }
    Ok(())
}

/// Which deployments a forced removal removes. Clients older than Admin API v6 don't know
/// deployment tags, so they would tell a tagged deployment without invocations in flight drained:
/// they can't remove one.
fn forced_removal(version: AdminApiVersion) -> RemoveDeployments<'static> {
    if version != AdminApiVersion::Unknown && version < AdminApiVersion::V6 {
        RemoveDeployments::Untagged
    } else {
        RemoveDeployments::Any
    }
}

/// Why the deployments that a removal didn't delete weren't.
fn not_deleted<Metadata: MetadataService, Discovery, Telemetry, Invocations, Transport>(
    state: &AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>,
    DeleteDeploymentsResult {
        not_found,
        active,
        rerouted,
        ..
    }: DeleteDeploymentsResult,
    which: RemoveDeployments<'_>,
) -> Vec<FailedDeploymentDeletion> {
    let not_found = not_found
        .into_iter()
        .map(|deployment_id| FailedDeploymentDeletion {
            deployment_id,
            reason: DeploymentDeletionFailureReason::NotFound,
            error: MetaApiError::DeploymentNotFound(deployment_id).to_string(),
        });
    let active = active
        .into_iter()
        .map(|deployment_id| FailedDeploymentDeletion {
            deployment_id,
            reason: DeploymentDeletionFailureReason::Active,
            error: active_error(state, deployment_id, which),
        });
    let rerouted = rerouted
        .into_iter()
        .map(|deployment_id| FailedDeploymentDeletion {
            deployment_id,
            reason: DeploymentDeletionFailureReason::Draining,
            error: format!(
                "New invocations were routed to the deployment '{deployment_id}' while checking for its invocations in flight. Retry to check them again."
            ),
        });
    not_found.chain(active).chain(rerouted).collect()
}

/// The error of a single deployment removal that failed.
fn removal_failure_error(failure: FailedDeploymentDeletion) -> MetaApiError {
    match failure.reason {
        DeploymentDeletionFailureReason::NotFound => {
            MetaApiError::DeploymentNotFound(failure.deployment_id)
        }
        _ => MetaApiError::Conflict(failure.error),
    }
}

/// Why `deployment_id` was not removed, although it exists.
fn active_error<Metadata: MetadataService, Discovery, Telemetry, Invocations, Transport>(
    state: &AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>,
    deployment_id: DeploymentId,
    which: RemoveDeployments<'_>,
) -> String {
    let routing = state.schema_registry.get_deployment_routing(deployment_id);
    if which == RemoveDeployments::Untagged {
        format!(
            "The deployment '{deployment_id}' is bound to the deployment tags [{}]. Removing it requires Admin API v6: upgrade the client, or remove the tags first.",
            routing.tags.join(", ")
        )
    } else {
        active_deployment_error(deployment_id, &routing)
    }
}

fn active_deployment_error(deployment_id: DeploymentId, routing: &DeploymentRouting) -> String {
    let mut routes = Vec::with_capacity(routing.tags.len() + 1);
    if routing.default {
        routes.push("the invocations without a deployment tag".to_owned());
    }
    if !routing.tags.is_empty() {
        routes.push(format!(
            "the invocations with the deployment tags [{}]",
            routing.tags.join(", ")
        ));
    }
    format!(
        "New invocations are still routed to the deployment '{deployment_id}': {}. Route them to another deployment, or drain this one, first, or remove it with force.",
        routes.join(" and ")
    )
}

/// How long the removal of a deployment that no route has led to since `unrouted_since` still
/// has to wait at `now`.
fn drain_grace_remaining(
    unrouted_since: MillisSinceEpoch,
    now: MillisSinceEpoch,
) -> Option<Duration> {
    let elapsed = Duration::from_millis(now.as_u64().saturating_sub(unrouted_since.as_u64()));
    DRAIN_GRACE_PERIOD
        .checked_sub(elapsed)
        .filter(|remaining| !remaining.is_zero())
}

/// Which deployments a removal without force may remove.
struct RemovalCheck {
    /// Since when no route has led new invocations to each deployment that may be removed, as
    /// the removal must verify it still is.
    removable: HashMap<DeploymentId, Option<MillisSinceEpoch>>,
    /// Why the others can't be removed.
    failed: Vec<FailedDeploymentDeletion>,
}

/// Checks which of `deployment_ids` can be removed without force: the ones that exist, that no
/// route has led new invocations to for long enough, and that have no invocations in flight.
async fn check_removal<Metadata: MetadataService, Discovery, Telemetry, Invocations, Transport>(
    state: &AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>,
    deployment_ids: &[DeploymentId],
) -> Result<RemovalCheck, MetaApiError> {
    let now = MillisSinceEpoch::now();
    let mut removable = HashMap::with_capacity(deployment_ids.len());
    let mut failed = vec![];
    for &deployment_id in deployment_ids {
        if state
            .schema_registry
            .get_deployment(deployment_id)
            .is_none()
        {
            failed.push(FailedDeploymentDeletion {
                deployment_id,
                reason: DeploymentDeletionFailureReason::NotFound,
                error: MetaApiError::DeploymentNotFound(deployment_id).to_string(),
            });
            continue;
        }
        let routing = state.schema_registry.get_deployment_routing(deployment_id);
        if routing.is_active() {
            failed.push(FailedDeploymentDeletion {
                deployment_id,
                reason: DeploymentDeletionFailureReason::Active,
                error: active_deployment_error(deployment_id, &routing),
            });
        } else if let Some(remaining) = routing
            .unrouted_since()
            .and_then(|unrouted_since| drain_grace_remaining(unrouted_since, now))
        {
            failed.push(FailedDeploymentDeletion {
                deployment_id,
                reason: DeploymentDeletionFailureReason::Draining,
                error: format!(
                    "New invocations stopped being routed to the deployment '{deployment_id}' too recently to tell whether invocations started on it. Retry in {}ms.",
                    remaining.as_millis()
                ),
            });
        } else {
            removable.insert(deployment_id, routing.unrouted_since());
        }
    }

    let inactive: Vec<_> = removable.keys().copied().collect();
    for (deployment_id, in_flight) in count_in_flight_invocations(state, &inactive).await? {
        removable.remove(&deployment_id);
        failed.push(FailedDeploymentDeletion {
            deployment_id,
            reason: DeploymentDeletionFailureReason::Draining,
            error: format!(
                "The deployment '{deployment_id}' still has {in_flight} invocations in flight. Wait for them to complete, or kill or cancel them, first."
            ),
        });
    }
    Ok(RemovalCheck { removable, failed })
}

/// The invocations in flight on each of the deployments that has any, from the statistics tables
/// when they answer, or else from the invocation statuses.
async fn count_in_flight_invocations<Metadata, Discovery, Telemetry, Invocations, Transport>(
    state: &AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>,
    deployment_ids: &[DeploymentId],
) -> Result<Vec<(DeploymentId, i64)>, MetaApiError> {
    if deployment_ids.is_empty() {
        return Ok(vec![]);
    }
    let ids = deployment_ids.iter().map(|id| format!("'{id}'")).join(", ");
    let stats_tables = state.index_catalog.borrow().stats_tables;
    if stats_tables {
        match count_query(
            state,
            &format!(
                "SELECT deployment_id, CAST(SUM(num_entries) AS BIGINT) AS in_flight \
                 FROM sys_deployment_stats \
                 WHERE deployment_id IN ({ids}) AND (stage IS NULL OR stage != 'finished') \
                 GROUP BY deployment_id"
            ),
        )
        .await
        {
            Ok(in_flight) => return Ok(in_flight),
            Err(err) => debug!(
                "Counting the invocations in flight with the statistics tables failed, counting them with the invocation statuses: {err}"
            ),
        }
    }
    count_query(
        state,
        &format!(
            "SELECT pinned_deployment_id, COUNT(*) AS in_flight \
             FROM sys_invocation_status \
             WHERE pinned_deployment_id IN ({ids}) AND status != 'completed' \
             GROUP BY pinned_deployment_id"
        ),
    )
    .await
}

/// Runs `query`, which counts the invocations in flight of each deployment, and returns the
/// deployments that have any.
async fn count_query<Metadata, Discovery, Telemetry, Invocations, Transport>(
    state: &AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>,
    query: &str,
) -> Result<Vec<(DeploymentId, i64)>, MetaApiError> {
    let unavailable = |err: &dyn std::fmt::Display| {
        MetaApiError::Unavailable(format!(
            "cannot tell whether the deployments have invocations in flight: {err}"
        ))
    };

    let session = state
        .query_engine
        .create_session(SessionOptions {
            apply_rate_limit: false,
            ..SessionOptions::built_in("deployment-removal")
        })
        .map_err(|err| unavailable(&err))?;
    let result = session
        .execute(query, QueryOptions {})
        .await
        .map_err(|err| unavailable(&err))?;
    let batches: Vec<RecordBatch> = result
        .stream
        .try_collect()
        .await
        .map_err(|err| unavailable(&err))?;
    // A node that didn't answer leaves its partitions out of the count.
    if let Some(warning) = result.diagnostics.warnings().first() {
        return Err(unavailable(&format!(
            "node {} didn't answer: {}",
            warning.node_id, warning.message
        )));
    }

    let mut in_flight = vec![];
    for batch in &batches {
        let ids = cast(batch.column(0), &DataType::Utf8).map_err(|err| unavailable(&err))?;
        let counts = cast(batch.column(1), &DataType::Int64).map_err(|err| unavailable(&err))?;
        for (id, count) in ids
            .as_string::<i32>()
            .iter()
            .zip(counts.as_primitive::<Int64Type>().iter())
        {
            if let (Some(id), Some(count)) = (id, count)
                && count > 0
            {
                in_flight.push((id.parse().map_err(|err| unavailable(&err))?, count));
            }
        }
    }
    Ok(in_flight)
}

/// Fails unless deployment tags are enabled, and every node that routes new invocations, or
/// changes the routes, runs Restate v1.8.2 or newer: older ones ignore the routes.
pub(crate) fn check_deployment_tags_supported() -> Result<(), MetaApiError> {
    if !Configuration::pinned()
        .common
        .experimental
        .is_deployment_tags_enabled()
    {
        return Err(MetaApiError::Conflict(
            "deployment tags, promoting and draining deployments require the server option experimental-enable-deployment-tags".to_owned(),
        ));
    }
    let outdated = restate_core::Metadata::with_current(|m| outdated_nodes(&m.nodes_config_ref()));
    if !outdated.is_empty() {
        return Err(MetaApiError::Conflict(format!(
            "deployment tags, promoting and draining deployments require all nodes to run Restate {} or newer, but [{}] don't",
            *RESTATE_VERSION_1_8_2,
            outdated.iter().join(", ")
        )));
    }
    Ok(())
}

/// The admin, ingress and worker nodes, disabled ones included, that last started with a release
/// older than v1.8.2, or didn't record their version.
fn outdated_nodes(nodes: &NodesConfiguration) -> Vec<PlainNodeId> {
    nodes
        .iter()
        .filter(|(_, node)| {
            [Role::Admin, Role::HttpIngress, Role::Worker]
                .into_iter()
                .any(|role| node.has_role(role))
                && !node
                    .binary_version
                    .as_ref()
                    .and_then(|version| SemanticRestateVersion::try_from(version).ok())
                    .is_some_and(|version| {
                        version.release_is_equal_or_newer_than(&RESTATE_VERSION_1_8_2)
                    })
        })
        .map(|(node_id, _)| node_id)
        .sorted()
        .collect()
}

/// Fails unless every partition records the deployment tag of new invocations. Before, a
/// partition drops the tag, and the invocations go where the invocations without a tag go.
async fn check_partitions_record_deployment_tags<
    Metadata,
    Discovery,
    Telemetry,
    Invocations,
    Transport,
>(
    state: &AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>,
) -> Result<(), MetaApiError> {
    let unavailable = |err: &dyn std::fmt::Display| {
        MetaApiError::Unavailable(format!(
            "cannot tell whether the partitions record deployment tags: {err}"
        ))
    };
    let session = state
        .query_engine
        .create_session(SessionOptions {
            apply_rate_limit: false,
            schemas: vec!["cluster".into()],
            ..SessionOptions::built_in("deployment-tags")
        })
        .map_err(|err| unavailable(&err))?;
    // Partition features are enabled at the same log position on all replicas: once one replica
    // reports it, the invocations created after record their tag on all of them.
    let result = session
        .execute(
            "SELECT DISTINCT partition_id FROM cluster.partition_features \
             WHERE kind = 'partition' AND source = 'replica' AND feature = 'deployment_tags'",
            QueryOptions {},
        )
        .await
        .map_err(|err| unavailable(&err))?;
    let batches: Vec<RecordBatch> = result
        .stream
        .try_collect()
        .await
        .map_err(|err| unavailable(&err))?;
    let unanswered = result.diagnostics.warnings();
    let mut recording = HashSet::new();
    for batch in &batches {
        let partitions =
            cast(batch.column(0), &DataType::UInt32).map_err(|err| unavailable(&err))?;
        recording.extend(partitions.as_primitive::<UInt32Type>().iter().flatten());
    }

    let missing: Vec<_> = restate_core::Metadata::with_current(|m| m.partition_table_snapshot())
        .iter_ids()
        .filter(|partition_id| !recording.contains(&u32::from(**partition_id)))
        .copied()
        .collect();
    if !missing.is_empty() {
        // A node that didn't answer may hold the only replica that reports a partition.
        if !unanswered.is_empty() {
            return Err(unavailable(&format!(
                "the nodes [{}] didn't answer",
                unanswered.iter().map(|warning| &warning.node_id).join(", ")
            )));
        }
        return Err(MetaApiError::Conflict(format!(
            "the partitions [{}] don't record deployment tags yet. A partition records them once its leader runs on a node with experimental-enable-deployment-tags, and every worker node runs Restate {} or newer",
            missing.iter().join(", "),
            *RESTATE_VERSION_1_8_2
        )));
    }
    Ok(())
}

fn validate_tag(tag: &str) -> Result<(), MetaApiError> {
    validate_deployment_tag(tag).map_err(|err| MetaApiError::InvalidField("tag", err.to_string()))
}

/// Tag deployment
///
/// Routes the new invocations with the deployment tag to this deployment, for all its services: the
/// requests to the ingress with the header `x-restate-deployment-tag: <tag>`, and the calls and
/// sends they make. Requires the server option `experimental-enable-deployment-tags`.
#[utoipa::path(
    put,
    path = "/deployments/{deployment}/tags/{tag}",
    operation_id = "tag_deployment",
    tag = "deployment",
    params(
        ("deployment" = String, Path, description = "Deployment identifier"),
        ("tag" = String, Path, description = "Deployment tag"),
    ),
    responses(
        (status = 200, description = "The deployment, with the deployment tags that route to it.", body = DetailedDeploymentResponse),
        MetaApiError
    )
)]
pub async fn tag_deployment<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path((deployment_id, tag)): Path<(DeploymentId, String)>,
) -> Result<Json<DetailedDeploymentResponse>, MetaApiError>
where
    Metadata: MetadataService,
{
    validate_tag(&tag)?;
    check_deployment_tags_supported()?;
    check_partitions_record_deployment_tags(&state).await?;
    let (deployment, services) = state
        .schema_registry
        .tag_deployment(deployment_id, tag)
        .await
        .inspect_err(|e| warn_it!(e))?;
    Ok(Json(routed_deployment_response(
        &state, deployment, services,
    )))
}

/// Untag deployment
///
/// Stops routing the new invocations with the deployment tag to this deployment. A deployment that
/// no route leads to afterwards is drained. Its invocations in flight keep running on it.
#[utoipa::path(
    delete,
    path = "/deployments/{deployment}/tags/{tag}",
    operation_id = "untag_deployment",
    tag = "deployment",
    params(
        ("deployment" = String, Path, description = "Deployment identifier"),
        ("tag" = String, Path, description = "Deployment tag"),
    ),
    responses(
        (status = 200, description = "The deployment, with the deployment tags that route to it.", body = DetailedDeploymentResponse),
        MetaApiError
    )
)]
pub async fn untag_deployment<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path((deployment_id, tag)): Path<(DeploymentId, String)>,
) -> Result<Json<DetailedDeploymentResponse>, MetaApiError>
where
    Metadata: MetadataService,
{
    validate_tag(&tag)?;
    check_deployment_tags_supported()?;
    let (deployment, services) = state
        .schema_registry
        .untag_deployment(deployment_id, tag)
        .await
        .inspect_err(|e| warn_it!(e))?;
    Ok(Json(routed_deployment_response(
        &state, deployment, services,
    )))
}

/// Promote deployment
///
/// Routes the new invocations without a deployment tag to this deployment, for all its services.
/// The deployment tags that route to it keep doing so, so a deployment tested with a tag can take
/// over without a gap. Requires the server option `experimental-enable-deployment-tags`.
#[utoipa::path(
    post,
    path = "/deployments/{deployment}/promote",
    operation_id = "promote_deployment",
    tag = "deployment",
    params(
        ("deployment" = String, Path, description = "Deployment identifier"),
    ),
    responses(
        (status = 200, description = "The promoted deployment.", body = DetailedDeploymentResponse),
        MetaApiError
    )
)]
pub async fn promote_deployment<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path(deployment_id): Path<DeploymentId>,
) -> Result<Json<DetailedDeploymentResponse>, MetaApiError>
where
    Metadata: MetadataService,
{
    check_deployment_tags_supported()?;
    let (deployment, services) = state
        .schema_registry
        .promote_deployment(deployment_id)
        .await
        .inspect_err(|e| warn_it!(e))?;
    Ok(Json(routed_deployment_response(
        &state, deployment, services,
    )))
}

/// Drain deployment
///
/// Stops routing new invocations to this deployment, with or without a deployment tag. Its
/// invocations in flight keep running on it: once they complete, `DELETE
/// /deployments/{deployment}` removes it. The services whose new invocations without a tag went to
/// this deployment have no deployment for them anymore, until another one is promoted or
/// registered. Requires the server option `experimental-enable-deployment-tags`.
#[utoipa::path(
    post,
    path = "/deployments/{deployment}/drain",
    operation_id = "drain_deployment",
    tag = "deployment",
    params(
        ("deployment" = String, Path, description = "Deployment identifier"),
    ),
    responses(
        (status = 200, description = "The drained deployment.", body = DetailedDeploymentResponse),
        MetaApiError
    )
)]
pub async fn drain_deployment<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path(deployment_id): Path<DeploymentId>,
) -> Result<Json<DetailedDeploymentResponse>, MetaApiError>
where
    Metadata: MetadataService,
{
    check_deployment_tags_supported()?;
    let (deployment, services) = state
        .schema_registry
        .drain_deployment(deployment_id)
        .await
        .inspect_err(|e| warn_it!(e))?;
    Ok(Json(routed_deployment_response(
        &state, deployment, services,
    )))
}

fn routed_deployment_response<
    Metadata: MetadataService,
    Discovery,
    Telemetry,
    Invocations,
    Transport,
>(
    state: &AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>,
    deployment: Deployment,
    services: Vec<ServiceMetadata>,
) -> DetailedDeploymentResponse {
    let routing = state.schema_registry.get_deployment_routing(deployment.id);
    to_detailed_deployment_response(deployment, services, routing)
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
        ("deployment" = String, Path, description = "Deployment identifier"),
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
    Path(deployment_id): Path<DeploymentId>,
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
                    .get_deployment_and_services(deployment_id)
                    .ok_or_else(|| MetaApiError::DeploymentNotFound(deployment_id))?;

                return Ok(routed_deployment_response(&state, deployment, services).into());
            }

            if let Some(uri) = &uri {
                validate_uri(uri)?;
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
                .get_deployment(deployment_id)
                .ok_or_else(|| MetaApiError::DeploymentNotFound(deployment_id))?;
            if let DeploymentType::Http {
                address: existing_uri,
                auth: Some(restate_types::deployment::HttpAuth::GoogleIdToken(existing_auth)),
                ..
            } = &existing_deployment.ty
            {
                let patch_headers: Option<HashMap<http::HeaderName, http::HeaderValue>> =
                    additional_headers.clone().map(Into::into);
                let (effective_uri, effective_headers) = effective_http_patch_inputs(
                    uri.as_ref(),
                    patch_headers.as_ref(),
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
                    .get_deployment_and_services(deployment_id)
                    .ok_or_else(|| MetaApiError::DeploymentNotFound(deployment_id))?;

                return Ok(routed_deployment_response(&state, deployment, services).into());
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
            deployment_id,
            schema::registry::UpdateDeploymentRequest {
                update_deployment_address,
                additional_headers: additional_headers.map(Into::into),
                overwrite,
                apply_mode,
            },
        )
        .await
        .inspect_err(|e| warn_it!(e))?;

    Ok(Json(routed_deployment_response(
        &state, deployment, services,
    )))
}

fn to_register_response(
    Deployment {
        id,
        supported_protocol_versions,
        sdk_version,
        info,
        ..
    }: Deployment,
    services: Vec<ServiceMetadata>,
) -> RegisterDeploymentResponse {
    RegisterDeploymentResponse {
        id,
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
        info,
        ..
    }: Deployment,
    services: Vec<(String, ServiceRevision)>,
    DeploymentRouting {
        tags, drained_at, ..
    }: DeploymentRouting,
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
            tags,
            draining: drained_at.is_some(),
        }),
        DeploymentType::Lambda {
            arn,
            assume_role_arn,
            compression,
        } => DeploymentResponse::Lambda(LambdaDeploymentResponse {
            ty: LambdaDeploymentType::Lambda,
            id,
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
            tags,
            draining: drained_at.is_some(),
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
        info,
        ..
    }: Deployment,
    services: Vec<ServiceMetadata>,
    DeploymentRouting {
        tags, drained_at, ..
    }: DeploymentRouting,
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
            tags,
            draining: drained_at.is_some(),
        }),
        DeploymentType::Lambda {
            arn,
            assume_role_arn,
            compression,
        } => DetailedDeploymentResponse::Lambda(LambdaDetailedDeploymentResponse {
            ty: LambdaDeploymentType::Lambda,
            id,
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
            tags,
            draining: drained_at.is_some(),
        }),
    }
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

        let validate = |len, force, version| {
            validate_bulk_delete(
                BulkDeleteDeploymentsRequest {
                    deployment_ids: (0..len).map(|_| DeploymentId::new()).collect(),
                    force,
                },
                version,
            )
        };
        // An empty list succeeds, with or without force.
        assert!(validate(0, false, AdminApiVersion::V5).unwrap().is_empty());
        assert_eq!(validate(2, true, AdminApiVersion::V5).unwrap().len(), 2);
        for version in [AdminApiVersion::V6, AdminApiVersion::Unknown] {
            assert_eq!(validate(1, false, version).unwrap().len(), 1);
        }
        // Clients before Admin API v6 only know forced removals.
        assert!(matches!(
            validate(1, false, AdminApiVersion::V5),
            Err(BulkDeleteDeploymentsError::GracefulDeploymentDeletionNotSupportedError(_))
        ));
        assert!(matches!(
            validate(BATCH_OPERATION_MAX_SIZE + 1, true, AdminApiVersion::V6),
            Err(BulkDeleteDeploymentsError::BatchTooLargeError(_))
        ));
    }

    #[test]
    fn removal_guards() {
        // Clients before Admin API v6 can't tell a tagged deployment is active.
        assert_eq!(
            forced_removal(AdminApiVersion::V5),
            RemoveDeployments::Untagged
        );
        for version in [AdminApiVersion::V6, AdminApiVersion::Unknown] {
            assert_eq!(forced_removal(version), RemoveDeployments::Any);
        }

        let unrouted_since = MillisSinceEpoch::new(10_000);
        assert_eq!(
            drain_grace_remaining(unrouted_since, MillisSinceEpoch::new(11_000)),
            Some(Duration::from_secs(4))
        );
        assert_eq!(
            drain_grace_remaining(unrouted_since, MillisSinceEpoch::new(15_000)),
            None
        );
        // A clock behind the drain time waits the whole grace period.
        assert_eq!(
            drain_grace_remaining(unrouted_since, MillisSinceEpoch::new(9_000)),
            Some(DRAIN_GRACE_PERIOD)
        );

        let error = active_deployment_error(
            DeploymentId::new(),
            &DeploymentRouting {
                default: true,
                tags: vec!["rc".to_owned()],
                ..Default::default()
            },
        );
        assert!(error.contains("without a deployment tag") && error.contains("[rc]"));
    }

    #[test]
    fn nodes_routing_invocations_must_know_deployment_tags() {
        use restate_types::nodes_config::{NodeConfig, Role};
        use restate_types::{GenerationalNodeId, RestateVersion};

        let mut nodes = NodesConfiguration::new_for_testing();
        let mut add = |id: u32, role: Role, version: Option<&str>| {
            let mut node = NodeConfig::builder()
                .name(format!("node-{id}"))
                .current_generation(GenerationalNodeId::new(id, 1))
                .address("unix:/run/f.sock".parse().unwrap())
                .roles(role.into())
                .binary_version(RestateVersion::current())
                .build();
            node.binary_version = version.map(|v| RestateVersion::new(v.to_owned()));
            nodes.upsert_node(node);
        };
        add(1, Role::Admin, Some("1.8.2"));
        add(2, Role::Worker, Some("1.8.2-dev"));
        add(3, Role::HttpIngress, Some("1.8.1"));
        add(4, Role::Worker, None);
        // Log servers don't route invocations.
        add(5, Role::LogServer, Some("1.7.0"));

        assert_eq!(
            outdated_nodes(&nodes),
            vec![PlainNodeId::new(3), PlainNodeId::new(4)]
        );
    }
}
