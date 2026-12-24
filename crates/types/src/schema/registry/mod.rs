// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod discovery_client;
mod metadata_service;
mod telemetry_client;

pub use discovery_client::*;
pub use metadata_service::*;
pub use telemetry_client::*;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};

use codederror::{BoxedCodedError, CodedError};
use http::{StatusCode, Uri};
use itertools::Itertools;
use parking_lot::Mutex;
use tracing::subscriber::NoSubscriber;

use crate::deployment;
use crate::deployment::{
    DeploymentAddress, Headers, HttpDeploymentAddress, LambdaDeploymentAddress,
};
use crate::identifiers::{DeploymentId, LambdaARN, ServiceRevision, SubscriptionId};
use crate::net::address::{AdvertisedAddress, HttpIngressPort};
use crate::schema::deployment::{
    Deployment, DeploymentIdOrVersionId, DeploymentResolver, DeploymentType,
    is_valid_deployment_version_id,
};
use crate::schema::kafka::{KafkaCluster, KafkaClusterName, KafkaClusterResolver};
use crate::schema::metadata::updater;
use crate::schema::metadata::updater::{
    DeploymentError, KafkaClusterError, SchemaError, SchemaUpdater, ServiceError, SubscriptionError,
};
use crate::schema::service::{HandlerMetadata, ServiceMetadata, ServiceMetadataResolver};
use crate::schema::subscriptions::{ListSubscriptionFilter, Subscription, SubscriptionResolver};

use crate::schema::Redaction;
pub use crate::schema::metadata::updater::{
    AddDeploymentResult, AllowBreakingChanges, AllowOrphanSubscriptions, DeleteDeploymentsResult,
    ModifyServiceRequest, Overwrite,
};
// -- Schema registry error and other types

#[derive(Debug, thiserror::Error, codederror::CodedError)]
#[error(transparent)]
pub struct SchemaRegistryError(
    #[from]
    #[code]
    SchemaRegistryErrorInner,
);

impl SchemaRegistryError {
    pub fn internal(error: impl ToString) -> Self {
        Self(SchemaRegistryErrorInner::Internal(error.to_string()))
    }

    pub fn status_code(&self) -> StatusCode {
        match &self.0 {
            SchemaRegistryErrorInner::Schema(schema_error) => match schema_error {
                SchemaError::NotFound(_) => StatusCode::NOT_FOUND,
                SchemaError::Service(ServiceError::DifferentType { .. })
                | SchemaError::Deployment(
                    DeploymentError::VersionIdInUse { .. }
                    | DeploymentError::DifferentVersionId { .. },
                )
                | SchemaError::Subscription(SubscriptionError::Override(_))
                | SchemaError::KafkaCluster(KafkaClusterError::AlreadyExists { .. })
                | SchemaError::KafkaCluster(
                    KafkaClusterError::RemovalLeadsToOrphanSubscription { .. },
                )
                | SchemaError::KafkaCluster(
                    KafkaClusterError::CannotUpdateStaticClusterConfiguration { .. },
                )
                | SchemaError::KafkaCluster(KafkaClusterError::ConflictsWithStaticConfig {
                    ..
                }) => StatusCode::CONFLICT,
                SchemaError::Service(_) => StatusCode::BAD_REQUEST,
                SchemaError::KafkaCluster(_) => StatusCode::BAD_REQUEST,
                _ => StatusCode::BAD_REQUEST,
            },
            SchemaRegistryErrorInner::UpdateDeployment { .. } => StatusCode::BAD_REQUEST,
            SchemaRegistryErrorInner::Discovery { status_code, .. } => *status_code,
            SchemaRegistryErrorInner::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

impl From<SchemaError> for SchemaRegistryError {
    fn from(value: SchemaError) -> Self {
        Self(value.into())
    }
}

#[derive(Debug, thiserror::Error, codederror::CodedError)]
enum SchemaRegistryErrorInner {
    #[error(transparent)]
    Schema(
        #[from]
        #[code]
        SchemaError,
    ),
    #[error(
        "cannot update the deployment, as the deployment type is {actual_deployment_type} while the update options are for type {expected_deployment_type}"
    )]
    #[code(unknown)]
    UpdateDeployment {
        actual_deployment_type: &'static str,
        expected_deployment_type: &'static str,
    },
    #[error("{error}")]
    Discovery {
        #[source]
        #[code]
        error: BoxedCodedError,
        status_code: StatusCode,
    },
    #[error("internal error: {0}")]
    #[code(unknown)]
    Internal(String),
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("invalid HTTP auth configuration: field={field}: {message}")]
pub struct HttpAuthValidationError {
    field: &'static str,
    message: String,
}

impl HttpAuthValidationError {
    fn invalid_field(field: &'static str, message: String) -> Self {
        Self { field, message }
    }

    pub fn field(&self) -> &'static str {
        self.field
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

/// Validate the per-deployment HTTP `auth` invariants against the effective (uri,
/// additional_headers) tuple. The URI must be https or point to a loopback/private host to avoid
/// leaking bearer tokens in cleartext, unless the customer set `allow_insecure_transport`. A
/// customer-supplied `X-Serverless-Authorization` header is rejected because the dispatch path
/// always uses that header for the minted ID token.
pub fn validate_http_auth(
    uri: &Uri,
    additional_headers: Option<&Headers>,
    allow_insecure_transport: bool,
) -> Result<(), HttpAuthValidationError> {
    let scheme_ok = uri
        .scheme()
        .map(|s| s.as_str().eq_ignore_ascii_case("https"))
        .unwrap_or(false);
    let insecure_public = !scheme_ok && !is_loopback_or_private_host(uri);
    if insecure_public && !allow_insecure_transport {
        return Err(HttpAuthValidationError::invalid_field(
            "auth",
            format!(
                "GCP authentication requires an https URI for non-loopback/private hosts; got {uri}"
            ),
        ));
    }

    if let Some(headers) = additional_headers {
        let has_xserv = headers.keys().any(|k| {
            k.as_str()
                .eq_ignore_ascii_case("x-serverless-authorization")
        });
        if has_xserv {
            return Err(HttpAuthValidationError::invalid_field(
                "additional_headers",
                "X-Serverless-Authorization in additional_headers is not allowed when \
                 GCP auth is enabled; the minted ID token uses this header. Place any \
                 static bearer on Authorization instead; Cloud Run forwards it to the \
                 workload unchanged."
                    .to_owned(),
            ));
        }
    }

    if is_loopback_or_private_host(uri) {
        tracing::warn!(
            uri = %uri,
            "GCP auth configured for a loopback/private deployment URI; \
             tokens will still be minted and attached"
        );
    } else if insecure_public {
        tracing::warn!(
            uri = %uri,
            "GCP auth configured with allow_insecure_transport for a non-https deployment URI; \
             tokens will be sent in cleartext"
        );
    }

    Ok(())
}

pub fn effective_http_patch_inputs<'a>(
    patch_uri: Option<&'a Uri>,
    patch_headers: Option<&'a Headers>,
    existing_uri: &'a Uri,
    existing_headers: &'a Headers,
) -> (&'a Uri, std::borrow::Cow<'a, Headers>) {
    let effective_uri = patch_uri.unwrap_or(existing_uri);
    let effective_headers = match patch_headers {
        Some(h) => std::borrow::Cow::Borrowed(h),
        None => std::borrow::Cow::Borrowed(existing_headers),
    };
    (effective_uri, effective_headers)
}

fn is_loopback_or_private_host(uri: &Uri) -> bool {
    let Some(authority) = uri.authority() else {
        return false;
    };
    let host = authority.host();
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    // Strip IPv6 brackets if present.
    let host_clean = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    if let Ok(ipv4) = host_clean.parse::<std::net::Ipv4Addr>() {
        return ipv4.is_loopback() || ipv4.is_private();
    }
    if let Ok(ipv6) = host_clean.parse::<std::net::Ipv6Addr>() {
        // Loopback, ULA (fc00::/7), or link-local (fe80::/10).
        if ipv6.is_loopback() {
            return true;
        }
        let segs = ipv6.segments();
        let ula = (segs[0] & 0xfe00) == 0xfc00;
        let ll = (segs[0] & 0xffc0) == 0xfe80;
        return ula || ll;
    }
    false
}

/// Whether to apply the changes or not
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub enum ApplyMode {
    DryRun,
    #[default]
    Apply,
}

impl ApplyMode {
    pub(crate) fn should_apply(&self) -> bool {
        *self == Self::Apply
    }
}

#[derive(Clone)]
pub struct RegisterDeploymentRequest {
    pub deployment_address: DeploymentAddress,
    pub additional_headers: Headers,
    pub metadata: deployment::Metadata,
    pub use_http_11: bool,
    pub allow_breaking: AllowBreakingChanges,
    pub overwrite: Overwrite,
    pub apply_mode: ApplyMode,
    pub version_id: Option<String>,
    /// Whether the deployment becomes the latest for the services it serves.
    pub latest: bool,
}

pub struct UpdateDeploymentRequest {
    pub update_deployment_address: Option<UpdateDeploymentAddress>,
    pub additional_headers: Option<Headers>,
    pub overwrite: Overwrite,
    pub apply_mode: ApplyMode,
}

pub enum UpdateDeploymentAddress {
    Lambda {
        arn: Option<LambdaARN>,
        assume_role_arn: Option<String>,
    },
    Http {
        uri: Option<Uri>,
        use_http_11: Option<bool>,
    },
}

/// This is the business logic driving the Admin API schema related endpoints.
#[derive(Clone)]
pub struct SchemaRegistry<Metadata, Discovery, Telemetry> {
    metadata_service: Metadata,
    discovery_client: Discovery,
    telemetry_client: Telemetry,
}

impl<Metadata, Discovery, Telemetry> SchemaRegistry<Metadata, Discovery, Telemetry> {
    pub fn new(
        metadata_service: Metadata,
        discovery_client: Discovery,
        telemetry_client: Telemetry,
    ) -> Self {
        Self {
            metadata_service,
            discovery_client,
            telemetry_client,
        }
    }
}

impl<Metadata: MetadataService, Discovery: DiscoveryClient, Telemetry: TelemetryClient>
    SchemaRegistry<Metadata, Discovery, Telemetry>
{
    pub async fn register_deployment(
        &self,
        RegisterDeploymentRequest {
            deployment_address,
            additional_headers,
            metadata,
            use_http_11,
            allow_breaking,
            overwrite,
            apply_mode,
            version_id,
            latest,
        }: RegisterDeploymentRequest,
    ) -> Result<(AddDeploymentResult, Deployment, Vec<ServiceMetadata>), SchemaRegistryError> {
        // The wire-to-persisted conversion at the REST boundary has already materialised any
        // derived `auth` fields (today: the OIDC `audience` for `GoogleIdToken`). The persisted
        // type enforces that invariant at compile time, so no rewriting is needed here.

        // Verify first if we have the service. If we do, no need to do anything here.
        if overwrite == Overwrite::No {
            // Verify if we have a service for this endpoint already or not
            if let Some((deployment, services)) = self
                .metadata_service
                .get()
                .find_deployment(&deployment_address, &additional_headers)
            {
                // Same checks as SchemaUpdater::add_deployment, which we skip here
                if let Some(requested) = &version_id
                    && deployment.version_id.as_ref() != Some(requested)
                {
                    return Err(SchemaError::Deployment(
                        if is_valid_deployment_version_id(requested) {
                            DeploymentError::DifferentVersionId {
                                deployment_id: deployment.id,
                                existing: deployment.version_id,
                                requested: requested.clone(),
                            }
                        } else {
                            DeploymentError::InvalidVersionId(requested.clone())
                        },
                    )
                    .into());
                }
                return Ok((AddDeploymentResult::Unchanged, deployment, services));
            }
        }

        let discovery_request = DiscoveryRequest {
            address: deployment_address.clone(),
            use_http_11,
            additional_headers: additional_headers.clone(),
        };

        // The number of concurrent discovery calls is bound by the number of concurrent
        // {register,update}_deployment calls. If it should become a problem that a user tries to register
        // the same endpoint too often, then we need to add a synchronization mechanism which
        // ensures that only a limited number of discover calls per endpoint are running.
        let discovery_response = self
            .discovery_client
            .discover(discovery_request)
            .await
            .map_err(|e| SchemaRegistryErrorInner::Discovery {
                status_code: Discovery::status_code(&e),
                error: e.into_boxed(),
            })
            .map_err(SchemaRegistryError::from)?;

        let sdk_version = discovery_response.sdk_version.clone();

        let add_deployment_request = updater::AddDeploymentRequest {
            deployment_address,
            additional_headers,
            metadata,
            discovery_response,
            allow_breaking_changes: allow_breaking,
            overwrite,
            version_id,
            latest,
        };

        let (register_deployment_result, deployment, services) = if !apply_mode.should_apply() {
            // --- Dry run
            // Suppress logging output in case of a dry run
            let ((deployment_result, deployment_id), schemas) =
                tracing::subscriber::with_default(NoSubscriber::new(), || {
                    SchemaUpdater::update_and_return(
                        self.metadata_service.get().clone(),
                        |updater| updater.add_deployment(add_deployment_request),
                    )
                })?;

            let (deployment, services) = schemas
                .get_deployment_and_services(&deployment_id)
                .expect("deployment was just added");

            (deployment_result, deployment, services)
        } else {
            // --- Apply the deployment registration
            let ((new_deployment_result, new_deployment_id), schemas) = self
                .metadata_service
                .update(|schema| {
                    SchemaUpdater::update_and_return(schema, |updater| {
                        updater
                            .add_deployment(add_deployment_request.clone())
                            .map_err(Into::into)
                    })
                })
                .await?;

            let (deployment, services) = schemas
                .get_deployment_and_services(&new_deployment_id)
                .expect("deployment was just added");

            (new_deployment_result, deployment, services)
        };

        if apply_mode.should_apply() {
            self.telemetry_client
                .send_register_deployment_telemetry(sdk_version);
        }

        Ok((register_deployment_result, deployment, services))
    }
}
impl<Metadata: MetadataService, Discovery: DiscoveryClient, Telemetry>
    SchemaRegistry<Metadata, Discovery, Telemetry>
{
    pub async fn update_deployment(
        &self,
        deployment: &DeploymentIdOrVersionId,
        UpdateDeploymentRequest {
            update_deployment_address,
            additional_headers,
            overwrite,
            apply_mode,
        }: UpdateDeploymentRequest,
    ) -> Result<(Deployment, Vec<ServiceMetadata>), SchemaRegistryError> {
        let Some(existing_deployment) = self.get_deployment(deployment) else {
            return Err(SchemaError::NotFound(format!("deployment '{deployment}'")).into());
        };
        let deployment_id = existing_deployment.id;

        let existing_http_auth = match &existing_deployment.ty {
            DeploymentType::Http { auth, .. } => auth.clone(),
            DeploymentType::Lambda { .. } => None,
        };

        // Merge with update changes requested
        let (deployment_address, use_http_11) =
            match (update_deployment_address, existing_deployment.ty) {
                (
                    Some(UpdateDeploymentAddress::Http {
                        uri: Some(uri),
                        use_http_11,
                    }),
                    _,
                ) => (
                    DeploymentAddress::Http(
                        HttpDeploymentAddress::new(uri).with_auth(existing_http_auth.clone()),
                    ),
                    use_http_11.unwrap_or(false),
                ),
                (
                    Some(UpdateDeploymentAddress::Lambda {
                        arn: Some(arn),
                        assume_role_arn,
                    }),
                    _,
                ) => (
                    DeploymentAddress::Lambda(LambdaDeploymentAddress::new(arn, assume_role_arn)),
                    false,
                ),
                (
                    Some(UpdateDeploymentAddress::Http {
                        uri: None,
                        use_http_11,
                    }),
                    DeploymentType::Http {
                        address,
                        http_version,
                        ..
                    },
                ) => (
                    DeploymentAddress::Http(
                        HttpDeploymentAddress::new(address).with_auth(existing_http_auth.clone()),
                    ),
                    use_http_11.unwrap_or(http_version == http::Version::HTTP_11),
                ),
                (
                    Some(UpdateDeploymentAddress::Lambda {
                        arn: None,
                        assume_role_arn: update_assume_role_arn,
                    }),
                    DeploymentType::Lambda {
                        arn,
                        assume_role_arn,
                        ..
                    },
                ) => (
                    DeploymentAddress::Lambda(LambdaDeploymentAddress::new(
                        arn,
                        update_assume_role_arn.or_else(|| assume_role_arn.map(Into::into)),
                    )),
                    false,
                ),
                (Some(UpdateDeploymentAddress::Lambda { .. }), DeploymentType::Http { .. }) => {
                    return Err(SchemaRegistryErrorInner::UpdateDeployment {
                        actual_deployment_type: "http",
                        expected_deployment_type: "lambda",
                    }
                    .into());
                }
                (Some(UpdateDeploymentAddress::Http { .. }), DeploymentType::Lambda { .. }) => {
                    return Err(SchemaRegistryErrorInner::UpdateDeployment {
                        actual_deployment_type: "lambda",
                        expected_deployment_type: "http",
                    }
                    .into());
                }
                (
                    None,
                    DeploymentType::Http {
                        address,
                        http_version,
                        ..
                    },
                ) => (
                    DeploymentAddress::Http(
                        HttpDeploymentAddress::new(address).with_auth(existing_http_auth.clone()),
                    ),
                    http_version == http::Version::HTTP_11,
                ),
                (
                    None,
                    DeploymentType::Lambda {
                        arn,
                        assume_role_arn,
                        ..
                    },
                ) => (
                    DeploymentAddress::Lambda(LambdaDeploymentAddress::new(
                        arn,
                        assume_role_arn.map(Into::into),
                    )),
                    false,
                ),
            };

        // PATCH preserves the persisted `auth` field verbatim. To rotate audience or
        // impersonation, the operator must re-register with `--force`, which re-runs derivation
        // against the new URI at the REST boundary.

        let additional_headers =
            additional_headers.unwrap_or(existing_deployment.additional_headers);

        let discovery_request = DiscoveryRequest {
            address: deployment_address.clone(),
            use_http_11,
            additional_headers: additional_headers.clone(),
        };

        // The number of concurrent discovery calls is bound by the number of concurrent
        // {register,update}_deployment calls. If it should become a problem that a user tries to register
        // the same endpoint too often, then we need to add a synchronization mechanism which
        // ensures that only a limited number of discover calls per endpoint are running.
        let discovery_response = self
            .discovery_client
            .discover(discovery_request)
            .await
            .map_err(|e| SchemaRegistryErrorInner::Discovery {
                status_code: Discovery::status_code(&e),
                error: e.into_boxed(),
            })
            .map_err(SchemaRegistryError::from)?;

        let update_deployment_request = updater::UpdateDeploymentRequest {
            deployment_id,
            deployment_address,
            additional_headers,
            discovery_response,
            overwrite,
        };

        if !apply_mode.should_apply() {
            // --- Dry run
            // Suppress logging output in case of a dry run
            let schemas = tracing::subscriber::with_default(NoSubscriber::new(), || {
                SchemaUpdater::update(self.metadata_service.get().clone(), |updater| {
                    updater.update_deployment(update_deployment_request)
                })
            })?;

            Ok(schemas
                .get_deployment_and_services(&deployment_id)
                .expect("deployment was just added"))
        } else {
            // --- Apply the deployment update
            let (_, schemas) = self
                .metadata_service
                .update(|schema| {
                    Ok((
                        (),
                        SchemaUpdater::update(schema, |updater| {
                            updater.update_deployment(update_deployment_request.clone())
                        })?,
                    ))
                })
                .await?;

            let (deployment, services) = schemas
                .get_deployment_and_services(&deployment_id)
                .expect("deployment was just updated");

            Ok((deployment, services))
        }
    }
}
impl<Metadata: MetadataService, Discovery, Telemetry>
    SchemaRegistry<Metadata, Discovery, Telemetry>
{
    pub async fn delete_deployment(
        &self,
        deployment: &DeploymentIdOrVersionId,
    ) -> Result<(), SchemaRegistryError> {
        self.metadata_service
            .update(|schema| {
                // Resolved in the schema being updated, as this node's copy can be older.
                let deployment_id = schema
                    .resolve_deployment_id(deployment)
                    .ok_or_else(|| SchemaError::NotFound(format!("deployment '{deployment}'")))?;
                SchemaUpdater::update_and_return(schema, |updater| {
                    updater.remove_deployments([deployment_id]);
                    Ok::<_, SchemaError>(())
                })
                .map_err(Into::into)
            })
            .await?;
        Ok(())
    }

    /// Deletes the given deployments with a single schema update (one schema version bump).
    /// Either all the existing deployments are deleted, or none of them (on error). Duplicate ids
    /// are ignored. The schema is not written when none of the deployments exist.
    pub async fn delete_deployments(
        &self,
        deployment_ids: impl IntoIterator<Item = DeploymentId>,
    ) -> Result<DeleteDeploymentsResult, SchemaRegistryError> {
        // Collected as the update closure can run again on conflicts.
        let deployment_ids: Vec<_> = deployment_ids.into_iter().unique().collect();
        if deployment_ids.is_empty() {
            return Ok(DeleteDeploymentsResult::default());
        }

        // Set when none of the deployments exist, to tell that case apart from a failed update.
        let nothing_to_delete = AtomicBool::new(false);
        let result = self
            .metadata_service
            .update(|schema| {
                SchemaUpdater::update_and_return(schema, |updater| {
                    let result = updater.remove_deployments(deployment_ids.iter().copied());
                    if result.deleted.is_empty() {
                        nothing_to_delete.store(true, Ordering::Relaxed);
                        // Abort the update, so that the unchanged schema isn't written.
                        return Err(SchemaError::NotFound("deployments".to_owned()));
                    }
                    Ok(result)
                })
                .map_err(Into::into)
            })
            .await;

        match result {
            Ok((result, _)) => Ok(result),
            Err(_) if nothing_to_delete.load(Ordering::Relaxed) => Ok(DeleteDeploymentsResult {
                deleted: vec![],
                not_found: deployment_ids,
            }),
            Err(err) => Err(err),
        }
    }

    /// Makes the deployment the latest for all the services it serves. A dry run only checks that
    /// it could.
    pub async fn promote_deployment(
        &self,
        deployment: &DeploymentIdOrVersionId,
        apply_mode: ApplyMode,
    ) -> Result<(Deployment, Vec<ServiceMetadata>), SchemaRegistryError> {
        let not_found = || -> SchemaRegistryError {
            SchemaError::NotFound(format!("deployment '{deployment}'")).into()
        };

        if !apply_mode.should_apply() {
            // --- Dry run
            let schema = self.metadata_service.get().clone();
            let deployment_id = schema
                .resolve_deployment_id(deployment)
                .ok_or_else(not_found)?;
            // Suppress logging output in case of a dry run
            let schema = tracing::subscriber::with_default(NoSubscriber::new(), || {
                SchemaUpdater::update(schema, |updater| {
                    updater.promote_deployment(deployment_id).map(|_| ())
                })
            })?;
            return schema
                .get_deployment_and_services(&deployment_id)
                .ok_or_else(not_found);
        }

        // Set when the deployment already is the latest, as the update is then aborted.
        let unchanged = Mutex::new(None);
        let result = self
            .metadata_service
            .update(|schema| {
                // Resolved in the schema being updated, as this node's copy can be older.
                let deployment_id = schema
                    .resolve_deployment_id(deployment)
                    .ok_or_else(not_found)?;
                let (changed, schema) = SchemaUpdater::update_and_return(schema, |updater| {
                    updater.promote_deployment(deployment_id)
                })?;
                if !changed {
                    *unchanged.lock() = schema.get_deployment_and_services(&deployment_id);
                    // Abort the update, so that the unchanged schema isn't written.
                    return Err(not_found());
                }
                Ok((deployment_id, schema))
            })
            .await;

        match result {
            Ok((deployment_id, schema)) => schema
                .get_deployment_and_services(&deployment_id)
                .ok_or_else(not_found),
            Err(err) => unchanged.into_inner().ok_or(err),
        }
    }

    pub async fn modify_service(
        &self,
        service_name: String,
        request: ModifyServiceRequest,
    ) -> Result<ServiceMetadata, SchemaRegistryError> {
        let (_, schema) = self
            .metadata_service
            .update(|schema| {
                if schema.resolve_latest_service(&service_name).is_some() {
                    Ok((
                        (),
                        SchemaUpdater::update(schema, |updater| {
                            updater.modify_service(&service_name, request.clone())
                        })?,
                    ))
                } else {
                    Err(SchemaError::NotFound(format!("service with name '{service_name}'")).into())
                }
            })
            .await?;

        let response = schema
            .resolve_latest_service(&service_name)
            .expect("service was just modified");

        Ok(response)
    }

    pub async fn modify_handler(
        &self,
        service_name: String,
        handler_name: String,
        request: ModifyServiceRequest,
    ) -> Result<HandlerMetadata, SchemaRegistryError> {
        let (_, schema) = self
            .metadata_service
            .update(|schema| {
                if schema.resolve_latest_service(&service_name).is_some() {
                    Ok((
                        (),
                        SchemaUpdater::update(schema, |updater| {
                            updater.modify_handler(&service_name, &handler_name, request.clone())
                        })?,
                    ))
                } else {
                    Err(SchemaError::NotFound(format!("service with name '{service_name}'")).into())
                }
            })
            .await?;

        let response = schema
            .resolve_latest_service(&service_name)
            .and_then(|mut m| m.handlers.remove(&handler_name))
            .expect("handler was just modified");

        Ok(response)
    }

    pub async fn delete_subscription(
        &self,
        subscription_id: SubscriptionId,
    ) -> Result<(), SchemaRegistryError> {
        self.metadata_service
            .update(|schema| {
                Ok((
                    (),
                    SchemaUpdater::update(schema, |updater| {
                        if updater.remove_subscription(subscription_id) {
                            Ok(())
                        } else {
                            Err(SchemaError::NotFound(format!(
                                "subscription with id '{subscription_id}'"
                            )))
                        }
                    })?,
                ))
            })
            .await?;

        Ok(())
    }

    pub fn list_services(&self) -> Vec<ServiceMetadata> {
        self.metadata_service.get().list_services()
    }

    pub fn get_service(&self, service_name: impl AsRef<str>) -> Option<ServiceMetadata> {
        self.metadata_service
            .get()
            .resolve_latest_service(&service_name)
    }

    pub fn get_service_openapi(
        &self,
        service_name: impl AsRef<str>,
        ingress_address: AdvertisedAddress<HttpIngressPort>,
    ) -> Option<serde_json::Value> {
        self.metadata_service
            .get()
            .resolve_latest_service_openapi(&service_name, ingress_address)
    }

    pub fn get_deployment_and_services(
        &self,
        deployment: &DeploymentIdOrVersionId,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
        let schema = self.metadata_service.get();
        schema.get_deployment_and_services(&schema.resolve_deployment_id(deployment)?)
    }

    pub fn get_deployment(&self, deployment: &DeploymentIdOrVersionId) -> Option<Deployment> {
        let schema = self.metadata_service.get();
        schema.get_deployment(&schema.resolve_deployment_id(deployment)?)
    }

    pub fn resolve_latest_deployment_for_service(
        &self,
        service_name: impl AsRef<str>,
    ) -> Option<Deployment> {
        self.metadata_service
            .get()
            .resolve_latest_deployment_for_service(&service_name)
    }

    pub fn list_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)> {
        self.metadata_service.get().get_deployments()
    }

    pub fn list_service_handlers(
        &self,
        service_name: impl AsRef<str>,
    ) -> Option<Vec<HandlerMetadata>> {
        self.metadata_service
            .get()
            .resolve_latest_service(&service_name)
            .map(|m| m.handlers.into_values().collect())
    }

    pub fn get_service_handler(
        &self,
        service_name: impl AsRef<str>,
        handler_name: impl AsRef<str>,
    ) -> Option<HandlerMetadata> {
        self.metadata_service
            .get()
            .resolve_latest_service(&service_name)
            .and_then(|m| m.handlers.get(handler_name.as_ref()).cloned())
    }

    pub fn get_subscription(&self, subscription_id: SubscriptionId) -> Option<Subscription> {
        self.metadata_service
            .get()
            .get_subscription(subscription_id, Redaction::Yes)
    }

    pub fn list_subscriptions(&self, filters: &[ListSubscriptionFilter]) -> Vec<Subscription> {
        self.metadata_service
            .get()
            .list_subscriptions(filters, Redaction::Yes)
    }

    pub fn get_kafka_cluster(&self, cluster_name: &str) -> Option<KafkaCluster> {
        self.metadata_service
            .get()
            .get_kafka_cluster(cluster_name, Redaction::Yes)
    }

    pub fn get_kafka_cluster_and_subscriptions(
        &self,
        cluster_name: &str,
    ) -> Option<(KafkaCluster, Vec<Subscription>)> {
        self.metadata_service
            .get()
            .get_kafka_cluster_and_subscriptions(cluster_name, Redaction::Yes)
    }

    pub fn get_kafka_clusters(&self) -> Vec<KafkaCluster> {
        self.metadata_service
            .get()
            .list_kafka_clusters(Redaction::Yes)
    }

    pub async fn create_subscription(
        &self,
        id: Option<SubscriptionId>,
        source: Uri,
        sink: Uri,
        options: Option<HashMap<String, String>>,
    ) -> Result<Subscription, SchemaRegistryError> {
        let (subscription_id, schema) = self
            .metadata_service
            .update(|schema| {
                SchemaUpdater::update_and_return(schema, |updater| {
                    updater.add_subscription(id, source.clone(), sink.clone(), options.clone())
                })
                .map_err(Into::into)
            })
            .await?;

        let subscription = schema
            .get_subscription(subscription_id, Redaction::Yes)
            .expect("subscription was just added");

        Ok(subscription)
    }

    pub async fn create_kafka_cluster(
        &self,
        name: KafkaClusterName,
        properties: HashMap<String, String>,
    ) -> Result<KafkaCluster, SchemaRegistryError> {
        let (kafka_cluster_name, schema) = self
            .metadata_service
            .update(|schema| {
                SchemaUpdater::update_and_return(schema, |updater| {
                    updater.add_kafka_cluster(name.clone(), properties.clone())
                })
                .map_err(Into::into)
            })
            .await?;

        let kafka_cluster = schema
            .get_kafka_cluster(kafka_cluster_name.as_str(), Redaction::Yes)
            .expect("kafka cluster was just added");

        Ok(kafka_cluster)
    }

    pub async fn update_kafka_cluster(
        &self,
        name: KafkaClusterName,
        properties: HashMap<String, String>,
    ) -> Result<KafkaCluster, SchemaRegistryError> {
        let (_, schema) = self
            .metadata_service
            .update(|schema| {
                Ok((
                    (),
                    SchemaUpdater::update(schema, |updater| {
                        updater.update_kafka_cluster(name.as_str(), properties.clone())
                    })?,
                ))
            })
            .await?;

        Ok(schema
            .get_kafka_cluster(name.as_str(), Redaction::Yes)
            .expect("kafka cluster was just added"))
    }

    pub async fn delete_kafka_cluster(
        &self,
        name: KafkaClusterName,
        allow_orphan_subscriptions: AllowOrphanSubscriptions,
    ) -> Result<(), SchemaRegistryError> {
        self.metadata_service
            .update(|schema| {
                Ok((
                    (),
                    SchemaUpdater::update(schema, |updater| {
                        if updater
                            .remove_kafka_cluster(name.as_str(), allow_orphan_subscriptions)?
                        {
                            Ok(())
                        } else {
                            Err(SchemaError::NotFound(format!(
                                "kafka cluster named '{name}'"
                            )))
                        }
                    })?,
                ))
            })
            .await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests;
