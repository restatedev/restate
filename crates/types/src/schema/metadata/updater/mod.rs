// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use super::{
    ActiveServiceRevision, DeliveryOptions, Deployment, Handler, KafkaCluster, Schema,
    SchemaUnindexed, ServiceRevision,
};

use crate::config::Configuration;
use crate::deployment::{DeploymentAddress, Headers};
use crate::endpoint_manifest::HandlerType;
use crate::errors::GenericError;
use crate::identifiers::{DeploymentId, SubscriptionId};
use crate::invocation::{
    InvocationTargetType, ServiceType, VirtualObjectHandlerType, WorkflowHandlerType,
};
use crate::schema::Redaction;
use crate::schema::deployment::{
    DEPLOYMENT_ID_PREFIX, DeploymentType, MAX_DEPLOYMENT_VERSION_ID_LEN,
    is_valid_deployment_version_id,
};
use crate::schema::invocation_target::{
    BadInputContentType, InputRules, InputValidationRule, OnMaxAttempts, OutputContentTypeRule,
    OutputRules, StatePreloadPolicy,
};
use crate::schema::kafka::{KafkaClusterName, KafkaClusterResolver};
use crate::schema::registry::{DeploymentConnectionParameters, DiscoveryResponse};
use crate::schema::subscriptions::{
    EventInvocationTargetTemplate, KafkaSource, Sink, Subscription,
};
use crate::time::MillisSinceEpoch;
use crate::{deployment, endpoint_manifest, identifiers};
use bilrost::encoding::Collection;
use bytestring::ByteString;
use http::{HeaderValue, Uri};
use itertools::Itertools;
use serde_json::Value;
use std::collections::HashMap;
use std::error::Error;
use std::num::NonZeroUsize;
use std::ops::{Deref, Not, RangeInclusive};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, info, warn};

const EAGER_STATE_KEYS_WHITELIST_LIMIT: usize = 32 * 1024;

/// Whether to allow breaking schema changes between the existing service revision and the new service revision.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AllowBreakingChanges {
    Yes,
    No,
}

/// Whether to overwrite the existing endpoint.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Overwrite {
    Yes,
    No,
}

/// Whether to allow orphan subscription when removing a kafka cluster.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AllowOrphanSubscriptions {
    Yes,
    No,
}

#[derive(Debug, thiserror::Error, codederror::CodedError)]
pub(in crate::schema) enum SchemaError {
    // Those are generic and used by all schema resources
    #[error("not found in the schema registry: {0}")]
    #[code(unknown)]
    NotFound(String),

    // Specific resources errors
    #[error(transparent)]
    Service(
        #[from]
        #[code]
        ServiceError,
    ),
    #[error(transparent)]
    Deployment(
        #[from]
        #[code]
        DeploymentError,
    ),
    #[error(transparent)]
    Subscription(
        #[from]
        #[code]
        SubscriptionError,
    ),
    #[error(transparent)]
    KafkaCluster(
        #[from]
        #[code]
        KafkaClusterError,
    ),
}

#[derive(Debug, thiserror::Error, codederror::CodedError)]
pub(in crate::schema) enum ServiceError {
    #[error("cannot insert/modify service '{0}' as it contains a reserved name")]
    #[code(restate_errors::META0005)]
    ReservedName(String),
    #[error(
        "detected a new service revision for '{0}' changing the service type from previous revision. Service type cannot be changed across revisions."
    )]
    #[code(restate_errors::META0006)]
    DifferentType(String),
    #[error("the handler '{0}' input content-type is not valid: {1}")]
    #[code(unknown)]
    BadInputContentType(String, BadInputContentType),
    #[error("the handler '{0}' output content-type is not valid: {1}")]
    #[code(unknown)]
    BadOutputContentType(String, http::header::InvalidHeaderValue),
    #[error("invalid combination of service type and handler type '({0}, {1:?})'")]
    #[code(unknown)]
    BadServiceAndHandlerType(ServiceType, Option<endpoint_manifest::HandlerType>),
    #[error(
        "{0} sets the workflow_completion_retention, but it's not a {t} handler",
        t = HandlerType::Workflow
    )]
    #[code(unknown)]
    UnexpectedWorkflowCompletionRetention(String),
    #[error(
        "{0} sets the idempotency_retention, but it's a {t} handler",
        t = HandlerType::Workflow
    )]
    #[code(unknown)]
    UnexpectedIdempotencyRetention(String),
    #[error(
        "The service {service} is private, but the {handler} is explicitly set as public. This is not supported. Please make the service public, and hide the individual handlers"
    )]
    #[code(unknown)]
    BadHandlerVisibility { service: String, handler: String },
    #[error("the json schema for {service}/{handler} {position} is invalid: {error}")]
    #[code(unknown)]
    BadJsonSchema {
        service: String,
        handler: String,
        position: &'static str,
        #[source]
        error: Box<dyn std::error::Error + Send + Sync + 'static>,
    },
    #[error("modifying retention time for service type {0} is unsupported")]
    #[code(unknown)]
    CannotModifyRetentionTime(ServiceType),
    #[error("the eager state keys whitelist for '{target}' the limit: {size} > {limit}")]
    #[code(unknown)]
    EagerStateKeysWhitelistLimit {
        target: String,
        size: usize,
        limit: usize,
    },
}

#[derive(Debug, thiserror::Error, codederror::CodedError)]
#[code(restate_errors::META0009)]
pub(in crate::schema) enum SubscriptionError {
    #[error("subscription {0} already exists")]
    Override(SubscriptionId),

    #[error(
        "invalid source URI '{0}': must have a scheme segment, with supported schemes: [kafka]."
    )]
    InvalidSourceScheme(Uri),
    #[error(
        "invalid source URI '{0}': source URI of Kafka type must have a authority segment containing the cluster name."
    )]
    InvalidKafkaSourceAuthority(Uri),

    #[error(
        "invalid sink URI '{0}': must have a scheme segment, with supported schemes: [service]."
    )]
    InvalidSinkScheme(Uri),
    #[error(
        "invalid sink URI '{0}': sink URI of service type must have a authority segment containing the service name."
    )]
    InvalidServiceSinkAuthority(Uri),
    #[error("invalid sink URI '{0}': cannot find service/handler specified in the sink URI.")]
    SinkServiceNotFound(Uri),

    #[error(transparent)]
    #[code(unknown)]
    Validation(GenericError),
}

#[derive(Debug, thiserror::Error, codederror::CodedError)]
#[code(unknown)]
pub(in crate::schema) enum KafkaClusterError {
    #[error("kafka cluster '{0}' already exists in schema registry")]
    AlreadyExists(String),

    #[error(
        "Removing the kafka cluster '{0}' leads to subscription '{1}' being orphan. Remove the subscription first, or use the 'force' flag."
    )]
    RemovalLeadsToOrphanSubscription(String, SubscriptionId),

    #[error(
        "kafka cluster '{0}' conflicts with static configuration. Cluster names in schema registry cannot override statically configured clusters."
    )]
    ConflictsWithStaticConfig(String),

    #[error(
        "kafka cluster '{0}' cannot be updated, because it was defined in the restate configuration file. Update the configuration file directly, or remove the configuration file"
    )]
    CannotUpdateStaticClusterConfiguration(String),

    #[error(
        "kafka cluster '{0}' properties must contain either 'bootstrap.servers' or 'metadata.broker.list'"
    )]
    MissingBrokerConfiguration(String),
}

#[derive(Debug, thiserror::Error, codederror::CodedError)]
pub(in crate::schema) enum DeploymentError {
    #[error(
        "an update deployment operation must provide an endpoint with the same services and handlers. The update tried to change the supported protocol versions from {0:?} to {1:?}"
    )]
    #[code(restate_errors::META0016)]
    DifferentSupportedProtocolVersions(RangeInclusive<i32>, RangeInclusive<i32>),
    /// Like [`Self::DifferentSupportedProtocolVersions`], from the schema's home partition.
    #[error(
        "an update deployment operation must provide an endpoint with the same supported protocol versions as deployment {0}"
    )]
    #[code(restate_errors::META0016)]
    DifferentProtocolVersionsThan(DeploymentId),
    #[error(
        "invalid deployment version id '{0}': it must be 1 to {max} ASCII letters, digits, '.', '_' or '-', with at least one letter or digit, and must not start with '{prefix}'",
        max = MAX_DEPLOYMENT_VERSION_ID_LEN,
        prefix = DEPLOYMENT_ID_PREFIX
    )]
    #[code(restate_errors::META0018)]
    InvalidVersionId(String),
    #[error(
        "the deployment version id '{version_id}' is already used by deployment {deployment_id}. Remove that deployment first to reuse the version id"
    )]
    #[code(restate_errors::META0019)]
    VersionIdInUse {
        version_id: String,
        deployment_id: DeploymentId,
    },
    #[error(
        "the endpoint is already registered as deployment {deployment_id} with {}, while the requested version id is '{requested}'. Use force to overwrite it",
        describe_version_id(.existing)
    )]
    #[code(restate_errors::META0019)]
    DifferentVersionId {
        deployment_id: DeploymentId,
        existing: Option<String>,
        requested: String,
    },
}

pub(super) fn describe_version_id(version_id: &Option<String>) -> String {
    match version_id {
        Some(version_id) => format!("version id '{version_id}'"),
        None => "no version id".to_owned(),
    }
}

/// Behavior when service type changes during update
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ServiceTypeMismatchBehavior {
    /// Fail with an error when service type changes
    Fail,
    /// Log a warning but allow the type change
    Warn,
}

/// Behavior for service level settings during update
enum ServiceLevelSettingsBehavior {
    /// Preserve existing service level settings
    #[allow(dead_code)]
    Preserve,
    /// Reset to defaults
    UseDefaults,
}

impl ServiceLevelSettingsBehavior {
    fn preserve(&self) -> bool {
        matches!(self, ServiceLevelSettingsBehavior::Preserve)
    }
}

#[derive(Debug, Clone)]
pub struct AddDeploymentRequest {
    pub(in crate::schema) deployment_address: DeploymentAddress,
    pub(in crate::schema) additional_headers: Headers,
    pub(in crate::schema) metadata: deployment::Metadata,
    pub(in crate::schema) discovery_response: DiscoveryResponse,
    pub(in crate::schema) allow_breaking_changes: AllowBreakingChanges,
    pub(in crate::schema) overwrite: Overwrite,
    pub(in crate::schema) version_id: Option<String>,
    /// Whether the new deployment becomes the latest for the services it serves.
    pub(in crate::schema) latest: bool,
}

/// Where to find the handler that a new subscription invokes.
#[derive(Debug, Clone, Copy)]
pub enum SinkHandler {
    /// Among the deployments of the schema that the subscription is added to.
    InThisSchema,
    /// The deployments are stored elsewhere, which has this handler or none.
    Elsewhere(Option<InvocationTargetType>),
}

/// Outcome of removing deployments.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct DeleteDeploymentsResult {
    /// The deployments that were deleted.
    pub deleted: Vec<DeploymentId>,
    /// The deployments that don't exist.
    pub not_found: Vec<DeploymentId>,
}

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum AddDeploymentResult {
    Created,
    Unchanged,
    Overwritten,
}

#[derive(Debug, Clone)]
pub struct UpdateDeploymentRequest {
    pub(in crate::schema) deployment_id: DeploymentId,
    pub(in crate::schema) deployment_address: DeploymentAddress,
    pub(in crate::schema) additional_headers: Headers,
    pub(in crate::schema) discovery_response: DiscoveryResponse,
    pub(in crate::schema) overwrite: Overwrite,
}

#[derive(Debug, Clone, Default, bilrost::Message)]
pub struct ModifyServiceRequest {
    #[bilrost(tag(1))]
    pub public: Option<bool>,
    #[bilrost(tag(2))]
    pub idempotency_retention: Option<Duration>,
    #[bilrost(tag(3))]
    pub journal_retention: Option<Duration>,
    #[bilrost(tag(4))]
    pub workflow_completion_retention: Option<Duration>,
    #[bilrost(tag(5))]
    pub inactivity_timeout: Option<Duration>,
    #[bilrost(tag(6))]
    pub abort_timeout: Option<Duration>,
}

impl ModifyServiceRequest {
    pub fn is_empty(&self) -> bool {
        let Self {
            public,
            idempotency_retention,
            journal_retention,
            workflow_completion_retention,
            inactivity_timeout,
            abort_timeout,
        } = self;
        public.is_none()
            && idempotency_retention.is_none()
            && journal_retention.is_none()
            && workflow_completion_retention.is_none()
            && inactivity_timeout.is_none()
            && abort_timeout.is_none()
    }
}

/// Responsible for updating the provided [`Schema`] with new
/// schema information. It makes sure that the version of schema information
/// is incremented on changes.
#[derive(Debug, Default)]
pub(in crate::schema) struct SchemaUpdater {
    schema: Schema,
    modified: bool,
}

impl SchemaUpdater {
    pub(in crate::schema) fn update<E>(
        schema: Schema,
        updater_fn: impl FnOnce(&mut SchemaUpdater) -> Result<(), E>,
    ) -> Result<Schema, E> {
        let mut schema_updater = SchemaUpdater::new(schema);
        updater_fn(&mut schema_updater)?;
        Ok(schema_updater.into_inner())
    }

    pub(in crate::schema) fn update_and_return<T, E>(
        schema: Schema,
        updater_fn: impl FnOnce(&mut SchemaUpdater) -> Result<T, E>,
    ) -> Result<(T, Schema), E> {
        let mut schema_updater = SchemaUpdater::new(schema);
        let t = updater_fn(&mut schema_updater)?;
        Ok((t, schema_updater.into_inner()))
    }

    fn new(schema: Schema) -> Self {
        Self {
            schema,
            modified: false,
        }
    }

    fn into_inner(mut self) -> Schema {
        if self.modified {
            self.schema.unindexed.version = self.schema.unindexed.version.next();
            self.schema.uncompressed_size = None;
            // TODO(v1.9): Set `bilrost_encoded` to true unconditionally and remove the experimental
            // configuration lookup. This upgrades a legacy Flexbuffers schema on its next update.
            // TODO(v1.10): Remove the assignment together with the coordination field.
            self.schema.unindexed.bilrost_encoded |= Configuration::pinned()
                .common
                .experimental
                .is_schema_bilrost_encoding_enabled();
        }

        self.schema
    }

    fn mark_updated(&mut self) {
        // Keep only the overrides that change the latest deployment: their deployment still serves
        // the service, and isn't the one with the highest revision, which is the latest anyway.
        // Removing the overridden deployment makes the highest revision the latest again.
        let SchemaUnindexed {
            deployments,
            override_active_service_revisions,
            ..
        } = &mut self.schema.unindexed;
        let highest_revisions = ActiveServiceRevision::create_index(deployments.values());
        override_active_service_revisions.retain(|service_name, deployment_id| {
            deployments
                .get(deployment_id)
                .is_some_and(|deployment| deployment.services.contains_key(service_name))
                && highest_revisions
                    .get(service_name)
                    .is_some_and(|highest| highest.deployment_id != *deployment_id)
        });
        self.schema.rebuild_indexes();
        self.modified = true;
    }

    /// Highest revision of the service across all deployments. With overrides, the active
    /// revision isn't necessarily the highest one.
    fn max_service_revision(&self, service_name: &str) -> Option<identifiers::ServiceRevision> {
        self.schema
            .deployments
            .values()
            .filter_map(|deployment| deployment.services.get(service_name))
            .map(|service| service.revision)
            .max()
    }

    pub(in crate::schema) fn add_deployment(
        &mut self,
        AddDeploymentRequest {
            deployment_address,
            additional_headers,
            metadata,
            discovery_response,
            allow_breaking_changes,
            overwrite,
            version_id,
            latest,
        }: AddDeploymentRequest,
    ) -> Result<(AddDeploymentResult, DeploymentId), SchemaError> {
        let mut add_deployment_result = AddDeploymentResult::Created;

        if let Some(version_id) = &version_id
            && !is_valid_deployment_version_id(version_id)
        {
            return Err(DeploymentError::InvalidVersionId(version_id.clone()).into());
        }

        let proposed_services: HashMap<_, _> = discovery_response
            .services
            .into_iter()
            .map(|svc| {
                let service_name = svc.name.to_string();
                validate_service_name(&service_name)?;
                Ok::<_, ServiceError>((service_name, svc))
            })
            .collect::<Result<HashMap<_, _>, _>>()?;

        // Did we find an existing deployment with a conflicting endpoint url?
        // The registry checks the same deployment before discovery.
        let existing_deployment = self
            .schema
            .deployment_at(&deployment_address, &additional_headers);

        let (deployment_id, version_id) = if let Some(existing_deployment) = existing_deployment {
            let existing_deployment_id = &existing_deployment.id;
            let existing_version_id = &existing_deployment.version_id;
            if overwrite == Overwrite::No
                && let Some(requested) = &version_id
                && existing_version_id.as_ref() != Some(requested)
            {
                return Err(DeploymentError::DifferentVersionId {
                    deployment_id: *existing_deployment_id,
                    existing: existing_version_id.clone(),
                    requested: requested.clone(),
                }
                .into());
            }

            if overwrite == Overwrite::Yes {
                for service in existing_deployment.services.values() {
                    // If a service is not available anymore in the new deployment, we need to remove it
                    if !proposed_services.contains_key(&service.name) {
                        warn!(
                            restate.deployment.id = %existing_deployment_id,
                            restate.deployment.address = %existing_deployment.ty.as_ref().expect("required field").address_display(),
                            "Going to remove service {} due to a forced deployment update",
                            service.name
                        );
                    }
                }

                add_deployment_result = AddDeploymentResult::Overwritten;
                // Overwriting without a version id keeps the existing one
                (
                    *existing_deployment_id,
                    version_id.or_else(|| existing_version_id.clone()),
                )
            } else {
                // Not going to perform any action here
                return Ok((AddDeploymentResult::Unchanged, *existing_deployment_id));
            }
        } else {
            (DeploymentId::new(), version_id)
        };

        if let Some(version_id) = &version_id
            && let Some(holder) = self.schema.version_id_to_deployment.get(version_id)
            && *holder != deployment_id
        {
            return Err(DeploymentError::VersionIdInUse {
                version_id: version_id.clone(),
                deployment_id: *holder,
            }
            .into());
        }

        let mut computed_services = HashMap::with_capacity(proposed_services.len());

        // Compute service schemas
        for (service_name, new_service) in proposed_services {
            let previous_service_revision = self
                .schema
                .active_service_revisions
                .get(&service_name)
                .map(|revision| revision.service_revision.as_ref());

            // Validate changes with previous revision, if any
            if let Some(previous_service_revision) = previous_service_revision {
                self.validate_existing_service_revision_constraints(
                    deployment_id,
                    &deployment_address,
                    &service_name,
                    &new_service,
                    previous_service_revision,
                    if allow_breaking_changes == AllowBreakingChanges::Yes {
                        ServiceTypeMismatchBehavior::Warn
                    } else {
                        ServiceTypeMismatchBehavior::Fail
                    },
                )?;
            }

            let new_revision = self
                .max_service_revision(&service_name)
                .map_or(1, |revision| revision.wrapping_add(1));
            let new_service_revision = self.create_service_revision(
                &service_name,
                new_service,
                new_revision,
                previous_service_revision,
                ServiceLevelSettingsBehavior::UseDefaults,
            )?;
            computed_services.insert(service_name.to_string(), Arc::new(new_service_revision));
        }

        self.schema.unindexed.deployments.insert(
            deployment_id,
            Deployment {
                id: deployment_id,
                ty: Some(Self::create_deployment_ty(
                    deployment_address,
                    discovery_response.deployment_type_parameters,
                )),
                delivery_options: DeliveryOptions::new(additional_headers),
                supported_protocol_versions: discovery_response.supported_protocol_versions,
                sdk_version: discovery_response.sdk_version,
                created_at: MillisSinceEpoch::now(),
                metadata,
                services: computed_services,
                limits: None,
                version_id,
            },
        );

        // The new deployment has the highest revision of its services, so it's the latest unless
        // an override says otherwise.
        let served_services: Vec<String> = self.schema.deployments[&deployment_id]
            .services
            .keys()
            .cloned()
            .collect();
        let overrides = &mut self.schema.unindexed.override_active_service_revisions;
        for service_name in served_services {
            if latest {
                overrides.remove(&service_name);
            } else if let Some(active) = self.schema.active_service_revisions.get(&service_name)
                && active.deployment_id != deployment_id
            {
                // Keep the previous latest, the index isn't rebuilt yet.
                overrides.insert(service_name, active.deployment_id);
            }
        }

        self.mark_updated();

        Ok((add_deployment_result, deployment_id))
    }

    fn create_deployment_ty(
        deployment_address: DeploymentAddress,
        deployment_connection_params: DeploymentConnectionParameters,
    ) -> DeploymentType {
        match (deployment_address, deployment_connection_params) {
            (
                DeploymentAddress::Http(a),
                DeploymentConnectionParameters::Http {
                    http_version,
                    protocol_type,
                },
            ) => DeploymentType::Http {
                address: a.uri,
                protocol_type,
                http_version,
                auth: a.auth,
            },
            (
                DeploymentAddress::Lambda(a),
                DeploymentConnectionParameters::Lambda { compression },
            ) => DeploymentType::Lambda {
                arn: a.arn,
                assume_role_arn: a.assume_role_arn.map(Into::into),
                compression,
            },
            _ => unreachable!(
                "deployment address and discovered deployment parameters are not of the same type"
            ),
        }
    }

    fn validate_existing_service_revision_constraints(
        &self,
        deployment_id: DeploymentId,
        deployment_address: &DeploymentAddress,
        service_name: &String,
        new_service_manifest: &endpoint_manifest::Service,
        existing_service: &ServiceRevision,
        service_type_mismatch_behavior: ServiceTypeMismatchBehavior,
    ) -> Result<(), SchemaError> {
        let service_type = ServiceType::from(new_service_manifest.ty);
        if existing_service.ty != service_type {
            if service_type_mismatch_behavior == ServiceTypeMismatchBehavior::Fail {
                return Err(SchemaError::Service(ServiceError::DifferentType(
                    service_name.clone(),
                )));
            } else {
                warn!(
                    restate.deployment.id = %deployment_id,
                    restate.deployment.address = %deployment_address,
                    "Going to change service type for {} due to an update: {:?} != {:?}. \
                    This is a potentially dangerous operation, and might result in data loss.",
                    service_name,
                    existing_service.ty,
                    service_type
                );
            }
        }

        Ok(())
    }

    fn create_service_revision(
        &self,
        service_name: &String,
        service: endpoint_manifest::Service,
        new_revision: identifiers::ServiceRevision,
        previous_service_revision: Option<&ServiceRevision>,
        service_level_settings_behavior: ServiceLevelSettingsBehavior,
    ) -> Result<ServiceRevision, SchemaError> {
        let service_type = ServiceType::from(service.ty);

        // --- Figure out service options

        macro_rules! resolve_optional_config_option {
            ($get_from_current:expr, $name_from_previous:ident) => {
                $get_from_current.or_else(|| {
                    if service_level_settings_behavior.preserve() {
                        previous_service_revision.and_then(|old_svc| old_svc.$name_from_previous)
                    } else {
                        None
                    }
                })
            };
        }

        let public = service
            .ingress_private
            .map(bool::not)
            .or_else(|| {
                if service_level_settings_behavior.preserve() {
                    previous_service_revision.map(|old_svc| old_svc.public)
                } else {
                    None
                }
            })
            .unwrap_or(true);
        let idempotency_retention = service.idempotency_retention_duration().or_else(|| {
            if service_level_settings_behavior.preserve() {
                previous_service_revision.and_then(|old_svc| old_svc.idempotency_retention)
            } else {
                None
            }
        });
        let journal_retention = resolve_optional_config_option!(
            service.journal_retention_duration(),
            journal_retention
        );
        let workflow_completion_retention = if service_level_settings_behavior.preserve()
            // Retain previous value only if new service and old one are both workflows
            && service_type == ServiceType::Workflow
            && previous_service_revision.map(|old_svc| old_svc.ty == ServiceType::Workflow).unwrap_or(false)
        {
            previous_service_revision.and_then(|old_svc| old_svc.workflow_completion_retention)
        } else {
            None
        };
        let inactivity_timeout = resolve_optional_config_option!(
            service.inactivity_timeout_duration(),
            inactivity_timeout
        );
        let abort_timeout =
            resolve_optional_config_option!(service.abort_timeout_duration(), abort_timeout);
        let retry_policy_initial_interval = resolve_optional_config_option!(
            service.retry_policy_initial_interval(),
            retry_policy_initial_interval
        );
        let retry_policy_max_interval = resolve_optional_config_option!(
            service.retry_policy_max_interval(),
            retry_policy_max_interval
        );
        let retry_policy_exponentiation_factor = resolve_optional_config_option!(
            service.retry_policy_exponentiation_factor.map(|f| f as f32),
            retry_policy_exponentiation_factor
        );
        let retry_policy_max_attempts = resolve_optional_config_option!(
            service
                .retry_policy_max_attempts
                .map(|n| NonZeroUsize::new(n as usize).unwrap_or(NonZeroUsize::MIN)),
            retry_policy_max_attempts
        );
        let retry_policy_on_max_attempts = resolve_optional_config_option!(
            service.retry_policy_on_max_attempts.map(|f| match f {
                endpoint_manifest::RetryPolicyOnMaxAttempts::Pause => OnMaxAttempts::Pause,
                endpoint_manifest::RetryPolicyOnMaxAttempts::Kill => OnMaxAttempts::Kill,
            }),
            retry_policy_on_max_attempts
        );

        let handlers = service
            .handlers
            .into_iter()
            .map(|h| {
                Ok((
                    h.name.to_string(),
                    Handler::from_schema(service_name.as_ref(), service_type, public, h)?,
                ))
            })
            .collect::<Result<HashMap<_, _>, SchemaError>>()?;

        if let whitelist_size = service
            .eager_state_keys_whitelist
            .iter()
            .map(|s| s.len())
            .sum()
            && whitelist_size > EAGER_STATE_KEYS_WHITELIST_LIMIT
        {
            return Err(SchemaError::Service(
                ServiceError::EagerStateKeysWhitelistLimit {
                    target: service.name.to_string(),
                    size: whitelist_size,
                    limit: EAGER_STATE_KEYS_WHITELIST_LIMIT,
                },
            ));
        }

        // Drop empty keys and deduplicate, keeping first-occurrence order.
        let eager_state_keys_whitelist: Vec<ByteString> = service
            .eager_state_keys_whitelist
            .into_iter()
            .filter(|k| !k.is_empty())
            .map(ByteString::from)
            .unique()
            .collect();

        Ok(ServiceRevision {
            name: service_name.to_string(),
            handlers,
            ty: service_type,
            documentation: service.documentation,
            metadata: service.metadata,
            revision: new_revision,
            public,
            idempotency_retention,
            workflow_completion_retention,
            journal_retention,
            inactivity_timeout,
            abort_timeout,
            enable_lazy_state: service.enable_lazy_state,
            state_preload_policy: state_preload_policy_discovery(
                service.enable_lazy_state,
                eager_state_keys_whitelist,
            ),
            retry_policy_initial_interval,
            retry_policy_exponentiation_factor,
            retry_policy_max_attempts,
            retry_policy_max_interval,
            retry_policy_on_max_attempts,
            preemptable: service.preemptable,
            service_openapi_cache: Default::default(),
        })
    }

    pub(in crate::schema) fn update_deployment(
        &mut self,
        UpdateDeploymentRequest {
            deployment_id,
            deployment_address,
            additional_headers,
            discovery_response,
            overwrite,
        }: UpdateDeploymentRequest,
    ) -> Result<(), SchemaError> {
        // Look for an existing deployment with this ID
        let Some(existing_deployment) = self.schema.deployments.get(&deployment_id) else {
            return Err(SchemaError::NotFound(format!(
                "deployment with id '{deployment_id}'"
            )));
        };

        // Check protocol versions are equals
        if existing_deployment.supported_protocol_versions
            != discovery_response.supported_protocol_versions
        {
            return Err(SchemaError::Deployment(
                DeploymentError::DifferentSupportedProtocolVersions(
                    existing_deployment.supported_protocol_versions.clone(),
                    discovery_response.supported_protocol_versions,
                ),
            ));
        };

        // At this point there are two ways to go about this:
        // * The user didn't ask for overwriting, and in this case we simply update the type and delivery options as requested
        // * The user asked for the overwriting, just allow everything, and it's their business to not break things
        if overwrite == Overwrite::No {
            self.schema.unindexed.deployments.insert(
                deployment_id,
                Deployment {
                    // We update only these 3 fields
                    ty: Some(Self::create_deployment_ty(
                        deployment_address,
                        discovery_response.deployment_type_parameters,
                    )),
                    delivery_options: DeliveryOptions::new(additional_headers),
                    sdk_version: discovery_response.sdk_version,

                    // We keep these the same
                    id: deployment_id,
                    supported_protocol_versions: existing_deployment
                        .supported_protocol_versions
                        .clone(),
                    created_at: existing_deployment.created_at,
                    metadata: existing_deployment.metadata.clone(),
                    version_id: existing_deployment.version_id.clone(),
                    services: existing_deployment.services.clone(),
                    // todo: limits should respect new values from
                    // discovery_response once it has it, for now
                    // we keep original value.
                    limits: existing_deployment.limits,
                },
            );

            self.mark_updated();

            Ok(())
        } else {
            let proposed_services: HashMap<_, _> = discovery_response
                .services
                .into_iter()
                .map(|svc| {
                    let service_name = svc.name.to_string();
                    validate_service_name(&service_name)?;
                    Ok::<_, ServiceError>((service_name, svc))
                })
                .collect::<Result<HashMap<_, _>, _>>()?;

            for service in existing_deployment.services.values() {
                // If a service is not available anymore in the new deployment, we need to remove it
                if !proposed_services.contains_key(&service.name) {
                    warn!(
                        restate.deployment.id = %deployment_id,
                        restate.deployment.address = %existing_deployment.ty.as_ref().expect("required field").address_display(),
                        "Going to remove service {} due to a forced deployment update",
                        service.name
                    );
                }
            }

            // Compute service schemas
            let mut computed_services = HashMap::with_capacity(proposed_services.len());
            // Services this deployment starts serving keep their latest deployment, if they have
            // one: only registering or promoting a deployment makes it the latest.
            let mut kept_latest = Vec::new();
            for (service_name, new_service) in proposed_services {
                let existing_service_revision = existing_deployment
                    .services
                    .get(&service_name)
                    .map(|arc| arc.deref());
                let active_service_revision =
                    self.schema.active_service_revisions.get(&service_name);

                // A service this deployment starts serving follows the active revision, like in
                // add_deployment. No two deployments may hold the same revision of a service.
                let previous_service_revision = existing_service_revision.or_else(|| {
                    active_service_revision.map(|active| active.service_revision.as_ref())
                });

                // Validate changes with previous revision, if any
                if let Some(previous_service_revision) = previous_service_revision {
                    self.validate_existing_service_revision_constraints(
                        deployment_id,
                        &deployment_address,
                        &service_name,
                        &new_service,
                        previous_service_revision,
                        ServiceTypeMismatchBehavior::Warn,
                    )?;
                }

                let new_revision = match existing_service_revision {
                    Some(existing) => existing.revision,
                    None => self
                        .max_service_revision(&service_name)
                        .map_or(1, |revision| revision.wrapping_add(1)),
                };
                let service_revision = self.create_service_revision(
                    &service_name,
                    new_service,
                    new_revision,
                    previous_service_revision,
                    ServiceLevelSettingsBehavior::UseDefaults,
                )?;

                if existing_service_revision.is_none()
                    && let Some(active) = active_service_revision
                {
                    kept_latest.push((service_name.clone(), active.deployment_id));
                }

                // We let mark_updated do the index update
                match active_service_revision {
                    Some(active) if active.deployment_id == deployment_id => {
                        info!(
                            rpc.service = %service_name,
                            "Overwriting existing service schemas for latest service"
                        );
                    }
                    Some(_) if existing_service_revision.is_some() => {
                        debug!(
                            rpc.service = %service_name,
                            "Keeping existing service schema as this update operation affected a draining deployment"
                        );
                    }
                    _ => {}
                }

                computed_services.insert(service_name, Arc::new(service_revision));
            }

            self.schema.unindexed.deployments.insert(
                deployment_id,
                Deployment {
                    // We update all these fields
                    ty: Some(Self::create_deployment_ty(
                        deployment_address,
                        discovery_response.deployment_type_parameters,
                    )),
                    delivery_options: DeliveryOptions::new(additional_headers),
                    supported_protocol_versions: discovery_response.supported_protocol_versions,
                    sdk_version: discovery_response.sdk_version,
                    services: computed_services,

                    // We keep only these same as before
                    id: deployment_id,
                    created_at: existing_deployment.created_at,
                    metadata: existing_deployment.metadata.clone(),
                    version_id: existing_deployment.version_id.clone(),
                    // todo: limits should respect new values from
                    // discovery_response once it has it, for now
                    // we keep original value.
                    limits: existing_deployment.limits,
                },
            );
            self.schema
                .unindexed
                .override_active_service_revisions
                .extend(kept_latest);

            self.mark_updated();

            Ok(())
        }
    }

    /// Removes the given deployments. The active service revisions are rebuilt once, as that
    /// scans all the remaining deployments.
    pub fn remove_deployments(
        &mut self,
        deployment_ids: impl IntoIterator<Item = DeploymentId>,
    ) -> DeleteDeploymentsResult {
        let mut result = DeleteDeploymentsResult::default();
        for deployment_id in deployment_ids {
            if self
                .schema
                .unindexed
                .deployments
                .remove(&deployment_id)
                .is_some()
            {
                result.deleted.push(deployment_id);
            } else {
                result.not_found.push(deployment_id);
            }
        }
        if !result.deleted.is_empty() {
            self.mark_updated();
        }
        result
    }

    /// Makes the deployment the latest for all the services it serves. Returns false if it
    /// already was.
    pub(in crate::schema) fn promote_deployment(
        &mut self,
        deployment_id: DeploymentId,
    ) -> Result<bool, SchemaError> {
        let Some(deployment) = self.schema.deployments.get(&deployment_id) else {
            return Err(SchemaError::NotFound(format!(
                "deployment with id '{deployment_id}'"
            )));
        };

        let served_services: Vec<String> = deployment.services.keys().cloned().collect();
        // Without overrides, the deployment with the highest revision is the latest.
        let natural_active_revisions =
            ActiveServiceRevision::create_index(self.schema.deployments.values());
        let overrides = &mut self.schema.unindexed.override_active_service_revisions;
        let mut changed = false;
        for service_name in served_services {
            if natural_active_revisions
                .get(&service_name)
                .is_some_and(|active| active.deployment_id == deployment_id)
            {
                changed |= overrides.remove(&service_name).is_some();
            } else {
                changed |= overrides.insert(service_name, deployment_id) != Some(deployment_id);
            }
        }

        if changed {
            self.mark_updated();
        }
        Ok(changed)
    }

    pub(in crate::schema) fn add_subscription(
        &mut self,
        id: Option<SubscriptionId>,
        source: Uri,
        sink: Uri,
        metadata: Option<HashMap<String, String>>,
        sink_handler: SinkHandler,
    ) -> Result<SubscriptionId, SchemaError> {
        let id = id.unwrap_or_default();

        if self.schema.subscriptions.contains_key(&id) {
            return Err(SchemaError::Subscription(SubscriptionError::Override(id)));
        }

        // Parse source
        let source = match source.scheme_str() {
            Some("kafka") => {
                let cluster_name = source
                    .authority()
                    .ok_or_else(|| {
                        SchemaError::Subscription(SubscriptionError::InvalidKafkaSourceAuthority(
                            source.clone(),
                        ))
                    })?
                    .as_str();
                let topic_name = &source.path()[1..];
                KafkaSource {
                    cluster: cluster_name.to_string(),
                    topic: topic_name.to_string(),
                }
            }
            _ => {
                return Err(SchemaError::Subscription(
                    SubscriptionError::InvalidSourceScheme(source),
                ));
            }
        };
        let KafkaSource { cluster, .. } = &source;

        // Parse sink
        let sink = match sink.scheme_str() {
            Some("service") => {
                let service_name = sink
                    .authority()
                    .ok_or_else(|| {
                        SchemaError::Subscription(SubscriptionError::InvalidServiceSinkAuthority(
                            sink.clone(),
                        ))
                    })?
                    .as_str();
                let handler_name = &sink.path()[1..];

                let target_ty = match sink_handler {
                    SinkHandler::InThisSchema => self
                        .schema
                        .active_service_revisions
                        .get(service_name)
                        .and_then(|service| service.service_revision.handlers.get(handler_name))
                        .map(|handler| handler.target_ty),
                    SinkHandler::Elsewhere(target_ty) => target_ty,
                }
                .ok_or_else(|| {
                    SchemaError::Subscription(SubscriptionError::SinkServiceNotFound(sink.clone()))
                })?;

                Sink {
                    event_invocation_target_template: match target_ty {
                        InvocationTargetType::Service => EventInvocationTargetTemplate::Service {
                            name: service_name.to_owned(),
                            handler: handler_name.to_owned(),
                        },
                        InvocationTargetType::VirtualObject(handler_ty) => {
                            EventInvocationTargetTemplate::VirtualObject {
                                name: service_name.to_owned(),
                                handler: handler_name.to_owned(),
                                handler_ty,
                            }
                        }
                        InvocationTargetType::Workflow(handler_ty) => {
                            EventInvocationTargetTemplate::Workflow {
                                name: service_name.to_owned(),
                                handler: handler_name.to_owned(),
                                handler_ty,
                            }
                        }
                    },
                }
            }
            _ => {
                return Err(SchemaError::Subscription(
                    SubscriptionError::InvalidSinkScheme(sink),
                ));
            }
        };

        let mut metadata = metadata.unwrap_or_default();
        check_ignored_kafka_properties(&metadata);

        // Validate and merge cluster properties for Kafka sources
        {
            let cluster_properties = self
                .schema
                .get_kafka_cluster(cluster, Redaction::No)
                .ok_or_else(|| {
                    SchemaError::Subscription(SubscriptionError::Validation(GenericError::from(
                        format!(
                            "Kafka cluster '{}' not found. Available clusters: {:?}",
                            cluster,
                            self.schema
                                .list_kafka_clusters(Redaction::No)
                                .iter()
                                .map(|kc| kc.name.to_string())
                                .collect::<Vec<String>>()
                        ),
                    )))
                })?
                .properties;

            // Set group.id (subscription metadata > cluster properties > subscription id)
            let group_id = metadata
                .get("group.id")
                .or_else(|| cluster_properties.get("group.id"))
                .cloned()
                .unwrap_or_else(|| id.to_string());
            metadata.insert("group.id".into(), group_id);

            // Set client.id if unset
            if !(cluster_properties.contains_key("client.id") || metadata.contains_key("client.id"))
            {
                metadata.insert("client.id".to_string(), "restate".to_string());
            }
        }

        let subscription = Subscription::new(id, source, sink, metadata);

        self.schema.unindexed.subscriptions.insert(id, subscription);
        self.mark_updated();

        Ok(id)
    }

    // Returns true if it was removed
    pub fn remove_subscription(&mut self, subscription_id: SubscriptionId) -> bool {
        if self
            .schema
            .unindexed
            .subscriptions
            .remove(&subscription_id)
            .is_some()
        {
            self.mark_updated();
            return true;
        }
        false
    }

    pub(in crate::schema) fn add_kafka_cluster(
        &mut self,
        kafka_cluster_name: KafkaClusterName,
        properties: HashMap<String, String>,
    ) -> Result<KafkaClusterName, SchemaError> {
        validate_kafka_cluster_properties(&kafka_cluster_name, &properties)?;
        check_ignored_kafka_properties(&properties);

        // Check for name conflict with existing dynamic clusters
        if self
            .schema
            .kafka_clusters
            .contains_key(kafka_cluster_name.as_str())
        {
            return Err(SchemaError::KafkaCluster(KafkaClusterError::AlreadyExists(
                kafka_cluster_name.to_string(),
            )));
        }

        // Check for name conflict with static config
        let config = Configuration::pinned();
        if config
            .ingress
            .available_kafka_clusters()
            .contains(&kafka_cluster_name.as_str())
        {
            return Err(SchemaError::KafkaCluster(
                KafkaClusterError::ConflictsWithStaticConfig(kafka_cluster_name.to_string()),
            ));
        }

        // Create and insert cluster
        let cluster = KafkaCluster::new(kafka_cluster_name.clone(), properties);
        self.schema
            .unindexed
            .kafka_clusters
            .insert(kafka_cluster_name.to_string(), cluster);
        self.mark_updated();

        Ok(kafka_cluster_name)
    }

    pub(in crate::schema) fn remove_kafka_cluster(
        &mut self,
        kafka_cluster_name: &str,
        allow_orphan_subscriptions: AllowOrphanSubscriptions,
    ) -> Result<bool, SchemaError> {
        // Check it exists
        if !self.schema.kafka_clusters.contains_key(kafka_cluster_name) {
            let config = Configuration::pinned();
            if config
                .ingress
                .available_kafka_clusters()
                .contains(&kafka_cluster_name)
            {
                return Err(SchemaError::KafkaCluster(
                    KafkaClusterError::CannotUpdateStaticClusterConfiguration(
                        kafka_cluster_name.to_owned(),
                    ),
                ));
            } else {
                return Ok(false);
            }
        }

        // Look for orphan subscriptions
        for sub_id in self
            .schema
            .subscriptions
            .values()
            .filter(|s| {
                let KafkaSource { cluster, .. } = s.source();
                cluster == kafka_cluster_name
            })
            .map(|s| s.id())
        {
            match allow_orphan_subscriptions {
                AllowOrphanSubscriptions::Yes => {
                    warn!(
                        "Removing kafka cluster '{}' will interrupt subscription '{}'",
                        kafka_cluster_name, sub_id
                    );
                }
                AllowOrphanSubscriptions::No => {
                    return Err(SchemaError::KafkaCluster(
                        KafkaClusterError::RemovalLeadsToOrphanSubscription(
                            kafka_cluster_name.to_owned(),
                            sub_id,
                        ),
                    ));
                }
            }
        }

        self.schema
            .unindexed
            .kafka_clusters
            .remove(kafka_cluster_name);
        self.mark_updated();
        Ok(true)
    }

    pub(in crate::schema) fn update_kafka_cluster(
        &mut self,
        kafka_cluster_name: &str,
        properties: HashMap<String, String>,
    ) -> Result<(), SchemaError> {
        validate_kafka_cluster_properties(kafka_cluster_name, &properties)?;
        check_ignored_kafka_properties(&properties);

        // Get cluster
        let Some(cluster) = self
            .schema
            .unindexed
            .kafka_clusters
            .get_mut(kafka_cluster_name)
        else {
            let config = Configuration::pinned();
            if config
                .ingress
                .available_kafka_clusters()
                .contains(&kafka_cluster_name)
            {
                return Err(SchemaError::KafkaCluster(
                    KafkaClusterError::CannotUpdateStaticClusterConfiguration(
                        kafka_cluster_name.to_string(),
                    ),
                ));
            } else {
                return Err(SchemaError::NotFound(format!(
                    "kafka cluster '{}'",
                    kafka_cluster_name
                )));
            }
        };

        if cluster.properties == properties {
            // Nothing to update
            return Ok(());
        }
        // Do the update
        cluster.properties_mut().clone_from(&properties);
        self.mark_updated();

        Ok(())
    }

    pub(in crate::schema) fn modify_service(
        &mut self,
        name: &str,
        modify_service_request: ModifyServiceRequest,
    ) -> Result<(), SchemaError> {
        self.apply_change_to_active_service_revision(name, |svc| {
            if let Some(new_public_value) = modify_service_request.public {
                svc.public = new_public_value;
                // Cleanup generated OpenAPI
                svc.service_openapi_cache = Default::default();
            }
            if let Some(new_idempotency_retention) = modify_service_request.idempotency_retention {
                svc.idempotency_retention = Some(new_idempotency_retention);
            }
            if let Some(new_workflow_completion_retention) =
                modify_service_request.workflow_completion_retention
            {
                // This applies only to workflow services
                if svc.ty != ServiceType::Workflow {
                    return Err(SchemaError::Service(
                        ServiceError::CannotModifyRetentionTime(svc.ty),
                    ));
                }
                svc.workflow_completion_retention = Some(new_workflow_completion_retention);
            }
            if let Some(new_journal_retention) = modify_service_request.journal_retention {
                svc.journal_retention = Some(new_journal_retention);
            }
            if let Some(new_inactivity_timeout) = modify_service_request.inactivity_timeout {
                svc.inactivity_timeout = Some(new_inactivity_timeout);
            }
            if let Some(new_abort_timeout) = modify_service_request.abort_timeout {
                svc.abort_timeout = Some(new_abort_timeout);
            }
            Ok(())
        })?;

        self.mark_updated();

        Ok(())
    }

    pub(in crate::schema) fn modify_handler(
        &mut self,
        service_name: &str,
        handler_name: &str,
        modify_handler_request: ModifyServiceRequest,
    ) -> Result<(), SchemaError> {
        self.apply_change_to_active_service_revision(service_name, |svc| {
            let handler = svc.handlers.get_mut(handler_name).ok_or_else(|| {
                SchemaError::NotFound(format!(
                    "handler '{handler_name}' of service '{service_name}'"
                ))
            })?;
            let is_workflow_run_handler =
                handler.target_ty == InvocationTargetType::Workflow(WorkflowHandlerType::Workflow);
            if let Some(new_public_value) = modify_handler_request.public {
                if new_public_value && !svc.public {
                    return Err(ServiceError::BadHandlerVisibility {
                        service: service_name.to_owned(),
                        handler: handler_name.to_owned(),
                    }
                    .into());
                }
                handler.public = Some(new_public_value);
                // Cleanup generated OpenAPI
                svc.service_openapi_cache = Default::default();
            }
            if let Some(new_idempotency_retention) = modify_handler_request.idempotency_retention {
                if is_workflow_run_handler {
                    return Err(ServiceError::UnexpectedIdempotencyRetention(
                        handler_name.to_owned(),
                    )
                    .into());
                }
                handler.idempotency_retention = Some(new_idempotency_retention);
            }
            if let Some(new_workflow_completion_retention) =
                modify_handler_request.workflow_completion_retention
            {
                if !is_workflow_run_handler {
                    return Err(ServiceError::UnexpectedWorkflowCompletionRetention(
                        handler_name.to_owned(),
                    )
                    .into());
                }
                handler.workflow_completion_retention = Some(new_workflow_completion_retention);
            }
            if let Some(new_journal_retention) = modify_handler_request.journal_retention {
                handler.journal_retention = Some(new_journal_retention);
            }
            if let Some(new_inactivity_timeout) = modify_handler_request.inactivity_timeout {
                handler.inactivity_timeout = Some(new_inactivity_timeout);
            }
            if let Some(new_abort_timeout) = modify_handler_request.abort_timeout {
                handler.abort_timeout = Some(new_abort_timeout);
            }
            Ok(())
        })?;

        self.mark_updated();

        Ok(())
    }

    fn apply_change_to_active_service_revision(
        &mut self,
        svc_name: &str,
        mutate: impl FnOnce(&mut ServiceRevision) -> Result<(), SchemaError>,
    ) -> Result<(), SchemaError> {
        // Find related deployment
        let Some(active_service_revision) = self.schema.active_service_revisions.get_mut(svc_name)
        else {
            return Ok(());
        };
        let deployment_id = active_service_revision.deployment_id;
        let Some(deployment) = self.schema.unindexed.deployments.get_mut(&deployment_id) else {
            return Ok(());
        };
        let Some(old_svc) = deployment.services.remove(svc_name) else {
            return Ok(());
        };

        // Create new ServiceRevision instance, copying from the existing one, and mutate it
        let mut new_svc = Arc::unwrap_or_clone(old_svc);
        mutate(&mut new_svc)?;
        let new_svc_arc = Arc::new(new_svc);

        // Update the related deployment
        deployment
            .services
            .insert(svc_name.to_owned(), Arc::clone(&new_svc_arc));

        // Index gets updated by SchemaUpdate::into_inner

        Ok(())
    }
}

impl Handler {
    fn from_schema(
        service_name: &str,
        service_type: ServiceType,
        is_service_public: bool,
        handler: endpoint_manifest::Handler,
    ) -> Result<Self, ServiceError> {
        let ty = match (service_type, handler.ty) {
            (ServiceType::Service, None | Some(endpoint_manifest::HandlerType::Shared)) => {
                InvocationTargetType::Service
            }
            (
                ServiceType::VirtualObject,
                None | Some(endpoint_manifest::HandlerType::Exclusive),
            ) => InvocationTargetType::VirtualObject(VirtualObjectHandlerType::Exclusive),
            (ServiceType::VirtualObject, Some(endpoint_manifest::HandlerType::Shared)) => {
                InvocationTargetType::VirtualObject(VirtualObjectHandlerType::Shared)
            }
            (ServiceType::Workflow, None | Some(endpoint_manifest::HandlerType::Shared)) => {
                InvocationTargetType::Workflow(WorkflowHandlerType::Shared)
            }
            (ServiceType::Workflow, Some(endpoint_manifest::HandlerType::Workflow)) => {
                InvocationTargetType::Workflow(WorkflowHandlerType::Workflow)
            }
            _ => {
                return Err(ServiceError::BadServiceAndHandlerType(
                    service_type,
                    handler.ty,
                ));
            }
        };

        if handler.workflow_completion_retention.is_some()
            && ty != InvocationTargetType::Workflow(WorkflowHandlerType::Workflow)
        {
            return Err(ServiceError::UnexpectedWorkflowCompletionRetention(
                handler.name.as_str().to_owned(),
            ));
        }
        if handler.idempotency_retention.is_some()
            && ty == InvocationTargetType::Workflow(WorkflowHandlerType::Workflow)
        {
            return Err(ServiceError::UnexpectedIdempotencyRetention(
                handler.name.to_string(),
            ));
        }

        let journal_retention = handler.journal_retention_duration();
        let idempotency_retention = handler.idempotency_retention_duration();
        let workflow_completion_retention = handler.workflow_completion_retention_duration();
        let inactivity_timeout = handler.inactivity_timeout_duration();
        let abort_timeout = handler.abort_timeout_duration();
        let retry_policy_initial_interval = handler.retry_policy_initial_interval();
        let retry_policy_max_interval = handler.retry_policy_max_interval();
        let retry_policy_exponentiation_factor =
            handler.retry_policy_exponentiation_factor.map(|f| f as f32);
        let retry_policy_max_attempts = handler
            .retry_policy_max_attempts
            .map(|n| NonZeroUsize::new(n as usize).unwrap_or(NonZeroUsize::MIN));
        let retry_policy_on_max_attempts = handler.retry_policy_on_max_attempts.map(|f| match f {
            endpoint_manifest::RetryPolicyOnMaxAttempts::Pause => OnMaxAttempts::Pause,
            endpoint_manifest::RetryPolicyOnMaxAttempts::Kill => OnMaxAttempts::Kill,
        });

        if !is_service_public && handler.ingress_private == Some(false) {
            return Err(ServiceError::BadHandlerVisibility {
                service: service_name.to_owned(),
                handler: handler.name.to_string(),
            });
        }

        if let whitelist_size = handler
            .eager_state_keys_whitelist
            .iter()
            .map(|s| s.len())
            .sum()
            && whitelist_size > EAGER_STATE_KEYS_WHITELIST_LIMIT
        {
            return Err(ServiceError::EagerStateKeysWhitelistLimit {
                target: format!("{}/{}", service_name, handler.name.as_str()),
                size: whitelist_size,
                limit: EAGER_STATE_KEYS_WHITELIST_LIMIT,
            });
        }

        // Drop empty keys and deduplicate, keeping first-occurrence order.
        let eager_state_keys_whitelist: Vec<ByteString> = handler
            .eager_state_keys_whitelist
            .into_iter()
            .filter(|k| !k.is_empty())
            .map(ByteString::from)
            .unique()
            .collect();

        Ok(Self {
            name: handler.name.to_string(),
            target_ty: ty,
            input_rules: handler
                .input
                .map(|input_payload| {
                    Self::input_rules_from_schema(service_name, &handler.name, input_payload)
                })
                .transpose()?
                .unwrap_or_default()
                .into(),
            output_rules: handler
                .output
                .map(|output_payload| {
                    Self::output_rules_from_schema(service_name, &handler.name, output_payload)
                })
                .transpose()?
                .unwrap_or_default()
                .into(),
            documentation: handler.documentation,
            metadata: handler.metadata,
            retry_policy_initial_interval,
            retry_policy_exponentiation_factor,
            retry_policy_max_attempts,
            retry_policy_max_interval,
            journal_retention,
            idempotency_retention,
            workflow_completion_retention,
            inactivity_timeout,
            abort_timeout,
            enable_lazy_state: handler.enable_lazy_state,
            state_preload_policy: state_preload_policy_discovery(
                handler.enable_lazy_state,
                eager_state_keys_whitelist,
            ),
            public: handler.ingress_private.map(bool::not),
            retry_policy_on_max_attempts,
            preemptable: handler.preemptable,
        })
    }

    fn input_rules_from_schema(
        svc_name: &str,
        handler_name: &str,
        schema: endpoint_manifest::InputPayload,
    ) -> Result<InputRules, ServiceError> {
        let required = schema.required.unwrap_or(false);

        let mut input_validation_rules = vec![];

        // Add rule for empty if input not required
        if !required {
            input_validation_rules.push(InputValidationRule::NoBodyAndContentType);
        }

        // Add content-type validation rule
        if let Some(content_type) = schema
            .content_type
            .map(|s| {
                s.parse()
                    .map_err(|e| ServiceError::BadInputContentType(handler_name.to_owned(), e))
            })
            .transpose()?
        {
            if let Some(schema) = schema.json_schema {
                // Validate schema is valid
                if let Err(e) = jsonschema::options()
                    .with_retriever(UnsupportedExternalRefRetriever)
                    .build(&schema)
                {
                    return Err(ServiceError::BadJsonSchema {
                        service: svc_name.to_owned(),
                        handler: handler_name.to_owned(),
                        position: "input",
                        error: Box::new(e),
                    });
                }

                input_validation_rules.push(InputValidationRule::JsonValue {
                    content_type,
                    schema: Some(schema),
                });
            } else {
                input_validation_rules.push(InputValidationRule::ContentType { content_type });
            }
        }

        Ok(InputRules {
            input_validation_rules,
        })
    }

    fn output_rules_from_schema(
        svc_name: &str,
        handler_name: &str,
        schema: endpoint_manifest::OutputPayload,
    ) -> Result<OutputRules, ServiceError> {
        Ok(if let Some(ct) = schema.content_type {
            if let Some(schema) = &schema.json_schema
                && let Err(e) = jsonschema::options()
                    .with_retriever(UnsupportedExternalRefRetriever)
                    .build(schema)
            {
                return Err(ServiceError::BadJsonSchema {
                    service: svc_name.to_owned(),
                    handler: handler_name.to_owned(),
                    position: "output",
                    error: Box::new(e),
                });
            }

            OutputRules {
                content_type_rule: OutputContentTypeRule::Set {
                    content_type: HeaderValue::from_str(&ct)
                        .map_err(|e| ServiceError::BadOutputContentType(ct.to_owned(), e))?,
                    set_content_type_if_empty: schema.set_content_type_if_empty.unwrap_or(false),
                    has_json_schema: schema.json_schema.is_some(),
                },
                json_schema: schema.json_schema,
            }
        } else {
            OutputRules {
                content_type_rule: OutputContentTypeRule::None,
                json_schema: None,
            }
        })
    }
}

fn validate_service_name(name: &str) -> Result<(), ServiceError> {
    let lower_name = name.to_lowercase();
    if lower_name.starts_with("restate") || lower_name.eq_ignore_ascii_case("openapi") {
        Err(ServiceError::ReservedName(name.to_string()))
    } else {
        Ok(())
    }
}

fn validate_kafka_cluster_properties(
    name: &str,
    properties: &HashMap<String, String>,
) -> Result<(), KafkaClusterError> {
    if !properties.contains_key("bootstrap.servers")
        && !properties.contains_key("metadata.broker.list")
    {
        return Err(KafkaClusterError::MissingBrokerConfiguration(
            name.to_string(),
        ));
    }
    Ok(())
}

fn check_ignored_kafka_properties(metadata: &HashMap<String, String>) {
    // These properties are ignored by our kafka consumer because they're implementation details
    if metadata.contains_key("enable.auto.commit") {
        warn!("enable.auto.commit will be ignored");
    }
    if metadata.contains_key("enable.auto.offset.store") {
        warn!("enable.auto.offset.store will be ignored");
    }
}

#[derive(Debug, thiserror::Error)]
#[error(
    "the schema contains an external reference {0}. This is not supported, all schemas uploaded to Restate should be normalized first, bundling the external references."
)]
struct UnsupportedExternalRefRetrieveError(String);

struct UnsupportedExternalRefRetriever;

impl jsonschema::Retrieve for UnsupportedExternalRefRetriever {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> Result<Value, Box<dyn Error + Send + Sync>> {
        Err(UnsupportedExternalRefRetrieveError(uri.to_string()).into())
    }
}

fn state_preload_policy_discovery(
    enable_lazy_state: Option<bool>,
    eager_state_keys: Vec<ByteString>,
) -> Option<StatePreloadPolicy> {
    match enable_lazy_state {
        // Eager: everything is preloaded, so the eager-keys list is irrelevant.
        Some(false) => Some(StatePreloadPolicy::All),
        Some(true) => Some(StatePreloadPolicy::Partial(eager_state_keys)),
        // A whitelist without an explicit flag still expresses selective preloading.
        None if !eager_state_keys.is_empty() => Some(StatePreloadPolicy::Partial(eager_state_keys)),
        None => None,
    }
}

#[cfg(test)]
mod tests;
