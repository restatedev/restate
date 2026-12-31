// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Changes to a schema stored in the partition store, as they travel to its home partition and
//! through its log.
//!
//! A change carries everything that applying it needs, so that every replica ends up with the same
//! rows: ids, timestamps and configuration values are chosen before it's proposed.

use super::rows::{DeploymentEndpoint, DeploymentJsonSchemasRow, DeploymentRow, StoredDeployment};
use super::updater::{
    AddDeploymentRequest, AllowBreakingChanges, ModifyServiceRequest, Overwrite, SchemaError,
    SchemaUpdater, UpdateDeploymentRequest,
};
use super::*;

/// A change to one schema. Applied as a whole or not at all.
#[derive(Debug, Clone, Default, bilrost::Oneof, bilrost::Message)]
pub enum SchemaChange {
    /// A change this version doesn't know.
    #[default]
    Unknown,
    #[bilrost(tag(1))]
    RegisterDeployment(RegisterDeployment),
    #[bilrost(tag(2))]
    UpdateDeployment(UpdateDeployment),
    /// Deletes the deployments that exist among these.
    #[bilrost(tag(3))]
    DeleteDeployments(DeploymentIds),
    /// Makes the deployment the latest for all the services it serves.
    #[bilrost(tag(4))]
    PromoteDeployment(DeploymentId),
    /// Modifies a service, or one of its handlers, in the service's latest deployment.
    #[bilrost(tag(5))]
    ModifyService(ModifyService),
}

#[derive(Debug, Clone, bilrost::Message)]
pub struct RegisterDeployment {
    /// The discovered deployment, with a new id. Its service revisions and its schema version are
    /// assigned when this is applied.
    #[bilrost(tag(1))]
    pub deployment: DeploymentRow,
    #[bilrost(tag(2))]
    pub json_schemas: DeploymentJsonSchemasRow,
    /// Replace the deployment that is already registered at the same endpoint, if any. Otherwise
    /// that one is kept.
    #[bilrost(tag(3))]
    pub overwrite: bool,
    /// Accept a service whose type differs from its latest revision.
    #[bilrost(tag(4))]
    pub allow_breaking_changes: bool,
    /// Whether the deployment becomes the latest for the services that already have one.
    #[bilrost(tag(5))]
    pub latest: bool,
    #[bilrost(tag(6))]
    pub routing_headers: RoutingHeaders,
}

impl RegisterDeployment {
    /// Validates what doesn't depend on the deployments that are already registered.
    pub(in crate::schema) fn new(
        request: AddDeploymentRequest,
        routing_headers: RoutingHeaders,
    ) -> Result<Self, SchemaError> {
        let overwrite = request.overwrite == Overwrite::Yes;
        let allow_breaking_changes = request.allow_breaking_changes == AllowBreakingChanges::Yes;
        let latest = request.latest;
        let (deployment, json_schemas) = discovered_rows(request)?;
        Ok(Self {
            deployment,
            json_schemas,
            overwrite,
            allow_breaking_changes,
            latest,
            routing_headers,
        })
    }
}

/// The rows of a newly discovered deployment, with a new id.
fn discovered_rows(
    request: AddDeploymentRequest,
) -> Result<(DeploymentRow, DeploymentJsonSchemasRow), SchemaError> {
    let ((_, id), schema) = SchemaUpdater::update_and_return(Schema::default(), |updater| {
        updater.add_deployment(request)
    })?;
    Ok(schema
        .deployment_rows(&id)
        .expect("deployment was just added"))
}

#[derive(Debug, Clone, bilrost::Message)]
pub struct UpdateDeployment {
    /// The rediscovered deployment, with the id of the one to update. Id, creation time, metadata
    /// and version id of the stored one are kept.
    #[bilrost(tag(1))]
    pub deployment: DeploymentRow,
    #[bilrost(tag(2))]
    pub json_schemas: DeploymentJsonSchemasRow,
    /// Replace the services too. Otherwise only how the deployment is reached and its SDK version
    /// change.
    #[bilrost(tag(3))]
    pub overwrite: bool,
}

impl UpdateDeployment {
    /// Validates what doesn't depend on the deployment that is updated.
    pub(in crate::schema) fn new(
        UpdateDeploymentRequest {
            deployment_id,
            deployment_address,
            additional_headers,
            mut discovery_response,
            overwrite,
        }: UpdateDeploymentRequest,
    ) -> Result<Self, SchemaError> {
        let overwrite = overwrite == Overwrite::Yes;
        if !overwrite {
            // Not updated, so they don't need to be valid either
            discovery_response.services.clear();
        }
        let (mut deployment, json_schemas) = discovered_rows(AddDeploymentRequest {
            deployment_address,
            additional_headers,
            metadata: Default::default(),
            discovery_response,
            allow_breaking_changes: AllowBreakingChanges::Yes,
            overwrite: Overwrite::No,
            version_id: None,
            latest: false,
        })?;
        deployment.deployment.id = deployment_id;
        Ok(Self {
            deployment,
            json_schemas,
            overwrite,
        })
    }
}

#[derive(Debug, Clone, bilrost::Message)]
pub struct ModifyService {
    #[bilrost(tag(1))]
    pub service_name: String,
    /// Modify this handler instead of the service itself.
    #[bilrost(tag(2))]
    pub handler_name: Option<String>,
    #[bilrost(tag(3))]
    pub modifications: ModifyServiceRequest,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, bilrost::Message)]
pub struct DeploymentIds {
    #[bilrost(tag(1), encoding(unpacked))]
    pub ids: Vec<DeploymentId>,
}

/// Headers that tell deployments at the same address apart, the proposer's
/// `admin.deployment-routing-headers`. Nodes can be configured differently, so they are part of the
/// change.
#[derive(Debug, Clone, Default, PartialEq, Eq, bilrost::Message)]
pub struct RoutingHeaders {
    #[bilrost(tag(1))]
    names: Vec<String>,
}

impl<'a> FromIterator<&'a HeaderName> for RoutingHeaders {
    fn from_iter<I: IntoIterator<Item = &'a HeaderName>>(iter: I) -> Self {
        Self {
            names: iter.into_iter().map(|name| name.to_string()).collect(),
        }
    }
}

/// Where a user registers a deployment. Registering there again finds the same deployment.
#[derive(Debug, Clone, bilrost::Message)]
pub struct RegisteredAt {
    /// See [`DeploymentEndpoint`].
    #[bilrost(tag(1))]
    pub(super) endpoint: String,
    /// The headers sent to the deployment, of which `routing_headers` matter.
    #[bilrost(tag(2))]
    pub(super) delivery_options: DeliveryOptions,
    #[bilrost(tag(3))]
    pub(super) routing_headers: RoutingHeaders,
}

impl RegisteredAt {
    pub fn new(
        address: &DeploymentAddress,
        additional_headers: Headers,
        routing_headers: RoutingHeaders,
    ) -> Self {
        Self {
            endpoint: DeploymentEndpoint::from(address).to_string(),
            delivery_options: DeliveryOptions::new(additional_headers),
            routing_headers,
        }
    }

    pub fn endpoint(&self) -> DeploymentEndpoint {
        DeploymentEndpoint::from_stored(self.endpoint.clone())
    }
}

impl RoutingHeaders {
    pub(super) fn iter(&self) -> impl Iterator<Item = HeaderName> + '_ {
        self.names.iter().filter_map(|name| name.parse().ok())
    }
}

/// What applying a [`SchemaChange`] did.
#[derive(Debug, Clone, bilrost::Message)]
pub struct SchemaChanged {
    /// Version of the schema afterwards.
    #[bilrost(tag(1))]
    pub schema_version: Version,
    #[bilrost(oneof(2-6))]
    pub outcome: SchemaChangeOutcome,
    /// The deployment that `outcome` is about, as it is afterwards. Only filled in for whoever
    /// requested the change.
    #[bilrost(tag(7))]
    pub deployment: Option<StoredDeployment>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, bilrost::Oneof)]
pub enum SchemaChangeOutcome {
    /// An outcome this version doesn't know.
    #[default]
    Unknown,
    #[bilrost(tag(2))]
    Registered(DeploymentId),
    /// This deployment already was as requested, or is already registered at the endpoint and was
    /// kept.
    #[bilrost(tag(3))]
    Unchanged(DeploymentId),
    #[bilrost(tag(4))]
    Overwritten(DeploymentId),
    /// This deployment was updated or promoted, or one of its services was modified.
    #[bilrost(tag(5))]
    Changed(DeploymentId),
    /// The deployments that were deleted. The other requested ones don't exist.
    #[bilrost(tag(6))]
    Deleted(DeploymentIds),
}

impl SchemaChangeOutcome {
    /// The deployment this is about. `None` for deletions.
    pub fn deployment_id(&self) -> Option<DeploymentId> {
        match self {
            Self::Registered(id)
            | Self::Unchanged(id)
            | Self::Overwritten(id)
            | Self::Changed(id) => Some(*id),
            Self::Unknown | Self::Deleted(_) => None,
        }
    }
}

/// Why a [`SchemaChange`] was rejected. The schema is left as it was.
#[derive(
    Debug, Clone, Default, PartialEq, Eq, thiserror::Error, bilrost::Oneof, bilrost::Message,
)]
pub enum SchemaChangeError {
    #[default]
    #[error("the schema change is unknown or invalid")]
    Invalid,
    #[bilrost(tag(1))]
    #[error("not found: deployment with id '{0}'")]
    DeploymentNotFound(DeploymentId),
    #[bilrost(tag(2))]
    #[error("not found: service '{0}'")]
    ServiceNotFound(String),
    #[bilrost(tag(3), message)]
    #[error("not found: handler '{handler}' of service '{service}'")]
    HandlerNotFound {
        #[bilrost(tag(1))]
        service: String,
        #[bilrost(tag(2))]
        handler: String,
    },
    #[bilrost(tag(4))]
    #[error(
        "detected a new service revision for '{0}' changing the service type from previous revision. Service type cannot be changed across revisions."
    )]
    DifferentServiceType(String),
    #[bilrost(tag(5))]
    #[error(
        "an update deployment operation must provide an endpoint with the same supported protocol versions as deployment {0}"
    )]
    DifferentProtocolVersions(DeploymentId),
    #[bilrost(tag(6))]
    #[error("deployment id {0} is already in use")]
    DeploymentIdInUse(DeploymentId),
    #[bilrost(tag(7), message)]
    #[error(
        "the deployment version id '{version_id}' is already used by deployment {deployment_id}. Remove that deployment first to reuse the version id"
    )]
    VersionIdInUse {
        #[bilrost(tag(1))]
        version_id: String,
        #[bilrost(tag(2))]
        deployment_id: DeploymentId,
    },
    #[bilrost(tag(8), message)]
    #[error(
        "the endpoint is already registered as deployment {deployment_id} with {}, while the requested version id is '{requested}'. Use force to overwrite it",
        updater::describe_version_id(.existing)
    )]
    DifferentVersionId {
        #[bilrost(tag(1))]
        deployment_id: DeploymentId,
        #[bilrost(tag(2))]
        existing: Option<String>,
        #[bilrost(tag(3))]
        requested: String,
    },
    /// The requested settings don't apply to this service or handler.
    #[bilrost(tag(9))]
    #[error("{0}")]
    UnsupportedModification(String),
}
