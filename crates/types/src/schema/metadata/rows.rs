// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The rows of a schema stored in the partition store, see `restate_storage_api::schema_table`.
//!
//! Unlike [`Schema`], which is read and written as a single value, each deployment and each service
//! has a row of its own. The rows are bilrost messages: never change the meaning of a tag.

use std::collections::BTreeMap;

use super::change::{ModifyService, RegisteredAt, RoutingHeaders, SchemaChangeError};
use super::lite::DeploymentLite;
use super::*;

use crate::identifiers::LambdaARN;
use crate::schema::invocation_target::InputValidationRule;

/// One per schema.
#[derive(Debug, Clone, PartialEq, Eq, bilrost::Message)]
pub struct SchemaHeadRow {
    /// Raised by every change to the schema.
    #[bilrost(tag(1))]
    pub version: Version,
}

/// A deployment with its services and handlers, without the handlers' JSON schemas, which are in
/// [`DeploymentJsonSchemasRow`].
#[derive(Debug, Clone, bilrost::Message)]
pub struct DeploymentRow {
    /// Version of the schema that last changed this deployment.
    #[bilrost(tag(1))]
    pub schema_version: Version,
    #[bilrost(tag(2))]
    pub(super) deployment: DeploymentLite,
}

impl DeploymentRow {
    pub fn verify(&self) -> Result<(), UnknownDeploymentType> {
        self.deployment.verify()
    }

    pub fn id(&self) -> DeploymentId {
        self.deployment.id
    }

    pub fn version_id(&self) -> Option<&str> {
        self.deployment.version_id.as_deref()
    }

    /// `None` if the deployment type is unknown, see [`Self::verify`].
    pub fn endpoint(&self) -> Option<DeploymentEndpoint> {
        self.deployment.ty.as_ref().map(DeploymentEndpoint::from)
    }

    /// The services this deployment serves, with their revision.
    pub fn service_revisions(
        &self,
    ) -> impl Iterator<Item = (&str, identifiers::ServiceRevision)> + '_ {
        self.deployment
            .services
            .values()
            .map(|service| (service.name.as_str(), service.revision))
    }

    /// The services this deployment serves, with their type.
    pub fn service_types(&self) -> impl Iterator<Item = (&str, ServiceType)> + '_ {
        self.deployment
            .services
            .values()
            .map(|service| (service.name.as_str(), service.ty))
    }

    pub fn service_revision(&self, service_name: &str) -> Option<identifiers::ServiceRevision> {
        self.deployment
            .services
            .get(service_name)
            .map(|service| service.revision)
    }

    pub fn service_type(&self, service_name: &str) -> Option<ServiceType> {
        self.deployment
            .services
            .get(service_name)
            .map(|service| service.ty)
    }

    /// Does nothing if this deployment doesn't serve the service.
    pub fn set_service_revision(
        &mut self,
        service_name: &str,
        revision: identifiers::ServiceRevision,
    ) {
        if let Some(service) = self.deployment.services.get_mut(service_name) {
            Arc::make_mut(service).revision = revision;
        }
    }

    pub fn created_at(&self) -> MillisSinceEpoch {
        self.deployment.created_at
    }

    /// Whether both have the same supported protocol versions.
    pub fn same_protocol_versions(&self, other: &Self) -> bool {
        self.deployment.supported_protocol_versions == other.deployment.supported_protocol_versions
    }

    /// Where registering this deployment looks for an existing one. `None` if the deployment type
    /// is unknown, see [`Self::verify`].
    pub fn registered_at(&self, routing_headers: RoutingHeaders) -> Option<RegisteredAt> {
        Some(RegisteredAt {
            endpoint: self.endpoint()?.0,
            delivery_options: self.deployment.delivery_options.clone(),
            routing_headers,
        })
    }

    /// Whether this is the deployment to a user who registers one there: it has the same endpoint
    /// and, over HTTP, the same values of the routing headers.
    pub fn is_registered_at(&self, at: &RegisteredAt) -> bool {
        self.endpoint()
            .is_some_and(|endpoint| endpoint.0 == at.endpoint)
            && (matches!(self.deployment.ty, Some(DeploymentType::Lambda { .. }))
                || at.routing_headers.iter().all(|name| {
                    self.deployment
                        .delivery_options
                        .additional_headers
                        .get(&name)
                        == at.delivery_options.additional_headers.get(&name)
                }))
    }

    /// Turns this new deployment into the replacement of `existing`, for a forced registration:
    /// takes over its id, and its version id unless this one has its own.
    pub fn replace_registration(&mut self, existing: &Self) {
        self.deployment.id = existing.deployment.id;
        if self.deployment.version_id.is_none() {
            self.deployment
                .version_id
                .clone_from(&existing.deployment.version_id);
        }
    }

    /// Turns this rediscovered deployment into the updated version of `existing`: keeps everything
    /// of `existing` that discovery doesn't tell.
    pub fn update_registration(&mut self, existing: &Self) {
        let DeploymentLite {
            id,
            created_at,
            metadata,
            version_id,
            limits,
            // discovered
            ty: _,
            delivery_options: _,
            supported_protocol_versions: _,
            sdk_version: _,
            services: _,
        } = &existing.deployment;
        self.deployment.id = *id;
        self.deployment.created_at = *created_at;
        self.deployment.metadata.clone_from(metadata);
        self.deployment.version_id.clone_from(version_id);
        self.deployment.limits = *limits;
    }

    /// Changes how this deployment is reached, and its SDK version, to those of `other`. Returns
    /// false if they already are the same.
    pub fn update_connection(&mut self, other: &Self) -> bool {
        let (this, other) = (&mut self.deployment, &other.deployment);
        if this.ty == other.ty
            && this.delivery_options.additional_headers == other.delivery_options.additional_headers
            && this.sdk_version == other.sdk_version
        {
            return false;
        }
        this.ty.clone_from(&other.ty);
        this.delivery_options = other.delivery_options.clone();
        this.sdk_version.clone_from(&other.sdk_version);
        true
    }

    /// Modifies a service of this deployment, or one of its handlers. Returns false if it already
    /// has the requested settings.
    pub fn modify_service(&mut self, modify: &ModifyService) -> Result<bool, SchemaChangeError> {
        let Some(service) = self.deployment.services.get_mut(&modify.service_name) else {
            return Err(SchemaChangeError::ServiceNotFound(
                modify.service_name.clone(),
            ));
        };
        let service = Arc::make_mut(service);
        match &modify.handler_name {
            Some(handler_name) => service.modify_handler(handler_name, &modify.modifications),
            None => service.modify(&modify.modifications),
        }
    }
}

/// The JSON schemas of a deployment's handlers.
///
/// They dominate the size of a deployment and only the Admin API needs them, so they are stored
/// apart from [`DeploymentRow`].
#[derive(Debug, Clone, Default, PartialEq, bilrost::Message)]
pub struct DeploymentJsonSchemasRow {
    /// By service name. Services without JSON schemas are left out.
    #[bilrost(tag(1))]
    services: BTreeMap<String, ServiceJsonSchemas>,
}

/// A deployment as its home partition hands it out.
#[derive(Debug, Clone, bilrost::Message)]
pub struct StoredDeployment {
    #[bilrost(tag(1))]
    pub deployment: DeploymentRow,
    /// Empty if they weren't asked for.
    #[bilrost(tag(2))]
    pub json_schemas: DeploymentJsonSchemasRow,
}

impl From<StoredDeployment> for Deployment {
    fn from(
        StoredDeployment {
            deployment,
            json_schemas,
        }: StoredDeployment,
    ) -> Self {
        let mut deployment = Deployment::from(deployment.deployment);
        for (service_name, ServiceJsonSchemas { handlers }) in json_schemas.services {
            let Some(service) = deployment.services.get_mut(&service_name) else {
                continue;
            };
            let service = Arc::make_mut(service);
            for (handler_name, json_schemas) in handlers {
                if let Some(handler) = service.handlers.get_mut(&handler_name) {
                    json_schemas.put_back(handler);
                }
            }
        }
        deployment
    }
}

impl DeploymentJsonSchemasRow {
    pub fn is_empty(&self) -> bool {
        self.services.is_empty()
    }
}

#[derive(Debug, Clone, Default, PartialEq, bilrost::Message)]
struct ServiceJsonSchemas {
    /// By handler name. Handlers without JSON schemas are left out.
    #[bilrost(tag(1))]
    handlers: BTreeMap<String, HandlerJsonSchemas>,
}

#[derive(Debug, Clone, Default, PartialEq, bilrost::Message)]
struct HandlerJsonSchemas {
    /// By position of the rule in `InputRules::input_validation_rules`.
    #[bilrost(tag(1), encoding(map<general, RestateEncoding>))]
    input: BTreeMap<u32, Value>,
    #[bilrost(tag(2), encoding(RestateEncoding))]
    output: Option<Value>,
}

impl HandlerJsonSchemas {
    /// Reverts `HandlerJsonSchemas::from`.
    fn put_back(mut self, handler: &mut Handler) {
        for (rule, position) in Arc::make_mut(&mut handler.input_rules)
            .input_validation_rules
            .iter_mut()
            .zip(0..)
        {
            if let InputValidationRule::JsonValue { schema, .. } = rule {
                *schema = self.input.remove(&position);
            }
        }
        Arc::make_mut(&mut handler.output_rules).json_schema = self.output;
    }
}

impl From<&Handler> for HandlerJsonSchemas {
    fn from(handler: &Handler) -> Self {
        Self {
            input: handler
                .input_rules
                .input_validation_rules
                .iter()
                .zip(0..)
                .filter_map(|(rule, position)| match rule {
                    InputValidationRule::JsonValue { schema, .. } => {
                        Some((position, schema.clone()?))
                    }
                    InputValidationRule::NoBodyAndContentType
                    | InputValidationRule::ContentType { .. } => None,
                })
                .collect(),
            output: handler.output_rules.json_schema.clone(),
        }
    }
}

impl From<&Deployment> for DeploymentJsonSchemasRow {
    fn from(deployment: &Deployment) -> Self {
        let services = deployment
            .services
            .iter()
            .filter_map(|(service_name, service)| {
                let handlers: BTreeMap<_, _> = service
                    .handlers
                    .iter()
                    .map(|(name, handler)| (name.clone(), HandlerJsonSchemas::from(handler)))
                    .filter(|(_, schemas)| *schemas != HandlerJsonSchemas::default())
                    .collect();
                (!handlers.is_empty())
                    .then(|| (service_name.clone(), ServiceJsonSchemas { handlers }))
            })
            .collect();
        Self { services }
    }
}

/// A service name that is or was in use.
#[derive(Debug, Clone, PartialEq, Eq, bilrost::Message)]
pub struct ServiceRow {
    #[bilrost(tag(1))]
    pub ty: ServiceType,
    /// Highest revision this service ever had. The next one is higher, also when the service comes
    /// back after it was deleted.
    #[bilrost(tag(2))]
    pub highest_revision: identifiers::ServiceRevision,
    /// The deployment that new invocations go to. `None` once no deployment serves this service:
    /// the row then only remembers its type and revision.
    #[bilrost(tag(3))]
    pub latest_deployment: Option<DeploymentId>,
}

/// Where a deployment is reached, in the form that the index over endpoints stores.
///
/// Two deployments with an equal endpoint aren't necessarily the same deployment: headers used for
/// routing can still tell them apart.
#[derive(Debug, Clone, PartialEq, Eq, Hash, derive_more::Display)]
pub struct DeploymentEndpoint(String);

impl DeploymentEndpoint {
    /// Ignores the scheme and query, and the case of the authority, like
    /// [`deployment::Deployment::semantic_eq_with_address_and_headers`].
    pub fn http(uri: &http::Uri) -> Self {
        let authority = uri.authority().map_or("", |authority| authority.as_str());
        Self(format!(
            "http:{}{}",
            authority.to_ascii_lowercase(),
            uri.path()
        ))
    }

    pub fn lambda(arn: &LambdaARN) -> Self {
        Self(format!("lambda:{arn}"))
    }

    pub(super) fn from_stored(endpoint: String) -> Self {
        Self(endpoint)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&DeploymentType> for DeploymentEndpoint {
    fn from(ty: &DeploymentType) -> Self {
        match ty {
            DeploymentType::Http { address, .. } => Self::http(address),
            DeploymentType::Lambda { arn, .. } => Self::lambda(arn),
        }
    }
}

impl From<&DeploymentAddress> for DeploymentEndpoint {
    fn from(address: &DeploymentAddress) -> Self {
        match address {
            DeploymentAddress::Http(HttpDeploymentAddress { uri, .. }) => Self::http(uri),
            DeploymentAddress::Lambda(LambdaDeploymentAddress { arn, .. }) => Self::lambda(arn),
        }
    }
}

impl Schema {
    /// A schema of just these deployments, to look them up like in any schema.
    ///
    /// `latest` tells the latest deployment by service. For other services it's the one of these
    /// with the highest revision.
    pub fn from_stored(
        version: Version,
        deployments: impl IntoIterator<Item = StoredDeployment>,
        latest: impl IntoIterator<Item = (String, DeploymentId)>,
    ) -> Result<Self, UnknownDeploymentType> {
        let unindexed = SchemaUnindexed {
            version,
            deployments: deployments
                .into_iter()
                .map(|deployment| (deployment.deployment.id(), deployment.into()))
                .collect(),
            override_active_service_revisions: latest.into_iter().collect(),
            ..Default::default()
        };
        unindexed.verify()?;
        Ok(unindexed.into())
    }

    /// The rows that store the given deployment of this schema.
    pub fn deployment_rows(
        &self,
        id: &DeploymentId,
    ) -> Option<(DeploymentRow, DeploymentJsonSchemasRow)> {
        let deployment = self.unindexed.deployments.get(id)?;
        Some((
            DeploymentRow {
                schema_version: self.version(),
                deployment: DeploymentLite::clone_from(deployment),
            },
            DeploymentJsonSchemasRow::from(deployment),
        ))
    }
}

#[cfg(feature = "test-util")]
mod test_util {
    use super::super::lite::ServiceRevisionLite;
    use super::*;

    impl DeploymentRow {
        /// An HTTP deployment that serves the given services, without handlers, at these revisions.
        pub fn mock(
            id: DeploymentId,
            uri: &str,
            version_id: Option<&str>,
            services: &[(&str, identifiers::ServiceRevision)],
        ) -> Self {
            use bilrost::Message;

            let mut deployment = DeploymentLite::new_empty();
            deployment.id = id;
            deployment.ty = Some(DeploymentType::Http {
                address: uri.parse().expect("valid uri"),
                protocol_type: ProtocolType::BidiStream,
                http_version: http::Version::HTTP_2,
                auth: None,
            });
            deployment.version_id = version_id.map(ToOwned::to_owned);
            deployment.services = services
                .iter()
                .map(|(name, revision)| {
                    let mut service = ServiceRevisionLite::new_empty();
                    (*name).clone_into(&mut service.name);
                    service.revision = *revision;
                    ((*name).to_owned(), Arc::new(service))
                })
                .collect();
            Self {
                schema_version: Version::MIN,
                deployment,
            }
        }

        pub fn mock_service_type(&mut self, service_name: &str, ty: ServiceType) {
            let service = self
                .deployment
                .services
                .get_mut(service_name)
                .expect("service exists");
            Arc::make_mut(service).ty = ty;
        }
    }
}
