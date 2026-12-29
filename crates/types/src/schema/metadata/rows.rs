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
    deployment: DeploymentLite,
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
    }
}
