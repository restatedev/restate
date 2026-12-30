// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use async_trait::async_trait;

use crate::Version;
use crate::config::Configuration;
use crate::deployment::{DeploymentAddress, Headers};
use crate::identifiers::{DeploymentId, PartitionProcessorRpcRequestId};
use crate::net::address::{AdvertisedAddress, HttpIngressPort};
use crate::net::partition_processor::{
    AllDeployments, ChangeSchemaRpcResponse, DeploymentSelector, GetDeploymentRpcResponse,
    GetSchemaRpcResponse, LatestSchema, ListDeploymentsRpcResponse,
};
use crate::partition_processor::client::{PartitionProcessorClient, PartitionProcessorRpc};
use crate::partition_processor::schema::{ChangeSchema, GetDeployment, GetSchema, ListDeployments};
use crate::schema::change::{
    DeploymentIds, ModifyService, RegisterDeployment, RegisteredAt, RoutingHeaders, SchemaChange,
    SchemaChangeError, SchemaChangeOutcome, SchemaChanged, UpdateDeployment,
};
use crate::schema::deployment::{Deployment, DeploymentIdOrVersionId, DeploymentResolver};
use crate::schema::invocation_target::InvocationTargetResolver;
use crate::schema::metadata::updater::{
    AddDeploymentRequest, AddDeploymentResult, DeleteDeploymentsResult, DeploymentError,
    ModifyServiceRequest, SchemaError, ServiceError, SinkHandler, UpdateDeploymentRequest,
};
use crate::schema::registry::deployment_store::deployment_not_found;
use crate::schema::registry::{
    ApplyMode, DeploymentAndRevisions, DeploymentAndServices, DeploymentStore, SchemaRegistryError,
    SchemaRegistryErrorInner,
};
use crate::schema::rows::StoredDeployment;
use crate::schema::service::{ServiceMetadata, ServiceMetadataResolver};
use crate::schema::{Schema, SchemaKey};

type Result<T> = std::result::Result<T, SchemaRegistryError>;

/// Asks the home partition of a schema for its deployments, and to change them.
///
/// Never looks at the deployments in the metadata store, not even if the home partition can't
/// answer: they are different ones.
pub struct HomePartitionDeployments<C> {
    client: C,
    schema: SchemaKey,
}

impl<C: PartitionProcessorClient> HomePartitionDeployments<C> {
    pub fn new(client: C, schema: SchemaKey) -> Self {
        Self { client, schema }
    }

    async fn read<R: PartitionProcessorRpc>(&self, request: R) -> Result<R::Response> {
        self.client
            .send(PartitionProcessorRpcRequestId::new(), request)
            .await
            .map_err(|err| {
                unavailable(format!(
                    "cannot reach the partition that stores the deployments, please try again: {err}"
                ))
            })
    }

    /// The selected deployment, as a schema of its own.
    async fn select(
        &self,
        deployment: DeploymentSelector,
        with_json_schemas: bool,
    ) -> Result<Option<(DeploymentId, Schema)>> {
        let request = GetDeployment {
            schema: self.schema.clone(),
            deployment,
            known_version: None,
            with_json_schemas,
        };
        match self.read(request).await? {
            GetDeploymentRpcResponse::Deployment(deployment) => single(deployment).map(Some),
            GetDeploymentRpcResponse::NotFound => Ok(None),
            GetDeploymentRpcResponse::NotEnabled => Err(not_enabled()),
            GetDeploymentRpcResponse::Unknown | GetDeploymentRpcResponse::NotModified => {
                Err(unexpected_response())
            }
        }
    }

    async fn change(&self, change: SchemaChange, apply_mode: ApplyMode) -> Result<SchemaChanged> {
        let request = ChangeSchema {
            schema: self.schema.clone(),
            change,
            dry_run: !apply_mode.should_apply(),
        };
        let response = self
            .client
            .send(PartitionProcessorRpcRequestId::new(), request)
            .await
            .map_err(|err| {
                unavailable(if err.is_safe_to_retry() || !apply_mode.should_apply() {
                    format!(
                        "cannot reach the partition that stores the deployments, please try again: {err}"
                    )
                } else {
                    format!(
                        "lost the partition that stores the deployments while it applied the change. Check whether the change was made before trying again: {err}"
                    )
                })
            })?;
        match response {
            ChangeSchemaRpcResponse::Changed(changed) => Ok(changed),
            ChangeSchemaRpcResponse::Rejected(err) => Err(err.into()),
            ChangeSchemaRpcResponse::NotEnabled => Err(not_enabled()),
            ChangeSchemaRpcResponse::Unknown => Err(unexpected_response()),
        }
    }

    /// Changes a single deployment, and returns it as a schema of its own.
    async fn change_deployment(
        &self,
        change: SchemaChange,
        apply_mode: ApplyMode,
    ) -> Result<(SchemaChangeOutcome, DeploymentId, Schema)> {
        let SchemaChanged {
            outcome,
            deployment,
            ..
        } = self.change(change, apply_mode).await?;
        let (id, schema) = single(deployment.ok_or_else(unexpected_response)?)?;
        Ok((outcome, id, schema))
    }

    async fn resolve_id(&self, deployment: &DeploymentIdOrVersionId) -> Result<DeploymentId> {
        match deployment {
            DeploymentIdOrVersionId::Id(id) => Ok(*id),
            DeploymentIdOrVersionId::VersionId(_) => self
                .select(selector(deployment), false)
                .await?
                .map(|(id, _)| id)
                .ok_or_else(|| deployment_not_found(deployment)),
        }
    }
}

#[async_trait]
impl<C: PartitionProcessorClient> DeploymentStore for HomePartitionDeployments<C> {
    async fn find_deployment(
        &self,
        address: &DeploymentAddress,
        additional_headers: &Headers,
    ) -> Result<Option<DeploymentAndServices>> {
        let at = RegisteredAt::new(address, additional_headers.clone(), routing_headers());
        Ok(self
            .select(DeploymentSelector::RegisteredAt(at), true)
            .await?
            .and_then(|(id, schema)| schema.get_deployment_and_services(&id)))
    }

    async fn get_deployment(
        &self,
        deployment: &DeploymentIdOrVersionId,
    ) -> Result<Option<Deployment>> {
        Ok(self
            .select(selector(deployment), false)
            .await?
            .and_then(|(id, schema)| schema.get_deployment(&id)))
    }

    async fn get_deployment_and_services(
        &self,
        deployment: &DeploymentIdOrVersionId,
    ) -> Result<Option<DeploymentAndServices>> {
        Ok(self
            .select(selector(deployment), true)
            .await?
            .and_then(|(id, schema)| schema.get_deployment_and_services(&id)))
    }

    async fn resolve_latest_deployment_for_service(
        &self,
        service_name: &str,
    ) -> Result<Option<Deployment>> {
        Ok(self
            .select(latest_of(service_name), false)
            .await?
            .and_then(|(id, schema)| schema.get_deployment(&id)))
    }

    async fn list_deployments(&self) -> Result<Vec<DeploymentAndRevisions>> {
        let request = ListDeployments {
            schema: self.schema.clone(),
        };
        match self.read(request).await? {
            ListDeploymentsRpcResponse::Deployments(AllDeployments {
                version,
                deployments,
            }) => {
                let deployments = deployments.into_iter().map(|deployment| StoredDeployment {
                    deployment,
                    json_schemas: Default::default(),
                });
                let mut deployments = from_stored(version, deployments, [])?.get_deployments();
                deployments.sort_unstable_by_key(|(deployment, _)| deployment.id);
                Ok(deployments)
            }
            ListDeploymentsRpcResponse::NotEnabled => Err(not_enabled()),
            ListDeploymentsRpcResponse::Unknown => Err(unexpected_response()),
        }
    }

    async fn get_service(&self, service_name: &str) -> Result<Option<ServiceMetadata>> {
        Ok(self
            .select(latest_of(service_name), true)
            .await?
            .and_then(|(_, schema)| schema.resolve_latest_service(service_name)))
    }

    async fn get_service_openapi(
        &self,
        service_name: &str,
        ingress_address: AdvertisedAddress<HttpIngressPort>,
    ) -> Result<Option<serde_json::Value>> {
        Ok(self
            .select(latest_of(service_name), true)
            .await?
            .and_then(|(_, schema)| {
                schema.resolve_latest_service_openapi(service_name, ingress_address)
            }))
    }

    async fn list_services(&self) -> Result<Vec<ServiceMetadata>> {
        let request = GetSchema {
            schema: self.schema.clone(),
            known_version: None,
            with_json_schemas: true,
        };
        match self.read(request).await? {
            GetSchemaRpcResponse::Schema(LatestSchema {
                version,
                deployments,
                services,
            }) => {
                let latest = services
                    .into_iter()
                    .filter_map(|service| Some((service.name, service.service.latest_deployment?)));
                let mut services = from_stored(version, deployments, latest)?.list_services();
                services.sort_unstable_by(|a, b| a.name.cmp(&b.name));
                Ok(services)
            }
            GetSchemaRpcResponse::NotEnabled => Err(not_enabled()),
            GetSchemaRpcResponse::Unknown | GetSchemaRpcResponse::NotModified => {
                Err(unexpected_response())
            }
        }
    }

    async fn add_deployment(
        &self,
        request: AddDeploymentRequest,
        apply_mode: ApplyMode,
    ) -> Result<(AddDeploymentResult, Deployment, Vec<ServiceMetadata>)> {
        let register = RegisterDeployment::new(request, routing_headers())?;
        let (outcome, id, schema) = self
            .change_deployment(SchemaChange::RegisterDeployment(register), apply_mode)
            .await?;
        let result = match outcome {
            SchemaChangeOutcome::Registered(_) => AddDeploymentResult::Created,
            SchemaChangeOutcome::Unchanged(_) => AddDeploymentResult::Unchanged,
            SchemaChangeOutcome::Overwritten(_) => AddDeploymentResult::Overwritten,
            _ => return Err(unexpected_response()),
        };
        let (deployment, services) = deployment_and_services(id, &schema)?;
        Ok((result, deployment, services))
    }

    async fn update_deployment(
        &self,
        request: UpdateDeploymentRequest,
        apply_mode: ApplyMode,
    ) -> Result<DeploymentAndServices> {
        let update = UpdateDeployment::new(request)?;
        let (_, id, schema) = self
            .change_deployment(SchemaChange::UpdateDeployment(update), apply_mode)
            .await?;
        deployment_and_services(id, &schema)
    }

    async fn delete_deployment(&self, deployment: &DeploymentIdOrVersionId) -> Result<()> {
        let id = self.resolve_id(deployment).await?;
        if self.delete_deployments(vec![id]).await?.deleted.is_empty() {
            return Err(deployment_not_found(deployment));
        }
        Ok(())
    }

    async fn delete_deployments(
        &self,
        deployment_ids: Vec<DeploymentId>,
    ) -> Result<DeleteDeploymentsResult> {
        let ids = DeploymentIds {
            ids: deployment_ids.clone(),
        };
        let changed = self
            .change(SchemaChange::DeleteDeployments(ids), ApplyMode::Apply)
            .await?;
        let SchemaChangeOutcome::Deleted(DeploymentIds { ids: deleted }) = changed.outcome else {
            return Err(unexpected_response());
        };
        let (deleted, not_found) = deployment_ids
            .into_iter()
            .partition(|id| deleted.contains(id));
        Ok(DeleteDeploymentsResult { deleted, not_found })
    }

    async fn promote_deployment(
        &self,
        deployment: &DeploymentIdOrVersionId,
        apply_mode: ApplyMode,
    ) -> Result<DeploymentAndServices> {
        let id = self.resolve_id(deployment).await?;
        let (_, id, schema) = self
            .change_deployment(SchemaChange::PromoteDeployment(id), apply_mode)
            .await?;
        deployment_and_services(id, &schema)
    }

    async fn modify_service(
        &self,
        service_name: &str,
        handler_name: Option<&str>,
        request: ModifyServiceRequest,
    ) -> Result<ServiceMetadata> {
        let modify = ModifyService {
            service_name: service_name.to_owned(),
            handler_name: handler_name.map(ToOwned::to_owned),
            modifications: request,
        };
        let (_, _, schema) = self
            .change_deployment(SchemaChange::ModifyService(modify), ApplyMode::Apply)
            .await?;
        schema
            .resolve_latest_service(service_name)
            .ok_or_else(unexpected_response)
    }

    async fn find_sink_handler(
        &self,
        service_name: &str,
        handler_name: &str,
    ) -> Result<SinkHandler> {
        let target_ty = self
            .select(latest_of(service_name), false)
            .await?
            .and_then(|(_, schema)| {
                schema.resolve_latest_invocation_target(service_name, handler_name)
            })
            .map(|target| target.target_ty);
        Ok(SinkHandler::Elsewhere(target_ty))
    }
}

impl From<SchemaChangeError> for SchemaRegistryError {
    fn from(err: SchemaChangeError) -> Self {
        match err {
            SchemaChangeError::Invalid | SchemaChangeError::DeploymentIdInUse(_) => {
                Self::internal(err)
            }
            SchemaChangeError::DeploymentNotFound(id) => {
                SchemaError::NotFound(format!("deployment '{id}'")).into()
            }
            SchemaChangeError::ServiceNotFound(service) => {
                SchemaError::NotFound(format!("service with name '{service}'")).into()
            }
            SchemaChangeError::HandlerNotFound { service, handler } => {
                SchemaError::NotFound(format!("handler '{handler}' of service '{service}'")).into()
            }
            SchemaChangeError::DifferentServiceType(service) => {
                SchemaError::Service(ServiceError::DifferentType(service)).into()
            }
            SchemaChangeError::DifferentProtocolVersions(id) => {
                SchemaError::Deployment(DeploymentError::DifferentProtocolVersionsThan(id)).into()
            }
            SchemaChangeError::VersionIdInUse {
                version_id,
                deployment_id,
            } => SchemaError::Deployment(DeploymentError::VersionIdInUse {
                version_id,
                deployment_id,
            })
            .into(),
            SchemaChangeError::DifferentVersionId {
                deployment_id,
                existing,
                requested,
            } => SchemaError::Deployment(DeploymentError::DifferentVersionId {
                deployment_id,
                existing,
                requested,
            })
            .into(),
            SchemaChangeError::UnsupportedModification(message) => {
                SchemaRegistryErrorInner::UnsupportedModification(message).into()
            }
        }
    }
}

fn routing_headers() -> RoutingHeaders {
    Configuration::pinned()
        .admin
        .deployment_routing_headers
        .iter()
        .collect()
}

fn selector(deployment: &DeploymentIdOrVersionId) -> DeploymentSelector {
    match deployment {
        DeploymentIdOrVersionId::Id(id) => DeploymentSelector::Id(*id),
        DeploymentIdOrVersionId::VersionId(version_id) => {
            DeploymentSelector::VersionId(version_id.clone())
        }
    }
}

fn latest_of(service_name: &str) -> DeploymentSelector {
    DeploymentSelector::LatestOf(service_name.to_owned())
}

fn from_stored(
    version: Version,
    deployments: impl IntoIterator<Item = StoredDeployment>,
    latest: impl IntoIterator<Item = (String, DeploymentId)>,
) -> Result<Schema> {
    Schema::from_stored(version, deployments, latest).map_err(SchemaRegistryError::internal)
}

fn single(stored: StoredDeployment) -> Result<(DeploymentId, Schema)> {
    let id = stored.deployment.id();
    let version = stored.deployment.schema_version;
    Ok((id, from_stored(version, [stored], [])?))
}

fn deployment_and_services(id: DeploymentId, schema: &Schema) -> Result<DeploymentAndServices> {
    schema
        .get_deployment_and_services(&id)
        .ok_or_else(unexpected_response)
}

fn unavailable(message: String) -> SchemaRegistryError {
    SchemaRegistryErrorInner::Unavailable(message).into()
}

/// The partition enables the schema table shortly after its leader was elected.
fn not_enabled() -> SchemaRegistryError {
    unavailable("the partition doesn't store deployments yet, please try again".to_owned())
}

fn unexpected_response() -> SchemaRegistryError {
    SchemaRegistryError::internal(
        "unexpected response from the partition that stores the deployments",
    )
}
