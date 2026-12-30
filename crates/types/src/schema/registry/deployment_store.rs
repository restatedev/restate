// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use parking_lot::Mutex;
use tracing::subscriber::NoSubscriber;

use crate::deployment::{DeploymentAddress, Headers};
use crate::identifiers::{DeploymentId, ServiceRevision};
use crate::net::address::{AdvertisedAddress, HttpIngressPort};
use crate::schema::Schema;
use crate::schema::deployment::{Deployment, DeploymentIdOrVersionId, DeploymentResolver};
use crate::schema::metadata::updater::{
    AddDeploymentRequest, AddDeploymentResult, DeleteDeploymentsResult, ModifyServiceRequest,
    SchemaError, SchemaUpdater, SinkHandler, UpdateDeploymentRequest,
};
use crate::schema::registry::{ApplyMode, MetadataService, SchemaRegistryError};
use crate::schema::service::{ServiceMetadata, ServiceMetadataResolver};

type Result<T> = std::result::Result<T, SchemaRegistryError>;
pub type DeploymentAndServices = (Deployment, Vec<ServiceMetadata>);
/// A deployment with the names and revisions of its services.
pub type DeploymentAndRevisions = (Deployment, Vec<(String, ServiceRevision)>);

/// Where the Admin API reads and changes deployments and their services.
///
/// Every call can fail and can take a while, because the deployments may be on another node.
/// A change returns what it changed, as it is right after the change. With [`ApplyMode::DryRun`]
/// it returns the same, but nothing is stored.
#[async_trait]
pub trait DeploymentStore: Send + Sync {
    /// The deployment registered at this address, see `SchemaUpdater::add_deployment`.
    async fn find_deployment(
        &self,
        address: &DeploymentAddress,
        additional_headers: &Headers,
    ) -> Result<Option<DeploymentAndServices>>;

    async fn get_deployment(
        &self,
        deployment: &DeploymentIdOrVersionId,
    ) -> Result<Option<Deployment>>;

    async fn get_deployment_and_services(
        &self,
        deployment: &DeploymentIdOrVersionId,
    ) -> Result<Option<DeploymentAndServices>>;

    async fn resolve_latest_deployment_for_service(
        &self,
        service_name: &str,
    ) -> Result<Option<Deployment>>;

    async fn list_deployments(&self) -> Result<Vec<DeploymentAndRevisions>>;

    async fn get_service(&self, service_name: &str) -> Result<Option<ServiceMetadata>>;

    async fn get_service_openapi(
        &self,
        service_name: &str,
        ingress_address: AdvertisedAddress<HttpIngressPort>,
    ) -> Result<Option<serde_json::Value>>;

    async fn list_services(&self) -> Result<Vec<ServiceMetadata>>;

    async fn add_deployment(
        &self,
        request: AddDeploymentRequest,
        apply_mode: ApplyMode,
    ) -> Result<(AddDeploymentResult, Deployment, Vec<ServiceMetadata>)>;

    async fn update_deployment(
        &self,
        request: UpdateDeploymentRequest,
        apply_mode: ApplyMode,
    ) -> Result<DeploymentAndServices>;

    async fn delete_deployment(&self, deployment: &DeploymentIdOrVersionId) -> Result<()>;

    /// Deletes the deployments that exist among these, all of them or none. The ids are unique.
    async fn delete_deployments(
        &self,
        deployment_ids: Vec<DeploymentId>,
    ) -> Result<DeleteDeploymentsResult>;

    /// Makes the deployment the latest for all the services it serves.
    async fn promote_deployment(
        &self,
        deployment: &DeploymentIdOrVersionId,
        apply_mode: ApplyMode,
    ) -> Result<DeploymentAndServices>;

    /// Modifies the service, or only the given handler of it, in the service's latest deployment.
    async fn modify_service(
        &self,
        service_name: &str,
        handler_name: Option<&str>,
        request: ModifyServiceRequest,
    ) -> Result<ServiceMetadata>;

    /// The handler that a new subscription invokes. Subscriptions are always in the metadata store.
    async fn find_sink_handler(
        &self,
        service_name: &str,
        handler_name: &str,
    ) -> Result<SinkHandler>;
}

/// Keeps deployments in the metadata store, as part of the [`Schema`].
pub struct MetadataDeployments<M>(pub M);

#[async_trait]
impl<M: MetadataService + Send + Sync> DeploymentStore for MetadataDeployments<M> {
    async fn find_deployment(
        &self,
        address: &DeploymentAddress,
        additional_headers: &Headers,
    ) -> Result<Option<DeploymentAndServices>> {
        Ok(self.0.get().find_deployment(address, additional_headers))
    }

    async fn get_deployment(
        &self,
        deployment: &DeploymentIdOrVersionId,
    ) -> Result<Option<Deployment>> {
        let schema = self.0.get();
        Ok(schema
            .resolve_deployment_id(deployment)
            .and_then(|id| schema.get_deployment(&id)))
    }

    async fn get_deployment_and_services(
        &self,
        deployment: &DeploymentIdOrVersionId,
    ) -> Result<Option<DeploymentAndServices>> {
        let schema = self.0.get();
        Ok(schema
            .resolve_deployment_id(deployment)
            .and_then(|id| schema.get_deployment_and_services(&id)))
    }

    async fn resolve_latest_deployment_for_service(
        &self,
        service_name: &str,
    ) -> Result<Option<Deployment>> {
        Ok(self
            .0
            .get()
            .resolve_latest_deployment_for_service(service_name))
    }

    async fn list_deployments(&self) -> Result<Vec<DeploymentAndRevisions>> {
        Ok(self.0.get().get_deployments())
    }

    async fn get_service(&self, service_name: &str) -> Result<Option<ServiceMetadata>> {
        Ok(self.0.get().resolve_latest_service(service_name))
    }

    async fn get_service_openapi(
        &self,
        service_name: &str,
        ingress_address: AdvertisedAddress<HttpIngressPort>,
    ) -> Result<Option<serde_json::Value>> {
        Ok(self
            .0
            .get()
            .resolve_latest_service_openapi(service_name, ingress_address))
    }

    async fn list_services(&self) -> Result<Vec<ServiceMetadata>> {
        Ok(self.0.get().list_services())
    }

    async fn add_deployment(
        &self,
        request: AddDeploymentRequest,
        apply_mode: ApplyMode,
    ) -> Result<(AddDeploymentResult, Deployment, Vec<ServiceMetadata>)> {
        let add = |schema| {
            SchemaUpdater::update_and_return(schema, |updater| {
                updater.add_deployment(request.clone())
            })
            .map_err(SchemaRegistryError::from)
        };
        let ((result, deployment_id), schema) = self.change(add, apply_mode).await?;

        let (deployment, services) = schema
            .get_deployment_and_services(&deployment_id)
            .expect("deployment was just added");
        Ok((result, deployment, services))
    }

    async fn update_deployment(
        &self,
        request: UpdateDeploymentRequest,
        apply_mode: ApplyMode,
    ) -> Result<DeploymentAndServices> {
        let update = |schema| {
            let schema = SchemaUpdater::update(schema, |updater| {
                updater.update_deployment(request.clone())
            })?;
            Ok(((), schema))
        };
        let ((), schema) = self.change(update, apply_mode).await?;

        Ok(schema
            .get_deployment_and_services(&request.deployment_id)
            .expect("deployment was just updated"))
    }

    async fn delete_deployment(&self, deployment: &DeploymentIdOrVersionId) -> Result<()> {
        self.0
            .update(|schema| {
                // Resolved in the schema being updated, as this node's copy can be older.
                let deployment_id = schema
                    .resolve_deployment_id(deployment)
                    .ok_or_else(|| deployment_not_found(deployment))?;
                SchemaUpdater::update_and_return(schema, |updater| {
                    updater.remove_deployments([deployment_id]);
                    Ok::<_, SchemaError>(())
                })
                .map_err(Into::into)
            })
            .await?;
        Ok(())
    }

    async fn delete_deployments(
        &self,
        deployment_ids: Vec<DeploymentId>,
    ) -> Result<DeleteDeploymentsResult> {
        // Set when none of the deployments exist, to tell that case apart from a failed update.
        let nothing_to_delete = AtomicBool::new(false);
        let result = self
            .0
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

    async fn promote_deployment(
        &self,
        deployment: &DeploymentIdOrVersionId,
        apply_mode: ApplyMode,
    ) -> Result<DeploymentAndServices> {
        // Set when the deployment already is the latest, as the update is then aborted.
        let unchanged = Mutex::new(None);
        let promote = |schema: Schema| {
            // Resolved in the schema being updated, as this node's copy can be older.
            let deployment_id = schema
                .resolve_deployment_id(deployment)
                .ok_or_else(|| deployment_not_found(deployment))?;
            let (changed, schema) = SchemaUpdater::update_and_return(schema, |updater| {
                updater.promote_deployment(deployment_id)
            })?;
            if !changed {
                *unchanged.lock() = schema.get_deployment_and_services(&deployment_id);
                // Abort the update, so that the unchanged schema isn't written.
                return Err(deployment_not_found(deployment));
            }
            Ok((deployment_id, schema))
        };

        match self.change(promote, apply_mode).await {
            Ok((deployment_id, schema)) => schema
                .get_deployment_and_services(&deployment_id)
                .ok_or_else(|| deployment_not_found(deployment)),
            Err(err) => unchanged.into_inner().ok_or(err),
        }
    }

    async fn modify_service(
        &self,
        service_name: &str,
        handler_name: Option<&str>,
        request: ModifyServiceRequest,
    ) -> Result<ServiceMetadata> {
        let (_, schema) = self
            .0
            .update(|schema| {
                if schema.resolve_latest_service(service_name).is_none() {
                    return Err(SchemaError::NotFound(format!(
                        "service with name '{service_name}'"
                    ))
                    .into());
                }
                let schema = SchemaUpdater::update(schema, |updater| match handler_name {
                    Some(handler_name) => {
                        updater.modify_handler(service_name, handler_name, request.clone())
                    }
                    None => updater.modify_service(service_name, request.clone()),
                })?;
                Ok(((), schema))
            })
            .await?;

        Ok(schema
            .resolve_latest_service(service_name)
            .expect("service was just modified"))
    }

    async fn find_sink_handler(&self, _: &str, _: &str) -> Result<SinkHandler> {
        Ok(SinkHandler::InThisSchema)
    }
}

impl<M: MetadataService + Sync> MetadataDeployments<M> {
    /// Stores the changed schema, unless it's a dry run.
    async fn change<T: Send>(
        &self,
        change: impl Fn(Schema) -> Result<(T, Schema)> + Send + Sync,
        apply_mode: ApplyMode,
    ) -> Result<(T, Arc<Schema>)> {
        if apply_mode.should_apply() {
            return self.0.update(change).await;
        }
        // Suppress logging output in case of a dry run
        let schema = self.0.get().clone();
        let (value, schema) =
            tracing::subscriber::with_default(NoSubscriber::new(), || change(schema))?;
        Ok((value, Arc::new(schema)))
    }
}

pub(super) fn deployment_not_found(deployment: &DeploymentIdOrVersionId) -> SchemaRegistryError {
    SchemaError::NotFound(format!("deployment '{deployment}'")).into()
}
