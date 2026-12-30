// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Applies [`SchemaChange`]s to the rows of a schema.
//!
//! This runs on every replica of the schema's home partition, so the outcome may only depend on the
//! change and on the stored rows: no clock, no randomness, no configuration. Like for any command,
//! a different outcome for the same change and rows needs a partition feature.
//!
//! A change is rejected before its first write, since other commands share the transaction.

use restate_storage_api::StorageError;
use restate_storage_api::schema_table::{ReadSchemaTable, WriteSchemaTable};
use restate_types::identifiers::DeploymentId;
use restate_types::invocation::ServiceType;
use restate_types::schema::SchemaKey;
use restate_types::schema::change::{
    DeploymentIds, ModifyService, RegisterDeployment, RegisteredAt, SchemaChange,
    SchemaChangeError, SchemaChangeOutcome, SchemaChanged, UpdateDeployment,
};
use restate_types::schema::rows::{DeploymentRow, SchemaHeadRow, ServiceRow, StoredDeployment};
use restate_types::{ServiceName, Version};

#[derive(Debug, derive_more::From)]
pub(super) enum ApplySchemaChangeError {
    Rejected(SchemaChangeError),
    Storage(StorageError),
}

type Result<T, E = ApplySchemaChangeError> = std::result::Result<T, E>;

/// Applies `change` to `schema`, or leaves the schema as it was if it's rejected.
pub(super) async fn apply_schema_change<S: ReadSchemaTable + WriteSchemaTable>(
    storage: &mut S,
    schema: &SchemaKey,
    change: SchemaChange,
) -> Result<SchemaChanged> {
    let current = storage
        .get_schema_head(schema)
        .await?
        .map_or(Version::INVALID, |head| head.version);
    let mut changer = SchemaChanger {
        storage,
        schema,
        version: current.next(),
    };

    let outcome = match change {
        SchemaChange::Unknown => return Err(SchemaChangeError::Invalid.into()),
        SchemaChange::RegisterDeployment(register) => changer.register(register).await?,
        SchemaChange::UpdateDeployment(update) => changer.update(update).await?,
        SchemaChange::DeleteDeployments(ids) => changer.delete(ids).await?,
        SchemaChange::PromoteDeployment(id) => changer.promote(id).await?,
        SchemaChange::ModifyService(modify) => changer.modify_service(modify).await?,
    };

    let schema_version = match &outcome {
        SchemaChangeOutcome::Unknown | SchemaChangeOutcome::Unchanged(_) => current,
        SchemaChangeOutcome::Deleted(DeploymentIds { ids }) if ids.is_empty() => current,
        SchemaChangeOutcome::Registered(_)
        | SchemaChangeOutcome::Overwritten(_)
        | SchemaChangeOutcome::Changed(_)
        | SchemaChangeOutcome::Deleted(_) => {
            let version = changer.version;
            storage.put_schema_head(schema, &SchemaHeadRow { version })?;
            version
        }
    };
    Ok(SchemaChanged {
        schema_version,
        outcome,
        deployment: None,
    })
}

/// Fills in the deployment that was changed. Read in the same transaction as the change.
pub(super) async fn fill_in_deployment<S: ReadSchemaTable>(
    storage: &mut S,
    schema: &SchemaKey,
    changed: &mut SchemaChanged,
) -> Result<(), StorageError> {
    if let Some(id) = changed.outcome.deployment_id() {
        changed.deployment = stored_deployment(storage, schema, &id, true).await?;
    }
    Ok(())
}

pub(super) async fn stored_deployment<S: ReadSchemaTable>(
    storage: &mut S,
    schema: &SchemaKey,
    id: &DeploymentId,
    with_json_schemas: bool,
) -> Result<Option<StoredDeployment>, StorageError> {
    let Some(deployment) = storage.get_deployment(schema, id).await? else {
        return Ok(None);
    };
    let stored = add_json_schemas(storage, schema, deployment, with_json_schemas).await?;
    Ok(Some(stored))
}

/// Reads the JSON schemas of a deployment that was already read, if they are wanted.
pub(super) async fn add_json_schemas<S: ReadSchemaTable>(
    storage: &mut S,
    schema: &SchemaKey,
    deployment: DeploymentRow,
    with_json_schemas: bool,
) -> Result<StoredDeployment, StorageError> {
    let json_schemas = if with_json_schemas {
        storage
            .get_deployment_json_schemas(schema, &deployment.id())
            .await?
    } else {
        None
    };
    Ok(StoredDeployment {
        deployment,
        json_schemas: json_schemas.unwrap_or_default(),
    })
}

/// The deployment that registering there again finds. There can be several, after updates or if
/// nodes were configured with different routing headers: the newest one, like in
/// `Schema::deployment_at`.
pub(super) async fn find_registered<S: ReadSchemaTable>(
    storage: &mut S,
    schema: &SchemaKey,
    at: &RegisteredAt,
) -> Result<Option<DeploymentRow>, StorageError> {
    let mut newest: Option<DeploymentRow> = None;
    for id in storage
        .find_deployments_by_endpoint(schema, &at.endpoint())
        .await?
    {
        if let Some(candidate) = storage.get_deployment(schema, &id).await?
            && candidate.is_registered_at(at)
            && newest.as_ref().is_none_or(|newest| {
                (newest.created_at(), newest.id()) < (candidate.created_at(), candidate.id())
            })
        {
            newest = Some(candidate);
        }
    }
    Ok(newest)
}

struct SchemaChanger<'a, S> {
    storage: &'a mut S,
    schema: &'a SchemaKey,
    /// The schema's version once the change is applied.
    version: Version,
}

impl<S: ReadSchemaTable + WriteSchemaTable> SchemaChanger<'_, S> {
    async fn register(
        &mut self,
        RegisterDeployment {
            mut deployment,
            json_schemas,
            overwrite,
            allow_breaking_changes,
            latest,
            routing_headers,
        }: RegisterDeployment,
    ) -> Result<SchemaChangeOutcome> {
        let at = deployment
            .registered_at(routing_headers)
            .ok_or(SchemaChangeError::Invalid)?;

        let existing = find_registered(self.storage, self.schema, &at).await?;
        if let Some(existing) = &existing {
            if !overwrite {
                return match deployment.version_id() {
                    Some(requested) if existing.version_id() != Some(requested) => {
                        Err(SchemaChangeError::DifferentVersionId {
                            deployment_id: existing.id(),
                            existing: existing.version_id().map(ToOwned::to_owned),
                            requested: requested.to_owned(),
                        }
                        .into())
                    }
                    _ => Ok(SchemaChangeOutcome::Unchanged(existing.id())),
                };
            }
            deployment.replace_registration(existing);
        } else if self.get_deployment(&deployment.id()).await?.is_some() {
            return Err(SchemaChangeError::DeploymentIdInUse(deployment.id()).into());
        }
        let id = deployment.id();

        if let Some(version_id) = deployment.version_id()
            && let Some(holder) = self
                .storage
                .find_deployment_by_version_id(self.schema, version_id)
                .await?
            && holder != id
        {
            return Err(SchemaChangeError::VersionIdInUse {
                version_id: version_id.to_owned(),
                deployment_id: holder,
            }
            .into());
        }

        let mut services = Vec::new();
        for (name, ty) in service_types(&deployment) {
            let service = match self.storage.get_service(self.schema, &name).await? {
                // A deleted service also keeps its type and highest revision
                Some(service) => {
                    if service.ty != ty && !allow_breaking_changes {
                        return Err(SchemaChangeError::DifferentServiceType(
                            name.as_str().to_owned(),
                        )
                        .into());
                    }
                    let becomes_latest =
                        latest || service.latest_deployment.is_none_or(|latest| latest == id);
                    ServiceRow {
                        ty: if becomes_latest { ty } else { service.ty },
                        highest_revision: service.highest_revision.wrapping_add(1),
                        latest_deployment: if becomes_latest {
                            Some(id)
                        } else {
                            service.latest_deployment
                        },
                    }
                }
                None => ServiceRow {
                    ty,
                    highest_revision: 1,
                    latest_deployment: Some(id),
                },
            };
            deployment.set_service_revision(name.as_str(), service.highest_revision);
            services.push((name, service));
        }

        self.replace_deployment(existing.as_ref(), deployment, services)
            .await?;
        self.storage
            .put_deployment_json_schemas(self.schema, &id, &json_schemas)?;

        Ok(if existing.is_some() {
            SchemaChangeOutcome::Overwritten(id)
        } else {
            SchemaChangeOutcome::Registered(id)
        })
    }

    async fn update(
        &mut self,
        UpdateDeployment {
            mut deployment,
            json_schemas,
            overwrite,
        }: UpdateDeployment,
    ) -> Result<SchemaChangeOutcome> {
        deployment
            .verify()
            .map_err(|_| SchemaChangeError::Invalid)?;
        let id = deployment.id();
        let existing = self.require_deployment(&id).await?;
        if !existing.same_protocol_versions(&deployment) {
            return Err(SchemaChangeError::DifferentProtocolVersions(id).into());
        }

        if !overwrite {
            let mut updated = existing.clone();
            if !updated.update_connection(&deployment) {
                return Ok(SchemaChangeOutcome::Unchanged(id));
            }
            self.put_deployment(Some(&existing), updated)?;
            return Ok(SchemaChangeOutcome::Changed(id));
        }

        deployment.update_registration(&existing);
        let mut services = Vec::new();
        for (name, ty) in service_types(&deployment) {
            let service = self.storage.get_service(self.schema, &name).await?;
            // No two deployments may hold the same revision of a service, so one that this
            // deployment starts serving gets a new one.
            let revision = existing.service_revision(name.as_str()).unwrap_or_else(|| {
                service
                    .as_ref()
                    .map_or(1, |service| service.highest_revision.wrapping_add(1))
            });
            // Only registering or promoting a deployment makes it the latest of a service that
            // already has one.
            let latest = service
                .as_ref()
                .and_then(|service| service.latest_deployment)
                .unwrap_or(id);
            deployment.set_service_revision(name.as_str(), revision);
            services.push((
                name,
                ServiceRow {
                    ty: match &service {
                        Some(service) if latest != id => service.ty,
                        _ => ty,
                    },
                    highest_revision: service
                        .map_or(revision, |service| service.highest_revision.max(revision)),
                    latest_deployment: Some(latest),
                },
            ));
        }

        self.replace_deployment(Some(&existing), deployment, services)
            .await?;
        self.storage
            .put_deployment_json_schemas(self.schema, &id, &json_schemas)?;
        Ok(SchemaChangeOutcome::Changed(id))
    }

    async fn delete(
        &mut self,
        DeploymentIds { ids }: DeploymentIds,
    ) -> Result<SchemaChangeOutcome> {
        let mut deleted = Vec::new();
        for id in ids {
            let Some(deployment) = self.get_deployment(&id).await? else {
                continue;
            };
            self.storage.delete_deployment(self.schema, &deployment)?;
            for (name, _) in service_types(&deployment) {
                self.release_service(&name, id).await?;
            }
            deleted.push(id);
        }

        Ok(SchemaChangeOutcome::Deleted(DeploymentIds { ids: deleted }))
    }

    async fn promote(&mut self, id: DeploymentId) -> Result<SchemaChangeOutcome> {
        let deployment = self.require_deployment(&id).await?;
        let mut changed = false;
        for (name, ty) in service_types(&deployment) {
            let Some(service) = self.storage.get_service(self.schema, &name).await? else {
                continue;
            };
            if service.latest_deployment != Some(id) {
                changed = true;
                let service = ServiceRow {
                    ty,
                    latest_deployment: Some(id),
                    ..service
                };
                self.storage.put_service(self.schema, &name, &service)?;
            }
        }

        Ok(if changed {
            SchemaChangeOutcome::Changed(id)
        } else {
            SchemaChangeOutcome::Unchanged(id)
        })
    }

    async fn modify_service(&mut self, modify: ModifyService) -> Result<SchemaChangeOutcome> {
        let not_found = || SchemaChangeError::ServiceNotFound(modify.service_name.clone());
        if modify.service_name.is_empty() {
            return Err(not_found().into());
        }
        let name = ServiceName::new(&modify.service_name);
        let id = self
            .storage
            .get_service(self.schema, &name)
            .await?
            .and_then(|service| service.latest_deployment)
            .ok_or_else(not_found)?;
        let existing = self.require_deployment(&id).await?;
        let mut modified = existing.clone();
        if !modified.modify_service(&modify)? {
            return Ok(SchemaChangeOutcome::Unchanged(id));
        }

        self.put_deployment(Some(&existing), modified)?;
        Ok(SchemaChangeOutcome::Changed(id))
    }

    async fn get_deployment(&mut self, id: &DeploymentId) -> Result<Option<DeploymentRow>> {
        Ok(self.storage.get_deployment(self.schema, id).await?)
    }

    async fn require_deployment(&mut self, id: &DeploymentId) -> Result<DeploymentRow> {
        self.get_deployment(id)
            .await?
            .ok_or_else(|| SchemaChangeError::DeploymentNotFound(*id).into())
    }

    fn put_deployment(
        &mut self,
        existing: Option<&DeploymentRow>,
        mut deployment: DeploymentRow,
    ) -> Result<()> {
        deployment.schema_version = self.version;
        Ok(self
            .storage
            .put_deployment(self.schema, existing, &deployment)?)
    }

    /// Writes a deployment and the services it serves, and releases the services that only the
    /// existing deployment served.
    async fn replace_deployment(
        &mut self,
        existing: Option<&DeploymentRow>,
        deployment: DeploymentRow,
        services: Vec<(ServiceName, ServiceRow)>,
    ) -> Result<()> {
        let released: Vec<_> = existing
            .into_iter()
            .flat_map(service_types)
            .filter(|(name, _)| deployment.service_revision(name.as_str()).is_none())
            .collect();
        let id = deployment.id();
        self.put_deployment(existing, deployment)?;
        for (name, service) in &services {
            self.storage.put_service(self.schema, name, service)?;
        }
        for (name, _) in &released {
            self.release_service(name, id).await?;
        }
        Ok(())
    }

    /// Called once a deployment no longer serves a service. If it was the latest, the highest
    /// remaining revision becomes the latest. Without one, the service is deleted: its row stays, to
    /// remember its type and highest revision.
    async fn release_service(&mut self, name: &ServiceName, id: DeploymentId) -> Result<()> {
        let Some(service) = self.storage.get_service(self.schema, name).await? else {
            return Ok(());
        };
        if service.latest_deployment != Some(id) {
            return Ok(());
        }

        let latest_deployment = self
            .storage
            .find_highest_service_revision(self.schema, name)
            .await?
            .map(|(_, id)| id);
        let ty = match &latest_deployment {
            Some(id) => self
                .get_deployment(id)
                .await?
                .and_then(|deployment| deployment.service_type(name.as_str())),
            None => None,
        };
        let service = ServiceRow {
            ty: ty.unwrap_or(service.ty),
            latest_deployment,
            ..service
        };
        Ok(self.storage.put_service(self.schema, name, &service)?)
    }
}

/// The services a deployment serves. Sorted, so that all replicas visit them in the same order.
fn service_types(deployment: &DeploymentRow) -> Vec<(ServiceName, ServiceType)> {
    let mut services: Vec<_> = deployment
        .service_types()
        .map(|(name, ty)| (ServiceName::new(name), ty))
        .collect();
    services.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
    services
}

#[cfg(test)]
mod tests {
    use restate_partition_store::{PartitionStore, PartitionStoreManager};
    use restate_rocksdb::RocksDbManager;
    use restate_storage_api::Transaction;
    use restate_types::identifiers::{PartitionId, ServiceRevision};
    use restate_types::partitions::Partition;
    use restate_types::schema::change::RoutingHeaders;
    use restate_types::schema::registry::ModifyServiceRequest;
    use restate_types::schema::rows::DeploymentJsonSchemasRow;
    use restate_types::sharding::KeyRange;

    use super::*;

    const GREETER: &str = "Greeter";
    const COUNTER: &str = "Counter";

    async fn open_store() -> PartitionStore {
        RocksDbManager::init();
        PartitionStoreManager::create(true)
            .await
            .unwrap()
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap()
    }

    fn id(n: u64) -> DeploymentId {
        DeploymentId::from_parts(n, 0)
    }

    fn register(id: DeploymentId, port: u16, services: &[&str]) -> RegisterDeployment {
        let services: Vec<_> = services.iter().map(|name| (*name, 0)).collect();
        RegisterDeployment {
            deployment: DeploymentRow::mock(
                id,
                &format!("http://localhost:{port}"),
                None,
                &services,
            ),
            json_schemas: DeploymentJsonSchemasRow::default(),
            overwrite: false,
            allow_breaking_changes: false,
            latest: true,
            routing_headers: RoutingHeaders::default(),
        }
    }

    /// Applies the change like the state machine does: a rejected one must not leave writes in the
    /// transaction, so it's committed too.
    async fn apply(
        store: &mut PartitionStore,
        change: SchemaChange,
    ) -> Result<(u32, SchemaChangeOutcome), SchemaChangeError> {
        let mut txn = store.transaction();
        let result = apply_schema_change(&mut txn, &SchemaKey::default(), change).await;
        txn.commit().await.unwrap();
        match result {
            Ok(changed) => Ok((u32::from(changed.schema_version), changed.outcome)),
            Err(ApplySchemaChangeError::Rejected(err)) => Err(err),
            Err(ApplySchemaChangeError::Storage(err)) => panic!("{err}"),
        }
    }

    async fn service(
        store: &mut PartitionStore,
        name: &str,
    ) -> (Option<DeploymentId>, ServiceRevision) {
        let service = store
            .get_service(&SchemaKey::default(), &ServiceName::new(name))
            .await
            .unwrap()
            .unwrap();
        (service.latest_deployment, service.highest_revision)
    }

    #[restate_core::test]
    async fn latest_deployment_and_revisions() {
        use SchemaChange::*;
        use SchemaChangeOutcome::*;

        let mut store = open_store().await;
        let store = &mut store;

        let v1 = register(id(1), 9081, &[GREETER, COUNTER]);
        assert_eq!(
            apply(store, RegisterDeployment(v1.clone())).await,
            Ok((1, Registered(id(1))))
        );
        // Registering the same endpoint again keeps the deployment and the schema version
        let mut again = v1.clone();
        again.deployment = DeploymentRow::mock(id(9), "https://LOCALHOST:9081", None, &[]);
        assert_eq!(
            apply(store, RegisterDeployment(again)).await,
            Ok((1, Unchanged(id(1))))
        );

        // Not the latest until it's promoted
        let mut v2 = register(id(2), 9082, &[GREETER]);
        v2.latest = false;
        assert_eq!(
            apply(store, RegisterDeployment(v2)).await,
            Ok((2, Registered(id(2))))
        );
        assert_eq!(service(store, GREETER).await, (Some(id(1)), 2));
        assert_eq!(
            apply(store, PromoteDeployment(id(2))).await,
            Ok((3, Changed(id(2))))
        );
        assert_eq!(service(store, GREETER).await, (Some(id(2)), 2));
        assert_eq!(
            apply(store, PromoteDeployment(id(2))).await,
            Ok((3, Unchanged(id(2))))
        );

        // Overwriting gives the services a new revision and drops the ones no longer served
        let mut forced = register(id(3), 9082, &[COUNTER]);
        forced.overwrite = true;
        assert_eq!(
            apply(store, RegisterDeployment(forced)).await,
            Ok((4, Overwritten(id(2))))
        );
        assert_eq!(service(store, GREETER).await, (Some(id(1)), 2));
        assert_eq!(service(store, COUNTER).await, (Some(id(2)), 2));

        // Deleting the latest falls back to the highest remaining revision, then to none
        let delete = |ids: &[DeploymentId]| DeleteDeployments(DeploymentIds { ids: ids.to_vec() });
        assert_eq!(
            apply(store, delete(&[id(2), id(7)])).await,
            Ok((5, Deleted(DeploymentIds { ids: vec![id(2)] })))
        );
        assert_eq!(service(store, COUNTER).await, (Some(id(1)), 2));
        apply(store, delete(&[id(1)])).await.unwrap();
        assert_eq!(service(store, COUNTER).await, (None, 2));
        assert_eq!(
            apply(store, delete(&[id(1)])).await,
            Ok((6, Deleted(DeploymentIds::default())))
        );

        // A service that comes back continues with its revisions
        let mut v4 = register(id(4), 9084, &[COUNTER]);
        v4.latest = false;
        apply(store, RegisterDeployment(v4)).await.unwrap();
        assert_eq!(service(store, COUNTER).await, (Some(id(4)), 3));
        let row = store
            .get_deployment(&SchemaKey::default(), &id(4))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.service_revision(COUNTER), Some(3));
        assert_eq!(row.schema_version, Version::from(7));
    }

    #[restate_core::test]
    async fn update_and_modify() {
        use SchemaChange::*;
        use SchemaChangeOutcome::*;

        let mut store = open_store().await;
        let store = &mut store;
        let update = |id, port, services: &[&str], overwrite| {
            let super::RegisterDeployment {
                deployment,
                json_schemas,
                ..
            } = register(id, port, services);
            UpdateDeployment(super::UpdateDeployment {
                deployment,
                json_schemas,
                overwrite,
            })
        };
        apply(store, RegisterDeployment(register(id(1), 9081, &[GREETER])))
            .await
            .unwrap();
        apply(store, RegisterDeployment(register(id(2), 9082, &[COUNTER])))
            .await
            .unwrap();

        // Without overwrite, only the connection changes
        assert_eq!(
            apply(store, update(id(1), 9081, &[COUNTER], false)).await,
            Ok((2, Unchanged(id(1))))
        );
        assert_eq!(
            apply(store, update(id(1), 9091, &[COUNTER], false)).await,
            Ok((3, Changed(id(1))))
        );
        let row = store
            .get_deployment(&SchemaKey::default(), &id(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.service_revisions().collect::<Vec<_>>(),
            vec![(GREETER, 1)]
        );

        // With it, kept services keep their revision, and new ones don't take over the latest
        apply(store, update(id(1), 9091, &[GREETER, COUNTER], true))
            .await
            .unwrap();
        assert_eq!(service(store, GREETER).await, (Some(id(1)), 1));
        assert_eq!(service(store, COUNTER).await, (Some(id(2)), 2));

        let modify = |name: &str, public| {
            ModifyService(super::ModifyService {
                service_name: name.to_owned(),
                handler_name: None,
                modifications: ModifyServiceRequest {
                    public,
                    ..Default::default()
                },
            })
        };
        assert_eq!(
            apply(store, modify(COUNTER, Some(true))).await,
            Ok((5, Changed(id(2))))
        );
        // Neither no setting nor the current one is a change
        for public in [None, Some(true)] {
            assert_eq!(
                apply(store, modify(COUNTER, public)).await,
                Ok((5, Unchanged(id(2))))
            );
        }
        assert_eq!(
            apply(store, modify("Unknown", Some(false))).await,
            Err(SchemaChangeError::ServiceNotFound("Unknown".to_owned()))
        );
    }

    #[restate_core::test]
    async fn rejected_changes_leave_the_schema_as_it_was() {
        use SchemaChange::*;

        let mut store = open_store().await;
        let store = &mut store;
        let with_version_id = |id, port, version_id| {
            let mut change = register(id, port, &[GREETER]);
            change.deployment = DeploymentRow::mock(
                id,
                &format!("http://localhost:{port}"),
                Some(version_id),
                &[(GREETER, 0)],
            );
            change
        };
        apply(
            store,
            RegisterDeployment(with_version_id(id(1), 9081, "v1")),
        )
        .await
        .unwrap();

        assert_eq!(
            apply(
                store,
                RegisterDeployment(with_version_id(id(2), 9082, "v1"))
            )
            .await,
            Err(SchemaChangeError::VersionIdInUse {
                version_id: "v1".to_owned(),
                deployment_id: id(1),
            })
        );
        assert_eq!(
            apply(
                store,
                RegisterDeployment(with_version_id(id(2), 9081, "v2"))
            )
            .await,
            Err(SchemaChangeError::DifferentVersionId {
                deployment_id: id(1),
                existing: Some("v1".to_owned()),
                requested: "v2".to_owned(),
            })
        );
        assert_eq!(
            apply(store, RegisterDeployment(register(id(1), 9082, &[GREETER]))).await,
            Err(SchemaChangeError::DeploymentIdInUse(id(1)))
        );
        assert_eq!(
            apply(store, PromoteDeployment(id(2))).await,
            Err(SchemaChangeError::DeploymentNotFound(id(2)))
        );
        assert_eq!(
            apply(store, SchemaChange::Unknown).await,
            Err(SchemaChangeError::Invalid)
        );

        // Of two services, only the second one has a different type
        let mut different_type = register(id(3), 9083, &["A", GREETER]);
        different_type
            .deployment
            .mock_service_type(GREETER, ServiceType::VirtualObject);
        assert_eq!(
            apply(store, RegisterDeployment(different_type.clone())).await,
            Err(SchemaChangeError::DifferentServiceType(GREETER.to_owned()))
        );
        let schema = SchemaKey::default();
        assert_eq!(store.list_deployments(&schema).await.unwrap().len(), 1);
        assert_eq!(store.list_services(&schema).await.unwrap().len(), 1);
        assert_eq!(service(store, GREETER).await, (Some(id(1)), 1));
        assert_eq!(
            store.get_schema_head(&schema).await.unwrap(),
            Some(SchemaHeadRow {
                version: Version::MIN
            })
        );

        different_type.allow_breaking_changes = true;
        apply(store, RegisterDeployment(different_type))
            .await
            .unwrap();
        assert_eq!(service(store, GREETER).await, (Some(id(3)), 2));
    }
}
